/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awsbackup"
	etcdbinary "github.com/openshift/etcd-multicluster-member-operator/pkg/etcdbinary"
)

// The declarative backup phase of #6 (ADR-0055 amending ADR-0011). A
// quorum with spec.backup configured is snapshotted periodically by
// batch/v1 Jobs on the MANAGEMENT cluster: an init container of the
// operand image runs etcdctl snapshot save against the quorum's
// status.endpoint with its client certificate, and the upload container
// of the operator's own image (backup-upload subcommand) streams the file
// to S3 with ROSA STS/IRSA or static credentials. The data planes stay
// free of cloud IAM: they are never part of the backup path. Only a
// healthy quorum with a leader is snapshotted — the phase runs after the
// health gate cleared. The BackupRecent condition reports the staleness
// window (twice the interval, at least 15 minutes); on-demand snapshots
// are requested by bumping the backup-trigger annotation (ADR-0034), and
// a failed Job is retried through a bounded backoff so a misconfigured
// bucket never spin-loops Jobs.

const (
	// backupQuorumLabel marks the backup Jobs of one quorum, in the
	// quorum's own namespace.
	backupQuorumLabel = "etcd-multicluster.managed.openshift.io/backup-quorum"

	// backupURLAnnotation carries the s3:// URL a Job uploaded to, stamped
	// at creation: the fallback the success recording parses when the pod
	// the Job controller manages is already gone.
	backupURLAnnotation = "etcd-multicluster.managed.openshift.io/backup-url"

	// backupSnapshotContainer and backupUploadContainer name the Job's two
	// containers: the operand-image init container taking the snapshot and
	// the operator-image container uploading it. The upload container's
	// command is the operator binary itself (managerBin) in its
	// backup-upload mode; managerContainerName is the name the manager
	// Deployment's container carries, the image the self-discovery reads.
	backupSnapshotContainer = "snapshot"
	backupUploadContainer   = "upload"
	managerBin              = "/manager"
	managerContainerName    = "manager"

	// backupJobNamePrefix and the 8-hex timestamp suffix bound the Job
	// name: <quorum>-bk-<8 chars> stays inside 55 characters of the
	// 63-character budget for a maximal (44-char) quorum name.
	backupJobNamePrefix = "-bk-"

	// backupClientTLSMount, backupDataMount and backupSnapshotFile are the
	// in-pod paths of the client certificate, the shared emptyDir and the
	// snapshot file itself; backupDataVolume is that emptyDir's name.
	backupClientTLSMount = "/client-tls"
	backupDataMount      = "/backup"
	backupDataVolume     = "backup"
	backupSnapshotFile   = "/backup/snapshot.db"

	// backupCredentialsMount is where a static AWS credentials file is
	// mounted on the upload container.
	backupCredentialsMount = "/etc/aws"

	// backupTokenMount is where the projected ServiceAccount token the
	// upload container exchanges for the IAM role is mounted — the ROSA
	// STS/IRSA path (HyperShift HCPEtcdBackup parity).
	backupTokenMount = "/var/run/secrets/openshift/serviceaccount"

	// backupTokenAudience and backupTokenExpiry configure the projected
	// ServiceAccount token of the STS/IRSA path.
	backupTokenAudience = "sts.amazonaws.com"
	backupTokenExpiry   = int64(3600)

	// backupDefaultServiceAccount is the ServiceAccount the backup Job's
	// upload container uses when its credentials carry an IAM role ARN: the
	// ROSA convention, system:serviceaccount:<ns>:etcd-backup-job, whose
	// OIDC subject the role's trust policy pins.
	backupDefaultServiceAccount = "etcd-backup-job"

	// Defaults of spec.backup.intervalSeconds and retentionCount, frozen
	// by the API contract.
	backupDefaultIntervalSeconds = int32(3600)
	backupDefaultRetentionCount  = int32(24)

	// backupStalenessFloor is the floor of the BackupRecent staleness
	// window: twice the interval, never shorter than 15 minutes.
	backupStalenessFloor = 15 * time.Minute

	// backupJobDeadline bounds one Job run: a snapshot that cannot finish
	// in 15 minutes is failed, not hung.
	backupJobDeadline = int64(900)

	// backupJobTTL removes a finished Job's pod an hour... 10 minutes after
	// it completed, keeping the last few for inspection.
	backupJobTTL = int32(600)

	// backupJobsKept is how many finished Jobs are kept for inspection;
	// older ones are deleted by the phase.
	backupJobsKept = 3

	// backupRetryBackoff is how long a failed Job holds the next one: a
	// misconfigured bucket costs one bounded attempt per window, never a
	// spin loop.
	backupRetryBackoff = 60 * time.Second

	// backupActiveRequeue is the poll while a backup Job runs.
	backupActiveRequeue = 10 * time.Second
)

// backupBackoff paces the backup phase's retries (#6): per-quorum, the
// time before a failed Job's successor may be created, plus the in-memory
// record of which failed Job was last reported (so one failure is one
// event, not one per pass). Thread-safe: the reconciler's workers share
// one. Zero value works.
type backupBackoff struct {
	mu       sync.Mutex
	nextAt   map[string]time.Time
	reported map[string]string
}

// hold forbids a new backup Job for the quorum until t.
func (b *backupBackoff) hold(key string, t time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.nextAt == nil {
		b.nextAt = map[string]time.Time{}
	}
	b.nextAt[key] = t
}

// remaining reports how long a held quorum must still wait; 0 when free.
func (b *backupBackoff) remaining(key string, now time.Time) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	if t, ok := b.nextAt[key]; ok && t.After(now) {
		return t.Sub(now)
	}
	return 0
}

// clear releases a held quorum: a backup succeeded again.
func (b *backupBackoff) clear(key string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.nextAt, key)
}

// reportOnce records the failed Job the Warning event was emitted for and
// reports whether this call is the first for it.
func (b *backupBackoff) reportOnce(key, job string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.reported == nil {
		b.reported = map[string]string{}
	}
	if b.reported[key] == job {
		return false
	}
	b.reported[key] = job
	return true
}

// now is the backup phase's clock: the injected BackupNow when a test set
// one, else time.Now.
func (r *EtcdClusterReconciler) now() time.Time {
	if r.BackupNow != nil {
		return r.BackupNow()
	}
	return time.Now()
}

// backupInterval resolves the quorum's snapshot interval: spec, else the
// frozen default of one hour.
func backupInterval(q *etcdclusterv1alpha1.EtcdCluster) time.Duration {
	if q.Spec.Backup.IntervalSeconds > 0 {
		return time.Duration(q.Spec.Backup.IntervalSeconds) * time.Second
	}
	return time.Duration(backupDefaultIntervalSeconds) * time.Second
}

// backupRetention resolves the quorum's retention count: spec, else the
// frozen default of 24.
func backupRetention(q *etcdclusterv1alpha1.EtcdCluster) int32 {
	if q.Spec.Backup.RetentionCount > 0 {
		return q.Spec.Backup.RetentionCount
	}
	return backupDefaultRetentionCount
}

// reconcileBackup is the backup phase of a healthy pass (#6): record the
// latest finished Job's outcome, report the BackupRecent staleness
// verdict, prune the Job history, and create the next Job when one is
// due — on demand (the backup-trigger annotation changed) or on schedule
// (the interval elapsed since the last completed snapshot). It returns
// the requeue the phase asks for (0 keeps the pass's steady-state
// cadence).
func (r *EtcdClusterReconciler) reconcileBackup(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster) (time.Duration, error) {

	if q.Spec.Backup.Storage.StorageType == "" {
		return 0, nil // backup not configured: nothing to do, no condition
	}
	now := r.now()
	key := clusterKey(q)

	jobs, err := r.backupJobs(ctx, q)
	if err != nil {
		return 0, err
	}
	active := false
	var finished []*batchv1.Job
	for i := range jobs {
		if jobActive(&jobs[i]) {
			active = true // one Job at a time: a second snapshot would race the upload
			continue
		}
		if jobFinished(&jobs[i]) {
			finished = append(finished, &jobs[i])
		}
	}

	if len(finished) > 0 {
		latest := finished[0] // backupJobs sorts newest first
		if jobSucceeded(latest) {
			if err := r.recordBackupSuccess(ctx, q, latest, now); err != nil {
				return 0, err
			}
			r.backupBackoff.clear(key)
		} else if r.backupBackoff.reportOnce(key, latest.Name) {
			r.record(q, "Warning", "BackupFailed", fmt.Sprintf(
				"backup Job %s failed; retrying no sooner than %s", latest.Name, now.Add(backupRetryBackoff).UTC().Format(time.RFC3339)))
			setCondition(ctx, r, q, etcdclusterv1alpha1.ConditionBackupRecent, metav1.ConditionFalse, "BackupFailed",
				fmt.Sprintf("the last backup Job %s failed; inspect it with kubectl describe job %s", latest.Name, latest.Name))
			r.backupBackoff.hold(key, now.Add(backupRetryBackoff))
		}
	}
	// The staleness verdict runs on every pass — an active Job freezes
	// nothing: a never-backed-up quorum still reports BackupPending while
	// its first Job runs.
	r.evaluateBackupRecent(ctx, q, now)

	// Prune the Job history: the newest few stay for inspection.
	if len(finished) > backupJobsKept {
		for _, job := range finished[backupJobsKept:] {
			if err := r.Delete(ctx, job); client.IgnoreNotFound(err) != nil {
				return 0, fmt.Errorf("deleting old backup Job %s: %w", job.Name, err)
			}
		}
	}

	if active {
		return backupActiveRequeue, nil
	}
	if wait := r.backupBackoff.remaining(key, now); wait > 0 {
		return wait, nil // a failed run is still in its bounded backoff
	}
	// A maintenance action in flight holds a due backup (#15): a
	// defragment and a snapshot never overlap on one quorum, in either
	// direction. The intent is bounded by its deadline, so a due backup
	// waits minutes at most — it never starves.
	if a := q.Status.Maintenance.Action; a.Configured() && r.maintenanceNow().Before(a.Deadline.Time) {
		return backupActiveRequeue, nil
	}
	// The durable recovery hold of an uncertain defrag outcome holds a due
	// backup too (#15): the defragment may still be executing on the
	// affected voter, so no snapshot may interleave it. The hold is released
	// only by fresh, fully attributed evidence of the voting membership —
	// the top-of-pass gate consumes it — never by elapsed time, and the
	// cool-down that follows a VERIFIED recovery never blocks a backup: the
	// hold above is a different state than cooling down. Presence is
	// MaintenanceRecovery.Held — any recorded field holds, a partial record
	// included — never a single field.
	if q.Status.Maintenance.Recovery.Held() {
		return backupActiveRequeue, nil
	}
	if !backupDue(q, now) {
		return 0, nil
	}
	if err := r.createBackupJob(ctx, q, now); err != nil {
		return 0, err
	}
	return 0, nil
}

// backupJobs lists the quorum's backup Jobs, newest first.
func (r *EtcdClusterReconciler) backupJobs(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster) ([]batchv1.Job, error) {

	var list batchv1.JobList
	if err := r.List(ctx, &list,
		client.InNamespace(q.Namespace), client.MatchingLabels{backupQuorumLabel: q.Name}); err != nil {
		return nil, fmt.Errorf("listing backup Jobs of %s: %w", clusterKey(q), err)
	}
	jobs := list.Items
	// Newest first, by creation timestamp then name so the order is total.
	slices.SortStableFunc(jobs, func(a, b batchv1.Job) int {
		if a.CreationTimestamp.Equal(&b.CreationTimestamp) {
			return strings.Compare(b.Name, a.Name)
		}
		if b.CreationTimestamp.Before(&a.CreationTimestamp) {
			return -1
		}
		return 1
	})
	return jobs, nil
}

// jobActive reports whether a Job is still in flight: anything that has
// not reached a Complete or Failed condition counts, including a freshly
// created Job whose running pod the Job controller has not counted yet
// (Status.Active == 0) — so an immediate re-reconcile never spawns a
// duplicate.
func jobActive(job *batchv1.Job) bool {
	return !jobFinished(job)
}

// jobFinished reports whether a Job reached a Complete or Failed
// condition.
func jobFinished(job *batchv1.Job) bool {
	return jobSucceeded(job) || jobFailed(job)
}

// jobSucceeded reads the Job's Complete condition (JobConditions are
// batch/v1's own typed conditions, not metav1.Conditions).
func jobSucceeded(job *batchv1.Job) bool {
	for _, c := range job.Status.Conditions {
		if c.Type == batchv1.JobComplete {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

func jobFailed(job *batchv1.Job) bool {
	for _, c := range job.Status.Conditions {
		if c.Type == batchv1.JobFailed {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// backupDue reports whether a new backup Job should be created: the
// backup-trigger annotation was bumped to a value the status has not
// consumed yet (on demand), or no snapshot has ever completed, or the
// interval elapsed since the last one.
func backupDue(q *etcdclusterv1alpha1.EtcdCluster, now time.Time) bool {
	if trigger := q.Annotations[etcdclusterv1alpha1.AnnotationBackupTrigger]; trigger != "" && trigger != q.Status.Backup.LastTrigger {
		return true
	}
	if q.Status.Backup.LastBackupTime == nil {
		return true
	}
	return now.Sub(q.Status.Backup.LastBackupTime.Time) >= backupInterval(q)
}

// recordBackupSuccess folds a succeeded Job into status.backup and the
// BackupRecent condition: the snapshot URL and size come from the upload
// container's termination message ({"url":...,"sizeBytes":...}), falling
// back to the URL stamped on the Job at creation when its pod is already
// gone. Idempotent: a Job whose name the status already carries is not
// recorded twice.
func (r *EtcdClusterReconciler) recordBackupSuccess(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, job *batchv1.Job, now time.Time) error {

	if q.Status.Backup.LastJobName == job.Name {
		return nil // already recorded
	}
	url, size := r.uploadOutcomeOf(ctx, job)
	if url == "" {
		url = job.Annotations[backupURLAnnotation]
	}
	if url == "" {
		return fmt.Errorf("backup Job %s succeeded but carries no snapshot URL (neither termination message nor %s annotation)", job.Name, backupURLAnnotation)
	}
	q.Status.Backup.LastSnapshotURL = url
	q.Status.Backup.LastBackupTime = &metav1.Time{Time: now}
	q.Status.Backup.LastSnapshotSizeBytes = new(size)
	q.Status.Backup.LastJobName = job.Name
	if trigger := job.Annotations[etcdclusterv1alpha1.AnnotationBackupTrigger]; trigger != "" {
		q.Status.Backup.LastTrigger = trigger
	}
	r.record(q, "Normal", "BackupSucceeded", fmt.Sprintf(
		"Snapshot %s (%d bytes) uploaded by Job %s", url, size, job.Name))
	setCondition(ctx, r, q, etcdclusterv1alpha1.ConditionBackupRecent, metav1.ConditionTrue, "Recent",
		fmt.Sprintf("the latest snapshot %s completed at %s", url, now.UTC().Format(time.RFC3339)))
	return nil
}

// uploadOutcomeOf reads the upload container's termination message of the
// pod a Job ran, parsed as the backup-upload subcommand's JSON outcome.
// Reads through the uncached APIReader because the Job informer can deliver
// JobComplete=True before the Pod informer receives the pod's terminal
// status, which would otherwise drop sizeBytes to 0. Empty values mean the
// message was missing or unparsable — the caller falls back to the Job's
// URL annotation.
func (r *EtcdClusterReconciler) uploadOutcomeOf(ctx context.Context, job *batchv1.Job) (url string, sizeBytes int64) {
	var pods corev1.PodList
	if err := r.freshReader().List(ctx, &pods,
		client.InNamespace(job.Namespace), client.MatchingLabels{"batch.kubernetes.io/job-name": job.Name}); err != nil {
		return "", 0
	}
	for i := range pods.Items {
		for _, cs := range pods.Items[i].Status.ContainerStatuses {
			if cs.Name != backupUploadContainer || cs.State.Terminated == nil || cs.State.Terminated.Message == "" {
				continue
			}
			var outcome awsbackup.UploadResult
			if err := json.Unmarshal([]byte(cs.State.Terminated.Message), &outcome); err != nil {
				continue
			}
			if outcome.URL != "" {
				return outcome.URL, outcome.SizeBytes
			}
		}
	}
	return "", 0
}

// evaluateBackupRecent reports the BackupRecent staleness verdict (#6):
// True while the latest completed snapshot sits inside the staleness
// window (twice the interval, at least 15 minutes), False/BackupPending
// while none has completed, False/BackupStale once the window passed.
// The failure verdict is evaluateBackupRecent's caller's to set first —
// a fresh failure outranks a stale success, which is why this runs after
// the failure branch.
func (r *EtcdClusterReconciler) evaluateBackupRecent(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, now time.Time) {

	window := max(2*backupInterval(q), backupStalenessFloor)
	if c := meta.FindStatusCondition(q.Status.Conditions, etcdclusterv1alpha1.ConditionBackupRecent); c != nil &&
		c.Status == metav1.ConditionFalse && c.Reason == "BackupFailed" {
		return // the failure verdict stands this pass
	}
	if q.Status.Backup.LastBackupTime == nil {
		setCondition(ctx, r, q, etcdclusterv1alpha1.ConditionBackupRecent, metav1.ConditionFalse, "BackupPending",
			"no snapshot has completed yet; the first backup Job is being scheduled")
		return
	}
	age := now.Sub(q.Status.Backup.LastBackupTime.Time)
	if age > window {
		setCondition(ctx, r, q, etcdclusterv1alpha1.ConditionBackupRecent, metav1.ConditionFalse, "BackupStale",
			fmt.Sprintf("the latest snapshot completed %s ago, older than the staleness window of %s", age.Round(time.Second), window))
		return
	}
	setCondition(ctx, r, q, etcdclusterv1alpha1.ConditionBackupRecent, metav1.ConditionTrue, "Recent",
		fmt.Sprintf("the latest snapshot completed %s ago, inside the staleness window of %s", age.Round(time.Second), window))
}

// operatorImageFor resolves the image the backup Jobs' upload container
// runs: the --operator-image flag (or OPERATOR_IMAGE) when the operator
// was started with one, else the image of the manager container of the
// operator's own Pod, named by the Downward API (POD_NAME, POD_NAMESPACE —
// set by config/manager). The discovery gives kind, EKS and OLM
// deployments their exact digest-pinned operator image with no flags; the
// Pod is read once and the result cached for the operator's life.
func (r *EtcdClusterReconciler) operatorImageFor(ctx context.Context) (string, error) {
	if r.OperatorImage != "" {
		return r.OperatorImage, nil
	}
	r.operatorImageMu.Lock()
	defer r.operatorImageMu.Unlock()
	if r.operatorImageResolved != "" {
		return r.operatorImageResolved, nil
	}
	name, namespace := os.Getenv("POD_NAME"), os.Getenv("POD_NAMESPACE")
	if name == "" || namespace == "" {
		return "", errors.New("no --operator-image (or OPERATOR_IMAGE) and no Downward API: the POD_NAME and POD_NAMESPACE variables are not set")
	}
	var pod corev1.Pod
	if err := r.freshReader().Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &pod); err != nil {
		return "", fmt.Errorf("reading the operator's own Pod %s/%s: %w", namespace, name, err)
	}
	image := ""
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == managerContainerName {
			image = pod.Spec.Containers[i].Image
			break
		}
	}
	if image == "" && len(pod.Spec.Containers) > 0 {
		image = pod.Spec.Containers[0].Image
	}
	if image == "" {
		return "", fmt.Errorf("the operator's own Pod %s/%s carries no container image to derive", namespace, name)
	}
	r.operatorImageResolved = image
	return image, nil
}

// createBackupJob builds and creates the quorum's next backup Job: an
// operand-image init container takes etcdctl snapshot save against
// status.endpoint with the quorum's client certificate, and an
// operator-image upload container runs the backup-upload subcommand that
// streams the file to S3 and prunes the retention tail. The Job is owned
// by the quorum, never retried by the Job controller (BackoffLimit 0 —
// the operator paces retries through its own backoff), bounded in time,
// and garbage-collected 10 minutes after it finishes.
func (r *EtcdClusterReconciler) createBackupJob(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, now time.Time) error {

	image, err := r.operatorImageFor(ctx)
	if err != nil {
		msg := fmt.Sprintf("the operator's own image could not be resolved: %v", err)
		r.record(q, "Warning", "OperatorImageUnknown", msg)
		setCondition(ctx, r, q, etcdclusterv1alpha1.ConditionBackupRecent, metav1.ConditionFalse, "OperatorImageUnknown", msg)
		return nil // reported, not failed: the steady cadence retries
	}
	pod, err := r.backupPodTemplate(ctx, q, image)
	if err != nil {
		return err
	}
	name := fmt.Sprintf("%s%s%08x", q.Name, backupJobNamePrefix, now.Unix())
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: q.Namespace,
			Labels:    map[string]string{backupQuorumLabel: q.Name},
			Annotations: map[string]string{
				backupURLAnnotation: pod.snapshotURL,
			},
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            new(int32(0)),
			ActiveDeadlineSeconds:   new(backupJobDeadline),
			TTLSecondsAfterFinished: new(backupJobTTL),
			Template:                pod.template,
		},
	}
	if trigger := q.Annotations[etcdclusterv1alpha1.AnnotationBackupTrigger]; trigger != "" {
		job.Annotations[etcdclusterv1alpha1.AnnotationBackupTrigger] = trigger
	}
	if err := controllerutil.SetControllerReference(q, job, r.Scheme); err != nil {
		return fmt.Errorf("owning backup Job %s: %w", name, err)
	}
	if err := r.Create(ctx, job); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("creating backup Job %s: %w", name, err)
	}
	r.record(q, "Normal", "BackupStarted", fmt.Sprintf("Backup Job %s started (%s)", name, pod.snapshotURL))
	return nil
}

// backupPodSpec is the built pod template plus the s3:// URL the Job will
// upload to, stamped on the Job as its URL annotation.
type backupPodSpec struct {
	template    corev1.PodTemplateSpec
	snapshotURL string
}

// backupPodTemplate builds the backup Job's pod: the snapshot init
// container (operand image, quorum client certificate, emptyDir data),
// the upload container (operator image, backup-upload subcommand, the
// region, KMS key, endpoint and retention of spec.backup), and the
// credential mode spec.backup.storage.s3.credentials selects — a bare
// IAM role ARN runs the container under a ServiceAccount whose projected
// token exchanges for the role (the ROSA STS/IRSA shape), a static
// credentials file is mounted read-only, and no credentials keep the
// container's ambient identity. No securityContext is set anywhere: the
// pods stay OpenShift restricted-v2 SCC clean. The operatorImage is the
// resolved self-reference (operatorImageFor).
func (r *EtcdClusterReconciler) backupPodTemplate(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, operatorImage string) (backupPodSpec, error) {

	s3cfg := q.Spec.Backup.Storage.S3
	prefix := s3cfg.KeyPrefix
	if prefix == "" {
		prefix = q.Name
	}
	key := fmt.Sprintf("%s/%s/%d.db", prefix, q.Status.Fleet.ID, r.now().Unix())
	snapshotURL := "s3://" + s3cfg.Bucket + "/" + key

	upload := corev1.Container{
		Name:    backupUploadContainer,
		Image:   operatorImage,
		Command: []string{managerBin},
		Args: []string{
			"backup-upload",
			"--file=" + backupSnapshotFile,
			"--bucket=" + s3cfg.Bucket,
			"--region=" + s3cfg.Region,
			"--key=" + key,
			"--kms-key-arn=" + s3cfg.KMSKeyARN,
			"--endpoint=" + s3cfg.Endpoint,
			"--retention-prefix=" + prefix + "/" + q.Status.Fleet.ID + "/",
			"--retention-count=" + strconv.Itoa(int(backupRetention(q))),
		},
		Env: []corev1.EnvVar{{Name: "AWS_REGION", Value: s3cfg.Region}},
		VolumeMounts: []corev1.VolumeMount{
			{Name: backupDataVolume, MountPath: backupDataMount, ReadOnly: true},
		},
	}
	volumes := []corev1.Volume{
		{Name: backupDataVolume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
	}
	// One script element, never a list: with `sh -ec script name` every
	// further element becomes $0..$n, never a command, so a second Args
	// entry would be silently ignored. The script pins the etcdctl API
	// version, takes the snapshot against status.endpoint with the
	// quorum's client certificate, and verifies it — with etcdutl on
	// images that ship it (etcd 3.6+) and the etcdctl fallback otherwise.
	snapshotScript := fmt.Sprintf(`export ETCDCTL_API=3
%s --endpoints=%s --cacert=%s/ca.crt --cert=%s/tls.crt --key=%s/tls.key snapshot save %s
if [ -x %s ]; then %s snapshot status %s; else %s snapshot status %s; fi
chmod 0644 %s`,
		etcdbinary.EtcdctlBin, q.Status.Endpoint, backupClientTLSMount, backupClientTLSMount,
		backupClientTLSMount, backupSnapshotFile,
		etcdbinary.EtcdutlBin, etcdbinary.EtcdutlBin, backupSnapshotFile,
		etcdbinary.EtcdctlBin, backupSnapshotFile, backupSnapshotFile)
	snapshot := corev1.Container{
		Name:    backupSnapshotContainer,
		Image:   q.Spec.Image,
		Command: []string{etcdbinary.ShBin, "-ec"},
		Args:    []string{snapshotScript},
		VolumeMounts: []corev1.VolumeMount{
			{Name: "client-tls", MountPath: backupClientTLSMount, ReadOnly: true},
			{Name: backupDataVolume, MountPath: backupDataMount},
		},
	}
	volumes = append(volumes, corev1.Volume{
		Name: "client-tls",
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
			SecretName:  clientSecretName(q.Name),
			DefaultMode: new(int32(0o444)),
		}},
	})

	pod := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{backupQuorumLabel: q.Name}},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{snapshot},
			Containers:     []corev1.Container{upload},
			Volumes:        volumes,
			RestartPolicy:  corev1.RestartPolicyNever,
		},
	}

	// Credential mode (ROSA managed-services-credentials parity): a bare
	// IAM role ARN assumes through the projected ServiceAccount token; a
	// static credentials file is mounted; no credentials keep the ambient
	// identity.
	if credName := s3cfg.Credentials.Name; credName != "" {
		secret := &corev1.Secret{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: q.Namespace, Name: credName}, secret); err != nil {
			return backupPodSpec{}, fmt.Errorf("reading backup credentials secret %s/%s: %w", q.Namespace, credName, err)
		}
		mode, roleARN, staticCreds, err := awsbackup.ParseCredentialsData(secret.Data[awsbackup.CredentialsKey()])
		if err != nil {
			return backupPodSpec{}, fmt.Errorf("parsing backup credentials secret %s/%s: %w", q.Namespace, credName, err)
		}
		switch mode {
		case awsbackup.CredModeRoleARN:
			saName := q.Spec.Backup.ServiceAccountName
			if saName == "" {
				saName = backupDefaultServiceAccount
			}
			if err := r.ensureBackupServiceAccount(ctx, q, saName); err != nil {
				return backupPodSpec{}, err
			}
			pod.Spec.ServiceAccountName = saName
			volumes = append(volumes, corev1.Volume{
				Name: "aws-token",
				VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
					Sources: []corev1.VolumeProjection{{
						ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
							Path:              "token",
							Audience:          backupTokenAudience,
							ExpirationSeconds: new(backupTokenExpiry),
						},
					}},
				}},
			})
			upload.VolumeMounts = append(upload.VolumeMounts, corev1.VolumeMount{
				Name: "aws-token", MountPath: backupTokenMount,
			})
			upload.Env = append(upload.Env,
				corev1.EnvVar{Name: "AWS_ROLE_ARN", Value: roleARN},
				corev1.EnvVar{Name: "AWS_WEB_IDENTITY_TOKEN_FILE", Value: backupTokenMount + "/token"},
			)
		case awsbackup.CredModeStaticFile:
			volumes = append(volumes, corev1.Volume{
				Name: "aws-credentials",
				VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
					SecretName:  credName,
					DefaultMode: new(int32(0o444)),
				}},
			})
			upload.VolumeMounts = append(upload.VolumeMounts, corev1.VolumeMount{
				Name: "aws-credentials", MountPath: backupCredentialsMount, ReadOnly: true,
			})
			upload.Env = append(upload.Env, corev1.EnvVar{
				Name: "AWS_SHARED_CREDENTIALS_FILE", Value: backupCredentialsMount + "/" + awsbackup.CredentialsKey(),
			})
			_ = staticCreds // validated by ParseCredentialsData; the file is mounted verbatim
		}
	} else if saName := q.Spec.Backup.ServiceAccountName; saName != "" {
		pod.Spec.ServiceAccountName = saName
	}
	pod.Spec.Volumes = volumes
	pod.Spec.Containers = []corev1.Container{upload}
	return backupPodSpec{template: pod, snapshotURL: snapshotURL}, nil
}

// ensureBackupServiceAccount guarantees the ServiceAccount the STS/IRSA
// credential mode exchanges for the IAM role exists in the quorum's
// namespace: the role's trust policy pins its subject, so the operator
// owns its lifecycle.
func (r *EtcdClusterReconciler) ensureBackupServiceAccount(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, name string) error {

	var sa corev1.ServiceAccount
	err := r.Get(ctx, types.NamespacedName{Namespace: q.Namespace, Name: name}, &sa)
	switch {
	case apierrors.IsNotFound(err):
		sa = corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: q.Namespace}}
		if err := r.Create(ctx, &sa); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("creating backup ServiceAccount %s/%s: %w", q.Namespace, name, err)
		}
		return nil
	case err != nil:
		return fmt.Errorf("reading backup ServiceAccount %s/%s: %w", q.Namespace, name, err)
	}
	return nil
}
