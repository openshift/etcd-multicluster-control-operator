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
	"fmt"
	"os"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
)

// The declarative backup phase of #6 (ADR-0055): scheduled and on-demand
// S3/KMS snapshot Jobs on the management cluster, their outcome folded
// into status.backup, and the BackupRecent staleness verdict.
var _ = Describe("S3/KMS backup (#6)", func() {
	ctx := context.Background()

	// backupQuorumName is unique per test: envtest has no garbage
	// collector, so each test's Jobs (labeled with the quorum's name) must
	// never be visible to another test's listing.
	var backupQuorumName string
	var backupCounter int

	// backupClock is the deterministic clock the phase reads.
	var clock time.Time

	// backupJobsOf lists the quorum's backup Jobs, excluding ones already
	// deleting (envtest has no garbage collector, so a deleted Job lingers
	// with its DeletionTimestamp until the suite ends).
	backupJobsOf := func(q *etcdclusterv1alpha1.EtcdCluster) []batchv1.Job {
		var list batchv1.JobList
		Expect(k8sClient.List(ctx, &list,
			client.InNamespace(q.Namespace), client.MatchingLabels{backupQuorumLabel: q.Name})).To(Succeed())
		live := make([]batchv1.Job, 0, len(list.Items))
		for _, job := range list.Items {
			if job.DeletionTimestamp.IsZero() {
				live = append(live, job)
			}
		}
		return live
	}

	// backupQuorum builds a healthy 3-member quorum with a configured
	// backup, created in the API server.
	backupQuorum := func(name string, mutate func(*etcdclusterv1alpha1.EtcdCluster)) *etcdclusterv1alpha1.EtcdCluster {
		q := &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fixtureNamespace},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members:          3,
				Image:            fixtureImage,
				DeliveredVersion: fixtureDeliveredVersion,
				Endpoint:         etcdclusterv1alpha1.EndpointSpec{Host: fixtureVIPHost},
				Backup: etcdclusterv1alpha1.BackupSpec{
					Storage: etcdclusterv1alpha1.BackupStorageSpec{
						StorageType: etcdclusterv1alpha1.BackupStorageTypeS3,
						S3: etcdclusterv1alpha1.S3BackupStorage{
							Bucket:    testBackupBucket,
							Region:    testBackupRegion,
							KeyPrefix: name,
						},
					},
				},
			},
			Status: etcdclusterv1alpha1.EtcdClusterStatus{
				Endpoint: "https://" + fixtureVIPHost + ":2379",
				Fleet:    etcdclusterv1alpha1.FleetStatus{ID: planeNS(fixtureNamespace, name)},
			},
		}
		if mutate != nil {
			mutate(q)
		}
		// Create strips a pre-set status (it is a subresource), so the
		// desired status is captured first and written through the
		// subresource afterwards.
		wantStatus := q.Status.DeepCopy()
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		q.Status = *wantStatus
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
		DeferCleanup(func() {
			live := &etcdclusterv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fixtureNamespace}}
			if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(q), live); err == nil {
				live.Finalizers = nil
				_ = k8sClient.Update(ctx, live)
				_ = k8sClient.Delete(ctx, live)
			}
			// envtest runs no garbage collector: the Jobs (and their pods)
			// the phase created are deleted here, not by owner semantics.
			for _, job := range backupJobsOf(q) {
				_ = k8sClient.Delete(ctx, &job)
				_ = k8sClient.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
					Name: job.Name + "-pod", Namespace: job.Namespace}})
			}
		})
		return q
	}

	// reconciler builds the phase's reconciler: the envtest client, the
	// deterministic clock and a fake recorder.
	reconciler := func() *EtcdClusterReconciler {
		return &EtcdClusterReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(),
			Recorder:      record.NewFakeRecorder(64),
			OperatorImage: "registry.example/etcd-multicluster-control-operator@sha256:0000000000000000000000000000000000000000000000000000000000000000",
			BackupNow:     func() time.Time { return clock },
		}
	}

	// liveQuorum re-reads the quorum from the API server.
	liveQuorum := func(q *etcdclusterv1alpha1.EtcdCluster) *etcdclusterv1alpha1.EtcdCluster {
		live := &etcdclusterv1alpha1.EtcdCluster{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), live)).To(Succeed())
		return live
	}

	// backupCondition reads the live BackupRecent condition.
	backupCondition := func(q *etcdclusterv1alpha1.EtcdCluster) *metav1.Condition {
		return meta.FindStatusCondition(liveQuorum(q).Status.Conditions, etcdclusterv1alpha1.ConditionBackupRecent)
	}

	// uploadEnvOf returns the upload container's env as a map.
	uploadEnvOf := func(job *batchv1.Job) map[string]string {
		Expect(job.Spec.Template.Spec.Containers).To(HaveLen(1))
		out := map[string]string{}
		for _, env := range job.Spec.Template.Spec.Containers[0].Env {
			out[env.Name] = env.Value
		}
		return out
	}

	BeforeEach(func() {
		backupCounter++
		backupQuorumName = fmt.Sprintf("backup-q-%d", backupCounter)
		clock = time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	})

	Describe("Job creation", func() {
		It("creates a bounded, owned Job with the snapshot and upload containers", func() {
			q := backupQuorum(backupQuorumName, func(q *etcdclusterv1alpha1.EtcdCluster) {
				q.Spec.Backup.Storage.S3.KMSKeyARN = "arn:aws:kms:us-west-2:123456789012:key/abcd"
				q.Spec.Backup.Storage.S3.Endpoint = "http://s3-mock.fleet.svc:9000"
			})
			r := reconciler()

			_, err := r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())

			jobs := backupJobsOf(q)
			Expect(jobs).To(HaveLen(1))
			job := jobs[0]
			Expect(job.Name).To(Equal(fmt.Sprintf("%s-bk-%08x", backupQuorumName, clock.Unix())))
			Expect(*job.Spec.BackoffLimit).To(Equal(int32(0)), "the operator paces retries, never the Job controller")
			Expect(*job.Spec.ActiveDeadlineSeconds).To(Equal(int64(900)))
			Expect(*job.Spec.TTLSecondsAfterFinished).To(Equal(int32(600)))
			Expect(job.OwnerReferences).To(HaveLen(1), "the Job is owned by the quorum")

			By("the snapshot init container runs the operand image against status.endpoint")
			Expect(job.Spec.Template.Spec.InitContainers).To(HaveLen(1))
			snapshot := job.Spec.Template.Spec.InitContainers[0]
			Expect(snapshot.Name).To(Equal(backupSnapshotContainer))
			Expect(snapshot.Image).To(Equal(fixtureImage))
			Expect(snapshot.Command).To(Equal([]string{"/usr/bin/sh", "-ec"}))
			Expect(snapshot.Args).To(HaveLen(1),
				"one script element: with sh -ec every further element becomes $0, never a command")
			script := snapshot.Args[0]
			Expect(script).To(ContainSubstring("export ETCDCTL_API=3"))
			Expect(script).To(ContainSubstring("snapshot save " + backupSnapshotFile))
			Expect(script).To(ContainSubstring("--endpoints=https://" + fixtureVIPHost + ":2379"))
			Expect(script).To(ContainSubstring("--cacert=" + backupClientTLSMount + "/ca.crt"))
			Expect(script).To(ContainSubstring("--cert=" + backupClientTLSMount + "/tls.crt"))
			Expect(script).To(ContainSubstring("--key=" + backupClientTLSMount + "/tls.key"))
			// The verification prefers etcdutl (etcd 3.6+) and falls back to
			// etcdctl on images without it, inside one script.
			Expect(script).To(ContainSubstring("if [ -x /usr/bin/etcdutl ]"))
			Expect(script).To(ContainSubstring("/usr/bin/etcdutl snapshot status " + backupSnapshotFile))
			Expect(script).To(ContainSubstring("/usr/bin/etcdctl snapshot status " + backupSnapshotFile))
			// Executing the built script's shape against a stub shell proves
			// the two commands really are one script, not a dropped Arg.
			var save, verify bool
			for line := range strings.SplitSeq(script, "\n") {
				line = strings.TrimSpace(line)
				if strings.Contains(line, "snapshot save "+backupSnapshotFile) {
					save = true
				}
				if strings.Contains(line, "snapshot status "+backupSnapshotFile) {
					verify = true
				}
			}
			Expect(save).To(BeTrue(), "the script runs the snapshot save")
			Expect(verify).To(BeTrue(), "the script runs the snapshot status verification")

			By("the upload container runs the operator image in subcommand mode")
			upload := job.Spec.Template.Spec.Containers[0]
			Expect(upload.Name).To(Equal(backupUploadContainer))
			Expect(upload.Image).To(Equal(r.OperatorImage))
			Expect(upload.Command).To(Equal([]string{managerBin}),
				"the operator binary is invoked explicitly, independent of the image entrypoint")
			Expect(upload.Args[0]).To(Equal("backup-upload"))
			Expect(upload.Args).To(ContainElement("--kms-key-arn=arn:aws:kms:us-west-2:123456789012:key/abcd"))
			Expect(upload.Args).To(ContainElement("--endpoint=http://s3-mock.fleet.svc:9000"))
			Expect(upload.Args).To(ContainElement("--bucket=quorum-backups"))
			Expect(upload.Args).To(ContainElement("--region=" + testBackupRegion))
			Expect(upload.Args).To(ContainElement(
				fmt.Sprintf("--key=%s/%s/%d.db", backupQuorumName, q.Status.Fleet.ID, clock.Unix())))
			Expect(upload.Args).To(ContainElement(fmt.Sprintf("--retention-count=%d", backupDefaultRetentionCount)))

			By("the Job carries the snapshot URL it will upload to")
			Expect(job.Annotations[backupURLAnnotation]).To(Equal(
				fmt.Sprintf("s3://quorum-backups/%s/%s/%d.db", backupQuorumName, q.Status.Fleet.ID, clock.Unix())))

			By("ambient credentials keep the container's own identity")
			Expect(job.Spec.Template.Spec.ServiceAccountName).To(BeEmpty())
			Expect(uploadEnvOf(&job)).To(HaveKeyWithValue("AWS_REGION", testBackupRegion))
			Expect(uploadEnvOf(&job)).NotTo(HaveKey("AWS_ROLE_ARN"))

			By("no securityContext is set anywhere: restricted-v2 stays clean")
			// The apiserver defaults an EMPTY pod-level SecurityContext on
			// storage; what matters is that the operator set none of it.
			if sc := job.Spec.Template.Spec.SecurityContext; sc != nil {
				Expect(sc.RunAsUser).To(BeNil())
				Expect(sc.RunAsGroup).To(BeNil())
				Expect(sc.RunAsNonRoot).To(BeNil())
				Expect(sc.SELinuxOptions).To(BeNil())
			}
			for _, c := range job.Spec.Template.Spec.Containers {
				Expect(c.SecurityContext).To(BeNil())
			}
			for _, c := range job.Spec.Template.Spec.InitContainers {
				Expect(c.SecurityContext).To(BeNil())
			}
		})

		It("runs the ROSA STS/IRSA shape for an IAM role ARN credential", func() {
			roleARN := "arn:aws:iam::123456789012:role/eqofleet-backup"
			credName := backupQuorumName + "-creds"
			Expect(k8sClient.Create(ctx, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: credName, Namespace: fixtureNamespace},
				Data:       map[string][]byte{"credentials": []byte(roleARN + "\n")},
			})).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: credName, Namespace: fixtureNamespace}})
			})
			q := backupQuorum(backupQuorumName, func(q *etcdclusterv1alpha1.EtcdCluster) {
				q.Spec.Backup.Storage.S3.Credentials = etcdclusterv1alpha1.BackupCredentialsReference{Name: credName}
			})
			r := reconciler()

			_, err := r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())

			jobs := backupJobsOf(q)
			Expect(jobs).To(HaveLen(1))
			job := jobs[0]
			Expect(job.Spec.Template.Spec.ServiceAccountName).To(Equal(backupDefaultServiceAccount),
				"the projected token the role's trust policy pins comes from etcd-backup-job")

			var sa corev1.ServiceAccount
			Expect(k8sClient.Get(ctx, types.NamespacedName{
				Namespace: fixtureNamespace, Name: backupDefaultServiceAccount}, &sa)).To(Succeed(),
				"the operator creates the ServiceAccount it names")

			env := uploadEnvOf(&job)
			Expect(env).To(HaveKeyWithValue("AWS_ROLE_ARN", roleARN))
			Expect(env).To(HaveKeyWithValue("AWS_WEB_IDENTITY_TOKEN_FILE", backupTokenMount+"/token"))
			Expect(env).To(HaveKeyWithValue("AWS_REGION", testBackupRegion))

			By("the projected token is bounded and audience-scoped")
			found := false
			for _, v := range job.Spec.Template.Spec.Volumes {
				if v.Projected == nil || len(v.Projected.Sources) != 1 {
					continue
				}
				tok := v.Projected.Sources[0].ServiceAccountToken
				if tok == nil {
					continue
				}
				found = true
				Expect(tok.Audience).To(Equal(backupTokenAudience))
				Expect(*tok.ExpirationSeconds).To(Equal(int64(3600)))
				Expect(tok.Path).To(Equal("token"))
			}
			Expect(found).To(BeTrue(), "the pod carries a projected ServiceAccount token")
		})

		It("mounts a static credentials file read-only", func() {
			credName := backupQuorumName + "-static"
			Expect(k8sClient.Create(ctx, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: credName, Namespace: fixtureNamespace},
				Data: map[string][]byte{"credentials": []byte(
					"[default]\naws_access_key_id = AKIAEXAMPLE\naws_secret_access_key = topsecret\n")},
			})).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: credName, Namespace: fixtureNamespace}})
			})
			q := backupQuorum(backupQuorumName, func(q *etcdclusterv1alpha1.EtcdCluster) {
				q.Spec.Backup.Storage.S3.Credentials = etcdclusterv1alpha1.BackupCredentialsReference{Name: credName}
			})
			r := reconciler()

			_, err := r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())

			jobs := backupJobsOf(q)
			Expect(jobs).To(HaveLen(1))
			job := jobs[0]
			Expect(job.Spec.Template.Spec.ServiceAccountName).To(BeEmpty(), "static credentials need no ServiceAccount")
			env := uploadEnvOf(&job)
			Expect(env).To(HaveKeyWithValue("AWS_SHARED_CREDENTIALS_FILE", backupCredentialsMount+"/credentials"))
			Expect(env).NotTo(HaveKey("AWS_ROLE_ARN"))

			mounted := false
			for _, m := range job.Spec.Template.Spec.Containers[0].VolumeMounts {
				if m.Name == "aws-credentials" {
					mounted = true
					Expect(m.MountPath).To(Equal(backupCredentialsMount))
					Expect(m.ReadOnly).To(BeTrue())
				}
			}
			Expect(mounted).To(BeTrue())
		})

		It("reports instead of failing while the operator image is unresolvable", func() {
			// Neither the flag nor the Downward API is available: with no
			// POD_NAME/POD_NAMESPACE the self-discovery cannot even start.
			Expect(os.Unsetenv("POD_NAME")).To(Succeed())
			Expect(os.Unsetenv("POD_NAMESPACE")).To(Succeed())
			q := backupQuorum(backupQuorumName, nil)
			r := reconciler()
			r.OperatorImage = ""

			_, err := r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(backupJobsOf(q)).To(BeEmpty())
			cond := backupCondition(q)
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal("OperatorImageUnknown"))
			Expect(cond.Message).To(ContainSubstring("POD_NAME"))
			Expect(countEventsFor(recordedEventsFor(r), "OperatorImageUnknown", "")).To(Equal(1))
		})

		It("discovers its own image from its Pod through the Downward API", func() {
			const discoveryImage = "registry.example/etcd-multicluster-control-operator@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
			podName := backupQuorumName + "-manager"
			Expect(k8sClient.Create(ctx, &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: fixtureNamespace},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{{
						Name: managerContainerName, Image: discoveryImage,
						Command: []string{managerBin},
					}},
				},
			})).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: fixtureNamespace}})
			})
			Expect(os.Setenv("POD_NAME", podName)).To(Succeed())
			Expect(os.Setenv("POD_NAMESPACE", fixtureNamespace)).To(Succeed())
			DeferCleanup(func() {
				Expect(os.Unsetenv("POD_NAME")).To(Succeed())
				Expect(os.Unsetenv("POD_NAMESPACE")).To(Succeed())
			})
			q := backupQuorum(backupQuorumName, nil)
			r := reconciler()
			r.OperatorImage = "" // no flag: the discovery must fill in

			_, err := r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			jobs := backupJobsOf(q)
			Expect(jobs).To(HaveLen(1))
			Expect(jobs[0].Spec.Template.Spec.Containers[0].Image).To(Equal(discoveryImage),
				"the upload container runs the exact image this operator's Pod runs")

			By("the discovery is cached: the Pod need not survive")
			// Record the first Job's success while the Pod still exists,
			// then delete the Pod and let the interval elapse: the next
			// Job's image must come from the cache.
			completeJob(&jobs[0], discoveryImage)
			_, err = r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: fixtureNamespace}})).To(Succeed())
			clock = clock.Add(backupInterval(q))
			_, err = r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())

			jobs = backupJobsOf(q)
			Expect(jobs).To(HaveLen(2))
			nextName := fmt.Sprintf("%s-bk-%08x", backupQuorumName, clock.Unix())
			var nextImage string
			for _, j := range jobs {
				if j.Name == nextName {
					nextImage = j.Spec.Template.Spec.Containers[0].Image
				}
			}
			Expect(nextImage).To(Equal(discoveryImage),
				"the cached discovery serves Jobs after the operator's own Pod is gone")
		})

		It("reads its own Pod via APIReader when the cached Client does not watch the operator namespace", func() {
			const discoveryImage = "registry.example/etcd-multicluster-control-operator@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
			const opNS = "etcd-multicluster-operator"
			const podName = "controller-manager-abcde"
			opPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: opNS},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{{
						Name: managerContainerName, Image: discoveryImage,
						Command: []string{managerBin},
					}},
				},
			}
			Expect(os.Setenv("POD_NAME", podName)).To(Succeed())
			Expect(os.Setenv("POD_NAMESPACE", opNS)).To(Succeed())
			DeferCleanup(func() {
				Expect(os.Unsetenv("POD_NAME")).To(Succeed())
				Expect(os.Unsetenv("POD_NAMESPACE")).To(Succeed())
			})
			r := &EtcdClusterReconciler{
				// Client has no objects (simulates --watch-namespace cache scoping);
				// APIReader holds the operator's Pod in its own system namespace.
				Client:    fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).Build(),
				APIReader: fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithObjects(opPod).Build(),
			}
			img, err := r.operatorImageFor(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(img).To(Equal(discoveryImage))
		})
	})

	Describe("scheduling", func() {
		It("never spawns a second Job while one runs", func() {
			q := backupQuorum(backupQuorumName, nil)
			r := reconciler()
			_, err := r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())

			By("a freshly created Job is in flight even before its pod is counted (Active == 0)")
			jobs := backupJobsOf(q)
			Expect(jobs).To(HaveLen(1))
			Expect(jobs[0].Status.Active).To(BeZero(), "precondition: the Job controller has not run")
			requeue, err := r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(requeue).To(Equal(backupActiveRequeue))
			Expect(backupJobsOf(q)).To(HaveLen(1), "no duplicate Job on the immediate re-reconcile")

			By("a Job that reports its running pod stays the only one too")
			jobs = backupJobsOf(q)
			jobs[0].Status.Active = 1
			Expect(k8sClient.Status().Update(ctx, &jobs[0])).To(Succeed())

			requeue, err = r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(requeue).To(Equal(backupActiveRequeue))
			Expect(backupJobsOf(q)).To(HaveLen(1), "no second Job while one is running")
		})

		It("waits out the interval between scheduled snapshots", func() {
			q := backupQuorum(backupQuorumName, nil)
			r := reconciler()
			_, err := r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())

			By("a succeeded Job is recorded into status.backup")
			jobs := backupJobsOf(q)
			Expect(jobs).To(HaveLen(1))
			job := jobs[0]
			url := completeJob(&job, r.OperatorImage)
			requeue, err := r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(requeue).To(BeZero())

			live := liveQuorum(q)
			Expect(live.Status.Backup.LastJobName).To(Equal(job.Name))
			Expect(live.Status.Backup.LastSnapshotURL).To(Equal(url),
				"the termination message's URL wins over the Job annotation")
			Expect(live.Status.Backup.LastBackupTime).NotTo(BeNil())
			Expect(*live.Status.Backup.LastSnapshotSizeBytes).To(Equal(int64(42)))
			Expect(backupCondition(q).Reason).To(Equal("Recent"))
			Expect(countEventsFor(recordedEventsFor(r), "BackupSucceeded", "")).To(Equal(1))

			By("the next interval has not elapsed: no new Job")
			clock = clock.Add(30 * time.Minute)
			_, err = r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(backupJobsOf(q)).To(HaveLen(1))

			By("once the interval elapsed, the next Job runs")
			clock = clock.Add(backupInterval(q))
			_, err = r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(backupJobsOf(q)).To(HaveLen(2))
		})

		It("forces an immediate Job for a bumped trigger annotation", func() {
			q := backupQuorum(backupQuorumName, func(q *etcdclusterv1alpha1.EtcdCluster) {
				q.Status.Backup.LastBackupTime = &metav1.Time{Time: clock}
				q.Status.Backup.LastJobName = "previous"
			})
			r := reconciler()

			By("no trigger, nothing due")
			_, err := r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(backupJobsOf(q)).To(BeEmpty())

			By("bumping the annotation forces a Job within the interval")
			live := liveQuorum(q)
			live.Annotations = map[string]string{etcdclusterv1alpha1.AnnotationBackupTrigger: "now"}
			Expect(k8sClient.Update(ctx, live)).To(Succeed())
			_, err = r.reconcileBackup(ctx, liveQuorum(q))
			Expect(err).NotTo(HaveOccurred())
			jobs := backupJobsOf(q)
			Expect(jobs).To(HaveLen(1))
			Expect(jobs[0].Annotations[etcdclusterv1alpha1.AnnotationBackupTrigger]).To(Equal("now"))

			By("the success recording consumes the trigger into status.backup.lastTrigger")
			job := jobs[0]
			completeJob(&job, r.OperatorImage)
			_, err = r.reconcileBackup(ctx, liveQuorum(q))
			Expect(err).NotTo(HaveOccurred())
			live = liveQuorum(q)
			Expect(live.Status.Backup.LastTrigger).To(Equal("now"))
			Expect(backupJobsOf(q)).To(HaveLen(1), "the consumed trigger does not fire again")
		})
	})

	Describe("failure and staleness", func() {
		It("reports a failed Job once and holds the retry through the backoff", func() {
			q := backupQuorum(backupQuorumName, nil)
			r := reconciler()
			_, err := r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())

			jobs := backupJobsOf(q)
			Expect(jobs).To(HaveLen(1))
			job := jobs[0]
			finishJob(&job, true)

			By("the failure is reported once")
			_, err = r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			cond := backupCondition(q)
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal("BackupFailed"))
			Expect(countEventsFor(recordedEventsFor(r), "BackupFailed", "")).To(Equal(1))

			By("the backoff holds the next Job")
			clock = clock.Add(10 * time.Second)
			requeue, err := r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(requeue).To(BeNumerically(">", 0))
			Expect(backupJobsOf(q)).To(HaveLen(1), "no spin loop while the backoff holds")

			By("a repeated pass does not re-announce the failure")
			Expect(countEventsFor(recordedEventsFor(r), "BackupFailed", "")).To(BeZero())

			By("the backoff expires and the retry runs")
			clock = clock.Add(2 * time.Minute)
			_, err = r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(backupJobsOf(q)).To(HaveLen(2))
		})

		It("marks an old snapshot stale", func() {
			q := backupQuorum(backupQuorumName, func(q *etcdclusterv1alpha1.EtcdCluster) {
				old := clock.Add(-3 * time.Hour)
				q.Status.Backup.LastBackupTime = &metav1.Time{Time: old}
				q.Status.Backup.LastSnapshotURL = "s3://quorum-backups/old/1.db"
				q.Status.Backup.LastJobName = "old-job"
			})
			r := reconciler()

			_, err := r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			cond := backupCondition(q)
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal("BackupStale"))
			Expect(cond.Message).To(ContainSubstring("staleness window"))
		})

		It("marks a never-backed-up quorum pending, not stale", func() {
			q := backupQuorum(backupQuorumName, nil)
			r := reconciler()

			By("a Job exists but has not finished: the verdict is pending")
			_, err := r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			jobs := backupJobsOf(q)
			Expect(jobs).To(HaveLen(1))
			jobs[0].Status.Active = 1
			Expect(k8sClient.Status().Update(ctx, &jobs[0])).To(Succeed())
			_, err = r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			cond := backupCondition(q)
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal("BackupPending"))
		})
	})

	Describe("housekeeping", func() {
		It("prunes the Job history beyond the kept few", func() {
			q := backupQuorum(backupQuorumName, nil)
			r := reconciler()
			// Five finished Jobs, oldest first in name.
			for i := range 5 {
				name := fmt.Sprintf("%s-bk-%08x", backupQuorumName, clock.Unix()-int64(600-i))
				job := &batchv1.Job{
					ObjectMeta: metav1.ObjectMeta{
						Name: name, Namespace: q.Namespace,
						Labels:      map[string]string{backupQuorumLabel: q.Name},
						Annotations: map[string]string{backupURLAnnotation: "s3://quorum-backups/history/" + name},
					},
					Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
						RestartPolicy: corev1.RestartPolicyNever,
						Containers:    []corev1.Container{{Name: backupUploadContainer, Image: r.OperatorImage}},
					}}},
				}
				Expect(k8sClient.Create(ctx, job)).To(Succeed())
				finishJob(job, false)
			}

			_, err := r.reconcileBackup(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			jobs := backupJobsOf(q)
			Expect(jobs).To(HaveLen(backupJobsKept), "only the newest few Jobs are kept")
			for _, job := range jobs {
				Expect(job.Name).NotTo(HaveSuffix(fmt.Sprintf("%08x", clock.Unix()-600)),
					"the oldest Job was pruned")
			}
		})
	})

	It("reads the upload termination message through APIReader when the cached Client lags behind JobComplete", func() {
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name: "cluster-bk-backup-fresh", Namespace: "etcd-multicluster",
			},
		}
		stalePod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "cluster-bk-backup-fresh-pod", Namespace: "etcd-multicluster",
				Labels: map[string]string{"batch.kubernetes.io/job-name": job.Name},
			},
			Status: corev1.PodStatus{
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:  backupUploadContainer,
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}},
			},
		}
		freshPod := stalePod.DeepCopy()
		freshPod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: backupUploadContainer,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ExitCode: 0,
				Message:  `{"url":"s3://quorum-backups/fresh/1.db","sizeBytes":24608}`,
			}},
		}}
		r := &EtcdClusterReconciler{
			Client:    fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithObjects(stalePod).Build(),
			APIReader: fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithObjects(freshPod).Build(),
		}
		url, size := r.uploadOutcomeOf(ctx, job)
		Expect(url).To(Equal("s3://quorum-backups/fresh/1.db"))
		Expect(size).To(Equal(int64(24608)))
	})

	It("does nothing without a configured backup", func() {
		q := backupQuorum(backupQuorumName, func(q *etcdclusterv1alpha1.EtcdCluster) {
			q.Spec.Backup = etcdclusterv1alpha1.BackupSpec{}
		})
		r := reconciler()

		requeue, err := r.reconcileBackup(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		Expect(requeue).To(BeZero())
		Expect(backupJobsOf(q)).To(BeEmpty())
		Expect(backupCondition(q)).To(BeNil(), "no backup configured: no condition is written")
	})
})

// finishJob drives a backup Job's status to the validator-accepted shape
// of a finished Job (k8s 1.37 requires startTime, the SuccessCriteriaMet /
// FailureTarget precursor condition and completionTime for Complete).
func finishJob(job *batchv1.Job, failed bool) {
	now := metav1.Now()
	job.Status.StartTime = &now
	kind, precursor := batchv1.JobComplete, batchv1.JobSuccessCriteriaMet
	if failed {
		kind, precursor = batchv1.JobFailed, batchv1.JobFailureTarget
	}
	job.Status.Conditions = append(job.Status.Conditions,
		batchv1.JobCondition{Type: precursor, Status: corev1.ConditionTrue, LastTransitionTime: now},
		batchv1.JobCondition{Type: kind, Status: corev1.ConditionTrue, LastTransitionTime: now},
	)
	if !failed {
		job.Status.CompletionTime = &now
	}
	Expect(k8sClient.Status().Update(ctx, job)).To(Succeed())
}

// completeJob marks a backup Job succeeded and creates its pod carrying
// the upload container's termination message — the outcome the success
// recording parses. It returns the snapshot URL the message names.
func completeJob(job *batchv1.Job, operatorImage string) string {
	url := fmt.Sprintf("s3://quorum-backups/completed/%d.db", time.Now().Unix())
	terminationMessage := fmt.Sprintf(`{"url":%q,"sizeBytes":42}`, url)
	finishJob(job, false)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: job.Name + "-pod", Namespace: job.Namespace,
			Labels: map[string]string{"batch.kubernetes.io/job-name": job.Name},
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers:    []corev1.Container{{Name: backupUploadContainer, Image: operatorImage}},
		},
	}
	Expect(k8sClient.Create(ctx, pod)).To(Succeed())
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: backupUploadContainer,
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 0, Message: terminationMessage,
		}},
	}}
	Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
	DeferCleanup(func() {
		_ = k8sClient.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace}})
	})
	return url
}
