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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/version"
	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/pkg/etcdbinary"
)

// The etcd-version canary (#44, ADR-0042 §6.4): the control operator
// measures the etcd version of an image by executing the image's own etcd
// binary in a short-lived pod on every plane of the quorum's placement,
// through the same plane identity and uncached plane client the
// projection uses. The measurement lands in status.measuredImage and the
// ImageVerified condition; no restart or replacement starts unless the
// verdict is True (M4). The pods carry no owner reference — one cannot
// cross clusters — so cleanup is the controller's: delete on read, sweep
// what no measurement needs, and the plane namespace deletion at finalize
// as the last resort.
const (
	// canaryLabel marks every canary pod the control operator runs on the
	// planes; canaryEtcdVersion is the etcd-version canary's value.
	canaryLabel       = "etcd-multicluster.managed.openshift.io/canary"
	canaryEtcdVersion = "etcd-version"
	// quorumLabel is the member pods' quorum label: the canary carries it
	// too, so a plane's canary is attributable to the quorum and can
	// prefer the nodes already running its members.
	quorumLabel = "etcd-multicluster.managed.openshift.io/cluster"
	// canaryImageAnnotation carries the full image reference a canary pod
	// measures — the key the sweep decides staleness by.
	canaryImageAnnotation = "etcd-multicluster.managed.openshift.io/canary-image"

	canaryContainer = "etcd-version"
	// canaryCPU and canaryMemory bound the canary's request: measuring
	// `etcd --version` is the whole job.
	canaryCPU    = "10m"
	canaryMemory = "32Mi"
)

// The ImageVerified reasons (#44, ADR-0042): Measuring while a canary
// runs, Verified once the measurement clears the floor, and the False
// reasons — the canary's own failures and the two policy refusals.
const (
	reasonVerified             = "Verified"
	reasonMeasuring            = "Measuring"
	reasonBelowObservedVersion = "BelowObservedVersion"
	reasonCanaryFailed         = "CanaryFailed"
	reasonCanaryTimedOut       = "CanaryTimedOut"
	reasonImagePullFailed      = "ImagePullFailed"
	reasonUnschedulable        = "Unschedulable"
	reasonOutputUnparseable    = "OutputUnparseable"
	// reasonFloorUnknown is the safety net: no settled member reports a
	// version and none could be measured, so the floor the measured image
	// must clear is unknown — unreachable after allReady, which is why it
	// fails closed rather than guesses.
	reasonFloorUnknown = "FloorUnknown"
	// reasonStampDisagreement is the tamper report (#44, ADR-0042 §6.7
	// part 3): a member's pod-start stamp parses to a different version
	// than the measured version of the same image digest.
	reasonStampDisagreement = "StampDisagreement"
)

// measurementCache is the in-memory digest→version map behind the canary
// (#44, ADR-0042 §6.7 part 3): measurement is a pure function of the
// image digest — digest-pinned references name one — so one entry serves
// spec.image lookups and the member-image fallback alike, across
// quorums. Rebuilt on operator restart by measuring again; never
// persisted. Nil-safe: a nil cache reports not-found and records
// nothing, so a reconciler without one degrades to stamps only.
type measurementCache struct {
	mu       sync.Mutex
	versions map[string]string
}

func newMeasurementCache() *measurementCache {
	return &measurementCache{versions: map[string]string{}}
}

// lookup returns the measured etcd version of an image reference.
func (c *measurementCache) lookup(image string) (string, bool) {
	if c == nil {
		return "", false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.versions[image]
	return v, ok
}

// record stores the measured etcd version of an image reference.
func (c *measurementCache) record(image, etcdVersion string) {
	if c == nil || image == "" || etcdVersion == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.versions[image] = etcdVersion
}

// imageVerdict is the roll gate's verdict for one pass (#44).
type imageVerdict int

const (
	// imageVerified: the measured image clears the observed floor — or the
	// gate is silent (steady state). The roll may run.
	imageVerified imageVerdict = iota
	// imageMeasuring: a canary is still running; the pass requeues.
	imageMeasuring
	// imageRefused: ImageVerified=False with the refusing reason; the
	// roll must not run.
	imageRefused
)

// canaryOutcome is one pass's outcome of the canary measurement of one
// image reference.
type canaryOutcome int

const (
	// canaryPending: the pods are still running; the next pass reads them.
	canaryPending canaryOutcome = iota
	// canaryMeasured: every plane's canary succeeded and they agreed.
	canaryMeasured
	// canaryFailed: a pod failed, or the planes disagreed; reason carries
	// the ImageVerified=False reason.
	canaryFailed
)

// canaryMeasurement is the canary's answer for one image: the outcome,
// the measured version (canaryMeasured), and the ImageVerified=False
// reason and detail (canaryFailed).
type canaryMeasurement struct {
	outcome canaryOutcome
	version string
	reason  string
	detail  string
}

// verifyImage is the roll gate (#44, ADR-0042 M4): no restart or
// replacement starts unless spec.image has been measured by executing it
// and the measured etcd version clears the observed floor — the highest
// version a settled member runs, its pod-start stamp or the measured
// version of its own image digest (§6.7 part 3). The checks run in
// order: measure (start or poll the canaries without blocking), parse,
// compare against the floor, and fail closed on a floor that cannot be
// established. The gate runs whenever the measured image is not the spec
// image and on every pass a roll is due — reporting on a fresh cluster
// and on noUpdate passes, gating in-flight rolls — and is silent in
// steady state: the measurement is a cache hit once made. A refusal
// never aborts an in-flight replacement; the caller holds the record.
func (r *EtcdClusterReconciler) verifyImage(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, rollDue bool) (imageVerdict, error) {

	set := func(status metav1.ConditionStatus, reason, message string) {
		setCondition(ctx, r, q, conditionImageVerified, status, reason, message)
	}

	if q.Status.MeasuredImage.Image == q.Spec.Image && !rollDue {
		return imageVerified, nil // steady state: the gate is silent
	}
	settled := settledPlacements(placements)
	if len(settled) == 0 {
		return imageVerified, nil // nothing placed: nothing to measure on or roll
	}

	// The settled members, read once: their stamps and their images are
	// the floor's inputs and the disagreement check's, and the images the
	// floor still needs measured are the sweep's keep set — a canary for
	// a digest a member still needs is not stale (#44, ADR-0042 §6.7
	// part 3).
	type memberImage struct {
		placement memberPlacement
		stamp     string
		image     string
	}
	members := make([]memberImage, 0, len(settled))
	keep := map[string]bool{q.Spec.Image: true}
	for _, p := range settled {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return imageVerified, fmt.Errorf("resolving the client of Dataplane %s for the image gate: %w", p.DataPlane, err)
		}
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: p.Member}, &qm); err != nil {
			return imageVerified, fmt.Errorf("reading Member %s for the image gate: %w", p.Member, err)
		}
		mi := memberImage{placement: p, stamp: qm.Status.EtcdVersion, image: qm.Status.Image}
		if mi.stamp == "" && mi.image != "" {
			if _, measured := r.measuredEtcdVersionOf(mi.image); !measured {
				keep[mi.image] = true // the floor needs this digest measured
			}
		}
		members = append(members, mi)
	}

	// Sweep leftover canaries no measurement needs (#44): a previous
	// spec's pods, and a finished measurement's stragglers.
	r.sweepCanaries(ctx, q, placements, keep)

	// Check 1 — the measurement of spec.image: start or poll the canaries
	// without blocking; the pass requeues and the next one reads the pods.
	if q.Status.MeasuredImage.Image != q.Spec.Image {
		m := r.measureImage(ctx, q, placements, q.Spec.Image)
		switch m.outcome {
		case canaryPending:
			set(metav1.ConditionUnknown, reasonMeasuring, fmt.Sprintf(
				"Measuring the etcd version of %s with a canary pod on every plane", q.Spec.Image))
			return imageMeasuring, nil
		case canaryFailed:
			set(metav1.ConditionFalse, m.reason, m.detail)
			return imageRefused, nil
		}
		// Measured on every plane and in agreement: record it the way
		// setCondition records a condition — the requeue paths never
		// persist the status under construction, so the measurement must
		// reach the live object on its own.
		r.setMeasuredImage(ctx, q, etcdclusterv1alpha1.MeasuredImage{
			Image: q.Spec.Image, EtcdVersion: m.version,
		})
	}

	// Check 2 — the measured version must parse. The canary's parser
	// already guarantees the X.Y.Z shape, so this is the safety net for a
	// measurement that reached the status any other way.
	measured, ok := version.Parse(q.Status.MeasuredImage.EtcdVersion)
	if !ok {
		set(metav1.ConditionFalse, reasonOutputUnparseable, fmt.Sprintf(
			"The etcd version measured for %s (%q) is not an X.Y.Z version", q.Spec.Image, q.Status.MeasuredImage.EtcdVersion))
		return imageRefused, nil
	}

	// The floor: the highest etcd version a settled member runs — the
	// same values status.memberStatuses carries (observeMembers merges
	// stamp and fallback the same way), read here so a member whose
	// digest is still uncached can be measured through the same canary
	// path first (#44, ADR-0042 §6.7 part 3).
	var floor version.Version
	haveFloor := false
	for _, mi := range members {
		reported := mi.stamp
		if reported == "" {
			if v, measured := r.measuredEtcdVersionOf(mi.image); measured {
				reported = v
			} else {
				// Lazily measure the member's own digest: the floor needs
				// it, and the keep set above has kept its canary alive.
				m := r.measureImage(ctx, q, placements, mi.image)
				switch m.outcome {
				case canaryMeasured:
					reported = m.version
				case canaryPending:
					set(metav1.ConditionUnknown, reasonMeasuring, fmt.Sprintf(
						"Measuring the etcd version of member %s's image %s with a canary pod on every plane",
						mi.placement.Member, mi.image))
					return imageMeasuring, nil
				case canaryFailed:
					set(metav1.ConditionFalse, m.reason, m.detail)
					return imageRefused, nil
				}
			}
		} else if v, measured := r.measuredEtcdVersionOf(mi.image); measured && v != reported {
			// A stamp that disagrees with the measured version of the same
			// digest fails closed (#44, ADR-0042 §6.7 part 3): report the
			// stamp, refuse the roll, emit an event — a tampered or
			// mis-measured image is not a policy question.
			msg := fmt.Sprintf("Member %s stamps etcd %s but its image %s measured %s; reporting the stamp and refusing the roll",
				mi.placement.Member, reported, mi.image, v)
			r.record(q, "Warning", reasonStampDisagreement, msg)
			set(metav1.ConditionFalse, reasonStampDisagreement, msg)
			return imageRefused, nil
		}
		v, ok := version.Parse(reported)
		if !ok {
			// Check 4 (safety net): a member whose version cannot be
			// parsed leaves the floor unknown — never guessed.
			set(metav1.ConditionFalse, reasonFloorUnknown, fmt.Sprintf(
				"Member %s reports an etcd version (%q) that does not parse; the observed floor is unknown",
				mi.placement.Member, reported))
			return imageRefused, nil
		}
		if !haveFloor || floor.Before(v) {
			floor, haveFloor = v, true
		}
	}

	// Check 3 — the measured version must not be below the floor, strict:
	// a patch-level regression counts too (#44, §5).
	if haveFloor && measured.Before(floor) {
		set(metav1.ConditionFalse, reasonBelowObservedVersion, fmt.Sprintf(
			"The etcd version measured for %s (%s) is below the highest version a member runs (%s)",
			q.Spec.Image, measured, floor))
		return imageRefused, nil
	}
	set(metav1.ConditionTrue, reasonVerified, fmt.Sprintf(
		"Measured etcd version %s for %s, at or above the observed floor %s", measured, q.Spec.Image, floor))
	return imageVerified, nil
}

// setMeasuredImage persists the canary's measurement of spec.image on the
// live object (#44): the requeue paths never persist the status under
// construction (the caller's wholesale assignment at the end of a
// completed pass is too late for them), so the measurement writes the
// same way setCondition writes a condition.
func (r *EtcdClusterReconciler) setMeasuredImage(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	m etcdclusterv1alpha1.MeasuredImage) {

	q.Status.MeasuredImage = m
	if err := r.persistStatus(ctx, q); err != nil {
		logf.FromContext(ctx).Error(err, "Failed to persist the measured image", "image", m.Image)
	}
}

// mirrorMeasuredImage copies the persisted measurement into the status
// under construction (#44): a measurement this phase persisted directly
// must survive the caller's wholesale status assignment — the same shape
// as mirrorCondition.
func mirrorMeasuredImage(q *etcdclusterv1alpha1.EtcdCluster, status *etcdclusterv1alpha1.EtcdClusterStatus) {
	if q.Status.MeasuredImage.Image != "" {
		status.MeasuredImage = q.Status.MeasuredImage
	}
}

// measureImage drives the canary measurement of one image reference
// (#44, ADR-0042 §6.4): a short-lived pod per plane of the quorum's
// settled placement, executing the image's own etcd binary with
// etcdbinary.VersionCommand in the quorum's namespace, created through
// the uncached plane client under the operator's plane identity. The pod
// name is derived from the image reference, so an AlreadyExists means a
// previous pass's canary is still running. Every plane's canary must
// succeed and agree; on agreement the version is recorded in the
// digest-keyed cache, the pods are deleted, and the measurement is the
// caller's to persist (spec.image) or to serve as a member's fallback
// lookup. A failed canary is deleted so the retry starts fresh.
func (r *EtcdClusterReconciler) measureImage(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, image string) canaryMeasurement {

	name := canaryPodName(image)
	timeout, _ := r.gateCadence()
	var measured []memberPlacement
	measuredVersion := ""
	pending := false
	for _, p := range settledPlacements(placements) {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return canaryMeasurement{canaryFailed, "", reasonCanaryFailed, fmt.Sprintf(
				"Resolving the client of Dataplane %s for the canary of %s: %v", p.DataPlane, image, err)}
		}
		var pod corev1.Pod
		err = remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: name}, &pod)
		switch {
		case apierrors.IsNotFound(err):
			if err := remote.Create(ctx, canaryPod(q, r.fleetNamespace(ctx, q), image, name)); err != nil && !apierrors.IsAlreadyExists(err) {
				return canaryMeasurement{canaryFailed, "", reasonCanaryFailed, fmt.Sprintf(
					"Creating the canary pod for %s on Dataplane %s: %v", image, p.DataPlane, err)}
			}
			// The canary is running now (or a concurrent pass's already
			// is): pending, and the next pass reads it.
			pending = true
			continue
		case err != nil:
			return canaryMeasurement{canaryFailed, "", reasonCanaryFailed, fmt.Sprintf(
				"Reading the canary pod for %s on Dataplane %s: %v", image, p.DataPlane, err)}
		}
		m := canaryObservation(&pod, time.Now(), timeout)
		if m.outcome == canaryFailed {
			// The failed canary is deleted so the backoff retry starts
			// fresh (V7): its result has been read.
			if err := remote.Delete(ctx, &pod); err != nil && !apierrors.IsNotFound(err) {
				logf.FromContext(ctx).Error(err, "Failed to delete the failed canary pod", "pod", name, "plane", p.DataPlane)
			}
			return m
		}
		if m.outcome == canaryPending {
			pending = true
			continue
		}
		if measuredVersion != "" && measuredVersion != m.version {
			// Every plane must agree: the same digest reporting different
			// versions is a failed measurement, never a choice. The pods
			// are deleted on every plane — read or not — so the retry
			// starts fresh.
			for _, done := range settledPlacements(placements) {
				if remote, err := r.dataplaneClient(ctx, done.DataPlane); err == nil {
					pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: r.fleetNamespace(ctx, q), Name: name}}
					if err := remote.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
						logf.FromContext(ctx).Error(err, "Failed to delete the canary pod", "pod", name, "plane", done.DataPlane)
					}
				}
			}
			return canaryMeasurement{canaryFailed, "", reasonCanaryFailed, fmt.Sprintf(
				"The canaries for %s disagree across planes: %s on %s and %s on %s", image, measuredVersion, measured[0].DataPlane, m.version, p.DataPlane)}
		}
		measuredVersion = m.version
		measured = append(measured, p)
	}
	if pending || len(measured) == 0 {
		return canaryMeasurement{outcome: canaryPending}
	}

	// Measured on every plane and in agreement: the pods are deleted
	// (their result has been read) and the digest-keyed cache records the
	// version — one entry serves spec.image and the member-image
	// fallback alike (#44, ADR-0042 §6.7 part 3).
	for _, p := range measured {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			continue // the pod is one-shot and swept on a later pass
		}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: r.fleetNamespace(ctx, q), Name: name}}
		if err := remote.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
			logf.FromContext(ctx).Error(err, "Failed to delete the canary pod", "pod", name, "plane", p.DataPlane)
		}
	}
	r.measurements.record(image, measuredVersion)
	return canaryMeasurement{canaryMeasured, measuredVersion, "", ""}
}

// canaryObservation reads one canary pod into its measurement (#44,
// ADR-0042 §6.4). The reason mapping, in the order the states can be
// observed: Unschedulable, an image pull failure, a lapsed deadline —
// enforced by the CONTROLLER, because activeDeadlineSeconds never fires
// for an unschedulable pod (no start time) — a non-zero exit, and output
// that does not parse. Anything else is pending.
func canaryObservation(pod *corev1.Pod, now time.Time, timeout time.Duration) canaryMeasurement {
	failed := func(reason, detail string) canaryMeasurement {
		return canaryMeasurement{canaryFailed, "", reason, fmt.Sprintf("Canary pod %s: %s", pod.Name, detail)}
	}
	for i := range pod.Status.Conditions {
		c := &pod.Status.Conditions[i]
		if c.Status == corev1.ConditionFalse && c.Reason == "Unschedulable" {
			return failed(reasonUnschedulable, "unschedulable")
		}
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if w := cs.State.Waiting; w != nil && (w.Reason == "ErrImagePull" || w.Reason == "ImagePullBackOff") {
			return failed(reasonImagePullFailed, "the image could not be pulled ("+w.Reason+")")
		}
	}
	if now.After(pod.CreationTimestamp.Add(timeout)) {
		return failed(reasonCanaryTimedOut, fmt.Sprintf("did not finish within %s of its creation", timeout))
	}
	if pod.Status.Reason == "DeadlineExceeded" {
		// The kubelet's own verdict on activeDeadlineSeconds.
		return failed(reasonCanaryTimedOut, "exceeded its active deadline")
	}
	if pod.Status.Phase == corev1.PodFailed {
		return failed(reasonCanaryFailed, "the pod failed")
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if t := cs.State.Terminated; t != nil {
			if t.ExitCode != 0 {
				return failed(reasonCanaryFailed, fmt.Sprintf("exited with code %d", t.ExitCode))
			}
			v, ok := etcdbinary.ParseVersionOutput(t.Message)
			if !ok {
				return failed(reasonOutputUnparseable, "the version output could not be parsed")
			}
			return canaryMeasurement{canaryMeasured, v, "", ""}
		}
	}
	return canaryMeasurement{outcome: canaryPending}
}

// canaryPodName derives the canary pod's name from the image reference
// (#44): the first ten hex characters of the sha256 of the full
// reference. Digest-pinned references name a digest, so the name is
// deterministic per measured image — an AlreadyExists on create means a
// previous pass's canary is still running, and the sweep can attribute
// every pod.
func canaryPodName(image string) string {
	sum := sha256.Sum256([]byte(image))
	return "etcd-version-" + hex.EncodeToString(sum[:])[:10]
}

// canaryPod renders the etcd-version canary pod (#44, ADR-0042 §6.4): it
// executes the image's own etcd binary in the quorum's namespace on the
// plane, shaped like the member pod's stamp init container — the operand
// image, etcdbinary.VersionCommand, no security context (the member pod
// sets none), 10m CPU / 32Mi — with a preferred affinity for the nodes
// already running this quorum's members, which gives node and FIPS
// parity and pre-pulls the image where a roll will restart anyway.
func canaryPod(q *etcdclusterv1alpha1.EtcdCluster, namespace, image, name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels: map[string]string{
				canaryLabel: canaryEtcdVersion,
				quorumLabel: q.Name,
			},
			Annotations: map[string]string{canaryImageAnnotation: image},
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			// The controller enforces the same budget (creationTimestamp
			// + updateGateTimeout), because the kubelet's deadline never
			// fires for an unschedulable pod — no start time.
			ActiveDeadlineSeconds:        ptr.To(int64(updateGateTimeout / time.Second)),
			AutomountServiceAccountToken: new(bool), // false: the canary touches no API
			Affinity: &corev1.Affinity{PodAffinity: &corev1.PodAffinity{
				PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{
					Weight: 100,
					PodAffinityTerm: corev1.PodAffinityTerm{
						LabelSelector: &metav1.LabelSelector{
							MatchLabels: map[string]string{quorumLabel: q.Name},
						},
						TopologyKey: "kubernetes.io/hostname",
					},
				}},
			}},
			Containers: []corev1.Container{{
				Name:    canaryContainer,
				Image:   image,
				Command: etcdbinary.VersionCommand,
				// File (the API default, made explicit): the command writes
				// the version output to /dev/termination-log and that file
				// is the message canaryObservation parses.
				TerminationMessagePolicy: corev1.TerminationMessagePolicy("File"),
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse(canaryCPU),
						corev1.ResourceMemory: resource.MustParse(canaryMemory),
					},
				},
			}},
		},
	}
}

// sweepCanaries deletes leftover canary pods no measurement needs (#44):
// owner references cannot cross clusters, so each pass sweeps the
// labelled canaries in the quorum's namespaces on its planes and deletes
// those whose image annotation is not in the keep set — spec.image and
// the settled members' digests the floor still needs measured. The plane
// namespace deletion at finalize is the last resort.
func (r *EtcdClusterReconciler) sweepCanaries(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, keep map[string]bool) {

	for _, p := range settledPlacements(placements) {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			continue // an unreachable plane's sweep is skipped, not fatal
		}
		var pods corev1.PodList
		if err := remote.List(ctx, &pods, client.InNamespace(r.fleetNamespace(ctx, q)),
			client.MatchingLabels{canaryLabel: canaryEtcdVersion}); err != nil {
			continue
		}
		for i := range pods.Items {
			pod := &pods.Items[i]
			if keep[pod.Annotations[canaryImageAnnotation]] {
				continue
			}
			if err := remote.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
				logf.FromContext(ctx).Error(err, "Failed to sweep a stale canary pod", "pod", pod.Name, "plane", p.DataPlane)
			}
		}
	}
}
