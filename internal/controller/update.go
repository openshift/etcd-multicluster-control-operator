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
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/tuning"
	"github.com/openshift/etcd-multicluster-control-operator/internal/version"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-member-operator/pkg/effectiveconfig"
)

const (
	// updateGateTimeout is the gate budget per member: the replacement
	// engine's blocking gates wait that long, and an in-place step's
	// successor is past its deadline that long after it was created
	// (stepDeadlinePassed).
	updateGateTimeout  = 180 * time.Second
	updateGateInterval = 5 * time.Second

	// patchDeleteTimeout bounds the wait for a patch-replaced Member's
	// finalizer to release its retained data; patchDeleteInterval is the
	// poll cadence.
	patchDeleteTimeout  = 120 * time.Second
	patchDeleteInterval = 1 * time.Second

	// peerPortTimeout bounds the wait, after an in-place step creates a
	// successor, for its Service to publish the peer NodePort. The plane's
	// API server assigns NodePorts synchronously once the member operator
	// has created the Service, so the wait is short; peerPortInterval is its
	// poll cadence.
	peerPortTimeout  = 30 * time.Second
	peerPortInterval = 1 * time.Second
)

// successorOfAnnotation marks a replacement successor Member with the
// name of the member it replaces (#42, ND8): the successor lands on the
// SAME Dataplane, in the same zone, as its predecessor, so the two
// coexist there for the learner catch-up. The Member object carrying
// this annotation is the in-flight record of a replacement — it is not
// added to status.placement.current (which lists settled members and
// stays at spec.members) or target (which does not move); the placement
// resolver derives placements from it instead.
const successorOfAnnotation = "etcd-multicluster.managed.openshift.io/successor-of"

// stepDeadlinePassed reports that an in-place step's successor has had its
// gate budget and then some (ADR-0044 D4): it carries replaced-from — the
// durable record of the step, its predecessor's UID — while NOT running the
// applied state (the state a rollback restores and a completed roll
// converges on), and now is later than its creationTimestamp plus the gate
// timeout. The step is identified by durable evidence, never by the
// mutable current declaration (#15 RC): a spec reverted to the applied
// state mid-step — the same-image config case included — leaves the
// successor running the configuration it was born with while the
// declaration names nothing in flight, and it is still exactly the step
// the watchdog must resolve. A rollback's own successor, and a step
// already converged on the applied state, run the applied state and are
// never "stalled". It is a pure function of observed objects — no step
// state is persisted — so it survives an operator restart. A Member with
// no creationTimestamp (never the case on a real API server) has no known
// age and is never past its deadline.
func stepDeadlinePassed(q *etcdclusterv1alpha1.EtcdCluster, qm *memberv1alpha1.Member,
	now time.Time, timeout time.Duration) bool {

	if !stepSuccessorUnresolved(q, qm) {
		return false // not a step's unresolved successor
	}
	if qm.CreationTimestamp.IsZero() {
		return false
	}
	return now.After(qm.CreationTimestamp.Add(timeout))
}

// stepSuccessorUnresolved reports whether a Member is the unresolved
// successor of an in-place step (#15 RC): it carries replaced-from — the
// predecessor UID is the durable owner of the step, never the spec, which
// may have been edited or reverted since the successor was created — and
// does not run the applied state the quorum records. Whatever the
// declaration currently says, such a member is a step in flight: the
// watchdog owns resolving it. A member at the applied state is resolved
// however it got there — a rollback's successor, or a roll the applied
// state has since caught up with.
func stepSuccessorUnresolved(q *etcdclusterv1alpha1.EtcdCluster, qm *memberv1alpha1.Member) bool {
	if !replacedFrom(qm) || q.Status.AppliedImage == "" {
		return false
	}
	return !memberAtTarget(qm, q.Status.AppliedImage, tuning.MemberConfigOf(q.Status.Tuning.AppliedConfig))
}

// stepSuccessorStalled reports whether a step's successor is stalled on
// its OWN step (#15 CY): the member-local judgment of the successor
// against the durable record of the step it was created carrying — its
// own spec, persisted on the Member — never against the current
// declaration, which a spec reverted or re-targeted mid-roll has moved
// under a step that already completed. A cluster-wide applied comparison
// alone cannot tell the current FAILED step from a completed one: after
// a three-voter roll advanced one healthy member and stalled on the
// next, both successors sit away from the applied state, but only the
// one failing its own step is the recovery's to touch. A successor that
// is ready, reports the image it carries, PROVES the effective
// configuration it runs (a tuned member's appliedConfigHash), and sits
// in the raft member list as a voter with a unique ID, is a completed
// step — the watchdog never rolls it back, however far the spec has
// since moved; the ordinary roll converges it. Anything less — a pod
// that never turned ready, a status that does not report the image it
// was created on, a configuration nobody proved running, a missing,
// learner or duplicated raft entry — is the actual stalled step the
// recovery owns. The quorum's own health is deliberately NOT part of
// the judgment: a degraded quorum (the stalled member's own outage)
// must not make a healthy member look stalled. members is the live raft
// membership the caller listed; a nil Member is never a stalled step —
// nothing identifies one.
func stepSuccessorStalled(qm *memberv1alpha1.Member, raft *etcdserverpb.Member,
	members []*etcdserverpb.Member) bool {

	if qm == nil {
		return false // nothing identifies a stalled step
	}
	switch {
	case qm.Status.Image != qm.Spec.Image:
		return true // not reporting the image it was created on
	case memberReady(qm) != metav1.ConditionTrue:
		return true // its pod never turned ready
	}
	if qm.Spec.EffectiveConfig != nil {
		// The RM proof (#15 RC): a tuned successor must prove the
		// configuration it runs before its step can be called complete —
		// the same proof the roll's own gate demands.
		if c := meta.FindStatusCondition(qm.Status.Conditions, conditionPodTemplateStale); c != nil &&
			c.Status == metav1.ConditionTrue {
			return true // the pod does not match the render its spec names
		}
		if qm.Status.PodUID == "" ||
			qm.Status.AppliedConfigHash != effectiveconfig.Resolve(qm.Spec.EffectiveConfig).Identity() {
			return true // the configuration it runs was never observed
		}
	}
	switch {
	case raft == nil:
		return true // the successor is not in the raft member list
	case raft.IsLearner:
		return true // an in-place successor restarts as a voter on retained data
	case countID(memberIDsOf(members), raft.ID) != 1:
		return true // its Raft ID is not unique in the member list
	}
	return false
}

// observedOf builds the observed side of the update classification from
// the quorum's recorded state — the delivered version and image of the
// last successful roll, the effective configuration its members ran as of
// that roll (#15) — and the trailing edge of the etcd versions the
// settled members report. The operand version never comes from a spec
// field: it is the "from" side of the etcd dimension, and only the
// members can say what they run (D9).
func observedOf(q *etcdclusterv1alpha1.EtcdCluster, status *etcdclusterv1alpha1.EtcdClusterStatus) observed {
	return observed{
		Delivered: q.Status.AppliedVersion,
		Image:     q.Status.AppliedImage,
		Etcd:      trailingEtcdVersion(status),
		Config:    q.Status.Tuning.AppliedConfig,
	}
}

// declaredOf builds the declared side of the update classification from
// the quorum's spec: the delivered version, the image, and the canonical
// effective target the tuning resolves to (#15). target is the
// quorum's resolved configuration, or nil for an unadopted legacy quorum.
func declaredOf(q *etcdclusterv1alpha1.EtcdCluster,
	target *memberv1alpha1.MemberEffectiveConfig) declared {

	return declared{
		Delivered: q.Spec.DeliveredVersion,
		Image:     q.Spec.Image,
		Config:    tuning.AppliedOf(target),
	}
}

// trailingEtcdVersion is the etcd version the quorum's slowest settled
// member runs: the lowest memberStatuses serverVersion (memberStatuses
// lists exactly the settled members — retirees and in-flight successors
// are excluded by observeMembers). The trailing edge is the conservative
// "from" side (D1): admission is forward-only, so the distance from the
// slowest member to the declaration is the largest the quorum still has
// to travel, and a member that has not moved yet must never be
// patch-restarted across a line its moved peers already crossed (the
// leading edge did exactly that between the replacements of a 3-member
// roll). Unknown fails closed: "" when no member or any member reports
// nothing, and the raw report when one is unparseable, so the classifier
// names it — never a guess from a spec field.
func trailingEtcdVersion(status *etcdclusterv1alpha1.EtcdClusterStatus) string {
	var low version.Version
	found := false
	for i := range status.MemberStatuses {
		reported := status.MemberStatuses[i].ServerVersion
		if reported == "" {
			return ""
		}
		v, ok := version.Parse(reported)
		if !ok {
			return reported
		}
		if !found || v.Before(low) {
			low, found = v, true
		}
	}
	if !found {
		return ""
	}
	return low.String()
}

// recordApplied writes the declaration into the applied state of the
// status under construction: the roll that reached it — or the pass that
// found nothing to roll — is done. The applied effective configuration
// (#15) advances with the image: it is what a later rollback restores and
// what a quota reduction is checked against, and it only ever carries a
// configuration every settled member was gated on. target is the
// quorum's canonical resolved configuration (nil for legacy).
func recordApplied(q *etcdclusterv1alpha1.EtcdCluster, status *etcdclusterv1alpha1.EtcdClusterStatus,
	target *memberv1alpha1.MemberEffectiveConfig) {

	status.AppliedImage = q.Spec.Image
	status.AppliedVersion = q.Spec.DeliveredVersion
	status.Tuning.AppliedConfig = tuning.AppliedOf(target)
}

// memberObservation is one settled member's observed state, read once for
// the update phase's live-convergence and earned-bootstrap checks (#15 RC).
type memberObservation struct {
	placement memberPlacement
	member    memberv1alpha1.Member
}

// readSettledMembers reads every settled placement's Member once (#15 RC):
// the update phase's live-convergence check, its earned-bootstrap record
// and the fresh path's observation all use the same objects. ok is false
// when a member is not readable this pass; the caller decides whether
// that is a hold or a gap.
func (r *EtcdClusterReconciler) readSettledMembers(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement) ([]memberObservation, bool, error) {

	ns := r.fleetNamespace(ctx, q)
	settled := settledPlacements(placements)
	out := make([]memberObservation, 0, len(settled))
	for _, p := range settled {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return nil, false, err
		}
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: ns, Name: p.Member}, &qm); err != nil {
			if apierrors.IsNotFound(err) {
				return nil, false, nil // not projected: the projection phase owns it
			}
			return nil, false, fmt.Errorf("reading Member %s: %w", p.Member, err)
		}
		out = append(out, memberObservation{placement: p, member: qm})
	}
	return out, len(out) == len(settled), nil
}

// liveConverged reports whether every settled member already runs the
// declaration — the target image AND the canonical effective target (#15
// RC). A pass whose applied state equals the declaration but whose live
// members do not (a partially recovered roll, a spec reverted mid-roll)
// must not fast-path noUpdate: the roll re-converges the stragglers, and
// the guards judge the target against what the members actually run.
func (r *EtcdClusterReconciler) liveConverged(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, target *memberv1alpha1.MemberEffectiveConfig) (bool, error) {

	observed, ok, err := r.readSettledMembers(ctx, q, placements)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, nil // a member is not readable: not converged this pass
	}
	for i := range observed {
		if !memberAtTarget(&observed[i].member, q.Spec.Image, target) {
			return false, nil
		}
	}
	return true, nil
}

// reasonAppliedUnproven is the Updating=False reason of a bootstrap whose
// serving voters have not proven the effective configuration they run
// (#15 RC): no appliedConfigHash — an older member operator, a pod not
// yet ready, or a render that does not match — so the applied state is
// not recorded until they do.
const reasonAppliedUnproven = "AppliedUnproven"

// earnedBootstrap records the applied state of a fresh quorum from what
// its serving voters actually run, not from the spec (#15 RC): every
// settled member must be ready, run the image it carries, and PROVE the
// effective configuration through the observed appliedConfigHash the
// member operator reports (an older member operator reports nothing and
// the state is never falsely claimed), and all of them must agree. The
// agreed observation is recorded — even when it differs from the
// declaration, so an edit after founder projection converges through the
// ordinary roll instead of being silently declared applied. A legacy
// bootstrap — every founder carries no effective configuration, whether
// the quorum predates the contract or was partially projected by an older
// operator — earns the same way it always did: the observed image is
// recorded with no applied configuration, and the ordinary roll adopts
// the declaration afterwards. earned is false when the observation does
// not stand; why names the member and the reason. Earning clears the
// founder pin (#15 RC): from here the ordinary roll owns convergence.
func (r *EtcdClusterReconciler) earnedBootstrap(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, target *memberv1alpha1.MemberEffectiveConfig,
	status *etcdclusterv1alpha1.EtcdClusterStatus) (earned bool, why string, err error) {

	if target == nil {
		// A legacy bootstrap (#15 RC): the members carry no configuration to
		// prove, but the applied IMAGE is still earned from what the founders
		// actually run — never declared from the spec. Freshly projected
		// founders can sit on image A while an edit moved the spec to B
		// before the first bootstrap status: recording B would claim an
		// image nobody runs and hide the distance the ordinary roll must
		// then converge. Every founder is observed — ready, reporting the
		// image it carries, all of them agreeing — and the AGREED image is
		// recorded; the roll toward the declaration follows behind the
		// usual gates. A founder that cannot be observed yet — a pre-feature
		// member operator, a pod not yet up — leaves the state unearned and
		// the pass retries: no false AppliedImage, ever.
		observed, ok, err := r.readSettledMembers(ctx, q, placements)
		if err != nil {
			return false, "", err
		}
		if !ok || len(observed) == 0 {
			return false, "no settled member is readable yet", nil
		}
		image := observed[0].member.Status.Image
		for i := range observed {
			m := &observed[i].member
			if memberReady(m) != metav1.ConditionTrue {
				return false, fmt.Sprintf("member %s is not ready", m.Name), nil
			}
			if m.Status.Image == "" || m.Status.Image != m.Spec.Image {
				return false, fmt.Sprintf("member %s does not report the image it carries", m.Name), nil
			}
			if m.Status.Image != image {
				return false, fmt.Sprintf(
					"members %s and %s run different images (%s and %s); align the founders before the bootstrap can be earned",
					observed[0].member.Name, m.Name, image, m.Status.Image), nil
			}
		}
		status.AppliedImage = image
		status.AppliedVersion = q.Spec.DeliveredVersion
		status.Tuning.AppliedConfig = etcdclusterv1alpha1.AppliedTuningConfig{}
		status.BootstrapTarget = etcdclusterv1alpha1.BootstrapTarget{}
		return true, "", nil
	}
	observed, ok, err := r.readSettledMembers(ctx, q, placements)
	if err != nil {
		return false, "", err
	}
	if !ok || len(observed) == 0 {
		return false, "no settled member is readable yet", nil
	}
	image := observed[0].member.Status.Image
	config := observed[0].member.Spec.EffectiveConfig
	legacyBootstrap := config == nil
	for i := range observed {
		m := &observed[i].member
		if memberReady(m) != metav1.ConditionTrue {
			return false, fmt.Sprintf("member %s is not ready", m.Name), nil
		}
		if m.Status.Image == "" || m.Status.Image != m.Spec.Image {
			return false, fmt.Sprintf("member %s does not report the image it carries", m.Name), nil
		}
		if (m.Spec.EffectiveConfig == nil) != legacyBootstrap {
			return false, fmt.Sprintf(
				"members %s and %s run different configurations: one carries an effective configuration and the other the legacy render; align the founders (delete and recreate the stray, or re-adopt) before the bootstrap can be earned",
				observed[0].member.Name, m.Name), nil
		}
		if m.Spec.EffectiveConfig == nil {
			continue // a legacy founder of an all-legacy set: nothing to prove
		}
		want := effectiveconfig.Resolve(m.Spec.EffectiveConfig).Identity()
		if m.Status.AppliedConfigHash != want {
			return false, fmt.Sprintf(
				"member %s does not prove the effective configuration it runs (observed appliedConfigHash %q, want %q): the member operator may predate #15, or the pod is not running the current render",
				m.Name, m.Status.AppliedConfigHash, want), nil
		}
		if m.Status.Image != image || !equality.Semantic.DeepEqual(m.Spec.EffectiveConfig, config) {
			return false, fmt.Sprintf("members %s and %s run different configurations", observed[0].member.Name, m.Name), nil
		}
	}
	if legacyBootstrap {
		// A legacy bootstrap (#15 RC): every founder carries the legacy
		// render — a quorum an older operator partially projected, or one
		// whose pinned founders predate the contract. What they run is
		// recorded exactly — the observed image and NO applied
		// configuration — and the ordinary roll adopts the declaration
		// behind the usual guards, so the bootstrap never stalls and never
		// claims a configuration nobody runs.
		status.AppliedImage = image
		status.AppliedVersion = q.Spec.DeliveredVersion
		status.Tuning.AppliedConfig = etcdclusterv1alpha1.AppliedTuningConfig{}
		status.BootstrapTarget = etcdclusterv1alpha1.BootstrapTarget{}
		return true, "", nil
	}
	// Earned: record what the voters run. The delivered rung is
	// admission-ordering only; the observation carries the rest.
	status.AppliedImage = image
	status.AppliedVersion = q.Spec.DeliveredVersion
	status.Tuning.AppliedConfig = tuning.AppliedOf(config)
	status.BootstrapTarget = etcdclusterv1alpha1.BootstrapTarget{}
	return true, "", nil
}

// imageGate runs the roll gate and carries its holds (#44, ADR-0042 M4):
// a measuring canary requeues, a refused image holds the roll as an error
// so controller-runtime backs the quorum off. handled=true carries the
// hold.
func (r *EtcdClusterReconciler) imageGate(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, rollDue bool) (ctrl.Result, bool, error) {

	verdict, err := r.verifyImage(ctx, q, placements, rollDue)
	if err != nil {
		return ctrl.Result{}, true, err
	}
	switch verdict {
	case imageMeasuring:
		return ctrl.Result{RequeueAfter: requeuePKI}, true, nil
	case imageRefused:
		refusal := ""
		if c := meta.FindStatusCondition(q.Status.Conditions, conditionImageVerified); c != nil {
			refusal = c.Reason
		}
		return ctrl.Result{}, true, fmt.Errorf(
			"image %s is not verified (%s): the ImageVerified condition names the reason", q.Spec.Image, refusal)
	}
	return ctrl.Result{}, false, nil
}

// preflightTuningFlags runs the tuning-capability preflight before a due
// roll disturbs anything (#15 RC): the resolved configuration's etcd flags
// must be functionally accepted by the image the roll would run, probed
// on the disposable canary — never by etcd semver alone, so a same-semver
// asset built without a flag fails closed here. A refusal holds the roll
// with the ImageVerified condition naming it; an in-flight replacement is
// never aborted. handled=true carries the hold.
func (r *EtcdClusterReconciler) preflightTuningFlags(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, target *memberv1alpha1.MemberEffectiveConfig,
	rollDue bool) (ctrl.Result, bool, error) {

	if target == nil || !rollDue {
		return ctrl.Result{}, false, nil // nothing tuned, nothing due
	}
	switch r.verifyTuningFlags(ctx, q, placements, target) {
	case imageMeasuring:
		return ctrl.Result{RequeueAfter: requeuePKI}, true, nil
	case imageRefused:
		refusal := ""
		if c := meta.FindStatusCondition(q.Status.Conditions, conditionImageVerified); c != nil {
			refusal = c.Reason + ": " + c.Message
		}
		return ctrl.Result{}, true, fmt.Errorf(
			"image %s does not support the tuning policy of %s/%s (%s); no member is disturbed until the policy or the image changes",
			q.Spec.Image, q.Namespace, q.Name, refusal)
	}
	return ctrl.Result{}, false, nil
}

// guardTuningBeforeRoll wraps the tuning guards' refusal (#15): blocked
// carries the requeue the caller returns unchanged; a clean pass reports
// handled=false.
func (r *EtcdClusterReconciler) guardTuningBeforeRoll(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, target *memberv1alpha1.MemberEffectiveConfig,
	rollDue bool) (ctrl.Result, bool, error) {

	blocked, err := r.guardTuningRoll(ctx, q, placements, target, rollDue)
	if err != nil {
		return ctrl.Result{}, true, err
	}
	if blocked {
		return ctrl.Result{RequeueAfter: requeueSteady}, true, nil
	}
	return ctrl.Result{}, false, nil
}

// reconcileFreshBootstrap records a fresh quorum's applied state (#15 RC):
// EARNED from what its serving voters run, not declared from the spec. An
// edit after founder projection is recorded as the voters' observation and
// converges through the ordinary roll on a later pass; a member operator
// that reports no applied-configuration proof leaves the state unearned —
// reported with an actionable condition, never falsely claimed.
func (r *EtcdClusterReconciler) reconcileFreshBootstrap(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, target *memberv1alpha1.MemberEffectiveConfig,
	status *etcdclusterv1alpha1.EtcdClusterStatus) (ctrl.Result, error) {

	earned, why, err := r.earnedBootstrap(ctx, q, placements, target, status)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !earned {
		msg := fmt.Sprintf(
			"the quorum's applied state is not recorded until its serving voters prove the configuration they run: %s", why)
		setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, reasonAppliedUnproven, msg)
		return ctrl.Result{RequeueAfter: requeueSteady}, nil
	}
	return ctrl.Result{}, nil
}

// reconcileUpdate is the controlled-update phase (#42): the roll gate
// verifies spec.image by executing it (#44), then the classification of
// the distance from the applied state to the declaration selects the
// mechanic the engine runs — inPlace rolls members through
// data-retaining replacement, replace through join-first successors on
// their own planes. A fresh cluster (empty appliedImage) has nothing to
// update: the projection already runs at spec, and the first healthy
// pass records what it delivered. The applied state
// (status.appliedImage/appliedVersion) advances only
// on the success path of a roll, never by fall-through; a non-zero
// requeue result is returned for the caller to hand back unchanged.
//
// The in-place mechanic is a step machine (ADR-0044): each pass acts on at
// most one member and returns, so a roll takes several passes and the
// quorum's MembersReady and QuorumHealthy gates stand between every two
// steps. A successor that has not gated by its deadline is rolled back —
// by the pre-gate hook when the quorum is held earlier in the pass, by the
// step otherwise — Updating reads False/HealthGateFailed naming the
// member, the applied state stays where it was, and the error is returned
// (ND6, ADR-0040 V7). Nothing holds the roll: controller-runtime requeues
// the quorum under its default per-object exponential backoff (5ms
// doubling to a 1000s ceiling, reset by the next successful pass), and a
// later pass classifies afresh and retries the step — re-gating every
// member already at target, replacing only the rest. Each in-place attempt
// costs a restart window and a rollback, and a failed attempt itself spans
// at least one gate budget, so retries are minutes apart from the start
// and settle at the ceiling. A spec change takes effect on the next pass
// like any other (ADR-0040).
//
// The durable recovery hold of an uncertain defrag outcome holds the whole
// phase at its entry (#15): a defragment that may still be executing on the
// affected voter must never interleave a roll. The top-of-pass gate releases
// the hold on fresh, fully attributed evidence; this entrypoint holds the
// rest, whatever the effective maintenance mode is. Presence is
// MaintenanceRecovery.Held: any recorded field holds, a partial record
// included.
func (r *EtcdClusterReconciler) reconcileUpdate(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, status *etcdclusterv1alpha1.EtcdClusterStatus) (ctrl.Result, error) {

	if q.Status.Maintenance.Recovery.Held() {
		// No roll may interleave a defragment whose outcome stayed uncertain
		// (#15); the pass requeues at a paced cadence until the gate
		// releases the hold on fresh evidence.
		return ctrl.Result{RequeueAfter: maintenanceStepRequeue}, nil
	}

	// Conditions — and the canary's measurement — this phase persists
	// directly on the live object (they must be visible while a roll is
	// in flight) are mirrored into the status under construction, so the
	// caller's wholesale status assignment cannot drop them. The tuning
	// enrollment pin a step persisted mid-phase is mirrored the same way
	// (#15 RC): a pin written by replaceMemberForPatch must survive the
	// caller's status assignment.
	defer func() {
		mirrorCondition(q, status, conditionUpdating)
		mirrorCondition(q, status, conditionImageVerified)
		mirrorMeasuredImage(q, status)
		mirrorTuningPin(q, status)
	}()

	fresh := q.Status.AppliedImage == ""
	// The canonical effective target (#15): the resolved configuration
	// every member the roll touches converges on, or nil for a legacy
	// quorum nobody has adopted. One resolution feeds the classification,
	// the guards, the steps and the record of what was applied, so no
	// path can disagree about the target.
	target, err := effectiveTargetOf(q)
	if err != nil {
		setCondition(ctx, r, q, conditionMembersReady, metav1.ConditionFalse, "InvalidSpec", err.Error())
		return ctrl.Result{}, nil // terminal until the spec changes
	}
	// The live convergence (#15 RC): whether every settled member already
	// runs the declaration — the target image AND configuration. The
	// applied state alone must not decide: a partially recovered roll, or
	// a spec reverted mid-roll, leaves the applied state equal to the
	// declaration while members still run something else, and fast-
	// pathing noUpdate would falsely claim convergence. While a
	// replacement record is live the settled set is in motion and the
	// driver owns it.
	converged := true
	if !fresh && !successorInFlight(placements) {
		converged, err = r.liveConverged(ctx, q, placements, target)
		if err != nil {
			return ctrl.Result{}, err
		}
	}
	// A roll is due iff the applied state differs from the declaration, a
	// replacement record is live, or the live members do not run the
	// declaration. The roll gate needs to know before the classifier
	// runs: the classifier's etcd to-side — the measured version of
	// spec.image — is the gate's output, so the gate runs first and
	// classification follows on its verified verdict (#44, ADR-0042
	// M4/M6). Fresh clusters never classify: there is nothing to update
	// and the projection runs at spec.
	rollDue := false
	if !fresh {
		rollDue = updateInFlight(observedOf(q, status), declaredOf(q, target)) ||
			successorInFlight(placements) || !converged
	}

	// A fresh quorum earns its applied state BEFORE the roll gate can
	// hold the pass (#15 CY): founders observed healthy on image A while
	// the spec already names a future B no canary has approved still get
	// their earned state A recorded — measured from what the voters run,
	// never claiming B and never mutating a founder. The gate's Measuring
	// hold used to run first and strand the earning behind future-B
	// approval; the next pass is no longer fresh, runs the ordinary roll,
	// and B's canary gates it exactly as before.
	if fresh {
		return r.reconcileFreshBootstrap(ctx, q, placements, target, status)
	}

	// A drift restart the quorum is still waiting on (#68) outranks the
	// roll: the member's return must be proven — a different, Ready pod
	// of the same Member serving as the expected voter — before a second
	// disruption may start, so a roll that becomes due mid-recovery holds
	// here. The hold returns no requeue and no error, so this pass still
	// reaches the drift phase below, which resolves the intent; the next
	// pass rolls, coalescing whatever drift remains.
	if rollDue && driftRestartPending(q) {
		return ctrl.Result{}, nil
	}

	// Roll gate (#44, ADR-0042 M4): no restart or replacement starts
	// unless spec.image has been measured by executing it and the
	// measured etcd version clears the observed floor. It reports on
	// noUpdate passes (OD-5: creation is never held up — the projection
	// already ran at spec, and the fresh path above has earned what it
	// delivered), gates every pass a roll is due, and is silent in
	// steady state. A refused verdict holds the roll — an in-flight
	// replacement's record is never aborted — and is returned as an error
	// so controller-runtime's backoff retries the pass (V7); on the
	// report-only paths the verdict stays a condition and the pass
	// completes, so the status the stamps report in persists.
	if res, handled, err := r.imageGate(ctx, q, placements, rollDue); handled {
		return res, err
	}

	// Tuning guards (#15): a roll whose target configuration differs from
	// what the members run is blocked — before any member is disturbed —
	// when the policy is unsafe (a quota reduction, a TLS lowering), the
	// storage cannot prove room for it, or a plane lacks the priority
	// class it names. A replacement already in flight drives on to its
	// recorded target: the guards re-evaluate on the pass after it
	// settles, and never silently roll a secure setting back.
	if !successorInFlight(placements) {
		if res, handled, err := r.preflightTuningFlags(ctx, q, placements, target, rollDue); handled {
			return res, err
		}
		if res, handled, err := r.guardTuningBeforeRoll(ctx, q, placements, target, rollDue); handled {
			return res, err
		}
	}

	var mech mechanic
	var reason string
	if successorInFlight(placements) {
		// A replacement record is live (pre- or post-flip): its mechanic
		// is not re-classified while it runs. Mid-replacement the settled
		// set is in motion — a pre-flip pass may see a retiree's report
		// gone and a successor's not landed yet, and the pass after the
		// LAST flip sees only new-line members, so its leftover distance
		// can classify in place and skip the post-flip work (F5.2). The
		// roll drives to completion; classification resumes once nothing
		// is in flight.
		mech, reason = replace, "a replacement is in flight"
	} else {
		// The gate has verified spec.image by here, so the measured etcd
		// version — the to-side of the one classification dimension — is
		// present (#44, ADR-0042 M6).
		obs := observedOf(q, status)
		if !converged {
			// The live members do not run the declaration (#15 RC): the
			// observed image is unknown, so noUpdate cannot be selected
			// and the etcd line — the live trailing edge against the
			// measured version — picks the mechanic for the stragglers.
			obs.Image = ""
		}
		mech, reason = classifyUpdate(obs, declaredOf(q, target), q.Status.MeasuredImage.EtcdVersion)
	}

	switch mech {
	case noUpdate:
		return r.settleNoUpdate(ctx, q, placements, status, target, converged)
	case inPlace:
		aborted, err := r.abortSuccessors(ctx, q, placements)
		if err != nil {
			return ctrl.Result{}, err
		}
		if aborted {
			// Let the engine settle the aborted successor out of raft
			// before any member is restarted in place.
			return ctrl.Result{RequeueAfter: requeuePKI}, nil
		}
		// One step per pass (ADR-0044): the step reports Updating itself —
		// True/InPlaceRolling with the member it is on — so a roll in flight
		// is visible however the pass ends.
		done, err := r.rollInPlace(ctx, q, placements, reason)
		if err != nil {
			if errors.Is(err, errInPlaceDeleteWaiting) {
				return ctrl.Result{RequeueAfter: patchDeleteInterval}, nil
			}
			// A refused rollback keeps its own verdict (#15 RC): the member
			// froze on its target, no step was rolled back, and the durable
			// reason must not read as an ordinary gate failure.
			gateReason := "HealthGateFailed"
			if errors.Is(err, errRollbackUnsafe) {
				gateReason = reasonRollbackUnsafe
			}
			setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, gateReason, err.Error())
			return ctrl.Result{}, err
		}
		if !done {
			return ctrl.Result{RequeueAfter: requeuePKI}, nil
		}
		setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, "Completed",
			fmt.Sprintf("All members updated to %s", q.Spec.Image))
		// Every member is on the target image and gated in this one pass:
		// the applied state advances here and only here — a failed refresh
		// below requeues with the roll already recorded, and the next
		// reconcile classifies noUpdate.
		recordApplied(q, status, target)
	case replace:
		done, err := r.rollReplace(ctx, q, placements, status)
		if err != nil {
			if requeue := r.reportReplacementWait(ctx, q, err); requeue > 0 {
				return ctrl.Result{RequeueAfter: requeue}, nil
			}
			setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, "HealthGateFailed", err.Error())
			return ctrl.Result{}, err
		}
		if !done {
			// A replacement is in flight: the roll reports its own
			// progress through Updating, one member per pass.
			return ctrl.Result{RequeueAfter: requeuePKI}, nil
		}
		setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, "Completed",
			fmt.Sprintf("All members replaced on %s", q.Spec.Image))
		// Every member was gated this pass (the roll re-gates each member
		// already on the target image on every pass): the applied state
		// advances here and only here — never by fall-through.
		recordApplied(q, status, target)
	}

	// The roll's done pass acted on no member: the status under construction
	// was built from the Members as this pass found them, so it already
	// publishes their live endpoints, health and versions as observed.
	return ctrl.Result{}, nil
}

// settledRefusalReasons are the Updating=False reasons written BEFORE any
// member is disturbed, each a refusal whose premise is the distance
// between the declaration and what the members run (#15): an unsafe
// tuning target (a quota reduction, a TLS lowering, disjoint required
// allowlists), a capacity the storage cannot prove, a priority class a
// plane lacks, and an applied state the founders had not proven yet. A
// settled, converged noUpdate pass disproves every one of them — the
// applied state is recorded, equals the declaration, and every settled
// member runs it — so the refusal no longer applies and must not stand.
// The verdicts of a step that already ran are not here: RollbackUnsafe
// and RollbackUnproven stay until their own remedy, HealthGateFailed is
// a failed roll's record, the ambiguous step has its own resolution, and
// SpareDataplaneRequired is about planes, not the declaration.
var settledRefusalReasons = map[string]bool{
	reasonQuotaReductionRejected: true,
	reasonTLSDowngradeRejected:   true,
	reasonTLSRequirementConflict: true,
	reasonCapacityUnverified:     true,
	reasonInsufficientCapacity:   true,
	reasonPriorityClassMissing:   true,
	reasonAppliedUnproven:        true,
}

// settleNoUpdate is reconcileUpdate's noUpdate outcome: the classifier
// found nothing to roll. It runs inside reconcileUpdate, so the caller's
// deferred status mirroring still applies to everything it writes.
// converged is the pass's live convergence: noUpdate is only selected on a
// converged pass, and the settled outcome below is claimed only then.
func (r *EtcdClusterReconciler) settleNoUpdate(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, status *etcdclusterv1alpha1.EtcdClusterStatus,
	target *memberv1alpha1.MemberEffectiveConfig, converged bool) (ctrl.Result, error) {

	// A successor left over from a roll the classifier no longer
	// selects (a re-classified move) is aborted before the invariant
	// below is asserted: the membership engine removes it from raft
	// once it is no longer placed.
	aborted, err := r.abortSuccessors(ctx, q, placements)
	if err != nil {
		return ctrl.Result{}, err
	}
	if aborted {
		return ctrl.Result{RequeueAfter: requeuePKI}, nil
	}
	// A pass with nothing to roll completes Updating: the normal roll
	// writes its own completion, but a replacement driven by the
	// failure response (#24) runs the drive without the roll's last
	// step, and its spent record would else leave Updating stuck at
	// True/Replacing. Idempotent for the roll's own completion pass.
	if c := meta.FindStatusCondition(q.Status.Conditions, conditionUpdating); c != nil && c.Status == metav1.ConditionTrue {
		setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, "Completed",
			"The replacement in flight has settled; no update is in flight")
	} else if c != nil && c.Reason == reasonStepAmbiguous {
		// The stall the watchdog refused to guess about is gone (#15): the
		// quorum converged on the declaration with every member gated, so
		// the durable ambiguity is replaced by the proven outcome.
		setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, "Completed",
			"The stalled in-place step resolved and the quorum runs the declaration; no update is in flight")
	} else if c != nil && converged && settledRefusalReasons[c.Reason] {
		// A refusal the declaration no longer earns (#15): the spec was
		// reverted, or the plane or the members were remedied, and the
		// quorum runs the declaration with nothing due. The one settled
		// outcome replaces it; a refusal that still applies never reaches
		// here — its guard refuses again first, and a partially rolled
		// member is a live distance that keeps the pass out of noUpdate.
		setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, "Completed",
			fmt.Sprintf("The %s refusal no longer applies: the quorum runs the declaration and no update is in flight", c.Reason))
	}
	// The invariant this asserts: the applied state equals the
	// declaration (the values written here are the equal ones).
	recordApplied(q, status, target)
	return ctrl.Result{}, nil
}

// reasonSpareDataplaneRequired is the Updating=False reason of a
// replacement whose member sits on a plane that is deleted, not Ready or
// missing and that no eligible plane can replace (ND9): the refusal is
// about planes — with same-plane replacement a routine version move
// needs no spare at all.
const reasonSpareDataplaneRequired = "SpareDataplaneRequired"

// successorInFlight reports whether any replacement record is live (#42,
// ND8): a successor not yet settled into current (SuccessorOf, pre-flip),
// or a settled successor whose predecessor's Member still exists
// (Replaced, post-flip). Both states are derived by the placement
// resolver; a spent record is neither.
func successorInFlight(placements []memberPlacement) bool {
	for _, p := range placements {
		if p.SuccessorOf != "" || p.Replaced != "" {
			return true
		}
	}
	return false
}

// rollReplace is the line-crossing update mechanic (#42, ND8): each
// member still on the old image is replaced by a successor on the SAME
// Dataplane, in the same zone — the plane's availability is not in
// question in a routine version move, and the snapshot transfer stays
// inside the plane. The successor is a Member object annotated
// successor-of (the in-flight record): it joins as a learner through the
// membership engine, is promoted once caught up, gated, and only then
// does the roll flip status.placement.current to name it — the engine's
// shrink path then removes the predecessor from raft and control deletes
// its Member so the finalizer cleans its data. One member per reconcile
// pass, leader last, and never a second replacement while one is in
// flight. Placement never moves: current's plane set survives the roll
// set-wise, only the member-name suffix flips, and no rotation happens.
//
// done reports that every member runs the target image and was gated
// this pass, which is the only point at which the caller may advance the
// applied state.
func (r *EtcdClusterReconciler) rollReplace(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, status *etcdclusterv1alpha1.EtcdClusterStatus) (bool, error) {

	cli, err := r.updateProbeFor(ctx, q, placementEndpoints(placements))
	if err != nil {
		return false, err
	}
	defer func() { _ = cli.Close() }()
	return r.rollReplaceOn(ctx, q, cli, placements, status)
}

// rollReplaceOn is rollReplace against an explicit quorum probe, so the
// roll and its gates run without a live etcd.
func (r *EtcdClusterReconciler) rollReplaceOn(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, placements []memberPlacement, status *etcdclusterv1alpha1.EtcdClusterStatus) (bool, error) {

	targetImage := q.Spec.Image
	targetConfig, err := effectiveTargetOf(q)
	if err != nil {
		return false, err
	}
	cctx, cancel := etcdCallCtx(ctx)
	ml, err := cli.MemberList(cctx)
	cancel()
	if err != nil {
		return false, fmt.Errorf("listing members: %w", err)
	}
	var dps etcdclusterv1alpha1.DataplaneList
	if err := r.List(ctx, &dps); err != nil {
		return false, fmt.Errorf("listing Dataplanes: %w", err)
	}

	// Phase 1 — gate every settled member already on the target image.
	// The roll re-gates each of them on every pass, so the completion
	// below can only be reached with every member gated in one pass: the
	// applied state never advances by fall-through. The baseline is the
	// live membership (the invariance against drift is the successor
	// gates' name-set checks).
	baseline := memberIDsOf(ml.Members)
	for _, p := range placements {
		if p.Retiring || p.SuccessorOf != "" {
			continue // retirees and in-flight successors are gated below
		}
		if m := memberByName(ml.Members, p.Member); m == nil || m.IsLearner {
			continue // still joining; the membership engine owns it
		}
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return false, err
		}
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: p.Member}, &qm); err != nil {
			continue // not readable this pass; the work loop decides whether that is a gap
		}
		if !memberAtTarget(&qm, targetImage, targetConfig) {
			continue // not yet moved; the work loop replaces it
		}
		if err := r.gateMember(ctx, q, cli, remote, p, baseline, targetImage); err != nil {
			return false, fmt.Errorf("health gate failed for %s: %w", p.Member, err)
		}
	}

	// Phase 2 — drive the one replacement that may be in flight: its
	// record is live pre-flip (SuccessorOf) or post-flip (Replaced), as
	// the placement resolver derived it — a spent record is neither (the
	// resolver's replacedPredecessor). At most one is ever created, so
	// the first found is the roll's whole obligation this pass.
	drove, err := r.driveFirstSuccessor(ctx, q, cli, ml, placements, status)
	if drove {
		return false, err
	}

	// Phase 3 — start the next replacement, one member per pass, leader
	// last, or refuse when the member's plane is a gap nothing can take.
	return r.startNextReplacement(ctx, q, cli, dps.Items, placements)
}

// driveFirstSuccessor finds the one live replacement record (pre-flip
// SuccessorOf or post-flip Replaced) and advances it one step through
// driveSuccessor against ml. drove reports that a record was found — the
// roll and the failure response (#24) share this driver, because each
// replacement in the fleet has exactly one record at a time and exactly
// one owner of its next step.
func (r *EtcdClusterReconciler) driveFirstSuccessor(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, ml *clientv3.MemberListResponse, placements []memberPlacement,
	status *etcdclusterv1alpha1.EtcdClusterStatus) (drove bool, err error) {

	for _, p := range placements {
		if p.Retiring {
			continue
		}
		predecessor := p.SuccessorOf
		if predecessor == "" {
			predecessor = p.Replaced
		}
		if predecessor == "" {
			continue
		}
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return true, err
		}
		// The predecessor runs on the successor's plane (ND8) or, for a
		// single-voter quorum's cross-plane replacement, on its own
		// current plane (planeOfMember): read it wherever it is, and
		// delete it from there.
		predRemote := remote
		if plane := planeOfMember(q, predecessor); plane != "" && plane != p.DataPlane {
			pr, err := r.dataplaneClient(ctx, plane)
			if err != nil {
				return true, err
			}
			predRemote = pr
		}
		var pred memberv1alpha1.Member
		err = predRemote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: predecessor}, &pred)
		switch {
		case apierrors.IsNotFound(err):
			continue // the predecessor is gone: the successor is settled
		case err != nil:
			return true, fmt.Errorf("reading predecessor Member %s: %w", predecessor, err)
		}
		// A record in flight never completes a roll in the pass that
		// drives it: the successor settles on a later pass.
		return true, r.driveSuccessor(ctx, q, cli, remote, predRemote, ml, p, &pred, status)
	}
	return false, nil
}

// driveInFlightSuccessor advances a live replacement record when the
// pass cannot reach the update phase (#24, ADR-0052): an
// auto-replacement's leaving side — a dead predecessor — is exactly why
// members are not all ready or the snapshot not healthy, and the record
// must still drive to completion (pre-flip: gate the successor against
// the overlap and flip current to name it; post-flip: wait out the
// predecessor's raft exit and clean its Member) or the quorum would hold
// a live successor and a dead member forever. driveSuccessor's own gates
// protect every step; an error is reported by the caller's next pass,
// never fatal. A pass with no live record is a no-op.
func (r *EtcdClusterReconciler) driveInFlightSuccessor(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, status *etcdclusterv1alpha1.EtcdClusterStatus) error {

	if !successorInFlight(placements) {
		return nil
	}
	cli, err := r.updateProbeFor(ctx, q, placementEndpoints(placements))
	if err != nil {
		return err
	}
	defer func() { _ = cli.Close() }()
	cctx, cancel := etcdCallCtx(ctx)
	ml, err := cli.MemberList(cctx)
	cancel()
	if err != nil {
		return fmt.Errorf("listing members: %w", err)
	}
	_, err = r.driveFirstSuccessor(ctx, q, cli, ml, placements, status)
	return err
}

// startNextReplacement walks the settled placements in roll order —
// non-leaders in placement order, the leader last, recomputed this pass —
// and starts the first replacement that is due: the member's successor on
// its own plane when the plane is healthy, the selector's cross-plane
// replacement when it is a gap, and a refusal (never an error) when the
// gap has no plane to move to. A member already on the target image was
// gated in phase 1 and is skipped. done reports that no member needs
// work, which completes the roll.
func (r *EtcdClusterReconciler) startNextReplacement(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, dps []etcdclusterv1alpha1.Dataplane, placements []memberPlacement) (bool, error) {

	targetImage := q.Spec.Image
	targetConfig, err := effectiveTargetOf(q)
	if err != nil {
		return false, err
	}

	// A retiring member whose Member object still exists is a gap
	// replacement in flight (the selector admitted another plane for it):
	// wait for its retirement — its replacement is gated in phase 1 —
	// before the roll starts anything else. One replacement at a time.
	for _, p := range placements {
		if !p.Retiring {
			continue
		}
		if !planeExists(dps, p.DataPlane) {
			continue // the plane object is gone: its member leaves with it
		}
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return false, err
		}
		var qm memberv1alpha1.Member
		err = remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: p.Member}, &qm)
		switch {
		case apierrors.IsNotFound(err):
			continue // retired and cleaned: its replacement is a settled member
		case err != nil:
			return false, fmt.Errorf("reading Member %s: %w", p.Member, err)
		}
		r.replacing(ctx, q, "waiting for member %s to leave the deleted, not-Ready or missing plane %s", p.Member, p.DataPlane)
		return false, nil
	}

	leader := leaderName(ctx, cli)
	order := orderLeaderLast(settledPlacements(placements), leader)
	for _, p := range order {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return false, err
		}
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: p.Member}, &qm); err != nil {
			if apierrors.IsNotFound(err) {
				continue // not projected; the projection phase owns it
			}
			return false, fmt.Errorf("reading Member %s: %w", p.Member, err)
		}
		if memberAtTarget(&qm, targetImage, targetConfig) {
			continue // already moved and gated in phase 1
		}
		if planeGapped(dps, p.DataPlane) {
			// The gap path: the selector admits another Ready plane into
			// target and the same flow runs there. Refuse — never error —
			// when no plane qualifies (ND9). The spare is selected on
			// fresh fleet state under the placement mutex (#53).
			choice, err := r.selectSpare(ctx, q, p.DataPlane)
			if err != nil {
				return false, err
			}
			if choice.name == "" {
				r.refuseSpareDataplane(ctx, q, p, choice)
				return false, nil
			}
			// An eligible plane exists but the selector held the admission
			// this pass (the evacuation hold): the next pass admits it.
			hold := notEvacuable(q)
			if hold == "" {
				hold = "the replacement plane is admitted on the next pass"
			}
			r.replacing(ctx, q, "waiting for a replacement plane for member %s on %s: %s", p.Member, p.DataPlane, hold)
			return false, nil
		}
		if int(q.Spec.Members) == 1 {
			// A single-voter quorum's replacement lands on ANOTHER plane:
			// the quorum's only member and its successor must not share a
			// failure domain for the duration of the roll — losing that
			// plane mid-roll would take the sole voter and its replacement
			// together, the one move ND8's in-plane snapshot cannot serve.
			// Same-plane peers ARE reachable since their certificates
			// carry their pod IPs (#42, ND12), so this is a placement
			// choice, not a reachability workaround. Join-first as ever.
			// The successor's plane is the load-aware queue's best slot,
			// selected on fresh fleet state under the placement mutex
			// (#53, ADR-0048).
			choice, err := r.selectSpare(ctx, q, p.DataPlane)
			if err != nil {
				return false, err
			}
			if choice.name == "" {
				r.refuseSpareDataplane(ctx, q, p, choice)
				return false, nil
			}
			return r.createSuccessor(ctx, q, choice.name, choice.zone, p, placements)
		}
		if p.Member == leader && !r.moveLeadershipOff(ctx, q, cli, p.Member, "replacement", func(err error) {
			r.replacing(ctx, q, "moving the leadership off %s before its replacement: %v", p.Member, err)
		}) {
			// The leadership must sit elsewhere before the successor is
			// created: the flip at the end of this replacement removes the
			// predecessor's raft seat, and the successor's catch-up is
			// smoother fed by a member the roll is not retiring. Retried
			// next pass.
			return false, nil
		}
		return r.createSuccessor(ctx, q, p.DataPlane, p.Zone, p, placements)
	}

	// Nothing left to do: every member runs the target image and was
	// gated in phase 1 of this very pass.
	return true, nil
}

// moveLeadershipOff transfers the raft leadership off the member about to
// be restarted or replaced (#42, ND8 — worked example A: "leadership moved
// first") to any other voter, so the quorum is led by a member the roll is
// not touching: a replacement's flip removes the predecessor's raft seat,
// and a drift restart (#48) takes the leader's pod down for its duration.
// purpose names what the transfer precedes ("replacement", "drift
// restart") in the event; fail reports a failed transfer through the
// caller's own condition — the version roll through Updating, the drift
// roll through DriftRolling — and the transfer is retried next pass.
// Reports whether the leadership is off the member (a quorum with no
// other voter, or a probe without leadership, counts as moved).
func (r *EtcdClusterReconciler) moveLeadershipOff(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, member, purpose string, fail func(error)) bool {

	to, err := transferLeadership(ctx, cli, func(m *etcdserverpb.Member) bool { return m.Name != member })
	switch {
	case errors.Is(err, errNoTransferee):
		return true // no other voter to receive it
	case err != nil:
		fail(err)
		return false
	case to != nil:
		r.record(q, "Normal", "LeadershipMoved", fmt.Sprintf(
			"Leadership moved off %s to %s before its %s", member, to.Name, purpose))
	}
	return true
}

// refuseSpareDataplane reports the gap path's refusal (ND9): the member
// sits on a plane that is deleted, not Ready or missing, and no eligible
// plane can take its replacement. Updating=False with the plane, the
// rejected candidates and the remedy; the caller requeues, never errors.
func (r *EtcdClusterReconciler) refuseSpareDataplane(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	p memberPlacement, choice placementChoice) {

	why := choice.detail
	if why == "" {
		why = "no ready Dataplane that is not deleting and not already hosting a member of the quorum"
	}
	msg := fmt.Sprintf("member %s runs on Dataplane %s, which is deleted, not Ready or missing, and no eligible plane can take its replacement: %s; create a ready Dataplane to host it",
		p.Member, p.DataPlane, why)
	r.record(q, "Warning", reasonSpareDataplaneRequired, msg)
	setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, reasonSpareDataplaneRequired, msg)
}

// driveSuccessor advances the one in-flight replacement, one step per
// pass — never a completion: the caller's later pass re-derives the
// record and takes the next step. Pre-flip (the
// successor is not in current yet) it gates the successor against the
// overlap membership — the settled members plus the successor, the
// predecessor still voting — and flips current to name the successor,
// which hands the predecessor's raft removal to the engine's shrink
// path. Post-flip it waits for that removal, re-gates the successor
// against the exactly-spec.members membership and deletes the
// predecessor's Member so its finalizer cleans the data.
func (r *EtcdClusterReconciler) driveSuccessor(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, remote, predRemote client.Client, ml *clientv3.MemberListResponse, p memberPlacement,
	pred *memberv1alpha1.Member, status *etcdclusterv1alpha1.EtcdClusterStatus) error {

	targetImage := q.Spec.Image
	targetConfig, err := effectiveTargetOf(q)
	if err != nil {
		return err
	}
	var qm memberv1alpha1.Member
	if err := remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: p.Member}, &qm); err != nil {
		return fmt.Errorf("reading Member %s: %w", p.Member, err)
	}

	if p.SuccessorOf != "" {
		// Pre-flip: the successor must be a promoted voter before anything
		// moves — the membership engine grows it, so an absent or learner
		// entry is progress, not failure.
		m := memberByName(ml.Members, p.Member)
		if m == nil || m.IsLearner {
			// If the predecessor leads, move the leadership so the learner
			// catches up from a member the roll is not retiring (observed
			// live, before the pod-IP SANs of ND12: a leader's own successor
			// starved for its whole gate budget while same-plane peers could
			// not reach each other at all).
			if leaderName(ctx, cli) == pred.Name && !r.moveLeadershipOff(ctx, q, cli, pred.Name, "replacement", func(err error) {
				r.replacing(ctx, q, "moving the leadership off %s before its replacement: %v", pred.Name, err)
			}) {
				return nil
			}
			r.replacing(ctx, q, "waiting for successor %s to join and be promoted", p.Member)
			return nil
		}
		if !memberAtTarget(&qm, targetImage, targetConfig) {
			// The target moved under the roll (a re-classified move, or a
			// tuning edit #15). What the successor already is decides
			// (#15 RC): a learner — or a member not yet in raft — holds no
			// vote and is aborted; a PROMOTED VOTER is never deleted from
			// Kubernetes before its Raft membership is safely removed
			// while it still serves — the quorum could lose its majority,
			// the old 1-voter-plus-successor shape included. Its pinned
			// step completes instead, and the roll restarts toward the new
			// target behind the ordinary guards once it settles.
			return r.driveRetargetedSuccessor(ctx, q, cli, remote, ml, p, &qm, pred, status)
		}
		// The overlap baseline: the settled members (the predecessor
		// included — it votes until the flip) plus the successor, exactly.
		names := append(currentMemberNames(q), p.Member)
		// A predecessor that left raft AHEAD of the flip (#24, ADR-0052:
		// the dead predecessor of a same-plane auto-replacement is removed
		// first, so the successor's join is not refused by an unhealthy
		// cluster) is no longer part of the overlap the names assert —
		// expecting it would wedge the flip on a membership that already
		// moved on.
		if memberByName(ml.Members, pred.Name) == nil {
			names = removeString(names, pred.Name)
		}
		if !raftNamesMatch(ml.Members, names) {
			r.replacing(ctx, q, "waiting for the membership to settle around successor %s", p.Member)
			return nil
		}
		baseline := idsOfNames(ml.Members, names)
		if err := r.gateMember(ctx, q, cli, remote, p, baseline, targetImage); err != nil {
			return fmt.Errorf("health gate failed for %s: %w", p.Member, err)
		}

		// The flip: current names the successor — on its own plane for a
		// same-plane replacement (ND8: no plane moves), on the successor's
		// plane for a single-voter quorum's cross-plane replacement. This
		// is the only write the roll ever makes to placement — the
		// engine's shrink path removes the predecessor from raft on the
		// next pass, and the selector then converges target to current
		// silently (no rotation, no event).
		predPlane := planeOfMember(q, pred.Name)
		if predPlane == "" {
			predPlane = p.DataPlane
		}
		flipPlacementCurrent(q, predPlane, p.DataPlane, p.Member)
		if err := r.persistStatus(ctx, q); err != nil {
			return fmt.Errorf("flipping status.placement.current to %s: %w", p.Member, err)
		}
		status.Placement.Current = append([]etcdclusterv1alpha1.PlacementMember{}, q.Status.Placement.Current...)
		r.record(q, "Normal", "MemberReplaced", fmt.Sprintf(
			"Member %s replaced by %s on %s; retiring the predecessor from raft", pred.Name, p.Member, p.DataPlane))
		r.replacing(ctx, q, "member %s replaced by %s on %s", pred.Name, p.Member, p.DataPlane)
		return nil
	}

	// Post-flip: the successor is current; the predecessor must be out of
	// raft before its data is cleaned.
	if memberByName(ml.Members, pred.Name) != nil {
		r.replacing(ctx, q, "waiting for predecessor %s to leave the raft member list", pred.Name)
		return nil
	}
	names := currentMemberNames(q)
	if !raftNamesMatch(ml.Members, names) {
		r.replacing(ctx, q, "waiting for the membership to settle at %d members", len(names))
		return nil
	}
	baseline := idsOfNames(ml.Members, names)
	gateImage, gateConfig := targetImage, targetConfig
	if !memberAtTarget(&qm, targetImage, targetConfig) {
		// A retargeted replacement's pinned flip (#15 RC): the successor
		// runs the superseded target its own step carried. The gate judges
		// the pinned image and configuration while the retirement
		// completes; the roll toward the new target follows, behind the
		// ordinary guards.
		gateImage, gateConfig = qm.Spec.Image, qm.Spec.EffectiveConfig
	}
	if err := r.gateMemberOn(ctx, q, cli, remote, p, baseline, gateImage, "", gateConfig); err != nil {
		return fmt.Errorf("health gate failed for %s: %w", p.Member, err)
	}

	// The predecessor is out of raft and the successor gated: delete the
	// predecessor's Member so its finalizer cleans the data (hostPath
	// wipe / claim delete — a replacement never retains it).
	if err := predRemote.Delete(ctx, pred); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("deleting predecessor Member %s: %w", pred.Name, err)
	}
	// The in-flight record is spent: clear it, or a LATER roll that
	// re-creates the name it points at (the -a/-b alternation makes that
	// the common case) mistakes this settled member for an in-flight
	// successor of it and deadlocks (observed live: update act A6 — see
	// the phase-2 guard in rollReplaceOn).
	if _, ok := qm.Annotations[successorOfAnnotation]; ok {
		base := qm.DeepCopy()
		delete(qm.Annotations, successorOfAnnotation)
		if err := remote.Patch(ctx, &qm, client.MergeFrom(base)); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("clearing the spent successor-of record of %s: %w", p.Member, err)
		}
	}
	r.record(q, "Normal", "MemberRetired", fmt.Sprintf(
		"Predecessor %s deleted after its replacement by %s; its finalizer cleans the data", pred.Name, p.Member))
	r.replacing(ctx, q, "predecessor %s retired, succeeded by %s", pred.Name, p.Member)
	return nil
}

// driveRetargetedSuccessor resolves a replacement whose target moved while
// its successor was already under way (#15 RC). What the successor already
// is decides: a member absent from raft, or still a learner, holds no vote
// — its Member is deleted and the roll restarts toward the new target. A
// PROMOTED VOTER is never deleted from Kubernetes before its Raft
// membership is safely removed while it still serves: deleting it could
// take the quorum's majority with it, the old single voter plus its
// promoted successor included. Its PINNED step — the target the successor
// itself carries, durable in its own spec across interrupts — completes
// instead: the gate observes once against the pinned image and
// configuration, the flip names the successor in current, and the engine
// retires the predecessor; the next passes roll the settled successor to
// the new target behind the ordinary guards. A pinned step whose gate does
// not hold yet blocks and reports — never a speculative or destructive
// cleanup.
func (r *EtcdClusterReconciler) driveRetargetedSuccessor(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, remote client.Client, ml *clientv3.MemberListResponse, p memberPlacement,
	qm, pred *memberv1alpha1.Member, status *etcdclusterv1alpha1.EtcdClusterStatus) error {

	// Safe to abort: no vote is held. (Unreachable from driveSuccessor's
	// promoted-only call site; kept so the rule holds however the record
	// is re-derived.)
	if m := memberByName(ml.Members, p.Member); m == nil || m.IsLearner {
		if err := remote.Delete(ctx, qm); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("aborting successor Member %s: %w", p.Member, err)
		}
		r.record(q, "Warning", "SuccessorAborted", fmt.Sprintf(
			"Successor %s was created for image %s but the target is now %s; it holds no vote, so the replacement restarts",
			p.Member, qm.Spec.Image, q.Spec.Image))
		r.replacing(ctx, q, "aborting successor %s created for a superseded target", p.Member)
		return nil
	}

	// Complete the pinned step: gate once against what the successor
	// carries, then flip current to name it — the same overlap assertions
	// the ordinary flip makes.
	names := append(currentMemberNames(q), p.Member)
	if memberByName(ml.Members, pred.Name) == nil {
		names = removeString(names, pred.Name)
	}
	if !raftNamesMatch(ml.Members, names) {
		r.replacing(ctx, q, "waiting for the membership to settle around the superseded successor %s", p.Member)
		return nil
	}
	baseline := idsOfNames(ml.Members, names)
	ok, why, _ := r.gateObserveOn(ctx, q, cli, remote, p, baseline, qm.Spec.Image, "", qm.Spec.EffectiveConfig)
	if !ok {
		msg := fmt.Sprintf(
			"the replacement target moved while successor %s was already a promoted voter; it is not deleted from Kubernetes before its Raft membership is safely removed, so its step completes first (currently: %s), and the roll continues toward the new target once it settles",
			p.Member, why)
		r.record(q, "Warning", "SuccessorRetargeted", msg)
		r.replacing(ctx, q, "completing the superseded successor %s before rolling to the new target: %s", p.Member, why)
		return nil
	}

	predPlane := planeOfMember(q, pred.Name)
	if predPlane == "" {
		predPlane = p.DataPlane
	}
	flipPlacementCurrent(q, predPlane, p.DataPlane, p.Member)
	if err := r.persistStatus(ctx, q); err != nil {
		return fmt.Errorf("flipping status.placement.current to %s: %w", p.Member, err)
	}
	status.Placement.Current = append([]etcdclusterv1alpha1.PlacementMember{}, q.Status.Placement.Current...)
	r.record(q, "Normal", "MemberReplaced", fmt.Sprintf(
		"Member %s replaced by %s on %s under the superseded target; retiring the predecessor from raft before the roll continues to the new target",
		pred.Name, p.Member, p.DataPlane))
	r.replacing(ctx, q, "member %s replaced by %s under the superseded target; the roll continues to the new target next", pred.Name, p.Member)
	return nil
}

// createSuccessor starts the next replacement: mint the successor's name
// on the given plane (the alternate -a/-b suffix, so it coexists with its
// predecessor there), issue its serving certificate — the projection
// copies it, and it must exist before the Member does — and project the
// successor as a shell on the target image: the same plane and zone as
// its predecessor for a multi-voter quorum (ND8), another plane for a
// single-voter one (see startNextReplacement), the same backing shape,
// with data dir and claim names derived from the NEW member name so it
// starts on a fresh directory (the join-time wipe clears anything an
// earlier incarnation of the suffix left behind). The destination plane
// is verified FIRST (#15 RC): a plane no canary of the settled placement
// measured — the spare a gap or single-voter replacement moves onto —
// carries positive evidence of the image and args the successor would run
// before anything is issued or projected onto it. The roll is never done
// in the pass that starts a replacement, so the result is always false.
func (r *EtcdClusterReconciler) createSuccessor(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	plane, zone string, p memberPlacement, placements []memberPlacement) (bool, error) {

	_, err := r.projectSuccessor(ctx, q, plane, zone, p, placements)
	return false, err
}

// projectSuccessor is createSuccessor's body, reporting whether the
// successor Member was actually projected in this pass (#24): a pending
// destination probe or a serving certificate still being issued projects
// nothing — the next pass re-reads the probe — so a caller that announces
// a started replacement must announce it only on projected=true.
func (r *EtcdClusterReconciler) projectSuccessor(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	plane, zone string, p memberPlacement, placements []memberPlacement) (bool, error) {

	remote, err := r.dataplaneClient(ctx, plane)
	if err != nil {
		return false, err
	}
	// The destination plane carries positive evidence before anything is
	// issued or projected onto it (#15 RC): a spare the selector admitted
	// mid-roll is a plane no canary of the settled placement ever measured,
	// and the in-flight skip would otherwise project the learner sight
	// unseen. A pending probe holds the projection; a refusal refuses the
	// replacement. The gate probes the image the successor will actually
	// run — the founder target, exactly what the projection stamps (#15 CY).
	image, targetConfig, err := founderTargetOf(q)
	if err != nil {
		return false, err
	}
	switch verdict, verr := r.verifyDestination(ctx, q, placements, plane, zone, image, targetConfig); verdict {
	case imageMeasuring:
		r.replacing(ctx, q, "probing the destination plane %s of member %s's successor before projecting it", plane, p.Member)
		return false, nil
	case imageRefused:
		return false, verr
	}
	var members memberv1alpha1.MemberList
	if err := remote.List(ctx, &members, client.InNamespace(r.fleetNamespace(ctx, q))); err != nil {
		return false, fmt.Errorf("listing Members on %s: %w", plane, err)
	}
	names := make([]string, 0, len(members.Items))
	for i := range members.Items {
		names = append(names, members.Items[i].Name)
	}
	successor, err := memberNameFor(q.Name, plane, names)
	if err != nil {
		return false, fmt.Errorf("replacing member %s on %s: %w", p.Member, plane, err)
	}

	shell := memberPlacement{
		Quorum: q.Name, Member: successor, DataPlane: plane,
		Zone: zone, SuccessorOf: p.Member,
		// A LEGACY successor's destination evidence may be its serving
		// predecessor's presence on a same-plane replacement, so the
		// predecessor's record travels with the exact workload identity it
		// certifies (#15). A tuned successor never uses it: its pin is taken
		// only from the destination probe's own evidence for its plane and
		// zone (verifiedArchitecturesFor) — an unpinned founder's empty
		// record is never a pin.
		VerifiedArchitectures: p.VerifiedArchitectures,
		RunningImage:          p.RunningImage,
		EffectiveConfig:       p.EffectiveConfig,
	}
	ready, err := r.successorPKIEnsure(ctx, q, placements, shell)
	if err != nil {
		return false, err
	}
	if !ready {
		r.replacing(ctx, q, "issuing the serving certificate of successor %s", successor)
		return false, nil
	}
	if err := r.projectMember(ctx, q, etcdclusterv1alpha1.DataplaneReference{Name: plane},
		shell, nil, clusterStateExisting, false, ""); err != nil {
		return false, fmt.Errorf("projecting successor Member %s: %w", successor, err)
	}
	r.record(q, "Normal", "MemberReplacing", fmt.Sprintf(
		"Member %s is replaced by %s on %s", p.Member, successor, plane))
	r.replacing(ctx, q, "member %s is being replaced by %s on %s", p.Member, successor, plane)
	return true, nil
}

// abortSuccessors deletes the Members of in-flight successors left
// behind by a roll the classifier no longer selects (a re-classified
// move): the membership engine removes them from raft once they are no
// longer placed. Reports whether anything was aborted so the caller can
// let the quorum settle before acting further.
func (r *EtcdClusterReconciler) abortSuccessors(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement) (bool, error) {

	aborted := false
	for _, p := range placements {
		if p.SuccessorOf == "" {
			continue
		}
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return aborted, err
		}
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: p.Member}, &qm); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return aborted, fmt.Errorf("reading Member %s: %w", p.Member, err)
		}
		if err := remote.Delete(ctx, &qm); err != nil && !apierrors.IsNotFound(err) {
			return aborted, fmt.Errorf("aborting successor Member %s: %w", p.Member, err)
		}
		r.record(q, "Warning", "SuccessorAborted", fmt.Sprintf(
			"Successor %s deleted: the move is no longer classified as a replacement", p.Member))
		aborted = true
	}
	return aborted, nil
}

// replacing reports the roll's progress: Updating=True/Replacing for as
// long as a replacement is in flight. A replacement roll is join-first —
// every member it adds is a learner that catches up before anything is
// removed — so the failure tolerance never dips and a Dataplane
// evacuation may proceed through it (notEvacuable).
func (r *EtcdClusterReconciler) replacing(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	format string, args ...any) {

	msg := fmt.Sprintf("Replacing members to reach %s: %s", q.Spec.Image, fmt.Sprintf(format, args...))
	if !conditionStands(q, conditionUpdating, metav1.ConditionTrue, reasonReplacing, msg) {
		setCondition(ctx, r, q, conditionUpdating, metav1.ConditionTrue, reasonReplacing, msg)
	}
}

// settledPlacements returns the placements the roll converges on: the
// members of current and target, neither retiring nor in-flight
// successors.
func settledPlacements(placements []memberPlacement) []memberPlacement {
	settled := make([]memberPlacement, 0, len(placements))
	for _, p := range placements {
		if !p.Retiring && p.SuccessorOf == "" {
			settled = append(settled, p)
		}
	}
	return settled
}

// currentMemberNames renders status.placement.current as its member
// names, in order.
func currentMemberNames(q *etcdclusterv1alpha1.EtcdCluster) []string {
	names := make([]string, 0, len(q.Status.Placement.Current))
	for _, pm := range q.Status.Placement.Current {
		names = append(names, pm.Member)
	}
	return names
}

// flipPlacementCurrent names the successor as the plane's current
// member: the one placement write a replacement makes, and it moves no
// plane — the entry keeps its zone, only the member-name suffix flips.
// flipPlacementCurrent rewrites the current entry on replacePlane to name
// the successor on plane: the same plane for a same-plane replacement
// (ND8: no plane moves), the successor's plane for a single-voter
// quorum's cross-plane replacement.
func flipPlacementCurrent(q *etcdclusterv1alpha1.EtcdCluster, replacePlane, plane, member string) {
	for i := range q.Status.Placement.Current {
		if q.Status.Placement.Current[i].Name == replacePlane {
			q.Status.Placement.Current[i].Name = plane
			q.Status.Placement.Current[i].Member = member
		}
	}
}

// raftNamesMatch reports whether the live raft membership is exactly the
// named members: same set, every member started. A membership that holds
// anything else — an orphan, a missing member, an unstarted learner —
// does not match, and the roll waits for the engine to settle it.
func raftNamesMatch(members []*etcdserverpb.Member, names []string) bool {
	live := make(map[string]bool, len(members))
	for _, m := range members {
		if m.Name == "" {
			return false
		}
		live[m.Name] = true
	}
	if len(live) != len(names) {
		return false
	}
	for _, n := range names {
		if !live[n] {
			return false
		}
	}
	return true
}

// idsOfNames collects the live IDs of the named raft members.
func idsOfNames(members []*etcdserverpb.Member, names []string) []uint64 {
	want := make(map[string]bool, len(names))
	for _, n := range names {
		want[n] = true
	}
	ids := make([]uint64, 0, len(names))
	for _, m := range members {
		if want[m.Name] {
			ids = append(ids, m.ID)
		}
	}
	slices.Sort(ids)
	return ids
}

// mirrorCondition copies one condition from the live object into the
// status under construction: conditions the update phase persists
// directly must survive the caller's wholesale status assignment.
func mirrorCondition(q *etcdclusterv1alpha1.EtcdCluster, status *etcdclusterv1alpha1.EtcdClusterStatus, t string) {
	if c := meta.FindStatusCondition(q.Status.Conditions, t); c != nil {
		meta.SetStatusCondition(&status.Conditions, *c)
	}
}

// mirrorTuningPin copies the tuning enrollment pin from the live object
// into the status under construction (#15 RC): a pin an in-place step
// persisted mid-phase must survive the caller's wholesale status
// assignment — the same shape as mirrorCondition. The pin only ever goes
// from unset to set, so a status the pass built before the pin simply
// takes it.
func mirrorTuningPin(q *etcdclusterv1alpha1.EtcdCluster, status *etcdclusterv1alpha1.EtcdClusterStatus) {
	if tuningEnrollmentPinned(q) {
		status.Tuning.Enrollment = q.Status.Tuning.Enrollment
	}
}

// quorumProbe is the etcd surface the update engine reads: membership
// and per-endpoint status. *clientv3.Client satisfies it; tests inject a
// fake so the roll and its gate run without a live quorum.
type quorumProbe interface {
	clientv3.Cluster
	Status(ctx context.Context, endpoint string) (*clientv3.StatusResponse, error)
	Close() error
}

// gateCadence bounds one member's health gate: the reconciler's fields
// when set (tests shrink them so a failing gate returns quickly), the
// package defaults otherwise. The timeout is also the in-place step's
// deadline (stepDeadlinePassed); the replacement gate requeues at the interval.
func (r *EtcdClusterReconciler) gateCadence() (timeout, interval time.Duration) {
	if r.updateGateTimeout != 0 {
		timeout = r.updateGateTimeout
	} else {
		timeout = updateGateTimeout
	}
	if r.updateGateInterval > 0 {
		interval = r.updateGateInterval
	} else {
		interval = updateGateInterval
	}
	return timeout, interval
}

// rollInPlace moves the quorum to spec.image through data-retaining member
// replacement (#42 ND2), one step per reconcile pass (#43, ADR-0044): the
// quorum probe is built from this pass's placements and the step machine
// acts on at most one member. done reports that every member is on the
// target image and was gated in this pass, which is the only point at which
// the caller may advance the applied state; why is the classification's
// reason, quoted in the Updating condition.
func (r *EtcdClusterReconciler) rollInPlace(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, why string) (bool, error) {

	cli, err := r.updateProbeFor(ctx, q, placementEndpoints(placements))
	if err != nil {
		return false, err
	}
	defer func() { _ = cli.Close() }()
	return r.rollInPlaceStep(ctx, q, cli, placements, why)
}

// rollInPlaceStep is the in-place roll as a stateless step machine
// (ADR-0044 D1, D2), against an explicit quorum probe so it runs without a
// live etcd. Its state is the objects: nothing is remembered between passes
// and a restarted operator continues from what it reads.
//
// It is reached only in a pass where every member is MembersReady and the
// quorum QuorumHealthy, so the cluster-wide gates stand between every two
// steps. Each pass:
//
//  1. refreshes the bootstrap list of every member already on the target
//     image (idempotent) and gates it with ONE observation. A member whose
//     gate fails past its step deadline is rolled back (checkStep, V7: the
//     error ends the pass); one still within it makes the pass requeue —
//     nothing blocks the worker.
//  2. acts on the first member, leader last, that is not on the target: it
//     is replaced through retention (replaceMemberForPatch), given its ports
//     and bootstrap list (startSuccessor), and the pass requeues. This is
//     the pass's ONE action.
//
// When every member is on the target and gated in one pass the roll is done.
//
// "One member per pass" means one member ACTED ON per pass:
// replaceMemberForPatch deletes the predecessor and creates the successor
// carrying replaced-from as soon as the name is free. The step persists its
// intent on the quorum before its first destructive write (#56). When the
// finalizer is still running, recoverInPlaceIntent finishes a later pass
// before the projection, which would
// otherwise recreate the Member as a plain shell without replaced-from and
// let the join-wipe delete the retained WAL as stale.
//
// Membership is never mutated and a successor's peer port is not re-adopted
// here: the next pass's lag repair does that before membership and
// projection, with fresh ports (readvertise.go).
func (r *EtcdClusterReconciler) rollInPlaceStep(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, placements []memberPlacement, why string) (bool, error) {

	// The canonical effective target (#15): the step's successors carry
	// the target image AND configuration, so a same-image tuning edit, an
	// image+config edit and the recovery of an interrupted step all
	// converge on one target.
	targetConfig, err := effectiveTargetOf(q)
	if err != nil {
		return false, err
	}
	// Invariance baseline: the member set must not change under the pass.
	baseline, err := memberIDs(ctx, cli)
	if err != nil {
		return false, err
	}
	order := orderLeaderLast(settledPlacements(placements), leaderName(ctx, cli))

	// Every settled member is read once: the walk, the step's ordinal and the
	// MemberUpdated bookkeeping all use the same objects.
	type rolled struct {
		p      memberPlacement
		remote client.Client
		qm     memberv1alpha1.Member
	}
	members := make([]rolled, 0, len(order))
	for _, p := range order {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return false, err
		}
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: p.Member}, &qm); err != nil {
			if apierrors.IsNotFound(err) {
				r.rolling(ctx, q, why, "waiting for member %s to be projected", p.Member)
				return false, nil // not projected: the projection phase owns it
			}
			return false, fmt.Errorf("reading Member %s: %w", p.Member, err)
		}
		members = append(members, rolled{p: p, remote: remote, qm: qm})
	}

	// The most recent step's successor: the newest replaced-from Member of
	// ANY image. When that one is a rollback's successor (on the applied
	// image) the retry that follows announces nothing, so a member is never
	// announced twice by a roll that was rolled back and retried.
	// creationTimestamp has one-second granularity, so steps taken within
	// the same second tie: the member later in the walk order, the one the
	// roll acted on last, wins.
	var last *memberv1alpha1.Member
	for i := range members {
		if replacedFrom(&members[i].qm) &&
			(last == nil || !members[i].qm.CreationTimestamp.Before(&last.CreationTimestamp)) {
			last = &members[i].qm
		}
	}

	// 1 — every member already on the target image is gated before anything
	// moves, wherever it sits in the leader-last order: a step never starts
	// while a member of the roll is ungated (#27).
	atTarget := 0
	for i := range members {
		m := &members[i]
		if !memberAtTarget(&m.qm, q.Spec.Image, targetConfig) {
			continue
		}
		atTarget++
		// ND2: the successor restarts on retained data, and etcd validates
		// the bootstrap list's member set against the membership restored
		// from that data — a list left from the member's join time names
		// members later replacements retired (observed live: act A4's
		// successor crash-looped on "member count is unequal"). The list is
		// refreshed from the live membership for a member replaced in an
		// earlier pass and for one whose list never settled.
		if err := r.refreshBootstrapList(ctx, q, cli, m.remote, m.p); err != nil {
			return false, err
		}
		ok, unmet, err := r.checkStep(ctx, q, cli, m.remote, placements, m.p, &m.qm, baseline)
		if err != nil {
			return false, err
		}
		if !ok {
			r.rolling(ctx, q, why, "waiting for member %s: %s (%d/%d)", m.p.Member, unmet, atTarget, len(members))
			return false, nil
		}
	}

	// 2 — the one action of the pass.
	for i := range members {
		m := &members[i]
		if memberAtTarget(&m.qm, q.Spec.Image, targetConfig) {
			continue
		}
		r.memberUpdated(q, last, targetConfig)
		r.record(q, "Normal", "MemberUpdating", fmt.Sprintf("Updating member %s to %s", m.p.Member, q.Spec.Image))
		if err := r.replaceMemberForPatchJudged(ctx, q, m.remote, m.p.DataPlane, m.p.Member,
			q.Spec.Image, targetConfig, m.qm.UID); err != nil {
			if errors.Is(err, errInPlaceDeleteWaiting) {
				r.rolling(ctx, q, why, "waiting for member %s to finish deletion", m.p.Member)
			}
			return false, fmt.Errorf("replacing Member %s: %w", m.p.Member, err)
		}
		r.startSuccessor(ctx, q, cli, m.remote, m.p)
		r.rolling(ctx, q, why, "updating member %s (%d/%d)", m.p.Member, atTarget+1, len(members))
		return false, nil
	}

	r.memberUpdated(q, last, targetConfig)
	return true, nil
}

// replacedFrom reports that the Member is the successor of an in-place step.
func replacedFrom(qm *memberv1alpha1.Member) bool {
	_, ok := qm.Annotations[memberv1alpha1.AnnotationReplacedFrom]
	return ok
}

// memberUpdated records MemberUpdated for the member the previous step
// replaced, now that a pass has found its gate satisfied (every member on
// the target image was gated before the walk got here). Emitted by the pass
// that acts on the next member, or that completes the roll, it names each
// member once per roll; last is nil on the roll's first step, and is not on
// the target when the previous step was rolled back. target is the roll's
// effective configuration (#15).
func (r *EtcdClusterReconciler) memberUpdated(q *etcdclusterv1alpha1.EtcdCluster, last *memberv1alpha1.Member,
	targetConfig *memberv1alpha1.MemberEffectiveConfig) {

	if last != nil && memberAtTarget(last, q.Spec.Image, targetConfig) {
		r.record(q, "Normal", "MemberUpdated", fmt.Sprintf("Member %s is healthy on %s", last.Name, q.Spec.Image))
	}
}

// rolling reports the in-place roll's progress: Updating=True/InPlaceRolling
// naming where the step is.
func (r *EtcdClusterReconciler) rolling(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	why, format string, args ...any) {

	setCondition(ctx, r, q, conditionUpdating, metav1.ConditionTrue, "InPlaceRolling",
		fmt.Sprintf("Rolling members from %s to %s in place: %s; %s",
			q.Status.AppliedImage, q.Spec.Image, why, fmt.Sprintf(format, args...)))
}

// orderLeaderLast returns the placements in roll order: non-leaders in
// placement order first, then the leader, identified by member name (no
// endpoint matching: an endpoint snapshot goes stale the moment a roll
// moves a NodePort). An empty leader name (no leader found) keeps the
// placement order.
func orderLeaderLast(placements []memberPlacement, leader string) []memberPlacement {
	order := make([]memberPlacement, 0, len(placements))
	for _, p := range placements {
		if leader == "" || p.Member != leader {
			order = append(order, p)
		}
	}
	for _, p := range placements {
		if leader != "" && p.Member == leader {
			order = append(order, p)
		}
	}
	return order
}

// rollInProgress reports that an in-place roll may be under way: the spec
// state is not the applied one — image, or effective configuration (#15) —
// and there is an applied image to return to, or a settled member is the
// unresolved successor of an in-place step (#15 RC). The step's durable
// evidence — a replaced-from successor away from the applied state —
// outranks the declaration: a spec reverted to the applied state mid-step
// leaves the step in flight, visible to the watchdog, the maintenance hold
// and the failure response, so readiness gating can never preempt its
// recovery.
func rollInProgress(q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement) bool {
	for _, p := range placements {
		if p.StepUnresolved {
			return true
		}
	}
	if q.Status.AppliedImage == "" {
		return false
	}
	if q.Spec.Image != q.Status.AppliedImage {
		return true
	}
	target, err := effectiveTargetOf(q)
	if err != nil {
		return true // an unresolvable policy is watched, never acted on
	}
	return !tuning.Equal(q.Status.Tuning.AppliedConfig, tuning.AppliedOf(target))
}

// reconcileInPlaceHook is the in-place roll's pre-gate hook (ADR-0044 D5).
// It runs right after reconcileAddresses and before membership,
// projection and the MembersStarting early return, because under one
// member per pass the pass that creates a successor and the passes that
// must look after it are different passes, and the update phase is not
// reached until every member is ready and the quorum healthy:
//
//   - Recovery (#50): every settled member that exists, is a voter in raft
//     and has an empty bootstrap list gets it refreshed from the live
//     membership. Its pod waits for those flags, so nothing else would ever
//     start it. Not limited to in-place successors.
//   - Watchdog: a member past its step deadline whose gate does not hold is
//     rolled back (rollbackStep), which ends the pass with the error. This
//     is what makes a successor that never turns ready recoverable. A
//     single voter's quorum that cannot be listed is no exception (#15 RC):
//     the lone voter's own persisted step deadline and its endpoint's
//     answer decide (watchdogWithoutMemberList), never a wait on a
//     MemberList a dead lone voter can never serve.
//
// A quorum that cannot be reached — no member has published an endpoint, no
// client, no member list — skips the hook silently, as reconcileAddresses
// does: the health gate reports real outages. A single voter's in-place
// successor is the exception: its quorum cannot answer while it is down, so
// its list is written offline first (refreshLoneVoterOffline). The checks
// that need no etcd read run first, so a steady quorum never builds a probe.
//
// The hook runs before the pass resolves a pending drift restart (#68), so
// it splits on what it writes. The bootstrap-list repair only lets a
// waiting pod start — it deletes nothing — and keeps running. The
// watchdog's rollback deletes and recreates a Member: while a durable
// drift-restart record stands — readable or not — it is a second
// disruption beside an unproven one, so it does not start; the pass that
// proves the return releases the record, and the next pass's watchdog
// judges the stalled step afresh.
func (r *EtcdClusterReconciler) reconcileInPlaceHook(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement) error {

	decision := decideWorkflow(workflowFactsFor(q, workflowInPlaceHook))
	allowRollback := decision.op == workflowOpInPlaceIntent
	log := logf.FromContext(ctx)
	if err := r.refreshLoneVoterOffline(ctx, q, placements); err != nil {
		return err
	}
	watch := allowRollback && rollInProgress(q, placements) && !successorInFlight(placements)
	needsList := false
	for _, p := range settledPlacements(placements) {
		needsList = needsList || (p.Exists && !p.Bootstrapped)
	}
	if !needsList && !watch {
		return nil
	}

	// A lone voter's stalled step with no endpoint to prove health with
	// (#15 CY): the durable record — the successor's own age against the
	// gate budget and the replaced-from annotation — judges the step
	// BEFORE any endpoint is required. Nothing can answer for a lone
	// voter whose Service has not published a client NodePort yet, so
	// waiting for a probe would strand the quorum behind a step that can
	// never be observed; the recovery is the same data-retaining
	// rollback the online watchdog takes, judged without a client and
	// with the policy floors intact (gateRollbackSpec), and the
	// successor's bootstrap list is written offline by the next pass
	// (refreshLoneVoterOffline).
	if allowRollback {
		if err := r.watchdogLoneVoterNoEndpoint(ctx, q, placements); err != nil {
			logWorkflowDecision(ctx, decision)
			return err
		}
	}

	endpoints := passEndpoints(placements)
	if r.buildQuorumProbe == nil && len(endpoints) == 0 {
		log.V(1).Info("No member has published a client endpoint; skipping in-place roll recovery")
		return nil
	}
	cli, err := r.updateProbeFor(ctx, q, endpoints)
	if err != nil {
		log.V(1).Info("Quorum client unavailable; skipping in-place roll recovery", "error", err)
		return nil
	}
	defer func() { _ = cli.Close() }()
	cctx, cancel := etcdCallCtx(ctx)
	ml, err := cli.MemberList(cctx)
	cancel()
	if err != nil {
		// A quorum whose member list is unavailable is not a pass with
		// nothing to do (#15 RC): a single voter's stalled step is judged
		// by its own persisted deadline and its endpoint's answer — never
		// by waiting on a MemberList a dead lone voter can never serve.
		log.V(1).Info("Member list unavailable; judging the watchdog without it", "error", err)
		ml = nil
	}

	if ml != nil {
		for i := range placements {
			p := &placements[i]
			if p.Retiring || p.SuccessorOf != "" || !p.Exists || p.Bootstrapped {
				continue
			}
			if m := memberByName(ml.Members, p.Member); m == nil || m.IsLearner {
				continue // not a voter yet: the membership engine owns its list
			}
			remote, err := r.dataplaneClient(ctx, p.DataPlane)
			if err != nil {
				return err
			}
			if err := r.refreshBootstrapList(ctx, q, cli, remote, *p); err != nil {
				return err
			}
			// The rest of this pass must not take the member for a founder
			// (projectMembers) now that it holds a list.
			p.Bootstrapped = true
		}
	}

	if !watch {
		return nil
	}
	if ml == nil {
		err = r.watchdogWithoutMemberList(ctx, q, cli, placements)
	} else {
		err = r.watchdogStalledSteps(ctx, q, cli, placements, ml.Members)
	}
	if err != nil {
		logWorkflowDecision(ctx, decision)
	}
	return err
}

// reasonStepAmbiguous is reported when members look like a stalled in-place
// step but no durable evidence uniquely identifies the current step's
// successor (#15): several candidates with no recorded step to pick from, a
// recorded step no candidate belongs to, or an unreadable step record. The
// watchdog touches nothing and names the members — a rollback that cannot
// name the exact successor it judged is a guess, and the watchdog never
// guesses, least of all from elapsed time alone.
const reasonStepAmbiguous = "StepIdentityAmbiguous"

// reportStepAmbiguous makes the watchdog's refusal durable (#15): the
// Warning Event names the members, and Updating reads
// False/StepIdentityAmbiguous with the same message, so the stall stays
// observable after the Event expires and across restarts. Nothing is
// rolled back. The condition clears when the evidence comes back: the
// stall resolves and the roll completes or the quorum converges (the
// update phase rewrites Updating), or a step record identifies exactly one
// successor and the watchdog acts on it.
func (r *EtcdClusterReconciler) reportStepAmbiguous(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster, msg string) {
	msg += "; the quorum holds until the stalled member recovers or a step record identifies exactly one successor, and then proceeds on that fresh evidence"
	r.record(q, "Warning", reasonStepAmbiguous, msg)
	setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, reasonStepAmbiguous, msg)
}

// watchdogStalledSteps rolls back the current failed in-place step (ADR-0044
// D5, #15 CY): every settled member past its step deadline is judged on its
// OWN step — the durable record of the step it was created carrying, its own
// Member spec — never against the current declaration, which a spec reverted
// or re-targeted mid-roll has moved under a step that already completed. A
// successor healthy on its own step — ready, reporting the image it was
// created on, proving the configuration it runs, a voter in the raft list —
// is a COMPLETED step, and the watchdog never touches it; the ordinary roll
// converges it. Only a successor failing its own step is the current failed
// step — and only the one the recorded current step identifies (#15):
// absence of fresh applied-config proof alone can look like a stall on a
// previous step's healthy successor, so the rollback is bound to the exact
// successor the step recorded, and a stall that no recorded step owns — or
// that several unrecorded candidates could each own — is reported, never
// acted on. A quorum that carries no step record (a step begun before the
// record existed) falls back to uniqueness: one candidate is the only active
// evidence there is, and two are none.
func (r *EtcdClusterReconciler) watchdogStalledSteps(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, placements []memberPlacement, members []*etcdserverpb.Member) error {

	baseline := memberIDsOf(members)
	timeout, _ := r.gateCadence()
	now := time.Now()

	// The candidates: settled members past their step deadline that are
	// stalled on their own step. A prior completed step's successor that can
	// prove itself is not one; one that cannot is — only the ownership check
	// below decides whether it may be touched.
	type stalledStep struct {
		p      memberPlacement
		qm     memberv1alpha1.Member
		remote client.Client
	}
	candidates := make([]stalledStep, 0, 2)
	names := make([]string, 0, 2)
	for _, p := range settledPlacements(placements) {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return err
		}
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: p.Member}, &qm); err != nil {
			if apierrors.IsNotFound(err) {
				continue // not projected: the projection phase owns it
			}
			return fmt.Errorf("reading Member %s: %w", p.Member, err)
		}
		if !stepDeadlinePassed(q, &qm, now, timeout) {
			continue
		}
		if !stepSuccessorStalled(&qm, memberByName(members, p.Member), members) {
			continue
		}
		candidates = append(candidates, stalledStep{p: p, qm: qm, remote: remote})
		names = append(names, p.Member)
	}
	if len(candidates) == 0 {
		return nil
	}

	// The current step's durable anchor (#15): the recorded successor the
	// rollback may act on — exactly the member the step created, never a
	// previous step's successor that merely lacks fresh proof.
	step, recorded, err := parseInPlaceStep(q)
	if err != nil {
		r.reportStepAmbiguous(ctx, q, fmt.Sprintf(
			"Members %s are past their step deadline and stalled, but the quorum's in-place step record is unreadable (%v); nothing is rolled back",
			strings.Join(names, ", "), err))
		return nil
	}
	var owned *stalledStep
	if recorded {
		for i := range candidates {
			if stepOwns(step, &candidates[i].qm) {
				owned = &candidates[i]
			}
		}
		if owned == nil {
			r.reportStepAmbiguous(ctx, q, fmt.Sprintf(
				"Members %s are past their step deadline and stalled, but none is the successor the recorded in-place step of member %s identifies; nothing is rolled back",
				strings.Join(names, ", "), step.Member))
			return nil
		}
	} else if len(candidates) > 1 {
		// No recorded step, several possible antecedents: no unique active
		// evidence, no destructive rollback (#15).
		r.reportStepAmbiguous(ctx, q, fmt.Sprintf(
			"Members %s are all past their step deadline and stalled, and no recorded in-place step identifies the current one; nothing is rolled back",
			strings.Join(names, ", ")))
		return nil
	} else {
		owned = &candidates[0]
	}
	if _, _, err := r.checkStep(ctx, q, cli, owned.remote, placements, owned.p, &owned.qm, baseline); err != nil {
		return err
	}
	return nil
}

// watchdogLoneVoterNoEndpoint recovers a single-voter quorum's stalled
// in-place step when no endpoint exists to prove health with (#15 CY):
// a lone voter whose successor never published a client NodePort cannot
// answer any probe, so the pass would otherwise skip the hook silently
// and the quorum would wait forever on a step nothing can observe. The
// durable evidence decides: the successor carries the replaced-from
// record of the step, is past its step deadline, and this pass has no
// endpoint that could answer for it — so no positive health evidence
// can exist and the step is stalled. The recovery is the same
// data-retaining rollback the online watchdog takes, with no quorum
// client (none can be built) and the policy floors intact: the
// rollback's own spec is gated first (gateRollbackSpec), so restoring
// the applied state never lowers a quota or a TLS floor below what the
// live member runs, and an unsafe rollback freezes the member instead.
// A quorum that does have an endpoint is the online paths' — this
// recovery never fires for it.
func (r *EtcdClusterReconciler) watchdogLoneVoterNoEndpoint(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement) error {

	if q.Spec.Members != 1 || successorInFlight(placements) {
		return nil
	}
	// The rollback deletes and recreates a Member: never beside a pending
	// drift restart (#68), exactly as the online watchdog is held. Holding
	// returns nil so the pass reaches the drift resolution, which proves
	// and releases the record; the next pass judges the step afresh. An
	// error here would end the pass before that resolution and strand it.
	if driftRestartPending(q) {
		return nil
	}
	settled := settledPlacements(placements)
	if len(settled) != 1 {
		return nil
	}
	p := settled[0]
	if p.Unreachable {
		return nil // an unreachable plane is the health gate's to report
	}
	if p.adopted() && p.ClientNodePort != 0 {
		return nil // an endpoint exists: the online watchdog paths own it
	}
	remote, err := r.dataplaneClient(ctx, p.DataPlane)
	if err != nil {
		return err
	}
	var qm memberv1alpha1.Member
	if err := remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: p.Member}, &qm); err != nil {
		if apierrors.IsNotFound(err) {
			return nil // not projected: the projection phase owns it
		}
		return fmt.Errorf("reading Member %s: %w", p.Member, err)
	}
	timeout, _ := r.gateCadence()
	if !stepDeadlinePassed(q, &qm, time.Now(), timeout) {
		return nil
	}
	why := fmt.Sprintf(
		"the lone voter's successor %s is past its step deadline and has no advertised endpoint; nothing can answer for it, so the step never proved itself healthy",
		p.Member)
	if r.stepUnattributable(ctx, q, &qm, why) {
		return nil // a stalled successor no recorded step owns is reported, never rolled back (#15)
	}
	return r.rollbackStep(ctx, q, nil, remote, placements, p, qm.UID, why)
}

// stepUnattributable reports whether a stalled successor may NOT be rolled
// back because the durable evidence does not tie it to the current step
// (#15): a quorum that carries no step record is the legacy path — the
// successor stands on its own durable evidence — but one whose record is
// unreadable, or names another step's successor, owns no rollback at all.
// The reason is reported; the caller touches nothing.
func (r *EtcdClusterReconciler) stepUnattributable(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	qm *memberv1alpha1.Member, why string) bool {

	step, recorded, err := parseInPlaceStep(q)
	if err != nil {
		r.reportStepAmbiguous(ctx, q, fmt.Sprintf(
			"%s, but the quorum's in-place step record is unreadable (%v); nothing is rolled back", why, err))
		return true
	}
	if recorded && !stepOwns(step, qm) {
		r.reportStepAmbiguous(ctx, q, fmt.Sprintf(
			"%s, but it is not the successor the recorded in-place step of member %s identifies; nothing is rolled back",
			why, step.Member))
		return true
	}
	return false
}

// watchdogWithoutMemberList judges a single-voter quorum's stalled step
// when the membership cannot be listed (#15 RC): a dead lone voter takes
// the MemberList with it, so the watchdog would wait forever on a call
// that can never answer. The successor's own persisted step deadline —
// its creationTimestamp against the gate budget, both durable — and the
// lone voter's endpoint decide: an endpoint that still answers is a
// healthy quorum whose listing is transiently unavailable and nothing is
// done; a silent successor past its deadline is rolled back on the same
// data-retaining path the online watchdog takes. No membership action is
// taken and no data is wiped: the rollback restarts the member on the
// retained data, and the successor's bootstrap list is written offline
// (refreshLoneVoterOffline) on the next pass.
func (r *EtcdClusterReconciler) watchdogWithoutMemberList(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, cli quorumProbe, placements []memberPlacement) error {

	if q.Spec.Members != 1 {
		return nil // a multi-voter quorum can always be listed when healthy
	}
	settled := settledPlacements(placements)
	if len(settled) != 1 {
		return nil
	}
	p := settled[0]
	remote, err := r.dataplaneClient(ctx, p.DataPlane)
	if err != nil {
		return err
	}
	var qm memberv1alpha1.Member
	if err := remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: p.Member}, &qm); err != nil {
		if apierrors.IsNotFound(err) {
			return nil // not projected: the projection phase owns it
		}
		return fmt.Errorf("reading Member %s: %w", p.Member, err)
	}
	timeout, _ := r.gateCadence()
	if !stepDeadlinePassed(q, &qm, time.Now(), timeout) {
		return nil
	}
	// Positive health first: an endpoint that answers is not a stalled
	// quorum, whatever the member list said.
	if p.adopted() && p.ClientNodePort != 0 {
		cctx, cancel := etcdCallCtx(ctx)
		_, err := cli.Status(cctx, memberEndpoint(p))
		cancel()
		if err == nil {
			return nil
		}
	}
	why := fmt.Sprintf(
		"the quorum cannot be listed while the lone voter is down; the successor %s is past its step deadline and its endpoint does not answer", p.Member)
	if r.stepUnattributable(ctx, q, &qm, why) {
		return nil // a stalled successor no recorded step owns is reported, never rolled back (#15)
	}
	return r.rollbackStep(ctx, q, cli, remote, placements, p, qm.UID, why)
}

// refreshLoneVoterOffline writes the bootstrap list of a single-voter
// quorum's in-place successor without asking etcd (#56). The successor's
// pod waits for its bootstrap flags, and with the lone voter down nothing
// answers a member list — so the online refresh (refreshBootstrapList) can
// never run, and a member in state existing is no founder to projection
// either (projectMembers): without this the quorum would wait forever. A
// lone voter's live membership is itself, so its list is its own entry at
// its advertised address and published peer port; the state it carries is
// kept. Only a replaced-from successor whose list is empty qualifies: a
// fresh single-member bootstrap is projection's, and a three-member quorum
// can always be asked.
func (r *EtcdClusterReconciler) refreshLoneVoterOffline(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement) error {

	if q.Spec.Members != 1 || successorInFlight(placements) || len(settledPlacements(placements)) != 1 {
		return nil
	}
	idx := slices.IndexFunc(placements, func(p memberPlacement) bool { return !p.Retiring && p.SuccessorOf == "" })
	p := &placements[idx]
	if !p.Exists || p.Bootstrapped || !p.adopted() || p.PeerNodePort == 0 {
		return nil
	}
	remote, err := r.dataplaneClient(ctx, p.DataPlane)
	if err != nil {
		return err
	}
	var qm memberv1alpha1.Member
	if err := remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: p.Member}, &qm); err != nil {
		if apierrors.IsNotFound(err) {
			return nil // not projected: the projection phase owns it
		}
		return fmt.Errorf("reading Member %s: %w", p.Member, err)
	}
	if !replacedFrom(&qm) || len(qm.Spec.InitialCluster) > 0 {
		return nil
	}
	state := qm.Spec.InitialClusterState
	if state == "" {
		state = clusterStateNew
	}
	base := qm.DeepCopy()
	qm.Spec.InitialCluster = []memberv1alpha1.MemberPeer{{Name: p.Member, PeerURL: memberPeerURL(*p)}}
	qm.Spec.InitialClusterState = state
	if err := remote.Patch(ctx, &qm, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("writing the bootstrap list of single voter %s: %w", p.Member, err)
	}
	// The rest of this pass must not take the member for a founder.
	p.Bootstrapped = true
	r.record(q, "Normal", "MemberBootstrapRefreshed", fmt.Sprintf(
		"Member %s's bootstrap list names the live membership (1 member, written offline: a lone voter cannot be listed while it is down)",
		p.Member))
	return nil
}

// checkStep observes the gate of a member the roll has already moved to the
// target image, once, and rolls the member back when the gate does not hold
// and its step deadline has passed. ok reports that the gate holds; a
// non-nil error is the rollback (or its failure) and ends the pass. Both
// the watchdog and the update phase decide through it, so a stalled step is
// judged by one rule. The rollback is bound to the exact object the caller
// judged — its UID is the precondition the destructive write carries (#15)
// — and a gate that holds completes the step's record: the successor proved
// itself, and a later stall is the member's, never a step's.
func (r *EtcdClusterReconciler) checkStep(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, remote client.Client, placements []memberPlacement, p memberPlacement,
	qm *memberv1alpha1.Member, baseline []uint64) (ok bool, why string, err error) {

	ok, why = r.gateObserve(ctx, q, cli, remote, p, baseline, q.Spec.Image)
	if ok {
		r.clearCompletedStep(ctx, q, qm)
		return true, "", nil
	}
	timeout, _ := r.gateCadence()
	if stepDeadlinePassed(q, qm, time.Now(), timeout) {
		if driftRestartPending(q) {
			// The rollback replaces a Member: never beside a drift restart
			// whose return is unproven (#68). The step is judged again
			// once the record is released.
			return false, why + "; its rollback waits behind the pending drift restart", nil
		}
		return false, why, r.rollbackStep(ctx, q, cli, remote, placements, p, qm.UID, why)
	}
	return false, why, nil
}

// clearCompletedStep drops the current-step record once the step's successor
// has proved its gate (#15): the record exists to bind a rollback to the
// exact successor while the step is in flight; once the successor is gated,
// the step is completed, and the next step's record — written with its own
// intent — replaces whatever remains. A record the gate did not match, or a
// clear that fails, is logged and left for the next pass: never an error
// the roll would fail on.
func (r *EtcdClusterReconciler) clearCompletedStep(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	qm *memberv1alpha1.Member) {

	step, recorded, err := parseInPlaceStep(q)
	if err != nil || !recorded || !stepOwns(step, qm) {
		return
	}
	if err := r.clearInPlaceStep(ctx, q); err != nil {
		logf.FromContext(ctx).Error(err,
			"Failed to clear the completed in-place step record; the next pass clears it", "member", step.Member)
	}
}

// errRollbackUnsafe marks the error a refused rollback returns (#15 RC):
// the pass ends like any failed health gate, but the reason must survive
// the caller's own HealthGateFailed write — the freeze is its own verdict.
var errRollbackUnsafe = errors.New("the rollback is refused")

// errRollbackUnproven marks a pinned rollback refused for want of its own
// evidence (#15): no step record, no recorded binding proof, a successor
// UID the record does not name, or a quorum, plane, workload, pin, zone or
// storage that no longer matches what the forward step proved. Nothing is
// written; the watchdog re-judges every pass and proceeds once the
// evidence stands.
var errRollbackUnproven = errors.New("the rollback's evidence does not stand")

// reasonRollbackUnproven is the Updating reason (and Warning event) of a
// rollback refused by errRollbackUnproven.
const reasonRollbackUnproven = "RollbackUnproven"

// stepAuthority names what an in-place replacement is authorized by (#15).
// The forward step and the rollback act on different objects and prove
// different things, so each carries its own evidence:
//
//   - stepForward replaces a SERVING predecessor: its own standing, pinned
//     render is observed (verifyRetainedRenderer) and captured as the
//     step's durable binding proof before the first destructive write;
//   - stepRollback replaces the failed successor of the RECORDED step: a
//     successor that never scheduled has no binding to observe, so the
//     rollback is bound to the step record — the exact successor UID and the
//     binding the forward step captured — matched against the live quorum,
//     plane, pin, workload and storage (verifyRollbackAuthority). It never
//     requires the failed successor to have run.
type stepAuthority int

const (
	stepForward stepAuthority = iota
	stepRollback
)

// rollbackStep reverts a stalled in-place step (ND6, ADR-0040 V7): the
// member is replaced back to status.appliedImage through the same
// retention path, its successor is given its ports and bootstrap list, the
// rollback is recorded, Updating reads False/HealthGateFailed naming the
// member, and the error is returned so controller-runtime backs the quorum
// off. The rolled-back member is not gated here: later passes reach it like
// any member, and the roll retries only once it is ready and the quorum
// healthy again. Patch-level rollback is measured safe; a version-line
// crossing never gets here — the classifier routes it to replacement.
//
// The ACTUAL SUCCESSOR SPEC the rollback would run is gated first, before
// any recovery intent is constructed (#15 RC): restoring the applied state
// must never lower the quota, the minimum TLS version or broaden the
// explicit TLS 1.2 suite set below what the quorum's voters already run —
// a partially rolled peer's stronger settings included — and a successor
// configuration the member contract no longer supports never reaches a
// plane. An unsafe rollback is refused with a durable condition and takes
// no action at all: the member freezes on its target until the spec or
// the members change.
//
// judged is the UID of the Member the pass observed and judged (#15): the
// replacement is refused unless the live object is still that one — a
// same-name replacement is not the member the watchdog or the gate judged,
// and the delete carries the UID as a precondition so nothing under the
// name is destroyed twice or by mistake.
func (r *EtcdClusterReconciler) rollbackStep(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, remote client.Client, placements []memberPlacement, p memberPlacement,
	judged types.UID, why string) error {

	member := p.Member
	from := q.Status.AppliedImage
	if from == "" {
		return fmt.Errorf("cannot roll member %s back: no applied image is recorded", member)
	}
	// The rollback restores the APPLIED configuration alongside the
	// applied image (#15): a secure setting is never silently rolled back
	// to anything else — it comes back exactly as it ran.
	fromConfig := tuning.MemberConfigOf(q.Status.Tuning.AppliedConfig)
	if frozen, unsafe, err := r.gateRollbackSpec(ctx, q, placements, fromConfig); err != nil || frozen {
		if err != nil {
			return err
		}
		msg := fmt.Sprintf(
			"member %s cannot be rolled back to %s after a failed health gate: %s; the member freezes on %s and nothing is disturbed until the spec or the members change (currently: %s)",
			member, from, unsafe, q.Spec.Image, why)
		r.record(q, "Warning", reasonRollbackUnsafe, msg)
		setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, reasonRollbackUnsafe, msg)
		return fmt.Errorf("health gate failed for %s: %s; %w: %s", member, why, errRollbackUnsafe, unsafe)
	}
	if err := r.replaceMemberInPlace(ctx, q, remote, p.DataPlane, member, from, fromConfig, judged, stepRollback); err != nil {
		if errors.Is(err, errRollbackUnproven) {
			// Missing or mismatched rollback evidence (#15): nothing was
			// written, the refusal is durable, and the watchdog re-judges
			// the step on every pass — the rollback proceeds the moment the
			// evidence stands, so the stalled member is never stranded.
			msg := fmt.Sprintf("member %s cannot be rolled back to %s yet: %v; nothing was latched, deleted or created (currently: %s)",
				member, from, err, why)
			r.record(q, "Warning", reasonRollbackUnproven, msg)
			setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, reasonRollbackUnproven, msg)
			return fmt.Errorf("health gate failed for %s: %s; %w", member, why, err)
		}
		return fmt.Errorf("rolling Member %s back to %s: %w", member, from, err)
	}
	r.startSuccessor(ctx, q, cli, remote, p)
	r.record(q, "Warning", "MemberRolledBack", fmt.Sprintf(
		"Member %s rolled back to %s after a failed health gate: %s", member, from, why))
	err := fmt.Errorf("health gate failed for %s: %s; rolled back to %s", member, why, from)
	setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, "HealthGateFailed", err.Error())
	return err
}

// gateRollbackSpec judges the successor spec a rollback would run — the
// applied image's effective configuration, or the legacy render when the
// applied state predates the contract — against the policy the quorum's
// voters already run (#15 RC). frozen reports that restoring it is unsafe;
// why names the rule. The floor is what the live settled members and the
// applied state run, so a partially rolled member's stronger quota or TLS
// policy can never be silently undone by a recovery, and the suite
// comparison is subset semantics: an explicit list carrying a suite the
// required intersection forbids is broader and refused, disjoint
// allowlists freeze for human remediation, and a TLS 1.2 explicit list
// carries over to a TLS 1.3 target cleanly.
func (r *EtcdClusterReconciler) gateRollbackSpec(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, fromConfig *memberv1alpha1.MemberEffectiveConfig) (frozen bool, why string, err error) {

	quotaFloor, tlsFl, err := r.liveTuningFloor(ctx, q, placements)
	if err != nil {
		return false, "", err
	}
	if fromConfig == nil {
		// The successor spec of a legacy rollback is the legacy render: no
		// explicit policy, the binary's 2 GiB default quota.
		restores := tuning.LegacyQuotaBytes
		if restores < quotaFloor {
			return true, fmt.Sprintf(
				"restoring the legacy render would lower the backend quota to the %d byte binary default, below the %d bytes the quorum's members run",
				restores, quotaFloor), nil
		}
		if tlsFl.loweredBy(&memberv1alpha1.MemberEffectiveConfig{}) {
			return true, fmt.Sprintf(
				"restoring the legacy render would lower the TLS policy below the minimum %s and the explicit suites %t the quorum's members run",
				tlsFl.MinVersion, tlsFl.CipherSuitesRequired), nil
		}
		return false, "", nil
	}
	if errs := effectiveconfig.Validate(fromConfig); len(errs) > 0 {
		return true, fmt.Sprintf("the applied configuration is no longer supported: %v", errs.ToAggregate()), nil
	}
	if fromConfig.BackendQuotaBytes < quotaFloor {
		return true, fmt.Sprintf(
			"the applied backend quota %d bytes is below the %d bytes the quorum's members run",
			fromConfig.BackendQuotaBytes, quotaFloor), nil
	}
	if tlsFl.inconsistent() {
		return true, "the explicit cipher-suite allowlists the quorum's members run are disjoint; align the members' TLS policies before any rollback runs", nil
	}
	if tlsFl.loweredBy(fromConfig) {
		return true, fmt.Sprintf(
			"the applied TLS policy (minimum %s, explicit suites %q) would lower protections the quorum already runs (minimum %s, required suites %q)",
			fromConfig.TLSMinVersion, fromConfig.TLSCipherSuites, tlsFl.MinVersion, tlsFl.suites), nil
	}
	return false, "", nil
}

// startSuccessor is the tail of every in-place step, run in the same pass
// as the replacement: wait, bounded, for the successor's Service to publish
// its NodePorts (the plane assigns them synchronously), then refresh its
// bootstrap list so its pod can start. Neither failing is an error: the
// next pass's lag repair re-adopts the peer port (ND2, readvertise.go) and
// the pre-gate hook refreshes a list that is still empty (#50) — a single
// voter's quorum cannot list its members while it is down at all. A nil
// cli is the no-endpoint lone-voter recovery (#15 CY): no client can be
// built, so the successor's list is left to the next pass's offline
// refresh (refreshLoneVoterOffline) instead of a probe nothing could
// answer.
func (r *EtcdClusterReconciler) startSuccessor(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, remote client.Client, p memberPlacement) {

	log := logf.FromContext(ctx)
	key := client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: p.Member}
	if !r.awaitPeerPort(ctx, remote, key) {
		log.V(1).Info("Successor did not publish its peer NodePort in time", "member", p.Member)
	}
	if cli == nil {
		log.V(1).Info("No quorum client for the successor's bootstrap refresh; the next pass's offline refresh owns it",
			"member", p.Member)
		return
	}
	if err := r.refreshBootstrapList(ctx, q, cli, remote, p); err != nil {
		log.V(1).Info("Could not refresh the successor's bootstrap list; the next pass recovers it",
			"member", p.Member, "error", err)
	}
}

// awaitPeerPort waits, bounded by peerPortTimeout, until the Member's
// Service has published its peer NodePort and the Member carries an
// advertised address, and reports whether it did.
func (r *EtcdClusterReconciler) awaitPeerPort(ctx context.Context, remote client.Client, key client.ObjectKey) bool {
	timeout := peerPortTimeout
	if r.updatePortTimeout > 0 {
		timeout = r.updatePortTimeout
	}
	deadline := time.Now().Add(timeout)
	for {
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, key, &qm); err == nil &&
			qm.Status.PeerNodePort != 0 && qm.Spec.Advertisement.Address != "" {
			return true
		}
		wait := min(peerPortInterval, time.Until(deadline))
		if wait <= 0 {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(wait):
		}
	}
}

// verifyRetainedRenderer is the in-place step's pre-delete check (#15): a
// successor whose spec carries a pin may only take over the retained node
// when two things are PROVEN, read-only — nothing is attached, written or
// wiped on the quorum volume. First, the plane's member operator is proven
// to OBEY the pin at the retained node: the PREDECESSOR's own standing pod
// — bound to it by the renderer's member-uid annotation, scheduled on its
// adopted node — is the only such proof; the same-name successor's pod
// does not exist before its predecessor leaves and proves nothing. Second,
// when the step moves to a DIFFERENT target image or configuration, the
// destination-plane probe evidence for exactly that target — the
// preflight's, bound to the plane's resolved identity — must stand FOR
// EVERY ARCHITECTURE THE SUCCESSOR INHERITS: the successor carries the
// predecessor's pin verbatim, so it can only ever run on the pinned arch,
// and an acceptance a mixed plane's unconstrained probe gathered on another
// arch proves nothing about it. proveArchitecture supplies that proof — a
// matching acceptance, a cached constrained answer, or a probe
// hard-constrained to the pinned arch — and holds (nothing written) while
// it is pending. The proof is required whenever the target workload is not
// the one the predecessor runs: another image, or the same image under
// another effective configuration. A legacy member (no pin) is untouched:
// its step keeps the legacy render. The intent persists the qualified
// target, pin and locality in the step's durable identity (the saved
// spec), so the recovery's successor carries them unchanged.
//
// This is the FORWARD step's authority only (stepForward): it reads the
// predecessor's standing pod, which a rollback's failed successor may never
// have had. What it proved — the bound node and its architecture, the
// workload the predecessor ran, the zone, the pin and the retained storage
// (for a PVC-backed member, the claim's UID and the volume it is bound to)
// — is returned as the step's retainedBinding, persisted with the intent
// before the first destructive write: the durable proof the rollback of
// this step is bound to (verifyRollbackAuthority). A PVC-backed
// predecessor whose claim names no bound volume cannot yield that proof,
// and the step holds before any write.
func (r *EtcdClusterReconciler) verifyRetainedRenderer(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	dataPlane string, live *memberv1alpha1.Member, targetImage string,
	targetConfig *memberv1alpha1.MemberEffectiveConfig) (*retainedBinding, error) {

	pin := live.Spec.VerifiedArchitectures // the intent copies it to the successor verbatim
	if len(pin) == 0 {
		return nil, nil // a legacy member: the legacy render stands
	}
	remote, err := r.dataplaneClient(ctx, dataPlane)
	if err != nil {
		return nil, err
	}
	retargeted := targetImage != live.Spec.Image ||
		!equality.Semantic.DeepEqual(targetConfig, live.Spec.EffectiveConfig)
	if retargeted && targetConfig != nil {
		args := effectiveconfig.Resolve(targetConfig).EtcdArgs()
		for _, arch := range pin {
			if err := r.proveArchitecture(ctx, q, dataPlane, live.Spec.Zone, targetImage, args, arch); err != nil {
				return nil, fmt.Errorf(
					"the in-place step of member %s on Dataplane %s cannot be committed: the target image %s and its resolved arguments are not proven on the inherited architecture %s (%w); nothing was attached, written or wiped",
					live.Name, dataPlane, targetImage, arch, err)
			}
		}
	}
	// The predecessor's standing pod: the renderer's obedience and the
	// retained-node locality, read-only.
	obs, err := r.observeBinding(ctx, remote, live.Namespace, live, pin)
	if err != nil {
		return nil, err
	}
	planeID := r.planeIdentity(dataPlane)
	switch {
	case planeID == "" || q.UID == "":
		return nil, fmt.Errorf("%w: the in-place step of member %s on Dataplane %s cannot record its binding proof: the quorum or plane identity is unresolved; nothing was attached, written or wiped",
			errDestinationEnforcement, live.Name, dataPlane)
	case len(live.Spec.VolumeClaimTemplates) > 0 && (obs.claimUID == "" || obs.volumeName == ""):
		return nil, fmt.Errorf("%w: the data claim %s of member %s names no bound volume, so the retained storage a rollback must find again cannot be recorded; nothing was attached, written or wiped",
			errDestinationEnforcement, obs.claimName, live.Name)
	}
	return &retainedBinding{
		QuorumUID: string(q.UID), PlaneID: planeID,
		Node: obs.node, Arch: obs.arch, Zone: live.Spec.Zone, Pin: slices.Clone(pin),
		Image: live.Spec.Image, Config: live.Spec.EffectiveConfig.DeepCopy(),
		DataDir: live.Spec.DataDir, ClaimName: obs.claimName, ClaimUID: obs.claimUID, VolumeName: obs.volumeName,
	}, nil
}

// verifyRollbackAuthority is the ROLLBACK's own authority (stepRollback,
// #15): the evidence a pinned in-place step's failed successor may be
// replaced back on, read-only. It never requires that successor to have
// been scheduled or to have run — a successor Pending for want of the
// resources it raised is exactly what a rollback exists for. It requires,
// against the live objects:
//
//   - the quorum's recorded step owns the successor (name and replaced-from
//     lineage) and names its exact UID — a changed UID is another object;
//   - the step carries the binding proof its forward step captured from the
//     serving predecessor, observed under THIS quorum's UID and THIS
//     plane's resolved identity;
//   - the successor still carries that pin, and the proven node's
//     architecture is inside it;
//   - the rollback restores exactly the workload proven running there: the
//     recorded image and effective configuration are the rollback target
//     (the policy floors are gated separately, gateRollbackSpec);
//   - the zone is the recorded one, and the retained storage is the
//     recorded storage: the hostPath data dir on the recorded node, or the
//     same data claim (UID) bound to the same volume and held for this step
//     — controlled by the failed successor, or still carrying the
//     predecessor's retention marker with no owner.
//
// An unpinned member (no pin, legacy render) returns nil, nil: its
// rollback keeps the UID-judged, step-attributed path it always had. Every
// refusal wraps errRollbackUnproven and writes nothing; it lifts the pass
// the evidence stands.
func (r *EtcdClusterReconciler) verifyRollbackAuthority(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	remote client.Client, dataPlane string, live *memberv1alpha1.Member, targetImage string,
	targetConfig *memberv1alpha1.MemberEffectiveConfig) (*retainedBinding, error) {

	pin := live.Spec.VerifiedArchitectures
	if len(pin) == 0 {
		return nil, nil // an unpinned member: the legacy rollback path stands
	}
	refuse := func(format string, args ...any) (*retainedBinding, error) {
		return nil, fmt.Errorf("%w: %s", errRollbackUnproven, fmt.Sprintf(format, args...))
	}
	step, recorded, err := parseInPlaceStep(q)
	switch {
	case err != nil:
		return refuse("the in-place step record is unreadable (%v)", err)
	case !recorded:
		return refuse("no in-place step record names the pinned successor %s (UID %s)", live.Name, live.UID)
	case !stepOwns(step, live):
		return refuse("the recorded step of member %s (predecessor UID %s) does not own %s", step.Member, step.PredecessorUID, live.Name)
	case step.Binding == nil:
		return refuse("the recorded step carries no binding proof of the predecessor's render (missing proof)")
	case step.SuccessorUID == "":
		return refuse("the recorded step does not name its successor's UID yet (missing proof)")
	case step.SuccessorUID != string(live.UID):
		return refuse("the recorded step's successor is UID %s, not the live %s (changed UID)", step.SuccessorUID, live.UID)
	}
	b := step.Binding
	switch {
	case b.QuorumUID == "" || b.QuorumUID != string(q.UID):
		return refuse("the binding proof was recorded for quorum UID %q, not %q", b.QuorumUID, q.UID)
	case b.PlaneID == "" || b.PlaneID != r.planeIdentity(dataPlane):
		return refuse("the binding proof was observed on plane identity %q, not Dataplane %s's current %q",
			b.PlaneID, dataPlane, r.planeIdentity(dataPlane))
	case !slices.Equal(b.Pin, pin) || !slices.Contains(pin, b.Arch):
		return refuse("the binding proof (pin %v, node arch %q) does not cover the successor's pin %v", b.Pin, b.Arch, pin)
	case b.Image != targetImage || !equality.Semantic.DeepEqual(b.Config, targetConfig):
		return refuse("the proven workload (image %s) is not the rollback target %s and its configuration", b.Image, targetImage)
	case b.Zone != live.Spec.Zone:
		return refuse("the proven zone %q is not the successor's %q", b.Zone, live.Spec.Zone)
	}
	if len(live.Spec.VolumeClaimTemplates) == 0 {
		if b.Node == "" || b.DataDir == "" || live.Spec.Advertisement.NodeName != b.Node || live.Spec.DataDir != b.DataDir {
			return refuse("the retained hostPath storage %s on node %s is not the successor's (%s on node %s) (mismatched storage)",
				b.DataDir, b.Node, live.Spec.DataDir, live.Spec.Advertisement.NodeName)
		}
		return b, nil
	}
	claimName := live.Spec.MemberName + dataClaimSuffix
	if b.ClaimName != claimName || b.ClaimUID == "" || b.VolumeName == "" {
		return refuse("the binding proof records claim %q, not the successor's data claim %s (mismatched storage)", b.ClaimName, claimName)
	}
	var claim corev1.PersistentVolumeClaim
	if err := remote.Get(ctx, client.ObjectKey{Namespace: live.Namespace, Name: claimName}, &claim); err != nil {
		return refuse("the retained data claim %s cannot be read: %v", claimName, err)
	}
	switch {
	case string(claim.UID) != b.ClaimUID:
		return refuse("the data claim %s is UID %s, not the retained %s (mismatched storage)", claimName, claim.UID, b.ClaimUID)
	case claim.Spec.VolumeName != b.VolumeName || claim.Status.Phase != corev1.ClaimBound:
		return refuse("the data claim %s is bound to %q (%s), not the retained volume %s (mismatched storage)",
			claimName, claim.Spec.VolumeName, claim.Status.Phase, b.VolumeName)
	case !claimHeldForStep(&claim, live, step.PredecessorUID):
		return refuse("the data claim %s is held by neither the failed successor (UID %s) nor the step's retention (predecessor UID %s) (mismatched storage ownership)",
			claimName, live.UID, step.PredecessorUID)
	}
	return b, nil
}

// retainedFromUIDAnnotation is the member operator's retention marker on a
// claim its finalizer retained (#56): the UID of the Member that retained
// it. Mirrored from the member operator's published identifier.
const retainedFromUIDAnnotation = "etcd-multicluster.managed.openshift.io/retained-from-uid"

// claimHeldForStep reports whether a retained data claim is held for the
// in-place step (#15): CONTROLLED by the step's successor (the member
// operator adopted it for that exact Member — group, kind, name, UID), or
// still unowned and carrying the retention marker of the step's predecessor
// (the successor has not adopted it yet). A claim of any other ownership is
// another identity's data.
func claimHeldForStep(claim *corev1.PersistentVolumeClaim, successor *memberv1alpha1.Member, predecessorUID string) bool {
	if ref := metav1.GetControllerOf(claim); ref != nil {
		gv, err := schema.ParseGroupVersion(ref.APIVersion)
		return err == nil && gv.Group == memberv1alpha1.GroupVersion.Group && ref.Kind == memberKind &&
			ref.Name == successor.Name && successor.UID != "" && ref.UID == successor.UID
	}
	return len(claim.OwnerReferences) == 0 && predecessorUID != "" &&
		claim.Annotations[retainedFromUIDAnnotation] == predecessorUID
}

// replaceMemberForPatch replaces one member with a successor of the same
// identity on targetImage, retaining its data (ND1, ND2): the step's intent
// is persisted on the quorum, the retention latch is patched on, the member
// is deleted, and once its finalizer has released — a PVC-backed member's
// claims stripped of their owner references and annotated, a hostPath
// member's directory left on its node — the successor is created from the
// saved spec on the target image and restarts etcd on the retained data.
// spec.image is never mutated in place: member-side admission freezes it
// for the member's life, and the plane cannot verify a digest-pinned image.
// targetConfig is the effective configuration the successor carries (#15):
// the canonical target on a forward step, the applied configuration on a
// rollback. Both travel in the intent, so a crash between the delete and
// the create cannot lose them (#56). The intent's own patch also records
// the step's identity (#15) — the successor's member name and the
// predecessor UID its replaced-from annotation will carry — before the
// first destructive write, so the watchdog's rollback is always bound to
// exactly the successor the current step created.
//
// The intent goes on before anything destructive (#56): a pass that ends
// anywhere between the latch and the create — an operator restart, a lost
// API call — leaves the quorum carrying everything the next pass needs to
// finish the step (recoverInPlaceIntent), so finishing it inside this one
// call is the fast path, not what keeps the retained data safe. The
// successor is built by the one constructor the recovery uses too.
//
// A standing drift-restart record (#68) refuses the step before its intent
// or its first destructive write: every caller is gated on the record
// already, and this is the delete site's own guard.
func (r *EtcdClusterReconciler) replaceMemberForPatch(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	remote client.Client, dataPlane, member, targetImage string,
	targetConfig *memberv1alpha1.MemberEffectiveConfig) error {

	return r.replaceMemberForPatchJudged(ctx, q, remote, dataPlane, member, targetImage, targetConfig, "")
}

// replaceMemberForPatchJudged is replaceMemberForPatch bound to the exact
// object the pass judged (#15): the replacement is refused unless the live
// Member still carries the given UID — a same-name replacement that
// appeared since the read is never destroyed by a step that judged another
// object — and the delete is preconditioned on it besides. An empty judged
// is the direct, single-call form — the object this call reads is the
// object it acts on.
func (r *EtcdClusterReconciler) replaceMemberForPatchJudged(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	remote client.Client, dataPlane, member, targetImage string,
	targetConfig *memberv1alpha1.MemberEffectiveConfig, judged types.UID) error {

	return r.replaceMemberInPlace(ctx, q, remote, dataPlane, member, targetImage, targetConfig, judged, stepForward)
}

// replaceMemberInPlace is the one in-place replacement, under the explicit
// authority of the action (#15, stepAuthority): a forward step proves and
// captures the serving predecessor's binding; a rollback proves the
// recorded step's binding against the live objects instead. Everything
// after the proof — the intent, the latch, the UID-preconditioned delete
// and the successor's creation — is shared.
func (r *EtcdClusterReconciler) replaceMemberInPlace(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	remote client.Client, dataPlane, member, targetImage string,
	targetConfig *memberv1alpha1.MemberEffectiveConfig, judged types.UID, authority stepAuthority) error {

	if driftRestartPending(q) {
		return fmt.Errorf("replacing Member %s: %w", member, errDriftRestartPending)
	}
	key := client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: member}
	var live memberv1alpha1.Member
	if err := remote.Get(ctx, key, &live); err != nil {
		return fmt.Errorf("reading Member %s: %w", member, err)
	}
	// The exact object the pass judged (#15): a same-name replacement is not
	// it. The successor this step builds was decided against the object the
	// caller read; a Member that appeared since may already be the converged
	// one, or another owner's — either way this step refuses it, and the
	// replacement UID is never touched.
	if judged != "" && live.UID != judged {
		return fmt.Errorf(
			"refusing to replace Member %s: the live object carries UID %s, not the %s the pass judged; a same-name replacement is not the member this step observed",
			member, live.UID, judged)
	}
	// The pre-delete proof (#15), each action's own, before any write of
	// the step — a failed or pending proof leaves nothing behind. Forward:
	// the serving predecessor's renderer obeys the pin at the retained node
	// and the target's own evidence stands on every inherited architecture;
	// the proof is captured. Rollback: the recorded step's proof matches the
	// live quorum, plane, successor UID, pin, workload and storage; the
	// failed successor is never required to have run.
	var binding *retainedBinding
	var err error
	switch authority {
	case stepRollback:
		binding, err = r.verifyRollbackAuthority(ctx, q, remote, dataPlane, &live, targetImage, targetConfig)
	default:
		binding, err = r.verifyRetainedRenderer(ctx, q, dataPlane, &live, targetImage, targetConfig)
	}
	if err != nil {
		return err
	}
	// A successor that carries an effective configuration is the first
	// voter change of a legacy quorum's workload enrollment (#15 RC): the
	// enrollment pin goes on BEFORE the intent — a spec that clears
	// partway through the enrollment then keeps resolving the workload
	// baseline, never the legacy nil fast-path.
	if targetConfig != nil {
		if err := r.pinTuningEnrollment(ctx, q); err != nil {
			return err
		}
	}
	intent := newInPlaceIntent(dataPlane, &live, targetImage, targetConfig, r.ownerOf(ctx, q))
	// The binding proof goes on with the intent and the step record, in the
	// same patch and BEFORE the first destructive write (#15): a rollback of
	// this step needs it after the serving predecessor is gone. A rollback
	// carries its own step's proof over — the retained node and storage are
	// the same.
	intent.Binding = binding
	// A rollback replaces a failed successor that may never have run (#15):
	// its pod never re-marked the retained data, which then still carries
	// the marker of the member it replaced — the replaced-from UID the
	// failed successor carries, the very lineage the watchdog attributed it
	// by. The rollback successor carries that UID too, so the member pod's
	// data wipe keeps the retained data either way, and wipes anything else.
	if authority == stepRollback {
		intent.RetainedDataOf = live.Annotations[memberv1alpha1.AnnotationReplacedFrom]
	}
	if err := r.setInPlaceIntent(ctx, q, intent); err != nil {
		return err
	}

	// ND1: the latch goes on before the deletion, so the finalizer
	// retains the data the successor must restart on. The latch is fenced to
	// the judged object (#15): the patch carries the read's resourceVersion,
	// so the server refuses it against any other object under the name —
	// a same-name replacement included — and the one conflict retry latches
	// only a re-read that still carries the judged UID.
	if err := r.latchRetainData(ctx, remote, key, &live); err != nil {
		if errors.Is(err, errLatchTargetGone) {
			// The judged predecessor is gone or replaced before its latch
			// landed: nothing was retained for a successor, so the step
			// unwinds its OWN intent and step record — fenced to the exact
			// values it wrote — and the roll re-classifies on the next pass.
			// A rollback's own step record displaced the forward step's,
			// which names the failed successor's exact UID (#15): unwinding
			// puts that record back instead of leaving none.
			unwind := r.clearStepAndIntent
			if intent.rollback() {
				unwind = func(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) error {
					return r.abandonRollbackIntent(ctx, q, intent)
				}
			}
			if cerr := unwind(ctx, q); cerr != nil {
				logf.FromContext(ctx).Error(cerr, "Failed to unwind the in-place intent of a step whose predecessor changed; the next pass's recovery judges it",
					"member", member)
			}
		}
		// Any other failure leaves the intent and step record as written: the
		// next pass's recovery judges the still-unlatched predecessor.
		return err
	}
	// A rollback records the latch it saw land before the delete (#15): once
	// the name is empty, that record is what proves the failed successor's
	// data was retained rather than cleaned. A failed record leaves the
	// latched object standing; the next pass's recovery records it and
	// resumes the delete.
	if intent.rollback() {
		if err := r.recordRollbackLatch(ctx, q, intent, live.UID); err != nil {
			return err
		}
	}

	// The delete is preconditioned on the judged object's UID (#15): the
	// API server refuses it if a same-name replacement appeared since the
	// read, so a step never destroys an object it did not judge.
	if err := remote.Delete(ctx, &live, client.Preconditions{UID: &live.UID}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("deleting Member %s: %w", member, err)
	}
	if err := r.awaitMemberGone(ctx, remote, key); err != nil {
		return err
	}
	if r.afterInPlaceDelete != nil {
		if err := r.afterInPlaceDelete(ctx, member); err != nil {
			return err
		}
	}

	successor := successorMemberFromIntent(intent)
	if err := remote.Create(ctx, successor); err != nil {
		return fmt.Errorf("creating successor Member %s on %s: %w", member, targetImage, err)
	}
	r.record(q, "Normal", "MemberReplacedInPlace", fmt.Sprintf(
		"Member %s replaced in place on %s, data retained (predecessor UID %s)", member, targetImage, live.UID))
	// The step record names the exact successor UID the create admitted
	// (#15), while the intent still stands: a pass that ends before this
	// leaves the intent, and the recovery records the UID instead.
	if err := r.recordStepSuccessor(ctx, q, intent, successor.UID); err != nil {
		return err
	}
	// The intent is spent — the successor exists — but the step is not: the
	// step record stays until the successor's gate holds, anchoring the
	// watchdog's rollback to exactly this step (#15). A failed clear costs
	// nothing: the next pass's recovery recognizes the successor by its
	// replaced-from lineage and clears the intent as spent.
	if err := r.clearInPlaceIntent(ctx, q); err != nil {
		logf.FromContext(ctx).Error(err, "Failed to clear the spent in-place intent; the next pass clears it",
			"member", member)
	}
	return nil
}

// errLatchTargetGone marks a retention latch that found the judged
// predecessor gone, or its name held by another object, before the latch
// landed (#15): nothing was latched, and nothing may be deleted for it.
var errLatchTargetGone = errors.New("the judged Member is gone or replaced before its retention latch")

// latchRetainData sets spec.retainData on exactly the judged Member (#15).
// The merge patch carries the judged read's resourceVersion
// (MergeFromWithOptimisticLock), so the server applies it only to that
// object version: a same-name replacement — another UID, another
// resourceVersion — is never latched. On a conflict the Member is re-read
// once, and only a re-read that still carries the judged UID is latched
// (again version-locked); a vanished or replaced name returns
// errLatchTargetGone with nothing written. A latch already present on the
// judged object is left as is. live is updated to the latched object, so
// the UID-preconditioned delete that follows acts on it.
func (r *EtcdClusterReconciler) latchRetainData(ctx context.Context, remote client.Client,
	key client.ObjectKey, live *memberv1alpha1.Member) error {

	judged := live.UID
	latch := func(obj *memberv1alpha1.Member) error {
		base := obj.DeepCopy()
		obj.Spec.RetainData = true
		return remote.Patch(ctx, obj, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
	}
	if live.Spec.RetainData {
		return nil
	}
	err := latch(live)
	switch {
	case err == nil:
		return nil
	case apierrors.IsNotFound(err):
		return fmt.Errorf("%w: Member %s vanished before its latch", errLatchTargetGone, key.Name)
	case !apierrors.IsConflict(err):
		return fmt.Errorf("latching spec.retainData on Member %s: %w", key.Name, err)
	}
	var fresh memberv1alpha1.Member
	if err := remote.Get(ctx, key, &fresh); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("%w: Member %s vanished before its latch", errLatchTargetGone, key.Name)
		}
		return fmt.Errorf("re-reading Member %s: %w", key.Name, err)
	}
	if fresh.UID != judged {
		return fmt.Errorf(
			"%w: Member %s now carries UID %s, not the judged %s; the replacement is neither latched nor deleted",
			errLatchTargetGone, key.Name, fresh.UID, judged)
	}
	if !fresh.Spec.RetainData {
		if err := latch(&fresh); err != nil {
			if apierrors.IsNotFound(err) {
				return fmt.Errorf("%w: Member %s vanished before its latch", errLatchTargetGone, key.Name)
			}
			// A second conflict is not proof of a replacement: nothing was
			// latched, and the next pass's recovery judges the intent.
			return fmt.Errorf("latching spec.retainData on Member %s: %w", key.Name, err)
		}
	}
	*live = fresh
	return nil
}

// updateProbeFor is updateProbe pinned to the given endpoints: the
// update engine must not read the persisted status, whose endpoints go
// stale the moment a roll moves a member's client NodePort (an empty
// list falls back to the persisted ones).
func (r *EtcdClusterReconciler) updateProbeFor(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	endpoints []string) (quorumProbe, error) {

	if r.buildQuorumProbe != nil {
		return r.buildQuorumProbe(ctx, q)
	}
	if len(endpoints) == 0 {
		endpoints = q.Status.Endpoints
	}
	return r.quorumClientFor(ctx, q, endpoints)
}

// refreshBootstrapList rewrites one rolled member's bootstrap list from
// the live membership (#42, ND2). A member restarting on retained data
// validates the --initial-cluster member set against the membership its
// WAL restores, so the list must name exactly the live voters — a list
// saved at the member's own join time names members that later
// replacements retired, and its own entry carries a peer port that no
// Service publishes any more (observed live: update act A4's successor
// crash-looped on "member count is unequal" after the wipe-then-join
// path made the stale list load-bearing). The member's own entry is
// built from its live advertisement and Service port, the pair its own
// bootstrap flags advertise. A member whose list already matches the
// live membership is left alone; a member not in the quorum yet is the
// membership phase's, not the roll's.
func (r *EtcdClusterReconciler) refreshBootstrapList(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, remote client.Client, p memberPlacement) error {

	member := p.Member
	cctx, cancel := etcdCallCtx(ctx)
	ml, err := cli.MemberList(cctx)
	cancel()
	if err != nil {
		return fmt.Errorf("listing members to refresh %s's bootstrap list: %w", member, err)
	}
	if memberByName(ml.Members, member) == nil {
		return nil // not in the quorum: the membership phase owns its list
	}
	var qm memberv1alpha1.Member
	if err := remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: member}, &qm); err != nil {
		return fmt.Errorf("reading Member %s: %w", member, err)
	}
	want := voterPeers(ml.Members)
	for i := range want {
		if want[i].Name == member && qm.Spec.Advertisement.Address != "" && qm.Status.PeerNodePort != 0 {
			want[i].PeerURL = fmt.Sprintf("https://%s:%d", qm.Spec.Advertisement.Address, qm.Status.PeerNodePort)
		}
	}
	if equality.Semantic.DeepEqual(qm.Spec.InitialCluster, want) {
		return nil
	}
	state := qm.Spec.InitialClusterState
	if state == "" {
		state = clusterStateNew
	}
	// A merge patch of the two bootstrap fields, not a full-object update:
	// the member operator writes this Member's status on every transition
	// of the successor's churning pod, and each write moves the
	// resourceVersion an update would have to match. A lost conflict here
	// strands the successor — its pod waits on the bootstrap flags, so it
	// never turns ready, and the passes that would retry this refresh stop
	// at MembersStarting before the update phase (observed live on EKS:
	// act A4's successor waited until the suite was stopped) — which is why
	// the pre-gate hook retries it before that gate (ADR-0044 D5).
	// Everything else in the successor's spec was saved from its
	// predecessor, so the list and its state are the whole write.
	base := qm.DeepCopy()
	qm.Spec.InitialCluster = want
	qm.Spec.InitialClusterState = state
	if err := remote.Patch(ctx, &qm, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("refreshing the bootstrap list of %s: %w", member, err)
	}
	r.record(q, "Normal", "MemberBootstrapRefreshed", fmt.Sprintf(
		"Member %s's bootstrap list names the live membership (%d members)", member, len(want)))
	return nil
}

var errInPlaceDeleteWaiting = errors.New("waiting for the in-place predecessor's deletion")

// awaitMemberGone checks whether the predecessor's finalizer released the
// retained data. Recovery resumes from the intent if the name is still held.
func (r *EtcdClusterReconciler) awaitMemberGone(ctx context.Context, remote client.Client, key client.ObjectKey) error {
	var probe memberv1alpha1.Member
	err := remote.Get(ctx, key, &probe)
	switch {
	case apierrors.IsNotFound(err):
		return nil
	case err != nil:
		return fmt.Errorf("reading Member %s during deletion: %w", key.Name, err)
	default:
		return r.inPlaceDeleteWait(&probe)
	}
}

func (r *EtcdClusterReconciler) inPlaceDeleteWait(m *memberv1alpha1.Member) error {
	timeout := r.patchDeleteTimeout
	if timeout <= 0 {
		timeout = patchDeleteTimeout
	}
	if !m.DeletionTimestamp.IsZero() && time.Now().After(m.DeletionTimestamp.Add(timeout)) {
		return fmt.Errorf("member %s did not disappear within %s: its data-retention finalizer may be stuck",
			m.Name, timeout)
	}
	return errInPlaceDeleteWaiting
}

type errGateWaiting struct {
	member  string
	why     string
	requeue time.Duration
}

func (e *errGateWaiting) Error() string {
	return fmt.Sprintf("waiting for member %s: %s", e.member, e.why)
}

func (r *EtcdClusterReconciler) reportReplacementWait(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster, err error) time.Duration {
	if wait, ok := errors.AsType[*errGateWaiting](err); ok {
		r.replacing(ctx, q, "%s", wait.Error())
		return wait.requeue
	}
	return 0
}

// memberGateStarted uses the timestamp of the member the gate is judging.
// The condition anchors the wait when the member has no observed timestamp.
func memberGateStarted(q *etcdclusterv1alpha1.EtcdCluster, condition string, created metav1.Time) time.Time {
	if !created.IsZero() {
		return created.Time
	}
	if c := meta.FindStatusCondition(q.Status.Conditions, condition); c != nil {
		return c.LastTransitionTime.Time
	}
	return time.Time{}
}

// gateMember observes whether the rolled member is back and the quorum is healthy.
func (r *EtcdClusterReconciler) gateMember(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, remote client.Client, p memberPlacement,
	baseline []uint64, targetImage string) error {

	// The expected operand version is the measured version of spec.image,
	// which the roll gate has verified before any roll starts; the target
	// configuration is what the roll converges on.
	expectedVersion := q.Status.MeasuredImage.EtcdVersion
	targetConfig, err := effectiveTargetOf(q)
	if err != nil {
		return fmt.Errorf("the target effective configuration is not resolvable: %w", err)
	}
	return r.gateMemberOn(ctx, q, cli, remote, p, baseline, targetImage, expectedVersion, targetConfig)
}

// gateMemberOn is gateMember against an explicit expected version and
// effective configuration (#15 RC): the pinned step of a retargeted
// replacement gates against the target its own successor carries, with no
// version assertion.
func (r *EtcdClusterReconciler) gateMemberOn(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, remote client.Client, p memberPlacement,
	baseline []uint64, targetImage, expectedVersion string,
	targetConfig *memberv1alpha1.MemberEffectiveConfig) error {

	ok, why, created := r.gateObserveOn(ctx, q, cli, remote, p, baseline, targetImage, expectedVersion, targetConfig)
	if ok {
		return nil
	}
	timeout, interval := r.gateCadence()
	started := memberGateStarted(q, conditionUpdating, created)
	if timeout <= 0 || (!started.IsZero() && time.Now().After(started.Add(timeout))) {
		return fmt.Errorf("member %s did not become healthy on %s within %s: %s", p.Member, targetImage, timeout, why)
	}
	return &errGateWaiting{member: p.Member, why: why, requeue: interval}
}

// gateObserve is ONE observation of the member gate: it reads the member
// and the quorum once and reports whether the gate holds and, when it does
// not, why. The gate reads only observed state: the member's status
// reports the target image with a ready pod, its spec carries the target
// effective configuration (#15), its raft entry is a voting member, the
// quorum is healthy with a leader and an unchanged member
// set, and the member reports the measured operand version of the image
// it was rolled onto (#44, replacing #42's first-mover baseline): an
// image that does not deliver what the canary measured cannot pass the
// gate silently. baseline is also the membership the gate asserts: its
// length is the member count the snapshot expects, so a successor's gate
// passes the overlap membership (the settled members plus the successor,
// #42) where an in-place gate passes the pre-roll set unchanged. A read
// that fails is an unmet gate, never an error: the caller waits and looks
// again.
func (r *EtcdClusterReconciler) gateObserve(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, remote client.Client, p memberPlacement,
	baseline []uint64, targetImage string) (bool, string) {

	// The expected operand version is the measured version of spec.image,
	// which the roll gate has verified before any roll starts. Empty leaves
	// the gate to its health and readiness assertions.
	expectedVersion := q.Status.MeasuredImage.EtcdVersion
	// The target effective configuration (#15): what the roll converges
	// every member on. An unresolvable policy (the spec changed mid-roll
	// into something invalid) holds the gate rather than gating on a
	// guess.
	targetConfig, err := effectiveTargetOf(q)
	if err != nil {
		return false, fmt.Sprintf("the target effective configuration is not resolvable: %v", err)
	}
	ok, why, _ := r.gateObserveOn(ctx, q, cli, remote, p, baseline, targetImage, expectedVersion, targetConfig)
	return ok, why
}

// gateObserveOn is gateObserve against an explicit expected version and
// effective configuration (#15 RC): the pinned step of a retargeted
// replacement gates against the target its own successor carries, with no
// version assertion — the roll toward the new target re-verifies.
func (r *EtcdClusterReconciler) gateObserveOn(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, remote client.Client, p memberPlacement,
	baseline []uint64, targetImage, expectedVersion string,
	targetConfig *memberv1alpha1.MemberEffectiveConfig) (bool, string, metav1.Time) {

	var qm memberv1alpha1.Member
	if err := remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: p.Member}, &qm); err != nil {
		return false, fmt.Sprintf("the Member is not readable: %v", err), metav1.Time{}
	}
	cctx, cancel := etcdCallCtx(ctx)
	ml, err := cli.MemberList(cctx)
	cancel()
	if err != nil {
		return false, fmt.Sprintf("the quorum's members are not listable: %v", err), qm.CreationTimestamp
	}
	snap := snapshotOf(ctx, cli, len(baseline), memberListEndpoints(ml))
	if snap.MemberListErr != nil {
		return false, fmt.Sprintf("the quorum is not probeable: %v", snap.MemberListErr), qm.CreationTimestamp
	}
	// Two raft members advertising one client endpoint (#15 RC): the
	// snapshot's per-endpoint answers could be credited to either member,
	// so the gate never infers one member's health from another's answer
	// — it fails closed instead.
	if aliasedClientEndpoint(ml.Members) {
		return false, "two raft members share one client endpoint; the gate never infers one member's health from another's answer", qm.CreationTimestamp
	}
	why := gateUnmet(&qm, memberByName(ml.Members, p.Member), snap, memberIDsOf(ml.Members), baseline,
		targetImage, expectedVersion, targetConfig)
	return why == "", why, qm.CreationTimestamp
}

// aliasedClientEndpoint reports whether two members of the live raft
// membership advertise the same client URL (#15 RC): the snapshot probes
// per endpoint, so an alias would make one member's answer stand in for
// another's — the gate refuses to decide on such a membership.
func aliasedClientEndpoint(members []*etcdserverpb.Member) bool {
	seen := map[string]bool{}
	for _, m := range members {
		for _, ep := range m.ClientURLs {
			if seen[ep] {
				return true
			}
			seen[ep] = true
		}
	}
	return false
}

// gateSatisfied evaluates one observation of the member gate: true when
// gateUnmet has nothing to report.
func gateSatisfied(qm *memberv1alpha1.Member, raft *etcdserverpb.Member, snap *healthSnapshot,
	ids, baseline []uint64, targetImage, expectedVersion string,
	targetConfig *memberv1alpha1.MemberEffectiveConfig) bool {

	return gateUnmet(qm, raft, snap, ids, baseline, targetImage, expectedVersion, targetConfig) == ""
}

// whyMemberNotInRaftList and whyMemberStillLearner are the raft-fact
// refusals the update gate (gateUnmet) and the drift restart's measurement
// and return proof (drift.go) share — one wording each, so the two engines
// refuse the same raft fact the same way.
const (
	whyMemberNotInRaftList = "the member is not in the raft member list"
	whyMemberStillLearner  = "the member is still a learner"
)

// gateUnmet evaluates one observation of the member gate and returns the
// first condition that does not hold, "" when all do, in order: the
// member's status reports the target image with a ready pod; its spec
// carries the target effective configuration (#15); its raft entry exists,
// is a voting member and holds a UNIQUE Raft ID; the quorum is healthy
// with a leader and an unchanged member set; the member reports the
// expected operand version — the measured version of the image it was
// rolled onto; and, on a tuned quorum, the member PROVES the target
// configuration running: the appliedConfigHash the member operator
// reports only for the live pod of the current render (#15 RC). An empty
// expectedVersion skips the version assertion. A nil targetConfig is a
// real target — a legacy quorum's members carry no configuration — and
// matches only a member whose configuration is nil, keeping the legacy
// gate: nothing is proven about a configuration nobody carries.
func gateUnmet(qm *memberv1alpha1.Member, raft *etcdserverpb.Member, snap *healthSnapshot,
	ids, baseline []uint64, targetImage, expectedVersion string,
	targetConfig *memberv1alpha1.MemberEffectiveConfig) string {

	switch {
	case qm == nil:
		return "the Member is not readable"
	case qm.Status.Image != targetImage:
		return fmt.Sprintf("the Member reports image %s, not %s", qm.Status.Image, targetImage)
	case !equality.Semantic.DeepEqual(qm.Spec.EffectiveConfig, targetConfig):
		return "the Member does not run the target effective configuration"
	case memberReady(qm) != metav1.ConditionTrue:
		return "the member's pod is not ready"
	case raft == nil:
		return whyMemberNotInRaftList
	case raft.IsLearner:
		return whyMemberStillLearner
	case countID(ids, raft.ID) != 1:
		return "the member's Raft ID is not unique in the member list"
	case !snap.Healthy || !snap.HasLeader:
		// A gate never advances a roll on answers it cannot attribute
		// (#15 RC): the identity disagreement is named, not folded into a
		// generic unhealthy.
		if snap.IdentityErr != nil {
			return fmt.Sprintf("the quorum's endpoint answers are not consistent: %v", snap.IdentityErr)
		}
		return "the quorum is not healthy with a leader"
	case !idsEqual(ids, baseline):
		return "the member set changed"
	}
	if targetConfig != nil {
		// The RM proof (#15 RC): the member operator reports the hash only
		// for the live pod of the current render, so a stale template, a
		// recreated pod or an older member operator each fail the gate
		// here — a tuned roll never advances on a configuration nobody
		// observed running.
		if c := meta.FindStatusCondition(qm.Status.Conditions, conditionPodTemplateStale); c != nil &&
			c.Status == metav1.ConditionTrue {
			return "the member's pod does not match its current render (PodTemplateStale)"
		}
		if qm.Status.PodUID == "" {
			return "the member reports no live pod observation (podUID)"
		}
		want := effectiveconfig.Resolve(targetConfig).Identity()
		if qm.Status.AppliedConfigHash != want {
			return fmt.Sprintf(
				"the member does not prove the target configuration running (observed appliedConfigHash %q, want %q)",
				qm.Status.AppliedConfigHash, want)
		}
	}
	if expectedVersion == "" {
		return ""
	}
	got := snap.versionOfMember(raft)
	if got == "" {
		got = "no version"
	}
	if got != expectedVersion {
		return fmt.Sprintf("the member reports etcd %s, not the measured %s", got, expectedVersion)
	}
	return ""
}

// countID counts the occurrences of one Raft ID in the collected ID set.
func countID(ids []uint64, id uint64) int {
	n := 0
	for _, i := range ids {
		if i == id {
			n++
		}
	}
	return n
}

func memberIDs(ctx context.Context, cli quorumProbe) ([]uint64, error) {
	cctx, cancel := etcdCallCtx(ctx)
	ml, err := cli.MemberList(cctx)
	cancel()
	if err != nil {
		return nil, fmt.Errorf("listing members: %w", err)
	}
	return memberIDsOf(ml.Members), nil
}

// memberIDsOf renders a member list as its sorted ID set.
func memberIDsOf(members []*etcdserverpb.Member) []uint64 {
	ids := make([]uint64, 0, len(members))
	for _, m := range members {
		ids = append(ids, m.ID)
	}
	slices.Sort(ids)
	return ids
}

// memberEndpoint is the member's advertised client URL: the node IP and
// the client NodePort its Service was assigned (ADR-0030).
func memberEndpoint(p memberPlacement) string {
	return fmt.Sprintf("https://%s:%d", p.NodeIP, p.ClientNodePort)
}

func idsEqual(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
