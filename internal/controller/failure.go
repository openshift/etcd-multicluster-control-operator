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
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
)

// The automatic failure response of #24 (ADR-0052). A sustained
// single-member failure — a hostPath member whose pinned node is gone, a
// PVC-backed member whose endpoint stays dead past the re-advertise and
// volume-reattach window — is replaced automatically after the
// storage-appropriate debounce (OD-1): a same-plane successor on an
// Available plane (OD-2, reusing ADR-0040's -a/-b mechanic), which the
// update engine's successor driver takes to completion. The response
// fails CLOSED: it never acts under quorum loss (#21's floor), on a
// 1-member quorum, while another controlled change owns the members, or
// for more than one failing member at once (a correlated failure is the
// runbook's, ADR-0036 D15), and SuggestOnly turns every action into a
// report.

// The ConditionAutoReplacement reasons (#24, ADR-0052). False carries
// Idle, Disabled, Debouncing, PausedQuorumLost, SingleMemberProtected,
// CorrelatedFailure or PlaneUnavailable — or, while a drift restart is
// pending on a record whose roster was never measured and the membership
// does not answer (#68), QuorumEvidenceIncomplete; True carries Suggested
// (under SuggestOnly) or Replacing (under Enabled).
const (
	reasonAutoReplaceIdle        = "Idle"
	reasonAutoReplaceDisabled    = "Disabled"
	reasonAutoReplaceDebouncing  = "Debouncing"
	reasonAutoReplaceSuggested   = "Suggested"
	reasonAutoReplaceReplacing   = "Replacing"
	reasonPausedQuorumLost       = "PausedQuorumLost"
	reasonSingleMemberProtected  = "SingleMemberProtected"
	reasonCorrelatedFailure      = "CorrelatedFailure"
	reasonPlaneUnavailable       = "PlaneUnavailable"
	reasonAutoReplaceReplacement = "ReplacementError"
)

// failureTracker records when each failing member of each quorum was
// first seen failing (#24): the debounce is measured from that first
// observation, so a member must fail SUSTAINEDLY — one blip between two
// passes resets its streak. Keyed by quorum and member; in-memory, so an
// operator restart restarts the debounce (a conservative hiccup, never a
// lost safety: no replacement ever starts early because of it).
// Thread-safe: the reconciler's workers share one tracker. Nil-safe: a
// nil tracker holds every response in its debounce (never elgible),
// which keeps a directly-built reconciler from acting.
type failureTracker struct {
	mu        sync.Mutex
	firstSeen map[string]time.Time
	now       func() time.Time
}

func newFailureTracker() *failureTracker {
	return &failureTracker{firstSeen: map[string]time.Time{}}
}

// note records (or recalls) the member's failing streak and reports when
// it started and how long it has lasted.
func (t *failureTracker) note(q *etcdclusterv1alpha1.EtcdCluster, member string) (time.Time, time.Duration) {
	if t == nil {
		return time.Time{}, 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	if t.now != nil {
		now = t.now()
	}
	key := failureKey(q, member)
	first, ok := t.firstSeen[key]
	if !ok {
		first = now
		t.firstSeen[key] = first
	}
	return first, now.Sub(first)
}

// clear ends the member's failing streak: it answered healthy again.
func (t *failureTracker) clear(q *etcdclusterv1alpha1.EtcdCluster, member string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.firstSeen, failureKey(q, member))
}

// clearQuorum ends every streak of the quorum's members — a healthy
// quorum owes no failure state.
func (t *failureTracker) clearQuorum(q *etcdclusterv1alpha1.EtcdCluster) {
	if t == nil {
		return
	}
	prefix := clusterKey(q) + "/"
	t.mu.Lock()
	defer t.mu.Unlock()
	for k := range t.firstSeen {
		if strings.HasPrefix(k, prefix) {
			delete(t.firstSeen, k)
		}
	}
}

func failureKey(q *etcdclusterv1alpha1.EtcdCluster, member string) string {
	return clusterKey(q) + "/" + member
}

// memberStatusOf finds the observed status entry of one member.
func memberStatusOf(status *etcdclusterv1alpha1.EtcdClusterStatus, member string) *etcdclusterv1alpha1.MemberStatus {
	for i := range status.MemberStatuses {
		if status.MemberStatuses[i].Name == member {
			return &status.MemberStatuses[i]
		}
	}
	return nil
}

// failingMember is one settled member the classifier is watching: its
// placement, whether it runs on a data claim (the debounce key of OD-1)
// and the observed cause named in every report.
type failingMember struct {
	placement memberPlacement
	pvc       bool
	cause     string
}

// classifyFailures names the settled members whose client endpoint the
// health probe found dead (#24). A member still joining (no adopted
// address, no published port, no bootstrap list) is the membership
// engine's, never the response's; a member whose plane could not be read
// is the debounced gap flow's — the response never guesses at a member
// it cannot observe. The cause inspection is best-effort: a hostPath
// member's pinned node is read on its plane, so a gone or not-Ready node
// is named for what it is.
func (r *EtcdClusterReconciler) classifyFailures(ctx context.Context,
	placements []memberPlacement, status *etcdclusterv1alpha1.EtcdClusterStatus) []failingMember {

	var failing []failingMember
	for _, p := range settledPlacements(placements) {
		if p.Unreachable || !p.Exists || !p.Bootstrapped || !p.adopted() || p.ClientNodePort == 0 {
			continue
		}
		ms := memberStatusOf(status, p.Member)
		if ms == nil || ms.Health != "Unhealthy" {
			continue
		}
		f := failingMember{
			placement: p,
			pvc:       p.PVCBacked,
			cause:     fmt.Sprintf("its client endpoint %s does not answer", ms.ClientEndpoint),
		}
		if !p.PVCBacked && p.NodeName != "" {
			if remote, err := r.dataplaneClient(ctx, p.DataPlane); err == nil {
				var node corev1.Node
				switch err := remote.Get(ctx, client.ObjectKey{Name: p.NodeName}, &node); {
				case apierrors.IsNotFound(err):
					f.cause = fmt.Sprintf("its pinned node %s is missing", p.NodeName)
				case err == nil && !nodeSchedulableReady(&node):
					f.cause = fmt.Sprintf("its pinned node %s is not Ready", p.NodeName)
				}
			}
		}
		if p.PVCBacked {
			// The re-advertise and volume-reattach window is what the PVC
			// debounce exists for; the cause stays the endpoint's.
			f.cause += " (PVC-backed: a re-advertised or rescheduled member may still reattach)"
		}
		failing = append(failing, f)
	}
	return failing
}

// nodeSchedulableReady reads a node's Ready condition (nodes carry
// NodeConditions, not metav1.Conditions).
func nodeSchedulableReady(node *corev1.Node) bool {
	for i := range node.Status.Conditions {
		c := &node.Status.Conditions[i]
		if c.Type == corev1.NodeReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// warnOnTransition emits a Warning event only when the condition is not
// already at the given status and reason — once per incident, not once
// per pass. The event's reason is named apart from the condition's: the
// replacement recommendation reports a Suggested condition with a
// ReplacementRecommended event (#24).
func (r *EtcdClusterReconciler) warnOnTransition(q *etcdclusterv1alpha1.EtcdCluster,
	t string, status metav1.ConditionStatus, reason, eventReason, msg string) {

	if c := meta.FindStatusCondition(q.Status.Conditions, t); c != nil && c.Status == status && c.Reason == reason {
		return
	}
	r.record(q, corev1.EventTypeWarning, eventReason, msg)
}

// autoReplacementHeld reports whether another controlled change owns the
// quorum's members (#24 safety gate 3): a membership change (Scaling),
// a version roll (Updating while the applied state differs from the
// declaration — a leftover True without a roll owns nothing), a drift
// roll (DriftRolling), a live replacement record (pre-flip or
// post-flip), or a placement admission still converging (target holds a
// plane current has not reached).
func autoReplacementHeld(q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement) bool {
	// A pending drift restart (#68) is the one disruption the quorum runs:
	// the gate reads the durable record, never the DriftRolling
	// condition's status, so a restart whose member's return is unproven
	// is never leapfrogged by a replacement.
	if driftRestartPending(q) {
		return true
	}
	if successorInFlight(placements) {
		return true
	}
	if len(q.Status.Placement.Target) != len(q.Status.Placement.Current) {
		return true
	}
	for _, t := range []string{conditionScaling, conditionDriftRolling} {
		if c := meta.FindStatusCondition(q.Status.Conditions, t); c != nil && c.Status == metav1.ConditionTrue {
			return true
		}
	}
	if c := meta.FindStatusCondition(q.Status.Conditions, conditionUpdating); c != nil &&
		c.Status == metav1.ConditionTrue && rollInProgress(q) {
		return true
	}
	return false
}

// floorVerdictStanding reports whether the auto-replacement verdict is one
// the quorum-loss floor set — PausedQuorumLost, or the incomplete evidence
// of a pending drift restart (#68) — the verdicts a floor that reads intact
// again must withdraw rather than keep.
func floorVerdictStanding(q *etcdclusterv1alpha1.EtcdCluster) bool {
	c := meta.FindStatusCondition(q.Status.Conditions, etcdclusterv1alpha1.ConditionAutoReplacement)
	return c != nil && (c.Reason == reasonPausedQuorumLost || c.Reason == reasonQuorumEvidenceIncomplete)
}

// reconcileAutoReplacement is the #24 pass phase: classify the members
// the health probe found dead and respond to a sustained single-member
// failure per the effective mode (OD-1: spec.autoReplace, else the
// operator's --auto-replace-mode, else Enabled). The safety gates fail
// closed, in the order of ADR-0052; every verdict is written on the live
// object (setCondition) and mirrored into the status under construction
// so the caller's wholesale status assignment cannot drop it — the same
// discipline the update phase keeps (mirrorCondition).
func (r *EtcdClusterReconciler) reconcileAutoReplacement(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement,
	status *etcdclusterv1alpha1.EtcdClusterStatus, snap *healthSnapshot) {

	log := logf.FromContext(ctx)
	verdict := func(s metav1.ConditionStatus, reason, message string) {
		setCondition(ctx, r, q, etcdclusterv1alpha1.ConditionAutoReplacement, s, reason, message)
		mirrorCondition(q, status, etcdclusterv1alpha1.ConditionAutoReplacement)
	}

	mode := r.autoReplaceMode(q)
	if mode == etcdclusterv1alpha1.AutoReplaceDisabled {
		r.failures.clearQuorum(q)
		verdict(metav1.ConditionFalse, reasonAutoReplaceDisabled,
			"the automatic failure response is disabled (spec.autoReplace or --auto-replace-mode: Disabled)")
		return
	}

	// A pending drift restart (#68) holds the response — a replacement is
	// a second disruption beside an unproven one — but the verdict still
	// reports what this pass's floor established, judged against the
	// restart's own voting roster rather than the desired member count a
	// queued change may differ by: a measured loss is PausedQuorumLost,
	// the runbook's signal; a roster that could not be counted is not a
	// loss and says so; a floor verdict either of those left standing is
	// withdrawn once the floor reads intact again, so a recovered majority
	// is never reported as lost; anything else is the hold of safety gate
	// 3, which keeps the verdict and the failure streaks untouched.
	// Nothing is classified and nothing is started on any branch.
	if driftRestartPending(q) {
		switch {
		case snap == nil:
			// No probe answered this pass: no floor verdict to report.
		case snap.QuorumLost:
			verdict(metav1.ConditionFalse, reasonPausedQuorumLost,
				"the automatic failure response is paused: the quorum has no serving majority with a leader; follow the quorum-loss recovery runbook")
		case snap.QuorumUnknown:
			verdict(metav1.ConditionFalse, reasonQuorumEvidenceIncomplete,
				"the automatic failure response is held behind a pending drift restart, and whether the quorum keeps a serving majority cannot be established: the restart's record carries no measured voting roster and the membership does not answer")
		case floorVerdictStanding(q):
			verdict(metav1.ConditionFalse, reasonAutoReplaceIdle,
				"no member failure is being responded to: the quorum holds a serving majority, and the automatic failure response is held behind a pending drift restart")
		}
		return
	}

	// Safety gate 1 — the quorum-loss floor (#21): never act without a
	// serving majority and a leader. A lost quorum is the runbook's. The
	// majority is of the effective desired members, so a restoring quorum
	// (#6) judges its one answering member against one.
	if snap == nil || snap.QuorumLost || !snap.HasLeader || snap.Answering < int(effectiveDesiredMembers(q))/2+1 {
		verdict(metav1.ConditionFalse, reasonPausedQuorumLost,
			"the automatic failure response is paused: the quorum has no serving majority with a leader; follow the quorum-loss recovery runbook")
		return
	}
	// Safety gate 2 — a lone voter is the only copy of the data. That
	// includes a 3-member quorum still restoring (#6): until the snapshot
	// is restored onto the founding member and the quorum has grown, the
	// founding member is a 1-member quorum and replacing it would discard
	// the only copy of the restored data.
	if effectiveDesiredMembers(q) < 3 {
		verdict(metav1.ConditionFalse, reasonSingleMemberProtected,
			"the automatic failure response refuses to replace the only member of a 1-member quorum: it holds the sole copy of the data")
		return
	}
	// Safety gate 3 — one controlled change at a time. Held passes keep
	// the verdict and the failure streaks untouched.
	if autoReplacementHeld(q, placements) {
		return
	}

	failing := r.classifyFailures(ctx, placements, status)
	if len(failing) == 0 {
		r.failures.clearQuorum(q)
		verdict(metav1.ConditionFalse, reasonAutoReplaceIdle, "no member failure is being responded to")
		return
	}
	if len(failing) > 1 {
		names := make([]string, 0, len(failing))
		for _, f := range failing {
			names = append(names, f.placement.Member)
		}
		msg := fmt.Sprintf("%d members are failing at once (%s): a correlated failure is the operator's to inspect (#21), never the automatic response's",
			len(failing), strings.Join(names, ", "))
		r.warnOnTransition(q, etcdclusterv1alpha1.ConditionAutoReplacement,
			metav1.ConditionFalse, reasonCorrelatedFailure, "CorrelatedFailure", msg)
		verdict(metav1.ConditionFalse, reasonCorrelatedFailure, msg)
		return
	}

	f := failing[0]
	debounce := r.hostPathDebounce()
	if f.pvc {
		debounce = r.pvcDebounce()
	}
	firstSeen, elapsed := r.failures.note(q, f.placement.Member)
	if elapsed < debounce {
		storage := "hostPath"
		if f.pvc {
			storage = "PVC"
		}
		verdict(metav1.ConditionFalse, reasonAutoReplaceDebouncing, fmt.Sprintf(
			"member %s on Dataplane %s has been failing since %s (%s); the %s debounce allows a replacement only after %s of sustained failure",
			f.placement.Member, f.placement.DataPlane, firstSeen.UTC().Format(time.RFC3339), f.cause, storage, debounce))
		return
	}

	report := fmt.Sprintf("member %s on Dataplane %s should be replaced: it has failed since %s (%s)",
		f.placement.Member, f.placement.DataPlane, firstSeen.UTC().Format(time.RFC3339), f.cause)
	if mode == etcdclusterv1alpha1.AutoReplaceSuggestOnly {
		r.warnOnTransition(q, etcdclusterv1alpha1.ConditionAutoReplacement,
			metav1.ConditionTrue, reasonAutoReplaceSuggested, "ReplacementRecommended",
			"ReplacementRecommended: "+report)
		verdict(metav1.ConditionTrue, reasonAutoReplaceSuggested, report)
		return
	}

	// Enabled: the failing member's plane decides where the replacement
	// lands (OD-2). An Available plane hosts its own successor — stable
	// placement, no spare required; a plane that is not Available cannot
	// host one (its data-plane operator is down) and the response holds
	// for the debounced gap flow, which replaces the member cross-plane
	// once the Dataplane's Ready condition declares the gap — churning
	// the target earlier would fight the selector's stability contract.
	var dp etcdclusterv1alpha1.Dataplane
	if err := r.Get(ctx, client.ObjectKey{Name: f.placement.DataPlane}, &dp); err != nil {
		log.Error(err, "Failed to read the failing member's Dataplane", "dataplane", f.placement.DataPlane)
		verdict(metav1.ConditionFalse, reasonAutoReplaceReplacement, fmt.Sprintf(
			"reading Dataplane %s to replace member %s failed: %v", f.placement.DataPlane, f.placement.Member, err))
		return
	}
	if !dataplaneAvailable(&dp) {
		verdict(metav1.ConditionFalse, reasonPlaneUnavailable, fmt.Sprintf(
			"member %s fails on Dataplane %s, which is not Available for a same-plane replacement; the debounced gap flow replaces it cross-plane once the plane reports Ready=False",
			f.placement.Member, f.placement.DataPlane))
		return
	}
	if _, err := r.createSuccessor(ctx, q, f.placement.DataPlane, f.placement.Zone, f.placement, placements); err != nil {
		log.Error(err, "Failed to create the replacement successor", "member", f.placement.Member)
		verdict(metav1.ConditionFalse, reasonAutoReplaceReplacement, fmt.Sprintf(
			"creating the successor of member %s on Dataplane %s failed: %v", f.placement.Member, f.placement.DataPlane, err))
		return
	}
	msg := fmt.Sprintf("Replacing member %s on Dataplane %s with a same-plane successor after a sustained failure (%s)",
		f.placement.Member, f.placement.DataPlane, f.cause)
	r.record(q, "Normal", "AutoReplacementStarted", msg)
	verdict(metav1.ConditionTrue, reasonAutoReplaceReplacing, msg)
}
