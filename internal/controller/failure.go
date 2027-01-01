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
	reasonPausedQuorumUnknown    = "PausedQuorumUnknown"
	reasonPausedQuorumEvidence   = "PausedQuorumEvidence"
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
// ReplacementRecommended event (#24). Every transition these callers
// announce is an attention-worthy observation, so the event type is
// always Warning.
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
	// Durable records hold even when their status conditions are stale.
	if held, _ := workflowDisruptionHeld(q); held {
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
		c.Status == metav1.ConditionTrue && rollInProgress(q, placements) {
		return true
	}
	return false
}

// floorVerdictStanding reports whether the auto-replacement verdict is one
// the quorum-loss floor set — PausedQuorumLost, the undecidable evidence
// of #15 CY (PausedQuorumUnknown), or the incomplete evidence of a pending
// drift restart (#68) — the verdicts a floor that reads intact again must
// withdraw rather than keep.
func floorVerdictStanding(q *etcdclusterv1alpha1.EtcdCluster) bool {
	c := meta.FindStatusCondition(q.Status.Conditions, etcdclusterv1alpha1.ConditionAutoReplacement)
	return c != nil && (c.Reason == reasonPausedQuorumLost || c.Reason == reasonPausedQuorumUnknown ||
		c.Reason == reasonQuorumEvidenceIncomplete)
}

// pausedQuorumUnknownMessage is the PausedQuorumUnknown verdict's message
// (#15 CY): the attribution failure, else the identity disagreement, that
// left the floor undecidable.
func pausedQuorumUnknownMessage(snap *healthSnapshot) string {
	why := snap.AttributionErr
	if why == nil {
		why = snap.IdentityErr
	}
	return fmt.Sprintf("the automatic failure response is paused: the quorum's state cannot be decided from the answers (%v); no replacement runs on evidence it cannot attribute",
		why)
}

// reportPendingDriftFloor writes the auto-replacement verdict of a pass
// held behind a pending drift restart (#68): only what this pass's floor
// established — a measured loss, a roster that could not be counted,
// answers the verified listing cannot attribute (#15 CY), or the
// withdrawal of a floor verdict once the floor reads intact again — and
// nothing at all when no probe answered or safety gate 3's hold keeps the
// standing verdict. It reports only: the caller returns right after it,
// before any gate that could classify, gather evidence or dispatch.
func reportPendingDriftFloor(q *etcdclusterv1alpha1.EtcdCluster, snap *healthSnapshot,
	verdict func(s metav1.ConditionStatus, reason, message string)) {

	switch {
	case snap == nil:
		// No probe answered this pass: no floor verdict to report.
	case snap.QuorumLost:
		verdict(metav1.ConditionFalse, reasonPausedQuorumLost,
			"the automatic failure response is paused: the quorum has no serving majority with a leader; follow the quorum-loss recovery runbook")
	case snap.QuorumUnknown && snap.RosterUnmeasured:
		verdict(metav1.ConditionFalse, reasonQuorumEvidenceIncomplete,
			"the automatic failure response is held behind a pending drift restart, and whether the quorum keeps a serving majority cannot be established: the restart's record carries no measured voting roster and the membership does not answer")
	case snap.QuorumUnknown:
		verdict(metav1.ConditionFalse, reasonPausedQuorumUnknown, pausedQuorumUnknownMessage(snap))
	case floorVerdictStanding(q):
		verdict(metav1.ConditionFalse, reasonAutoReplaceIdle,
			"no member failure is being responded to: the quorum holds a serving majority, and the automatic failure response is held behind a pending drift restart")
	}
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

	r.evaluateAutoReplacement(ctx, q, placements, status, snap, true)
}

// evaluateAutoReplacement reports policy and evidence on both authorized
// and held passes. Only the workflow's auto-replacement operation permits
// dispatch after the evidence and debounce gates.
func (r *EtcdClusterReconciler) evaluateAutoReplacement(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement,
	status *etcdclusterv1alpha1.EtcdClusterStatus, snap *healthSnapshot, allowStart bool) {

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
	// loss and says so; answers the verified listing cannot attribute
	// (#15 CY) are neither a loss nor permission and say so; a floor
	// verdict any of those left standing is withdrawn once the floor reads
	// intact again, so a recovered majority is never reported as lost;
	// anything else is the hold of safety gate 3, which keeps the verdict
	// and the failure streaks untouched. Nothing is classified, no
	// mutation evidence is gathered and nothing is started on any branch:
	// this check runs before every gate that could dispatch.
	if driftRestartPending(q) {
		reportPendingDriftFloor(q, snap, verdict)
		return
	}

	// Safety gate 1 — the quorum-loss floor (#21): never act without the
	// probe's PROVEN verdict. The pass's health gate judged the quorum by
	// the same evidence — distinct, positively identified nonlearner voters
	// of the expected cluster with one agreed leader, or a verified
	// membership (#15 CY); positive identification exists only through the
	// verified listing, so answers that arrived without one are Unknown and
	// never affirmative proof. A lost quorum is the runbook's. An UNKNOWN
	// verdict pauses the same way with its own reason (#15 CY): evidence
	// that cannot be attributed is never permission to replace. A snapshot
	// with no credible common leader (LeaderID) never passes either.
	if snap == nil || snap.QuorumLost || snap.QuorumUnknown || snap.LeaderID == 0 {
		if snap != nil && snap.QuorumUnknown {
			verdict(metav1.ConditionFalse, reasonPausedQuorumUnknown, pausedQuorumUnknownMessage(snap))
			return
		}
		verdict(metav1.ConditionFalse, reasonPausedQuorumLost,
			"the automatic failure response is paused: the quorum has no serving majority with a leader; follow the quorum-loss recovery runbook")
		return
	}
	// Safety gate 2 — a lone voter is the only copy of the data. That
	// includes a 3-member quorum still restoring (#6): until the snapshot
	// is restored onto the founding member and the quorum has grown, the
	// founding member is a 1-member quorum and replacing it would discard
	// the only copy of the restored data. A tuned quorum raised past a lone
	// founder before earning its applied state is the same 1-member quorum
	// (effectiveDesiredMembers, #15).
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

	// Safety gate 4 — mutation evidence (#15 CY): a valid linearizable
	// MemberList proves consensus, but dispatching a replacement is a
	// disruptive mutation, and a mutation needs more — distinct,
	// independently responding, verified voting endpoints of this quorum
	// and one credible common leader among them, judged against the
	// CURRENT voting roster the listing names, never the desired replica
	// count. Missing proof holds the response: never a known loss, never
	// permission to act.
	if why := mutationEvidenceOf(snap, 0, nil); why != nil {
		verdict(metav1.ConditionFalse, reasonPausedQuorumEvidence,
			fmt.Sprintf("the automatic failure response is paused: the quorum's evidence does not prove the distinct answering voters a replacement requires (%v); no replacement runs on evidence it cannot attribute", why))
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

	// Safety gate 5 — dispatch binding (#15 CY): the pre-selection gate
	// above proved a generic majority without knowing WHICH raft member
	// the replacement removes, so an alias answering as the failing member
	// itself could carry its proof. Dispatch binds the failing placement
	// to the listed nonlearner raft member it is — never inferring the ID
	// from an answering endpoint — and re-judges the evidence without that
	// member: only the step's expected peers, answering distinctly, carry
	// the proof of the quorum the replacement leaves. A binding that is
	// missing, a learner, ambiguous or unmatched holds the response:
	// insufficient evidence is never a consensus loss, and never
	// permission to act.
	targetID, bindErr := rosterIDOfPlacement(f.placement, snap.RosterMembers)
	if bindErr == nil {
		peers := make([]memberPlacement, 0, len(placements))
		for _, p := range placements {
			if p.Member != f.placement.Member {
				peers = append(peers, p)
			}
		}
		bindErr = mutationEvidenceOf(snap, targetID, stepSurvivorIDsOf(snap.RosterMembers, peers, targetID))
	}
	if bindErr != nil {
		verdict(metav1.ConditionFalse, reasonPausedQuorumEvidence, fmt.Sprintf(
			"the automatic failure response is paused: the failing member %s cannot be held against a verified voting majority of the peers its replacement would leave (%v); no replacement runs on evidence it cannot attribute",
			f.placement.Member, bindErr))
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

	if !allowStart {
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
	projected, err := r.projectSuccessor(ctx, q, f.placement.DataPlane, f.placement.Zone, f.placement, placements)
	if err != nil {
		log.Error(err, "Failed to create the replacement successor", "member", f.placement.Member)
		verdict(metav1.ConditionFalse, reasonAutoReplaceReplacement, fmt.Sprintf(
			"creating the successor of member %s on Dataplane %s failed: %v", f.placement.Member, f.placement.DataPlane, err))
		return
	}
	if !projected {
		// The successor is not projected yet: the destination plane's probe
		// has not answered (a dead predecessor's presence never credits its
		// plane, #15) or its serving certificate is still being issued. The
		// response is engaged but nothing has started, so nothing is
		// announced; the degraded health gate requeues the pass and the next
		// one re-reads the probe. Updating names the exact step.
		verdict(metav1.ConditionTrue, reasonAutoReplaceReplacing, fmt.Sprintf(
			"Preparing the same-plane successor of member %s on Dataplane %s after a sustained failure (%s): nothing is projected until the destination plane is proven and the successor's serving certificate is issued",
			f.placement.Member, f.placement.DataPlane, f.cause))
		return
	}
	msg := fmt.Sprintf("Replacing member %s on Dataplane %s with a same-plane successor after a sustained failure (%s)",
		f.placement.Member, f.placement.DataPlane, f.cause)
	r.record(q, "Normal", "AutoReplacementStarted", msg)
	verdict(metav1.ConditionTrue, reasonAutoReplaceReplacing, msg)
}
