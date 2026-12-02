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
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

// The coordinated drift roll (#48, ADR-0042 §6.7 part 2 / M9). The member
// operator no longer restarts a pod whose template drifted — it REPORTS
// the drift (the PodTemplateStale condition on the Member) and keeps the
// pod serving. This sequencer resolves the report: the stale members of
// ONE quorum restart one at a time, non-leaders first and the leader
// last, behind the same health gate every roll runs behind. A restart is
// a pod deletion through the plane client — the member operator's
// existing pod-missing reconcile recreates the pod from the template it
// currently renders, which is how the new template lands — and it keeps
// the SAME Member: raft id, claim, Service and NodePorts are unchanged,
// so nothing is re-adopted and no membership write is needed. The two
// controllers never fight: control touches only the pod, and a missing
// pod is the member operator's ordinary create-from-template path, never
// drift and never an error.
//
// Drift is not an emergency. An unhealthy quorum is never restarted out
// of (a restart can only worsen it) — the hold is reported and the pass
// waits. A version roll in flight coalesces the drift roll: a roll
// restarts or replaces members anyway, which resolves drift, so the two
// never double-restart. Quorums are independent: each sequences its own
// drift roll, in parallel with every other quorum's; within one quorum,
// strictly serial — one restart per pass, and no second while one is
// pending (the passes between hold at MembersStarting until the member
// operator has recreated the pod).

const (
	// conditionPodTemplateStale is the Member condition the member
	// operator's drift reporting sets (#48, M1): the rendered pod template
	// differs from the running pod. The string is the cross-repo contract
	// with the member operator (its conditionPodTemplateStale); control
	// reads it through the vendored Member API, the same way memberReady
	// reads PodRunning.
	conditionPodTemplateStale = "PodTemplateStale"

	// The DriftRolling reasons (#48): DriftRolling while the sequencer
	// works or waits, and the False reasons — Completed when every member
	// runs the rendered template again, VersionRollInFlight while a
	// version roll coalesces the drift roll, QuorumUnhealthy while the
	// health gate holds it.
	reasonDriftRolling       = "DriftRolling"
	reasonDriftHeldForRoll   = "VersionRollInFlight"
	reasonQuorumUnhealthy    = "QuorumUnhealthy"
	reasonDriftRestartBacked = "DriftRestartBackoff"
)

// driftTracker is the in-memory state of the drift rolls (#48): the
// per-quorum restart each is waiting on (the "no second restart while one
// is pending" gate — quorums are independent, so the key is the quorum)
// and the per-member still-stale backoff. All of it is rebuildable from
// observation: an operator restart loses at most one pending wait (the
// member's return is re-derived from its readiness) and the backoff
// streaks (one extra restart per stale member), so nothing is persisted.
// Nil-safe: a nil tracker disables the pending gate and the backoff —
// the one-restart-per-pass discipline and the MembersStarting hold
// between passes still bound the roll.
type driftTracker struct {
	mu        sync.Mutex
	pending   map[string]string                  // quorum key → member whose restart is in flight
	notBefore map[string]time.Time               // member key → earliest next restart
	limiter   workqueue.TypedRateLimiter[string] // the backoff curve (controller-runtime's own)
}

func newDriftTracker() *driftTracker {
	return &driftTracker{
		pending:   map[string]string{},
		notBefore: map[string]time.Time{},
		// The same curve controller-runtime backs its own reconcile
		// retries with: 5ms doubling to a 1000s ceiling, reset by success.
		limiter: workqueue.NewTypedItemExponentialFailureRateLimiter[string](
			5*time.Millisecond, 1000*time.Second),
	}
}

// pendingMember returns the member whose drift restart this quorum is
// waiting on, if any.
func (t *driftTracker) pendingMember(q *etcdclusterv1alpha1.EtcdCluster) (string, bool) {
	if t == nil {
		return "", false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	m, ok := t.pending[clusterKey(q)]
	return m, ok
}

// restartPending records the drift restart this quorum must wait on.
func (t *driftTracker) restartPending(q *etcdclusterv1alpha1.EtcdCluster, member string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.pending[clusterKey(q)] = member
}

// clearPending ends the quorum's wait: the member returned, or left.
func (t *driftTracker) clearPending(q *etcdclusterv1alpha1.EtcdCluster) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.pending, clusterKey(q))
}

// deferMember backs a member off that returned from a drift restart
// STILL stale (#48): the plane's operator build changed between the
// delete and the recreate, and looping restarts would chase it. The
// backoff grows per consecutive still-stale return; a later pass retries.
func (t *driftTracker) deferMember(q *etcdclusterv1alpha1.EtcdCluster, member string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	key := clusterKey(q) + "/" + member
	t.notBefore[key] = time.Now().Add(t.limiter.When(key))
}

// forgetMember spends a member's still-stale streak: it runs the rendered
// template again, so any earlier backoff is over.
func (t *driftTracker) forgetMember(q *etcdclusterv1alpha1.EtcdCluster, member string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	key := clusterKey(q) + "/" + member
	delete(t.notBefore, key)
	t.limiter.Forget(key)
}

// eligible reports whether a member's still-stale backoff has elapsed.
func (t *driftTracker) eligible(q *etcdclusterv1alpha1.EtcdCluster, member string) bool {
	if t == nil {
		return true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return !time.Now().Before(t.notBefore[clusterKey(q)+"/"+member])
}

// podTemplateStale reads the Member condition the member operator's drift
// reporting sets (#48): True means the rendered pod template differs from
// the running pod, which keeps serving until this operator's coordinated
// drift roll restarts it.
func podTemplateStale(qm *memberv1alpha1.Member) bool {
	c := meta.FindStatusCondition(qm.Status.Conditions, conditionPodTemplateStale)
	return c != nil && c.Status == metav1.ConditionTrue
}

// reconcileDrift runs one pass of the quorum's coordinated drift roll
// (#48). It runs after the update phase on a pass whose quorum is healthy
// and all-ready — the same health gate every roll runs behind — and never
// alongside a version roll: a roll due or in flight coalesces the drift
// roll here (and the caller never reaches this phase while one requeues).
// One member restarts per pass; the passes between hold at MembersStarting
// until the member operator has recreated the pod, so the roll is strictly
// serial within the quorum. A non-zero requeue result is returned for the
// caller to hand back unchanged.
func (r *EtcdClusterReconciler) reconcileDrift(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, status *etcdclusterv1alpha1.EtcdClusterStatus) (ctrl.Result, error) {

	// Conditions this phase persists directly mid-pass are mirrored into
	// the status under construction — the caller's wholesale status
	// assignment must not drop them (the update phase mirrors its own the
	// same way).
	defer mirrorCondition(q, status, conditionDriftRolling)
	set := func(conditionStatus metav1.ConditionStatus, reason, message string) {
		setCondition(ctx, r, q, conditionDriftRolling, conditionStatus, reason, message)
	}

	// Every settled member, read once: the pending-restart resolution and
	// the stale collection below read the same Members.
	settled := settledPlacements(placements)
	members := make(map[string]*memberv1alpha1.Member, len(settled))
	for _, p := range settled {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("resolving the client of Dataplane %s for the drift roll: %w", p.DataPlane, err)
		}
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: p.Member}, &qm); err != nil {
			return ctrl.Result{}, fmt.Errorf("reading Member %s for the drift roll: %w", p.Member, err)
		}
		members[p.Member] = &qm
	}

	// Resolve the restart this quorum is already waiting on: never a
	// second while one is pending.
	if member, ok := r.drift.pendingMember(q); ok {
		qm, placed := members[member]
		switch {
		case !placed:
			// The member left (a version roll replaced it): nothing to wait on.
			r.drift.clearPending(q)
		case memberReady(qm) != metav1.ConditionTrue:
			// The pod has not returned ready yet — the member operator is
			// recreating it from the current template.
			set(metav1.ConditionTrue, reasonDriftRolling, fmt.Sprintf(
				"Waiting for member %s to return from its drift restart before the next", member))
			return ctrl.Result{RequeueAfter: requeuePKI}, nil
		case podTemplateStale(qm):
			// The member returned STILL stale — the plane's operator build
			// changed between the delete and the recreate (#48): do not
			// loop, back off and retry on a later pass. The rest of this
			// pass may still roll another member.
			r.drift.clearPending(q)
			r.drift.deferMember(q, member)
			r.record(q, "Warning", reasonDriftRestartBacked, fmt.Sprintf(
				"Member %s returned from its drift restart still stale; backing off before another restart", member))
		default:
			// The member returned with the condition cleared: the restart
			// landed the current template, and the new pod's start stamp
			// refreshed with it.
			r.drift.clearPending(q)
		}
	}

	// Collect the stale members. A member whose pod is not running is not
	// the drift roll's — the member operator is already recreating it; a
	// member running the rendered template again spends any still-stale
	// streak it had.
	stale := make(map[string]bool, len(members))
	for name, qm := range members {
		switch {
		case memberReady(qm) == metav1.ConditionTrue && podTemplateStale(qm):
			stale[name] = true
		case memberReady(qm) == metav1.ConditionTrue:
			r.drift.forgetMember(q, name)
		}
	}
	if len(stale) == 0 {
		// Nothing stale: complete the condition this quorum ever reported
		// one (a hold recoveries into this branch too).
		if c := meta.FindStatusCondition(q.Status.Conditions, conditionDriftRolling); c != nil {
			set(metav1.ConditionFalse, "Completed", "Every member runs the pod template its data plane renders")
		}
		return ctrl.Result{}, nil
	}

	// The coalescing gate: a version roll in flight restarts or replaces
	// members anyway, which resolves drift — hold, never double-restart.
	if updateInFlight(observedOf(q, status), declaredOf(q)) || successorInFlight(placements) {
		set(metav1.ConditionFalse, reasonDriftHeldForRoll, fmt.Sprintf(
			"%d member(s) report a stale pod template; the version roll in flight resolves the drift, so no drift restart runs",
			len(stale)))
		return ctrl.Result{}, nil
	}

	cli, err := r.updateProbeFor(ctx, q, placementEndpoints(placements))
	if err != nil {
		return ctrl.Result{}, err
	}
	defer func() { _ = cli.Close() }()

	// Roll order, leader last — the version roll's landed machinery
	// (update.go), reused verbatim: the leader restarts only after the
	// leadership moved off it, and a quorum with no leader found keeps
	// the placement order.
	leader := leaderName(ctx, cli)
	order := orderLeaderLast(settled, leader)
	var choice *memberPlacement
	for i := range order {
		if !stale[order[i].Member] {
			continue
		}
		if !r.drift.eligible(q, order[i].Member) {
			continue // still in its still-stale backoff
		}
		choice = &order[i]
		break
	}
	if choice == nil {
		// Every stale member is in its still-stale backoff: wait out the
		// shortest one on a later pass.
		set(metav1.ConditionTrue, reasonDriftRolling, fmt.Sprintf(
			"%d stale member(s) are in their still-stale backoff; retrying on a later pass", len(stale)))
		return ctrl.Result{}, nil
	}

	if choice.Member == leader {
		// The leadership must sit elsewhere before the leader's restart:
		// the member's raft seat survives the restart, but the quorum is
		// better led by a member the roll is not restarting. The same
		// machinery a replacement uses (#42, ND8); a failed transfer is
		// reported and retried next pass. A single-voter quorum counts as
		// moved (no other voter to receive it) — its restart is direct,
		// with nothing to sequence.
		if !r.moveLeadershipOff(ctx, q, cli, choice.Member, "drift restart", func(err error) {
			set(metav1.ConditionTrue, reasonDriftRolling, fmt.Sprintf(
				"Moving the leadership off member %s before its drift restart: %v", choice.Member, err))
		}) {
			return ctrl.Result{RequeueAfter: requeuePKI}, nil
		}
	}

	// The restart: delete the member's pod through the plane client (the
	// pods delete grant the canary already uses on both fleets). The
	// Member, its claim, its Service and its NodePorts stay — the member
	// operator recreates the missing pod from the template it renders,
	// and the restarted etcd rejoins on its retained data.
	remote, err := r.dataplaneClient(ctx, choice.DataPlane)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("resolving the client of Dataplane %s for the drift roll: %w", choice.DataPlane, err)
	}
	qm := members[choice.Member]
	if qm.Status.PodName == "" {
		return ctrl.Result{}, fmt.Errorf("member %s reports no pod to restart for the drift roll", choice.Member)
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: r.fleetNamespace(ctx, q), Name: qm.Status.PodName}}
	if err := remote.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
		return ctrl.Result{}, fmt.Errorf("deleting the pod of Member %s for the drift roll: %w", choice.Member, err)
	}
	r.drift.restartPending(q, choice.Member)
	r.record(q, "Normal", "MemberDriftRestart", fmt.Sprintf(
		"Deleted the pod of member %s on Dataplane %s to land the current pod template; the member operator recreates it from the template it renders",
		choice.Member, choice.DataPlane))
	set(metav1.ConditionTrue, reasonDriftRolling, fmt.Sprintf(
		"Restarting stale members one at a time, leader last: waiting for member %s to return", choice.Member))
	return ctrl.Result{RequeueAfter: requeuePKI}, nil
}

// reportHeldDrift reports the drift the health gate holds (#48): members
// may report a stale pod template, but an unhealthy quorum is never
// restarted out of — a restart can only worsen it. The condition lands in
// the status under construction; the caller's next condition write
// persists it. An unreachable plane's report is skipped, not fatal.
func (r *EtcdClusterReconciler) reportHeldDrift(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, status *etcdclusterv1alpha1.EtcdClusterStatus) {

	stale := 0
	for _, p := range settledPlacements(placements) {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			continue
		}
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: p.Member}, &qm); err != nil {
			continue
		}
		if memberReady(&qm) == metav1.ConditionTrue && podTemplateStale(&qm) {
			stale++
		}
	}
	if stale == 0 {
		return
	}
	msg := fmt.Sprintf("%d member(s) report a stale pod template; drift restarts are held while the quorum is unhealthy (a restart can only worsen it)", stale)
	r.record(q, "Warning", reasonQuorumUnhealthy, msg)
	meta.SetStatusCondition(&status.Conditions, metav1.Condition{
		Type: conditionDriftRolling, Status: metav1.ConditionFalse, Reason: reasonQuorumUnhealthy,
		Message: msg, ObservedGeneration: q.Generation,
	})
}
