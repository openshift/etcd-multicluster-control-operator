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
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/version"
	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

const (
	updateGateTimeout  = 180 * time.Second // per member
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

// memberAtTarget reports whether a member already runs the image a roll
// converges on. A member at target is gated, never restarted or replaced
// again (#27); one that is not is the roll's work.
func memberAtTarget(qm *memberv1alpha1.Member, targetImage string) bool {
	return qm.Spec.Image == targetImage
}

// stepDeadlinePassed reports that an in-place step's successor has had its
// gate budget and then some (ADR-0044 D4): it carries replaced-from, runs
// the spec image, spec.image is not yet applied (a roll is under way, with
// an applied image to roll back to), and now is later than its
// creationTimestamp plus the gate timeout. It is a pure function of
// observed objects — no step state is persisted — so it survives an
// operator restart. A Member with no creationTimestamp (never the case on a
// real API server) has no known age and is never past its deadline; a
// rollback's own successor runs the applied image and is never "stalled".
func stepDeadlinePassed(q *etcdclusterv1alpha1.EtcdCluster, qm *memberv1alpha1.Member,
	now time.Time, timeout time.Duration) bool {

	if _, ok := qm.Annotations[memberv1alpha1.AnnotationReplacedFrom]; !ok {
		return false
	}
	if qm.Spec.Image != q.Spec.Image || q.Status.AppliedImage == "" || q.Spec.Image == q.Status.AppliedImage {
		return false
	}
	if qm.CreationTimestamp.IsZero() {
		return false
	}
	return now.After(qm.CreationTimestamp.Add(timeout))
}

// observedOf builds the observed side of the update classification from
// the quorum's recorded state — the delivered version and image of the
// last successful roll — and the trailing edge of the etcd versions the
// settled members report. The operand version never comes from a spec
// field: it is the "from" side of the etcd dimension, and only the
// members can say what they run (D9).
func observedOf(q *etcdclusterv1alpha1.EtcdCluster, status *etcdclusterv1alpha1.EtcdClusterStatus) observed {
	return observed{
		Delivered: q.Status.AppliedVersion,
		Image:     q.Status.AppliedImage,
		Etcd:      trailingEtcdVersion(status),
	}
}

// declaredOf builds the declared side of the update classification from
// the quorum's spec.
func declaredOf(q *etcdclusterv1alpha1.EtcdCluster) declared {
	return declared{
		Delivered: q.Spec.DeliveredVersion,
		Image:     q.Spec.Image,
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
// found nothing to roll — is done.
func recordApplied(q *etcdclusterv1alpha1.EtcdCluster, status *etcdclusterv1alpha1.EtcdClusterStatus) {
	status.AppliedImage = q.Spec.Image
	status.AppliedVersion = q.Spec.DeliveredVersion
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
// A failed gate stops the roll for THIS pass (ND6): an in-place member is
// rolled back first, Updating reads False/HealthGateFailed naming the
// member, the applied state stays where it was, and the error is
// returned. Nothing holds the roll: controller-runtime requeues the
// quorum under its default per-object exponential backoff (5ms doubling
// to a 1000s ceiling, reset by the next successful pass), and the next
// pass classifies afresh and retries — re-gating every member already at
// target, restarting or replacing only the rest. Each in-place attempt
// costs a restart window and a rollback, and a failed attempt itself
// spans at least two gate budgets, so retries are minutes apart from the
// start and settle at the ceiling. A spec change takes effect on the next
// pass like any other (ADR-0040).
func (r *EtcdClusterReconciler) reconcileUpdate(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, status *etcdclusterv1alpha1.EtcdClusterStatus) (ctrl.Result, error) {

	// Conditions — and the canary's measurement — this phase persists
	// directly on the live object (they must be visible while a roll is
	// in flight) are mirrored into the status under construction, so the
	// caller's wholesale status assignment cannot drop them.
	defer func() {
		mirrorCondition(q, status, conditionUpdating)
		mirrorCondition(q, status, conditionImageVerified)
		mirrorMeasuredImage(q, status)
	}()

	fresh := q.Status.AppliedImage == ""
	// A roll is due iff the applied state differs from the declaration or
	// a replacement record is live. The roll gate needs to know before the
	// classifier runs: the classifier's etcd to-side — the measured
	// version of spec.image — is the gate's output, so the gate runs
	// first and classification follows on its verified verdict (#44,
	// ADR-0042 M4/M6). Fresh clusters never classify: there is nothing to
	// update and the projection runs at spec.
	rollDue := false
	if !fresh {
		rollDue = updateInFlight(observedOf(q, status), declaredOf(q)) || successorInFlight(placements)
	}

	// Roll gate (#44, ADR-0042 M4): no restart or replacement starts
	// unless spec.image has been measured by executing it and the
	// measured etcd version clears the observed floor. It reports on a
	// fresh cluster and on noUpdate passes (OD-5: creation is never held
	// up — the projection already ran at spec), gates every pass a roll
	// is due, and is silent in steady state. A refused verdict holds the
	// roll — an in-flight replacement's record is never aborted — and is
	// returned as an error so controller-runtime's backoff retries the
	// pass (V7); on the report-only paths the verdict stays a condition
	// and the pass completes, so the status the stamps report in
	// persists.
	verdict, err := r.verifyImage(ctx, q, placements, rollDue)
	if err != nil {
		return ctrl.Result{}, err
	}
	if verdict == imageMeasuring {
		return ctrl.Result{RequeueAfter: requeuePKI}, nil
	}
	if verdict == imageRefused {
		refusal := ""
		if c := meta.FindStatusCondition(q.Status.Conditions, conditionImageVerified); c != nil {
			refusal = c.Reason
		}
		return ctrl.Result{}, fmt.Errorf("image %s is not verified (%s): the ImageVerified condition names the reason", q.Spec.Image, refusal)
	}

	if fresh {
		recordApplied(q, status)
		return ctrl.Result{}, nil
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
		mech, reason = classifyUpdate(observedOf(q, status), declaredOf(q), q.Status.MeasuredImage.EtcdVersion)
	}

	switch mech {
	case noUpdate:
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
		// The invariant this asserts: the applied state equals the
		// declaration (the values written here are the equal ones).
		recordApplied(q, status)
		return ctrl.Result{}, nil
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
		setCondition(ctx, r, q, conditionUpdating, metav1.ConditionTrue, "InPlaceRolling",
			fmt.Sprintf("Rolling members from %s to %s in place: %s", q.Status.AppliedImage, q.Spec.Image, reason))
		if err := r.rollInPlace(ctx, q, placements); err != nil {
			setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, "HealthGateFailed", err.Error())
			return ctrl.Result{}, err
		}
		setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, "Completed",
			fmt.Sprintf("All members updated to %s", q.Spec.Image))
		// Every member gated in one pass: the applied state advances here
		// and only here — a failed refresh below requeues with the roll
		// already recorded, and the next reconcile classifies noUpdate.
		recordApplied(q, status)
	case replace:
		done, err := r.rollReplace(ctx, q, placements, status)
		if err != nil {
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
		recordApplied(q, status)
	}

	// Rebuild the published member state after the roll from the
	// members' LIVE endpoints: every replacement moved both NodePorts, so
	// the status snapshot this pass started from names dead ports. Each
	// member status takes its live client and peer URL and its stamped
	// operand version (#44: the pod-start stamp on the live Member, not a
	// probe), the endpoint list is rebuilt from them, and health is
	// probed there — so the caller's persist publishes endpoints that
	// answer (observed live: the suite's etcdctl hit connection-refused
	// on the pre-roll ports the moment the roll completed) and reports
	// every member's health and version.
	live := map[string]liveEndpoint{}
	for _, e := range r.liveMemberEndpoints(ctx, q, placements) {
		live[e.Member] = e
	}
	eps := make([]string, 0, len(status.MemberStatuses))
	for i := range status.MemberStatuses {
		ms := &status.MemberStatuses[i]
		if e, ok := live[ms.Name]; ok {
			ms.ClientEndpoint = e.Client
			if e.Peer != "" {
				ms.PeerEndpoint = e.Peer
			}
			ms.ServerVersion = e.Version
		}
		if ms.ClientEndpoint != "" {
			eps = append(eps, ms.ClientEndpoint)
		}
	}
	status.Endpoints = eps
	snap, err := r.postRollSnapshot(ctx, q, eps)
	if err != nil || !snap.Healthy {
		// The roll succeeded — every member gated in one pass — so the
		// applied state must be recorded even when the refresh cannot
		// reach the quorum: the caller returns early on a requeue and
		// would otherwise drop it, re-classifying the completed move and
		// rolling again (observed live: a patch roll that completed and
		// then rolled the quorum over and over without ever advancing
		// appliedImage). Only the applied fields and the live endpoints
		// are persisted — the rest of the status under construction is
		// not the phase's to write here.
		updated := q.DeepCopy()
		updated.Status.AppliedImage = status.AppliedImage
		updated.Status.AppliedVersion = status.AppliedVersion
		updated.Status.Endpoints = status.Endpoints
		if perr := r.persistStatus(ctx, updated); perr != nil {
			return ctrl.Result{}, perr
		}
		return ctrl.Result{RequeueAfter: requeueSteady}, nil
	}
	for i := range status.MemberStatuses {
		status.MemberStatuses[i].Health = snap.healthFor(status.MemberStatuses[i].ClientEndpoint)
	}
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

	target := q.Spec.Image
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
		if err := remote.Get(ctx, client.ObjectKey{Namespace: q.Name, Name: p.Member}, &qm); err != nil {
			continue // not readable this pass; the work loop decides whether that is a gap
		}
		if !memberAtTarget(&qm, target) {
			continue // not yet moved; the work loop replaces it
		}
		if err := r.gateMember(ctx, q, cli, remote, p, baseline, target); err != nil {
			return false, fmt.Errorf("health gate failed for %s: %w", p.Member, err)
		}
	}

	// Phase 2 — drive the one replacement that may be in flight: its
	// record is live pre-flip (SuccessorOf) or post-flip (Replaced), as
	// the placement resolver derived it — a spent record is neither (the
	// resolver's replacedPredecessor). At most one is ever created, so the
	// first found is the roll's whole obligation this pass.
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
			return false, err
		}
		// The predecessor runs on the successor's plane (ND8) or, for a
		// single-voter quorum's cross-plane replacement, on its own
		// current plane (planeOfMember): read it wherever it is, and
		// delete it from there.
		predRemote := remote
		if plane := planeOfMember(q, predecessor); plane != "" && plane != p.DataPlane {
			pr, err := r.dataplaneClient(ctx, plane)
			if err != nil {
				return false, err
			}
			predRemote = pr
		}
		var pred memberv1alpha1.Member
		err = predRemote.Get(ctx, client.ObjectKey{Namespace: q.Name, Name: predecessor}, &pred)
		switch {
		case apierrors.IsNotFound(err):
			continue // the predecessor is gone: the successor is settled
		case err != nil:
			return false, fmt.Errorf("reading predecessor Member %s: %w", predecessor, err)
		}
		return r.driveSuccessor(ctx, q, cli, remote, predRemote, ml, p, &pred, status)
	}

	// Phase 3 — start the next replacement, one member per pass, leader
	// last, or refuse when the member's plane is a gap nothing can take.
	return r.startNextReplacement(ctx, q, cli, dps.Items, placements)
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

	target := q.Spec.Image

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
		err = remote.Get(ctx, client.ObjectKey{Namespace: q.Name, Name: p.Member}, &qm)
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
		if err := remote.Get(ctx, client.ObjectKey{Namespace: q.Name, Name: p.Member}, &qm); err != nil {
			if apierrors.IsNotFound(err) {
				continue // not projected; the projection phase owns it
			}
			return false, fmt.Errorf("reading Member %s: %w", p.Member, err)
		}
		if memberAtTarget(&qm, target) {
			continue // already moved and gated in phase 1
		}
		if planeGapped(dps, p.DataPlane) {
			// The gap path: the selector admits another Ready plane into
			// target and the same flow runs there. Refuse — never error —
			// when no plane qualifies (ND9).
			choice := pickReplacement(dps, q, p.DataPlane)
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
			choice := pickReplacement(dps, q, p.DataPlane)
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

// driveSuccessor advances the one in-flight replacement. Pre-flip (the
// successor is not in current yet) it gates the successor against the
// overlap membership — the settled members plus the successor, the
// predecessor still voting — and flips current to name the successor,
// which hands the predecessor's raft removal to the engine's shrink
// path. Post-flip it waits for that removal, re-gates the successor
// against the exactly-spec.members membership and deletes the
// predecessor's Member so its finalizer cleans the data.
func (r *EtcdClusterReconciler) driveSuccessor(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, remote, predRemote client.Client, ml *clientv3.MemberListResponse, p memberPlacement,
	pred *memberv1alpha1.Member, status *etcdclusterv1alpha1.EtcdClusterStatus) (bool, error) {

	target := q.Spec.Image
	var qm memberv1alpha1.Member
	if err := remote.Get(ctx, client.ObjectKey{Namespace: q.Name, Name: p.Member}, &qm); err != nil {
		return false, fmt.Errorf("reading Member %s: %w", p.Member, err)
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
				return false, nil
			}
			r.replacing(ctx, q, "waiting for successor %s to join and be promoted", p.Member)
			return false, nil
		}
		if !memberAtTarget(&qm, target) {
			// The target moved under the roll (a re-classified move):
			// abort the successor created for the superseded target —
			// the engine removes it from raft once it is no longer placed —
			// and the roll restarts toward the new target.
			if err := remote.Delete(ctx, &qm); err != nil && !apierrors.IsNotFound(err) {
				return false, fmt.Errorf("aborting successor Member %s: %w", p.Member, err)
			}
			r.record(q, "Warning", "SuccessorAborted", fmt.Sprintf(
				"Successor %s was created for image %s but the target is now %s; restarting the replacement",
				p.Member, qm.Spec.Image, target))
			r.replacing(ctx, q, "aborting successor %s created for a superseded target", p.Member)
			return false, nil
		}
		// The overlap baseline: the settled members (the predecessor
		// included — it votes until the flip) plus the successor, exactly.
		names := append(currentMemberNames(q), p.Member)
		if !raftNamesMatch(ml.Members, names) {
			r.replacing(ctx, q, "waiting for the membership to settle around successor %s", p.Member)
			return false, nil
		}
		baseline := idsOfNames(ml.Members, names)
		if err := r.gateMember(ctx, q, cli, remote, p, baseline, target); err != nil {
			return false, fmt.Errorf("health gate failed for %s: %w", p.Member, err)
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
			return false, fmt.Errorf("flipping status.placement.current to %s: %w", p.Member, err)
		}
		status.Placement.Current = append([]etcdclusterv1alpha1.PlacementMember{}, q.Status.Placement.Current...)
		r.record(q, "Normal", "MemberReplaced", fmt.Sprintf(
			"Member %s replaced by %s on %s; retiring the predecessor from raft", pred.Name, p.Member, p.DataPlane))
		r.replacing(ctx, q, "member %s replaced by %s on %s", pred.Name, p.Member, p.DataPlane)
		return false, nil
	}

	// Post-flip: the successor is current; the predecessor must be out of
	// raft before its data is cleaned.
	if memberByName(ml.Members, pred.Name) != nil {
		r.replacing(ctx, q, "waiting for predecessor %s to leave the raft member list", pred.Name)
		return false, nil
	}
	names := currentMemberNames(q)
	if !raftNamesMatch(ml.Members, names) {
		r.replacing(ctx, q, "waiting for the membership to settle at %d members", len(names))
		return false, nil
	}
	baseline := idsOfNames(ml.Members, names)
	if err := r.gateMember(ctx, q, cli, remote, p, baseline, target); err != nil {
		return false, fmt.Errorf("health gate failed for %s: %w", p.Member, err)
	}

	// The predecessor is out of raft and the successor gated: delete the
	// predecessor's Member so its finalizer cleans the data (hostPath
	// wipe / claim delete — a replacement never retains it).
	if err := predRemote.Delete(ctx, pred); err != nil && !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("deleting predecessor Member %s: %w", pred.Name, err)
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
			return false, fmt.Errorf("clearing the spent successor-of record of %s: %w", p.Member, err)
		}
	}
	r.record(q, "Normal", "MemberRetired", fmt.Sprintf(
		"Predecessor %s deleted after its replacement by %s; its finalizer cleans the data", pred.Name, p.Member))
	r.replacing(ctx, q, "predecessor %s retired, succeeded by %s", pred.Name, p.Member)
	return false, nil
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
// earlier incarnation of the suffix left behind).
func (r *EtcdClusterReconciler) createSuccessor(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	plane, zone string, p memberPlacement, placements []memberPlacement) (bool, error) {

	remote, err := r.dataplaneClient(ctx, plane)
	if err != nil {
		return false, err
	}
	var members memberv1alpha1.MemberList
	if err := remote.List(ctx, &members, client.InNamespace(q.Name)); err != nil {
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
	return false, nil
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
		if err := remote.Get(ctx, client.ObjectKey{Namespace: q.Name, Name: p.Member}, &qm); err != nil {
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

	setCondition(ctx, r, q, conditionUpdating, metav1.ConditionTrue, reasonReplacing,
		fmt.Sprintf("Replacing members to reach %s: %s", q.Spec.Image, fmt.Sprintf(format, args...)))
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
// package defaults otherwise.
func (r *EtcdClusterReconciler) gateCadence() (timeout, interval time.Duration) {
	if r.updateGateTimeout > 0 {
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

// rollInPlace moves the quorum to spec.image one member at a time,
// leader last, through data-retaining member replacement (#42 ND2):
// each member is replaced by a successor of the same identity on the
// target image, which restarts etcd on the retained data — same member
// ID, replayed WAL. Every member is gated before the roll moves on,
// including one already on the target image: a member that failed its
// gate is re-gated, never skipped (#27). Membership is never mutated:
// the gate fails if the member set changes.
func (r *EtcdClusterReconciler) rollInPlace(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement) error {

	cli, err := r.updateProbeFor(ctx, q, liveClientURLs(r.liveMemberEndpoints(ctx, q, placements)))
	if err != nil {
		return err
	}
	defer func() { _ = cli.Close() }()
	return r.rollInPlaceOn(ctx, q, cli, placements)
}

// rollInPlaceOn is rollInPlace against an explicit quorum probe, so the
// roll and its gate can be exercised without a live etcd.
func (r *EtcdClusterReconciler) rollInPlaceOn(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, placements []memberPlacement) error {

	// Invariance baseline: the member set must be identical before,
	// during, and after the roll.
	baseline, err := memberIDs(ctx, cli)
	if err != nil {
		return err
	}

	order := orderLeaderLast(placements, leaderName(ctx, cli))

	for _, p := range order {
		if p.Retiring {
			continue // a member on its way out is never rolled
		}
		member := p.Member
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return err
		}
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: q.Name, Name: member}, &qm); err != nil {
			return fmt.Errorf("reading Member %s: %w", member, err)
		}
		if !memberAtTarget(&qm, q.Spec.Image) {
			r.record(q, "Normal", "MemberUpdating", fmt.Sprintf("Updating member %s to %s", member, q.Spec.Image))
			if err := r.replaceMemberForPatch(ctx, q, remote, member, q.Spec.Image); err != nil {
				return fmt.Errorf("replacing Member %s: %w", member, err)
			}
			// The replacement moved the member's client NodePort: repin the
			// probe to the live member endpoints before re-adopting the peer
			// port, or the LAST replacement leaves the probe with no
			// reachable endpoint at all (the list it was built from is the
			// pre-roll status).
			r.refreshProbeEndpoints(ctx, q, cli, placements)
			// ND2: the successor's recreated Service has NEW NodePorts —
			// re-adopt the peer port into the raft before the next member
			// is rolled, while the survivors can commit the conf change.
			if err := r.readoptSuccessorPort(ctx, q, cli, remote, member); err != nil {
				return fmt.Errorf("re-adopting the peer port of replaced Member %s: %w", member, err)
			}
		}

		// ND2: the successor restarts on retained data, and etcd validates
		// the bootstrap list's member set against the membership restored
		// from that data — a list left from the member's join time names
		// members later replacements retired (observed live: act A4's
		// successor crash-looped on "member count is unequal"). The list is
		// refreshed from the live membership before the gate, for a member
		// replaced this pass and for one already on the target image whose
		// list never settled (an interrupted roll).
		if err := r.refreshBootstrapList(ctx, q, cli, remote, p); err != nil {
			return err
		}

		// The gate also covers members already on the target image (#27):
		// appliedImage advances only after every member gated in one pass.
		if err := r.gateMember(ctx, q, cli, remote, p, baseline, q.Spec.Image); err != nil {
			if rbErr := r.rollbackMember(ctx, q, cli, remote, p, baseline); rbErr != nil {
				return errors.Join(fmt.Errorf("health gate failed for %s: %w", member, err), rbErr)
			}
			return fmt.Errorf("health gate failed for %s: %w", member, err)
		}
		r.record(q, "Normal", "MemberUpdated", fmt.Sprintf("Member %s is healthy on %s", member, q.Spec.Image))
	}
	return nil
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
// image is not the applied one and there is an applied image to return to.
func rollInProgress(q *etcdclusterv1alpha1.EtcdCluster) bool {
	return q.Status.AppliedImage != "" && q.Spec.Image != q.Status.AppliedImage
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
//     is what makes a successor that never turns ready recoverable.
//
// A quorum that cannot be reached — no member has published an endpoint, no
// client, no member list — skips the hook silently, as reconcileAddresses
// does: the health gate reports real outages, and a single voter's list is
// written by projection once it answers. The checks that need no etcd read
// run first, so a steady quorum never builds a probe.
func (r *EtcdClusterReconciler) reconcileInPlaceHook(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement) error {

	log := logf.FromContext(ctx)
	watch := rollInProgress(q) && !successorInFlight(placements)
	needsList := false
	for _, p := range settledPlacements(placements) {
		needsList = needsList || (p.Exists && !p.Bootstrapped)
	}
	if !needsList && !watch {
		return nil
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
		log.V(1).Info("Member list unavailable; skipping in-place roll recovery", "error", err)
		return nil
	}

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

	if !watch {
		return nil
	}
	baseline := memberIDsOf(ml.Members)
	timeout, _ := r.gateCadence()
	for _, p := range settledPlacements(placements) {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return err
		}
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: q.Name, Name: p.Member}, &qm); err != nil {
			if apierrors.IsNotFound(err) {
				continue // not projected: the projection phase owns it
			}
			return fmt.Errorf("reading Member %s: %w", p.Member, err)
		}
		if !stepDeadlinePassed(q, &qm, time.Now(), timeout) {
			continue
		}
		if _, _, err := r.checkStep(ctx, q, cli, remote, p, &qm, baseline); err != nil {
			return err
		}
	}
	return nil
}

// checkStep observes the gate of a member the roll has already moved to the
// target image, once, and rolls the member back when the gate does not hold
// and its step deadline has passed. ok reports that the gate holds; a
// non-nil error is the rollback (or its failure) and ends the pass. Both
// the watchdog and the update phase decide through it, so a stalled step is
// judged by one rule.
func (r *EtcdClusterReconciler) checkStep(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, remote client.Client, p memberPlacement, qm *memberv1alpha1.Member,
	baseline []uint64) (ok bool, why string, err error) {

	ok, why = r.gateObserve(ctx, q, cli, remote, p, baseline, q.Spec.Image)
	if ok {
		return true, "", nil
	}
	timeout, _ := r.gateCadence()
	if stepDeadlinePassed(q, qm, time.Now(), timeout) {
		return false, why, r.rollbackStep(ctx, q, cli, remote, p, why)
	}
	return false, why, nil
}

// rollbackStep reverts a stalled in-place step (ND6, ADR-0040 V7): the
// member is replaced back to status.appliedImage through the same
// retention path, its successor is given its ports and bootstrap list, the
// rollback is recorded, Updating reads False/HealthGateFailed naming the
// member, and the error is returned so controller-runtime backs the quorum
// off. The rolled-back member is not gated here: later passes reach it like
// any member, and the roll retries only once it is ready and the quorum
// healthy again. Patch-level rollback is measured safe; a version-line
// crossing never gets here — the classifier routes it to replacement.
func (r *EtcdClusterReconciler) rollbackStep(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, remote client.Client, p memberPlacement, why string) error {

	member := p.Member
	from := q.Status.AppliedImage
	if from == "" {
		return fmt.Errorf("cannot roll member %s back: no applied image is recorded", member)
	}
	if err := r.replaceMemberForPatch(ctx, q, remote, member, from); err != nil {
		return fmt.Errorf("rolling Member %s back to %s: %w", member, from, err)
	}
	r.startSuccessor(ctx, q, cli, remote, p)
	r.record(q, "Warning", "MemberRolledBack", fmt.Sprintf(
		"Member %s rolled back to %s after a failed health gate: %s", member, from, why))
	err := fmt.Errorf("health gate failed for %s: %s; rolled back to %s", member, why, from)
	setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, "HealthGateFailed", err.Error())
	return err
}

// startSuccessor is the tail of every in-place step, run in the same pass
// as the replacement: wait, bounded, for the successor's Service to publish
// its NodePorts (the plane assigns them synchronously), then refresh its
// bootstrap list so its pod can start. Neither failing is an error: the
// next pass's lag repair re-adopts the peer port (ND2, readvertise.go) and
// the pre-gate hook refreshes a list that is still empty (#50) — a single
// voter's quorum cannot list its members while it is down at all.
func (r *EtcdClusterReconciler) startSuccessor(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, remote client.Client, p memberPlacement) {

	log := logf.FromContext(ctx)
	key := client.ObjectKey{Namespace: q.Name, Name: p.Member}
	if !r.awaitPeerPort(ctx, remote, key) {
		log.V(1).Info("Successor did not publish its peer NodePort in time", "member", p.Member)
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

// replaceMemberForPatch replaces one member with a successor of the same
// identity on targetImage, retaining its data (ND1, ND2): the retention
// latch is patched on, the member is deleted, and once its finalizer has
// released — a PVC-backed member's claims stripped of their owner
// references and annotated, a hostPath member's directory left on its
// node — the successor is created from the saved spec on the target
// image and restarts etcd on the retained data. spec.image is never
// mutated in place: member-side admission freezes it for the member's
// life, and the plane cannot verify a digest-pinned image.
func (r *EtcdClusterReconciler) replaceMemberForPatch(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	remote client.Client, member, targetImage string) error {

	key := client.ObjectKey{Namespace: q.Name, Name: member}
	var live memberv1alpha1.Member
	if err := remote.Get(ctx, key, &live); err != nil {
		return fmt.Errorf("reading Member %s: %w", member, err)
	}
	savedSpec := *live.Spec.DeepCopy()

	// ND1: the latch goes on before the deletion, so the finalizer
	// retains the data the successor must restart on.
	base := live.DeepCopy()
	live.Spec.RetainData = true
	err := remote.Patch(ctx, &live, client.MergeFrom(base))
	if apierrors.IsConflict(err) {
		// One retry on conflict: re-read, re-latch.
		var fresh memberv1alpha1.Member
		if err := remote.Get(ctx, key, &fresh); err != nil {
			return fmt.Errorf("re-reading Member %s: %w", member, err)
		}
		freshBase := fresh.DeepCopy()
		fresh.Spec.RetainData = true
		err = remote.Patch(ctx, &fresh, client.MergeFrom(freshBase))
	}
	if err != nil {
		return fmt.Errorf("latching spec.retainData on Member %s: %w", member, err)
	}

	if err := remote.Delete(ctx, &live); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("deleting Member %s: %w", member, err)
	}
	if err := awaitMemberGone(ctx, remote, key, member); err != nil {
		return err
	}

	// The successor keeps the member's identity — same name, quorum,
	// advertisement, data dir, zone, claim templates, TLS and ports — and
	// carries only the new image. The Service is deliberately not
	// retained: a changed NodePort re-adopts through the existing
	// ADR-0030/0036 path. The bootstrap list is deliberately NOT retained
	// either: etcd validates the --initial-cluster member set against the
	// membership restored from the retained WAL, and a list saved at the
	// member's own join time names members that later replacements retired
	// (and its own previous peer port), so the roll refreshes it from the
	// live membership (refreshBootstrapList) before the gate opens.
	successor := &memberv1alpha1.Member{
		ObjectMeta: metav1.ObjectMeta{
			Name:        member,
			Namespace:   q.Name,
			Annotations: map[string]string{memberv1alpha1.AnnotationReplacedFrom: string(live.UID)},
		},
		Spec: savedSpec,
	}
	successor.Spec.Image = targetImage
	successor.Spec.RetainData = false
	successor.Spec.InitialCluster = nil
	if err := remote.Create(ctx, successor); err != nil {
		return fmt.Errorf("creating successor Member %s on %s: %w", member, targetImage, err)
	}
	r.record(q, "Normal", "MemberReplacedInPlace", fmt.Sprintf(
		"Member %s replaced in place on %s, data retained (predecessor UID %s)", member, targetImage, live.UID))
	return nil
}

// postRollSnapshot probes the quorum's health and versions at the given
// endpoints through the update engine's probe (a test fake when one is
// injected).
func (r *EtcdClusterReconciler) postRollSnapshot(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	endpoints []string) (*healthSnapshot, error) {

	cli, err := r.updateProbeFor(ctx, q, endpoints)
	if err != nil {
		return nil, err
	}
	defer func() { _ = cli.Close() }()
	return snapshotOf(ctx, cli, int(q.Spec.Members), endpoints)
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

// liveEndpoint is one member's client and peer URL as its Member object
// reports them now: the adopted address and the NodePorts its current
// Service was assigned (Peer is empty until the peer port is published),
// plus the etcd version its pod-start stamp reports (#44; empty until
// the member's pod has one).
type liveEndpoint struct {
	Member, Client, Peer, Version string
}

// liveClientURLs renders live endpoints as their client URLs, in order.
func liveClientURLs(live []liveEndpoint) []string {
	eps := make([]string, 0, len(live))
	for _, e := range live {
		eps = append(eps, e.Client)
	}
	return eps
}

// liveMemberEndpoints returns the members' live endpoints, read fresh
// from their Member objects: an in-place roll moves every member's
// NodePorts, so the update engine's probes and its post-roll publication
// must read the members, never a status snapshot — the persisted one can
// lag by whole passes, and the in-pass one predates the roll.
func (r *EtcdClusterReconciler) liveMemberEndpoints(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement) []liveEndpoint {

	var live []liveEndpoint
	for _, p := range placements {
		if p.Retiring {
			continue // a retiring member's endpoint is going away
		}
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			continue
		}
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: q.Name, Name: p.Member}, &qm); err != nil {
			continue
		}
		addr := qm.Spec.Advertisement.Address
		if qm.Status.ClientNodePort == 0 || addr == "" {
			continue
		}
		e := liveEndpoint{
			Member: p.Member, Version: qm.Status.EtcdVersion,
			Client: fmt.Sprintf("https://%s:%d", addr, qm.Status.ClientNodePort),
		}
		if qm.Status.PeerNodePort != 0 {
			e.Peer = fmt.Sprintf("https://%s:%d", addr, qm.Status.PeerNodePort)
		}
		live = append(live, e)
	}
	return live
}

// refreshProbeEndpoints repins the roll's quorum probe to the members'
// live client endpoints (liveMemberEndpoints): every in-place
// replacement recreates the member's Service, moving its client
// NodePort, so the endpoint list the probe was built from is dead once
// the last not-yet-rolled member is replaced — the gate and the next
// re-adoption would then have no reachable endpoint at all. The live
// client (clientv3.Client) implements SetEndpoints; test fakes keep
// their fixed membership and ignore the refresh.
func (r *EtcdClusterReconciler) refreshProbeEndpoints(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, placements []memberPlacement) {

	setter, ok := cli.(interface{ SetEndpoints(...string) })
	if !ok {
		return
	}
	if live := r.liveMemberEndpoints(ctx, q, placements); len(live) > 0 {
		setter.SetEndpoints(liveClientURLs(live)...)
	}
}

// readoptSuccessorPort re-adopts an in-place successor's new peer NodePort
// into the raft (#42, ND2). The successor's Service is deliberately not
// retained, so its NodePorts differ from the predecessor's, and the raft
// membership still names the dead old port: the restarted member is then
// reachable only through its own outbound connections, which carries the
// quorum while not-yet-rolled members remain but partitions it once the
// last of them is replaced (observed live: the third member's gate never
// passed). The conf change is committed here, while the members not yet
// rolled are up to form the majority with the moving one down —
// ADR-0036's one-of-three rule. A single-voter quorum cannot commit it
// with its only member down; there the readvertise phase's lag repair
// updates the URL once the member answers.
func (r *EtcdClusterReconciler) readoptSuccessorPort(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, remote client.Client, member string) error {

	key := client.ObjectKey{Namespace: q.Name, Name: member}
	timeout, interval := r.gateCadence()
	deadline := time.Now().Add(timeout)
	var address string
	var peerPort int32
	for time.Now().Before(deadline) {
		var probe memberv1alpha1.Member
		if err := remote.Get(ctx, key, &probe); err == nil &&
			probe.Status.PeerNodePort != 0 && probe.Spec.Advertisement.Address != "" {
			address = probe.Spec.Advertisement.Address
			peerPort = probe.Status.PeerNodePort
			break
		}
		time.Sleep(interval)
	}
	if peerPort == 0 {
		return fmt.Errorf("successor %s did not publish its peer NodePort within %s", member, timeout)
	}
	target := fmt.Sprintf("https://%s:%d", address, peerPort)

	cctx, cancel := etcdCallCtx(ctx)
	ml, err := cli.MemberList(cctx)
	cancel()
	if err != nil {
		return fmt.Errorf("listing members to re-adopt %s's peer port: %w", member, err)
	}
	m := memberByName(ml.Members, member)
	if m == nil {
		return fmt.Errorf("member %s is not in the raft list; cannot re-adopt its peer port", member)
	}
	voters := 0
	for _, mm := range ml.Members {
		if !mm.IsLearner {
			voters++
		}
	}
	if voters > 1 && !slices.Contains(m.PeerURLs, target) {
		return r.updatePeerURL(ctx, q, cli, member, m, target)
	}
	return nil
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
	if err := remote.Get(ctx, client.ObjectKey{Namespace: q.Name, Name: member}, &qm); err != nil {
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
	// act A4's successor waited until the suite was stopped). Everything
	// else in the successor's spec was saved from its predecessor, so the
	// list and its state are the whole write.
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

// awaitMemberGone waits for a deleted Member to disappear: its finalizer
// must release the retained data before the successor can adopt it.
// Bounded; past the bound the error names the finalizer.
func awaitMemberGone(ctx context.Context, remote client.Client, key client.ObjectKey, member string) error {
	deadline := time.Now().Add(patchDeleteTimeout)
	for {
		var probe memberv1alpha1.Member
		err := remote.Get(ctx, key, &probe)
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("reading Member %s during deletion: %w", member, err)
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("member %s did not disappear within %s: its data-retention finalizer may be stuck",
				member, patchDeleteTimeout)
		}
		time.Sleep(patchDeleteInterval)
	}
}

// rollbackMember reverts one member to the image of the last successful
// roll through the same retention path, and gates it once (ND6): a
// failed patch gate must not leave the quorum mixed beyond the member it
// stopped on. Patch-level rollback is measured safe (the plan's probe);
// a version-line crossing never gets here — the classifier routes it to
// replacement.
func (r *EtcdClusterReconciler) rollbackMember(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, remote client.Client, p memberPlacement, baseline []uint64) error {

	member := p.Member
	from := q.Status.AppliedImage
	if from == "" {
		return fmt.Errorf("cannot roll member %s back: no applied image is recorded", member)
	}
	if err := r.replaceMemberForPatch(ctx, q, remote, member, from); err != nil {
		return fmt.Errorf("rolling Member %s back to %s: %w", member, from, err)
	}
	// The rolled-back member's Service was recreated too: its new peer
	// port needs the same re-adoption (ND2), or the member restarts on a
	// URL the rest of the quorum cannot dial.
	if err := r.readoptSuccessorPort(ctx, q, cli, remote, member); err != nil {
		return fmt.Errorf("re-adopting the peer port of rolled-back Member %s: %w", member, err)
	}
	// The rolled-back successor restarts on retained data like any other:
	// its bootstrap list needs the same refresh (ND2).
	if err := r.refreshBootstrapList(ctx, q, cli, remote, p); err != nil {
		return err
	}
	r.record(q, "Warning", "MemberRolledBack", fmt.Sprintf(
		"Member %s rolled back to %s after a failed health gate", member, from))
	// The rollback gate's version expectation is the applied image's own
	// measurement (see gateMember): the member now runs the operand
	// version of the last successful roll, which legitimately differs
	// from the one the aborted roll was moving to.
	return r.gateMember(ctx, q, cli, remote, p, baseline, from)
}

// gateMember waits until the rolled member is back and the quorum is
// healthy again: gateObserve, polled until it holds or the gate's budget is
// spent. The replacement engine's gates block this way; the in-place step
// machine observes once per pass instead (rollInPlaceStep, ADR-0044).
func (r *EtcdClusterReconciler) gateMember(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, remote client.Client, p memberPlacement,
	baseline []uint64, targetImage string) error {

	timeout, interval := r.gateCadence()
	deadline := time.Now().Add(timeout)
	why := "no observation was made"
	for time.Now().Before(deadline) {
		var ok bool
		if ok, why = r.gateObserve(ctx, q, cli, remote, p, baseline, targetImage); ok {
			return nil
		}
		time.Sleep(interval)
	}
	return fmt.Errorf("member %s did not become healthy on %s within %s: %s", p.Member, targetImage, timeout, why)
}

// gateObserve is ONE observation of the member gate: it reads the member
// and the quorum once and reports whether the gate holds and, when it does
// not, why. The gate reads only observed state: the member's status
// reports the target image with a ready pod, its raft entry is a voting
// member, the quorum is healthy with a leader and an unchanged member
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

	// The expected operand version is the measured version of the image
	// the member is gated on: status.measuredImage for spec.image — the
	// roll gate has verified it before any roll starts — and, for the
	// rollback's applied image, the digest-keyed cache's measurement of
	// it. Empty (the rollback of an image whose measurement aged out of
	// the in-memory cache across an operator restart) leaves the gate to
	// its health and readiness assertions: the applied image is the last
	// verified roll's.
	expectedVersion := q.Status.MeasuredImage.EtcdVersion
	if targetImage != q.Spec.Image {
		expectedVersion, _ = r.measuredEtcdVersionOf(targetImage)
	}

	var qm memberv1alpha1.Member
	if err := remote.Get(ctx, client.ObjectKey{Namespace: q.Name, Name: p.Member}, &qm); err != nil {
		return false, fmt.Sprintf("the Member is not readable: %v", err)
	}
	cctx, cancel := etcdCallCtx(ctx)
	ml, err := cli.MemberList(cctx)
	cancel()
	if err != nil {
		return false, fmt.Sprintf("the quorum's members are not listable: %v", err)
	}
	snap, err := snapshotOf(ctx, cli, len(baseline), memberListEndpoints(ml))
	if err != nil {
		return false, fmt.Sprintf("the quorum is not probeable: %v", err)
	}
	why := gateUnmet(&qm, memberByName(ml.Members, p.Member), snap, memberIDsOf(ml.Members), baseline,
		targetImage, expectedVersion)
	return why == "", why
}

// gateSatisfied evaluates one observation of the member gate: true when
// gateUnmet has nothing to report.
func gateSatisfied(qm *memberv1alpha1.Member, raft *etcdserverpb.Member, snap *healthSnapshot,
	ids, baseline []uint64, targetImage, expectedVersion string) bool {
	return gateUnmet(qm, raft, snap, ids, baseline, targetImage, expectedVersion) == ""
}

// gateUnmet evaluates one observation of the member gate and returns the
// first condition that does not hold, "" when all do, in order: the
// member's status reports the target image with a ready pod; its raft
// entry exists and is a voting member; the quorum is healthy with a leader
// and an unchanged member set; and the member reports the expected operand
// version — the measured version of the image it was rolled onto. An empty
// expectedVersion (the rollback path, whose target is not spec.image and
// whose measurement may have aged out) skips the version assertion.
func gateUnmet(qm *memberv1alpha1.Member, raft *etcdserverpb.Member, snap *healthSnapshot,
	ids, baseline []uint64, targetImage, expectedVersion string) string {

	switch {
	case qm == nil:
		return "the Member is not readable"
	case qm.Status.Image != targetImage:
		return fmt.Sprintf("the Member reports image %s, not %s", qm.Status.Image, targetImage)
	case memberReady(qm) != metav1.ConditionTrue:
		return "the member's pod is not ready"
	case raft == nil:
		return "the member is not in the raft member list"
	case raft.IsLearner:
		return "the member is still a learner"
	case !snap.Healthy || !snap.HasLeader:
		return "the quorum is not healthy with a leader"
	case !idsEqual(ids, baseline):
		return "the member set changed"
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
