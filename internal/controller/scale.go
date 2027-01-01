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

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

const (
	scaleGateTimeout  = 180 * time.Second // per member
	scaleGateInterval = 5 * time.Second
)

// errAwaitingScheduling means a joining member has been projected but its pod
// has not been scheduled, or its Service has not published the peer NodePort,
// so there is no node address to adopt and register as the learner's peer URL
// yet. The caller requeues instead of treating it as a failure.
var errAwaitingScheduling = errors.New("waiting for the joining member's pod to be scheduled and its Service to publish its peer NodePort")

var (
	errScaleWaiting     = errors.New("waiting for membership to converge")
	errScaleStabilizing = fmt.Errorf("waiting for the quorum to stabilize after member removal: %w", errScaleWaiting)
)

const reasonScaleStabilizing = "AwaitingQuorumStabilization"

func scalingStabilization(q *etcdclusterv1alpha1.EtcdCluster) *metav1.Condition {
	c := meta.FindStatusCondition(q.Status.Conditions, conditionScaling)
	if c != nil && c.Status == metav1.ConditionTrue && c.Reason == reasonScaleStabilizing {
		return c
	}
	return nil
}

func (r *EtcdClusterReconciler) scaleGateCadence() (timeout, interval time.Duration) {
	timeout, interval = scaleGateTimeout, scaleGateInterval
	if r.scaleGateTimeout > 0 {
		timeout = r.scaleGateTimeout
	}
	if r.scaleGateInterval > 0 {
		interval = r.scaleGateInterval
	}
	return timeout, interval
}

// membershipDrift is the difference between live etcd membership and the
// expected member set (the target placement).
type membershipDrift struct {
	toAdd        []memberPlacement      // expected members that are neither voters nor in-flight learners
	toPromote    map[string]uint64      // memberName -> learner ID (interrupted growth to resume)
	toRemove     []*etcdserverpb.Member // live members expected nowhere (shrink targets, orphan learners)
	voterCount   int
	learnerCount int
	// namedVoters counts the voters matched by their own started name, not
	// by a peer URL alone: the settled-roster check of
	// withdrawSettledScaling reads it.
	namedVoters int
}

func (d membershipDrift) needsChange() bool {
	return len(d.toAdd) > 0 || len(d.toRemove) > 0 || len(d.toPromote) > 0
}

// classifyMembership matches live members to expected placements by name,
// or by peer URL when a joining member has not started yet (etcd leaves
// the name empty until the member boots).
func classifyMembership(members []*etcdserverpb.Member, placements []memberPlacement) membershipDrift {
	expectedByName := map[string]memberPlacement{}
	expectedByURL := map[string]memberPlacement{}
	for _, p := range placements {
		expectedByName[p.Member] = p
		// A member is known by the peer URL it has AND the one it is about to
		// have, so a learner registered under either — the adopted address, or
		// the observed one a re-advertise is moving to — is still recognised
		// (identity by peer URL survives a move, ADR-0036).
		for _, u := range []string{memberPeerURL(p), memberTargetPeerURL(p)} {
			if u != "" {
				expectedByURL[u] = p
			}
		}
	}

	drift := membershipDrift{toPromote: map[string]uint64{}}
	covered := map[string]bool{}
	for _, m := range members {
		var p memberPlacement
		found := false
		if m.Name != "" {
			p, found = expectedByName[m.Name]
		}
		byName := found
		if !found {
			for _, u := range m.PeerURLs {
				if p, found = expectedByURL[u]; found {
					break
				}
			}
		}
		if !found {
			drift.toRemove = append(drift.toRemove, m)
			continue
		}
		if m.IsLearner {
			drift.toPromote[p.Member] = m.ID
			drift.learnerCount++
		} else {
			covered[p.Member] = true
			drift.voterCount++
			if byName {
				drift.namedVoters++
			}
		}
	}
	for _, p := range placements {
		if !covered[p.Member] {
			if _, inFlight := drift.toPromote[p.Member]; !inFlight {
				drift.toAdd = append(drift.toAdd, p)
			}
		}
	}
	return drift
}

// membershipProbe builds the etcd client the membership engine mutates
// through (ADR-0019): the update engine's injected fake when a test sets
// one, else the quorum client pinned to this pass's endpoints.
func (r *EtcdClusterReconciler) membershipProbe(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement) (quorumProbe, error) {

	if r.buildMembershipProbe != nil {
		return r.buildMembershipProbe(ctx, q, placements)
	}
	return r.quorumClient(ctx, q, placements)
}

// membershipDrift probes the live quorum and classifies drift. Errors
// when the quorum is unreachable or not yet bootstrapped (callers skip
// membership reconciliation then; the health gate surfaces real outages).
func (r *EtcdClusterReconciler) membershipDrift(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement) (membershipDrift, error) {

	cli, err := r.membershipProbe(ctx, q, placements)
	if err != nil {
		return membershipDrift{}, err
	}
	defer func() { _ = cli.Close() }()

	cctx, cancel := etcdCallCtx(ctx)
	ml, err := cli.MemberList(cctx)
	cancel()
	if err != nil {
		return membershipDrift{}, fmt.Errorf("listing members: %w", err)
	}
	return classifyMembership(ml.Members, placements), nil
}

// reconcileMembership aligns live membership with the target placement
// (ADR-0019): growth adds members one at a time through the learner flow
// (add -> join -> catch up -> promote; ADR-0005's safe ordering), shrink
// removes members one at a time with leader safety and a health gate
// between steps. all is the FULL placement list — retirees included — so
// the destination gate can credit a plane that already hosts a settled
// member of this quorum; placements is the active set the drift is
// classified against. Every membership action on a plane that hosts no
// settled member is gated first (#15 CY): a retiree is never removed, a
// learner shell never projected and a learner never registered onto a
// destination the canary has not proven for the image and args the new
// member would run.
func (r *EtcdClusterReconciler) reconcileMembership(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	all, placements []memberPlacement) (bool, error) {

	// Guard against stale snapshots: a spec change (e.g. a flip-back)
	// queued behind this reconcile must not be fought by membership
	// mutations computed from the old spec — a stale grow would re-add
	// members a fresh shrink just removed, orphaning projections. Re-read
	// and compare generations; the next reconcile re-classifies.
	var live etcdclusterv1alpha1.EtcdCluster
	if err := r.freshReader().Get(ctx, client.ObjectKeyFromObject(q), &live); err != nil {
		return false, err
	}
	logf.FromContext(ctx).Info("membership phase",
		"snapshotGeneration", q.Generation, "snapshotMembers", q.Spec.Members,
		"snapshotPlacementCurrent", len(q.Status.Placement.Current),
		"liveGeneration", live.Generation, "liveMembers", live.Spec.Members,
		"livePlacementTarget", len(live.Status.Placement.Target), "placements", len(placements))
	if live.Generation != q.Generation {
		return false, nil
	}

	if c := scalingStabilization(q); c != nil {
		// Finish the removal gate before the next membership step. The
		// next pass observes fresh placement and admission evidence.
		err := r.checkScaleStabilization(ctx, q, placements, c)
		return err == nil, err
	}
	cli, err := r.membershipProbe(ctx, q, placements)
	if err != nil {
		return false, err
	}
	defer func() { _ = cli.Close() }()

	// Dead-retiree exception to join-first ordering: etcd refuses to add
	// members ("etcdserver: unhealthy cluster") while a voting member is
	// down, so a replacement whose retiree is unreachable must remove it
	// first. Safe: a down member contributes nothing, and its removal
	// restores a fully healthy (smaller) quorum before the join proceeds.
	// Healthy retirees keep join-first (ADR-0005/0021).
	changed, err := r.removeUnreachableRetirees(ctx, q, cli, all, placements)
	if err != nil {
		return false, err
	}

	// Dead-predecessor exception of a same-plane replacement (#24,
	// ADR-0052): a successor whose predecessor no longer answers cannot
	// join while the dead member still votes — the same unhealthy-cluster
	// refusal the dead-retiree exception above removes — so the
	// predecessor leaves first, and the join proceeds against the
	// restored (smaller) healthy quorum. The predecessor stays in
	// status.placement.current until the flip (driveSuccessor) hands its
	// place to the successor, so it leaves the ENGINE's expected set here
	// only — dropped from this pass's placements, and dropped AGAIN on
	// every pass until the flip, so the grow loop is never tempted to
	// re-add it at its dead address. At most one replacement is ever in
	// flight, so the first live record is the whole obligation.
	ml, err := listScaleMembers(ctx, cli)
	if err != nil {
		return false, fmt.Errorf("listing members: %w", wrapMembershipError(err))
	}
	deadPred := ""
	for _, p := range placements {
		if p.SuccessorOf == "" || p.Retiring || p.Unreachable {
			continue
		}
		pred := memberByName(ml.Members, p.SuccessorOf)
		if pred != nil && memberReachable(ctx, cli, pred) {
			continue // still serving: join-first, the overlap holds (ADR-0005)
		}
		// The dead predecessor leaves only for a successor whose destination
		// is proven (#15 CY): its destination — plane and zone — is gated
		// before the quorum shrinks for it (a legacy same-plane successor's
		// plane by the retiree's presence only while the retiree SERVES, a
		// tuned one by its own probe evidence). The successor's scheduling
		// constraint must be enforceable too (#15): the quorum never shrinks
		// for a joiner a destination cannot place as pinned.
		if pred != nil {
			if err := r.gateDestination(ctx, q, all, p.DataPlane, p.Zone); err != nil {
				return false, err
			}
			if err := r.enforceableDestination(ctx, q, p); err != nil {
				return false, err
			}
			if err := r.shrinkMember(ctx, q, cli, pred, all, placements); err != nil {
				return false, err
			}
			changed = true
		}
		deadPred = p.SuccessorOf
		break
	}
	if deadPred != "" {
		if idx := slices.IndexFunc(placements, func(p memberPlacement) bool { return p.Member == deadPred }); idx >= 0 {
			placements = slices.Delete(placements, idx, idx+1)
		}
	}

	promoted, err := r.resumeLearners(ctx, q, cli, ml, placements)
	if err != nil {
		return false, err
	}
	changed = changed || promoted

	// A new join starts behind the destination gate (#15 CY): shell
	// projection and learner registration wait for the plane's proof.
	for i := range placements {
		p := &placements[i]
		cctx, cancel := etcdCallCtx(ctx)
		ml, err := cli.MemberList(cctx)
		cancel()
		if err != nil {
			return false, fmt.Errorf("listing members: %w", wrapMembershipError(err))
		}
		drift := classifyMembership(ml.Members, placements)
		if driftAdds(drift.toAdd, p.Member) {
			if err := r.gateDestination(ctx, q, all, p.DataPlane, p.Zone); err != nil {
				return false, err
			}
			if err := r.growMember(ctx, q, cli, p, 0, ml); err != nil {
				return false, err
			}
			changed = true
		}
	}

	// Shrink (and orphan-learner cleanup), one member at a time.
	for {
		cctx, cancel := etcdCallCtx(ctx)
		ml, err := cli.MemberList(cctx)
		cancel()
		if err != nil {
			return false, fmt.Errorf("listing members: %w", wrapMembershipError(err))
		}
		drift := classifyMembership(ml.Members, placements)
		if len(drift.toRemove) == 0 {
			return changed, nil
		}
		if err := r.shrinkMember(ctx, q, cli, drift.toRemove[0], all, placements); err != nil {
			return false, err
		}
		changed = true
	}
}

// Resume any registered learner before starting a new join or an ordinary
// retirement. Dead retirees and predecessors are handled first.
func (r *EtcdClusterReconciler) resumeLearners(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, ml *clientv3.MemberListResponse, placements []memberPlacement) (bool, error) {

	promoted := false
	drift := classifyMembership(ml.Members, placements)
	for i := range placements {
		p := &placements[i]
		id, inFlight := drift.toPromote[p.Member]
		if !inFlight {
			continue
		}
		if err := r.growMember(ctx, q, cli, p, id, ml); err != nil {
			return false, err
		}
		promoted = true
		var err error
		ml, err = listScaleMembers(ctx, cli)
		if err != nil {
			return false, fmt.Errorf("listing members: %w", wrapMembershipError(err))
		}
		drift = classifyMembership(ml.Members, placements)
	}
	return promoted, nil
}

// removeUnreachableRetirees runs the dead-retiree exception to join-first
// ordering (ADR-0005/0021): etcd refuses to add members while a voting
// member is down, so an unreachable member the expected set holds nowhere
// leaves first — a down member contributes nothing, and its removal
// restores a fully healthy (smaller) quorum before the join proceeds. A
// retiree whose successor's destination is not yet proven is NOT removed
// (#15 CY): removing it would shrink the quorum for a successor that may
// never join there — the destination gate holds the removal until the
// plane proves it can run what the successor would run.
//
// The successor is located by its record — successorPlacementOf, a same-plane
// replacement's SuccessorOf annotation — AND, when it has none, by the
// members waiting to join (#15): an ordinary selected target delta (a
// gapped plane's replacement the selector admitted into target) carries
// no successor-of annotation, yet its voter is retired exactly the same
// way, so every destination a pending joiner would land on is proven —
// and its scheduling constraint proven ENFORCEABLE (#15) — before the
// quorum shrinks for it: a destination that drops the field or renders
// its member without the hard arch constraints sees zero voter removals.
// An unreachable learner holds no vote and its removal shrinks nothing:
// it leaves without a destination gate.
func (r *EtcdClusterReconciler) removeUnreachableRetirees(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, all, placements []memberPlacement) (bool, error) {

	ml, err := listScaleMembers(ctx, cli)
	if err != nil {
		return false, fmt.Errorf("listing members: %w", wrapMembershipError(err))
	}
	drift := classifyMembership(ml.Members, placements)
	removed := false
	for _, m := range drift.toRemove {
		if memberReachable(ctx, cli, m) {
			continue
		}
		if !m.IsLearner {
			// The voter's removal is ahead of a join: every destination a
			// pending joiner would land on is proven and its scheduling
			// constraint enforceable first (#15) — the record-named
			// successor of a same-plane replacement and the ordinary target
			// delta of a gap replacement alike. Each plane is gated exactly
			// once per destination — plane and zone: a probe's evidence may
			// not be cached (an in-memory cache rebuilt on restart), and a
			// legacy destination probe consumes its one-shot pod when it
			// answers — re-gating the same destination in one pass would
			// re-probe and hold.
			type destination struct{ plane, zone string }
			gates := []destination{}
			seen := map[destination]bool{}
			gate := func(d destination) {
				if d.plane != "" && !seen[d] {
					seen[d] = true
					gates = append(gates, d)
				}
			}
			for _, add := range drift.toAdd {
				gate(destination{add.DataPlane, add.Zone})
			}
			if s := successorPlacementOf(all, m.Name); s != nil {
				gate(destination{s.DataPlane, s.Zone})
			}
			for _, d := range gates {
				if err := r.gateDestination(ctx, q, all, d.plane, d.zone); err != nil {
					return false, err
				}
			}
			for _, add := range drift.toAdd {
				if err := r.enforceableDestination(ctx, q, add); err != nil {
					return false, err
				}
			}
			// A resumed learner (toPromote) is a joiner too (#15): its
			// promotion is gated below, and the quorum does not shrink for
			// it either until its destination stands at the contract.
			for name := range drift.toPromote {
				if p := placementOfMember(placements, name); p != nil {
					if err := r.enforceableDestination(ctx, q, *p); err != nil {
						return false, err
					}
				}
			}
		}
		if err := r.shrinkMember(ctx, q, cli, m, all, placements); err != nil {
			return false, err
		}
		removed = true
	}
	return removed, nil
}

// growMember runs the learner flow for one member: adopt the address of the
// scheduled pod, register the learner (unless an interrupted run already
// did), project the joining member (state=existing), then promote once etcd
// accepts it — etcd itself refuses promotion until the learner has caught up.
//
// A new joiner has no address when it is first seen: its pod does not exist
// yet. The Member is therefore projected first as a shell — no node, no
// address, no bootstrap list — and the member operator creates the pod and
// the Service; the pod is scheduled and waits at its gate. The caller requeues
// until the pod has a node and the Service has published its NodePort, then
// the next pass issues the certificate for that node IP (PKI runs before this
// phase) and this function adopts it: the learner is registered with the
// adopted peer URL and the Member is re-projected with the real initial
// cluster, which opens the gate (ADR-0030, ADR-0036).
func (r *EtcdClusterReconciler) growMember(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, p *memberPlacement, learnerID uint64, ml *clientv3.MemberListResponse) error {

	member := p.Member
	ref := etcdclusterv1alpha1.DataplaneReference{Name: p.DataPlane}

	// The admission and promotion gate (#15), ahead of both paths: the
	// joiner's scheduling constraint must be PROVEN enforceable on its
	// destination — the Member carries the pin its evidence produced, its
	// rendered pod is bound to that Member by the renderer's own identity,
	// hard-constrains the pin and sits on an eligible node — before the
	// quorum gains OR promotes its learner. A fresh add (toAdd) and an
	// interrupted learner resumed to promotion (toPromote) are gated alike:
	// a learner registered before this contract existed is promoted only
	// once its destination stands at it. A destination that drops the field
	// or renders its member without the constraints admits and promotes
	// nothing; a legacy joiner (no pin) passes untouched.
	if err := r.enforceableDestination(ctx, q, *p); err != nil {
		return err
	}

	if !p.adopted() {
		if !p.observed() {
			// Shells of a running quorum's joiners are state existing from the
			// start, so the pod carries the one-shot stale-data wipe.
			if err := r.projectMember(ctx, q, ref, *p, nil, clusterStateExisting, false, ""); err != nil {
				return err
			}
			return errAwaitingScheduling
		}
		p.adopt()
	} else if p.moved() {
		// A member that returned on a new node IP while it was out of the
		// quorum — a plane outage healed after the member was shrunk out —
		// carries a spec address that died with the old node, and the
		// re-advertise path cannot fix it: there is no live member to
		// MemberUpdate. Adopt the observed address into the spec here (the
		// same projection readvertise uses), or the learner below is
		// registered at a dead address and can never start, wedging the
		// quorum one voter short.
		if err := r.adoptMovedPlacement(ctx, q, p); err != nil {
			return err
		}
	}

	// Stale data from a previous membership would make the joiner resume
	// a dead member ID and never start (etcd ignores the --initial-*
	// flags whenever a data dir exists). The data-plane operator wipes it
	// with a one-shot init container on the member pod itself, using the
	// operand image (#16) — control no longer schedules cleaner pods on
	// the data planes. A started learner is already catching up on live
	// data and keeps it.

	members := ml.Members
	if learnerID == 0 {
		cctx, cancel := etcdCallCtx(ctx)
		resp, err := cli.MemberAddAsLearner(cctx, []string{memberPeerURL(*p)})
		cancel()
		if err != nil {
			// The add may have committed even though the reply was lost.
			fresh, listErr := listScaleMembers(ctx, cli)
			if listErr != nil {
				return fmt.Errorf("adding learner %s: %w (re-listing membership: %v)", member, wrapMembershipError(err), listErr)
			}
			existing := findLearnerByPeerURL(fresh.Members, memberPeerURL(*p))
			if existing == nil {
				return fmt.Errorf("adding learner %s: %w", member, wrapMembershipError(err))
			}
			learnerID, members = existing.ID, fresh.Members
		} else {
			learnerID = resp.Member.ID
			if len(resp.Members) > 0 {
				members = resp.Members
			}
		}
		r.record(q, "Normal", "MemberJoining", fmt.Sprintf("Member %s registered as learner", member))
	}

	// Joining member: current voters plus itself, state "existing".
	initialCluster := append(voterPeers(members), memberv1alpha1.MemberPeer{
		Name: member, PeerURL: memberPeerURL(*p),
	})
	if err := r.projectMember(ctx, q, ref, *p, initialCluster, clusterStateExisting, true, ""); err != nil {
		return err
	}

	observed, err := listScaleMembers(ctx, cli)
	if err != nil {
		return r.learnerWait(ctx, q, p)
	}
	m := findMemberByID(observed.Members, learnerID)
	if m == nil {
		return fmt.Errorf("learner %s disappeared from the member list", member)
	}
	promoted := !m.IsLearner
	if !promoted && m.Name != "" {
		pctx, cancel := etcdCallCtx(ctx)
		_, err := cli.MemberPromote(pctx, learnerID)
		cancel()
		promoted = err == nil
		if !promoted {
			// A failed RPC can still have committed the promotion.
			if fresh, err := listScaleMembers(ctx, cli); err == nil {
				m = findMemberByID(fresh.Members, learnerID)
				if m == nil {
					return fmt.Errorf("learner %s disappeared from the member list", member)
				}
				promoted = !m.IsLearner
			}
		}
	}
	if promoted {
		r.record(q, "Normal", "MemberPromoted", fmt.Sprintf("Member %s promoted to voter", member))
		return nil
	}
	return r.learnerWait(ctx, q, p)
}

func listScaleMembers(ctx context.Context, cli quorumProbe) (*clientv3.MemberListResponse, error) {
	cctx, cancel := etcdCallCtx(ctx)
	defer cancel()
	return cli.MemberList(cctx)
}

func (r *EtcdClusterReconciler) learnerWait(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster, p *memberPlacement) error {
	remote, err := r.dataplaneClient(ctx, p.DataPlane)
	if err != nil {
		return err
	}
	var m memberv1alpha1.Member
	key := client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: p.Member}
	if err := remote.Get(ctx, key, &m); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("reading joining Member %s: %w", p.Member, err)
	}
	timeout, _ := r.scaleGateCadence()
	if started := memberGateStarted(q, conditionScaling, m.CreationTimestamp); !started.IsZero() && time.Now().After(started.Add(timeout)) {
		return fmt.Errorf("learner %s did not join and promote within %s", p.Member, timeout)
	}
	return errScaleWaiting
}

// shrinkMember removes one member: leadership is moved off it first if
// needed (etcd refuses leader removal) — to a voter the placements still
// carry — then it is removed from etcd and its data-plane projection
// (namespace, cascading the Member, pod, and copied Secrets) is deleted.
// all is the FULL placement list — retirees included — so the mutation
// evidence gate can name the placements that remain for THIS removal step;
// placements is the active set the removal is classified against. Gated up
// front on the mutation evidence of #15 CY — a verified roster, distinct
// independently responding surviving voters of the step's expected
// placements and one credible common leader — and after the removal on the
// remaining quorum being healthy with a leader.
func (r *EtcdClusterReconciler) shrinkMember(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, m *etcdserverpb.Member, all, placements []memberPlacement) error {

	name := m.Name
	if name == "" {
		name = fmt.Sprintf("unnamed member %d", m.ID)
	}

	// The mutation evidence gate (#15 CY): a valid linearizable MemberList
	// proves consensus, but removing a voter is a disruptive mutation, and
	// a mutation needs more — distinct, independently responding, verified
	// voting endpoints of the quorum the listing names, associated
	// unambiguously with the placements that remain for this step and
	// excluding the departing member itself (its aliases answer as it,
	// never for the quorum it leaves), and one credible common leader. The
	// threshold is the actual current voting roster minus the actual
	// target; a listed voter no known placement holds counts in it but
	// never supplies evidence, and a roster that would hold no voter but
	// the target is never a quorum to mutate. Missing proof holds the
	// removal and requeues through the membership backoff; it is never a
	// proven loss. The step's survivors include the retirees a pass that
	// skipped this engine dropped from the placement list
	// (withRememberedRetirees): a 3 -> 1 shrink's later seat answers for the
	// quorum its earlier step leaves even after status.placement.current no
	// longer names it.
	if err := mutationEvidenceFor(ctx, cli, m, stepSurvivorsOf(r.withRememberedRetirees(ctx, q, all), m)); err != nil {
		return fmt.Errorf("%w: removing member %s: %w", errMembershipBackoff, name, err)
	}

	if lm, err := leaderOf(ctx, cli); err == nil && lm != nil && lm.ID == m.ID {
		survivor := func(c *etcdserverpb.Member) bool {
			if c.ID == m.ID {
				return false
			}
			for _, p := range placements {
				if p.Member == c.Name {
					return true
				}
			}
			return false
		}
		if _, err := transferLeadership(ctx, cli, survivor); err != nil {
			return fmt.Errorf("moving leadership off %s: %w", name, err)
		}
	}
	rctx, rcancel := etcdCallCtx(ctx)
	_, err := cli.MemberRemove(rctx, m.ID)
	rcancel()
	if err != nil {
		if isRetryableMembershipError(err) {
			// An unhealthy-cluster refusal (#31): pace the retry through
			// the backoff instead of erroring out.
			return fmt.Errorf("%w: removing member %s: %w", errMembershipBackoff, name, err)
		}
		return fmt.Errorf("removing member %s: %w", name, err)
	}
	r.record(q, "Normal", "MemberRemoved", fmt.Sprintf("Member %s removed from the quorum", name))

	// Delete the data plane's projection. A member's name is not its
	// plane (ND11: the -a/-b suffix), so the plane is looked up through
	// the placement and the remembered history; unstarted learners
	// (mid-growth flip-backs) are nameless and attribute via the
	// remembered peer URLs (ADR-0019). The plane is already gone from
	// the target placement, but its Dataplane object still resolves: the
	// finalizer holds until this cleanup is done — unless the plane also
	// hosts the member's same-plane successor, whose projection is not
	// ours to delete (#42, ND8).
	dpName := ""
	if m.Name != "" {
		dpName = planeOfMember(q, m.Name)
	}
	if dpName == "" {
		if km := knownMemberByPeerURLs(q, m.PeerURLs); km != nil {
			dpName = km.DataPlane
		}
	}
	if dpName != "" && !planeInTarget(q, dpName) {
		if remote, err := r.dataplaneClient(ctx, dpName); err == nil {
			// The identity namespace (#54, ADR-0049) — cleanupNamespace
			// resolves the published identity, falling back to the
			// derivation while status is being torn down.
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: r.cleanupNamespace(ctx, q)}}
			if err := remote.Delete(ctx, ns); client.IgnoreNotFound(err) != nil {
				return fmt.Errorf("deleting namespace %s on %s: %w", q.Name, dpName, err)
			}
		}
	}

	if quorumStabilized(ctx, cli, placements) {
		return nil
	}
	return errScaleStabilizing
}

func quorumStabilized(ctx context.Context, cli quorumProbe, placements []memberPlacement) bool {
	ml, err := listScaleMembers(ctx, cli)
	if err != nil || classifyMembership(ml.Members, placements).learnerCount != 0 {
		return false
	}
	for _, m := range ml.Members {
		if m.Name == "" {
			return false
		}
	}
	leader, err := leaderOf(ctx, cli)
	return err == nil && leader != nil
}

func (r *EtcdClusterReconciler) checkScaleStabilization(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, c *metav1.Condition) error {

	if cli, err := r.membershipProbe(ctx, q, placements); err == nil {
		defer func() { _ = cli.Close() }()
		if quorumStabilized(ctx, cli, placements) {
			return nil
		}
	}
	timeout, _ := r.scaleGateCadence()
	if !c.LastTransitionTime.IsZero() && time.Now().After(c.LastTransitionTime.Add(timeout)) {
		return fmt.Errorf("quorum did not stabilize after member removal within %s", timeout)
	}
	return errScaleStabilizing
}

// stepSurvivorsOf names the placements that remain for ONE removal step
// (#15 CY): the full known placement list minus the placement the
// departing member is — by name, or by peer URL, the identity contracts
// classifyMembership holds (placementHoldsMember). A member the engine
// knows nowhere (an orphan, a flipped predecessor) retires no placement:
// every known placement remains for its step — the seats a
// one-seat-at-a-time shrink removes LATER are still voters now, and their
// answers are legitimate evidence for this step. The result is what the
// mutation gate counts evidence through, never the threshold it is judged
// against: equating it with the final desired placements would hold a
// 3 -> 1 shrink's first step forever.
func stepSurvivorsOf(all []memberPlacement, m *etcdserverpb.Member) []memberPlacement {
	survivors := make([]memberPlacement, 0, len(all))
	for _, p := range all {
		if placementHoldsMember(p, m) {
			continue
		}
		survivors = append(survivors, p)
	}
	return survivors
}

// withRememberedRetirees returns all plus the placements of the retirees
// it no longer carries (#15 CY): status.placement.current lists settled
// members only, so a pass that persists status while this engine is
// skipped — a pending drift restart (#68), a membership listing that
// failed — drops a queued scale-down's retirees from it while they are
// still voters, and the next pass resolves no placement for them. Their
// answers are then exactly the "later seat" evidence stepSurvivorsOf
// counts for a one-seat-at-a-time shrink; without their placements the
// gate would treat them as strays and hold the shrink on every pass.
//
// A retiree is restored only from the quorum's own record, never guessed:
// a status.knownMembers entry (the persisted placement history: name, plane
// and peer URL, never derived from spec) whose plane the target no longer
// carries — a same-plane predecessor keeps its replacement record instead —
// and whose Member, read fresh from that plane, exists and is not a
// successor. A restored placement whose peer URL matches one all already
// carries is skipped, so restoring never makes an ID ambiguous and never
// takes evidence away. The restored placement is evidence identity only:
// the mutation gate still binds it to a verified listed voter by name and
// peer URL (rosterIDOfPlacement), still requires that voter's own answer,
// and still judges against the actual roster; a listed voter no record
// holds still supplies none.
func (r *EtcdClusterReconciler) withRememberedRetirees(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	all []memberPlacement) []memberPlacement {

	carried := make(map[string]bool, len(all))
	urls := make(map[string]bool, 2*len(all))
	for _, p := range all {
		carried[p.Member] = true
		for _, u := range []string{memberPeerURL(p), memberTargetPeerURL(p)} {
			if u != "" {
				urls[u] = true
			}
		}
	}
	out := slices.Clip(all)
	ns := r.fleetNamespace(ctx, q)
	for _, km := range q.Status.KnownMembers {
		if km.MemberName == "" || km.DataPlane == "" || carried[km.MemberName] || planeInTarget(q, km.DataPlane) {
			continue
		}
		carried[km.MemberName] = true
		remote, err := r.dataplaneClient(ctx, km.DataPlane)
		if err != nil {
			continue // an unreadable plane restores nothing: no evidence either way
		}
		m, err := currentMember(ctx, remote, ns, km.MemberName)
		if err != nil || m == nil || m.Annotations[successorOfAnnotation] != "" {
			continue
		}
		p := placementOf(etcdclusterv1alpha1.PlacementMember{Name: km.DataPlane, Member: km.MemberName}, m)
		p.Retiring = true
		if urls[memberPeerURL(p)] || urls[memberTargetPeerURL(p)] {
			continue
		}
		out = append(out, p)
	}
	return out
}

// placementHoldsMember reports whether the live raft member is the
// placement: by name first — the identity the projected Member carries —
// or by peer URL, the identity that survives a move (ADR-0036), the same
// contracts classifyMembership holds.
func placementHoldsMember(p memberPlacement, m *etcdserverpb.Member) bool {
	if m.Name != "" && m.Name == p.Member {
		return true
	}
	for _, u := range m.PeerURLs {
		if u == "" {
			continue
		}
		if u == memberPeerURL(p) || u == memberTargetPeerURL(p) {
			return true
		}
	}
	return false
}

// memberReachable reports whether a live member answers Status on any of
// its client URLs (bounded by the per-call timeout). It takes the
// quorumProbe surface so the remove-first exceptions run against a test
// fake the same way the learner flows do; *clientv3.Client satisfies it.
func memberReachable(ctx context.Context, cli quorumProbe, m *etcdserverpb.Member) bool {
	for _, ep := range m.ClientURLs {
		cctx, cancel := etcdCallCtx(ctx)
		_, err := cli.Status(cctx, ep)
		cancel()
		if err == nil {
			return true
		}
	}
	return false
}

func findMemberByID(members []*etcdserverpb.Member, id uint64) *etcdserverpb.Member {
	for _, m := range members {
		if m.ID == id {
			return m
		}
	}
	return nil
}

func findLearnerByPeerURL(members []*etcdserverpb.Member, peerURL string) *etcdserverpb.Member {
	for _, m := range members {
		if !m.IsLearner {
			continue
		}
		if slices.Contains(m.PeerURLs, peerURL) {
			return m
		}
	}
	return nil
}

// voterPeers renders started voters as the joiner's initial cluster.
func voterPeers(members []*etcdserverpb.Member) []memberv1alpha1.MemberPeer {
	peers := make([]memberv1alpha1.MemberPeer, 0, len(members))
	for _, m := range members {
		if m.IsLearner || m.Name == "" || len(m.PeerURLs) == 0 {
			continue
		}
		peers = append(peers, memberv1alpha1.MemberPeer{Name: m.Name, PeerURL: m.PeerURLs[0]})
	}
	return peers
}

// driftAdds reports whether the drift's to-add set holds the named
// member: during a same-plane replacement a plane legitimately hosts two
// members of one quorum (#42, ND8), so the grow loop must match the
// member it grows, never the plane — matching the plane would re-add the
// predecessor the successor is replacing.
func driftAdds(toAdd []memberPlacement, member string) bool {
	for _, p := range toAdd {
		if p.Member == member {
			return true
		}
	}
	return false
}

// successorPlacementOf returns the in-flight successor that replaces the
// named member, nil when none exists (#15 CY): removing a retiree shrinks
// the quorum for its successor, so the successor's destination — its plane
// and its zone — must be proven before the retiree leaves. all is the full
// placement list — the successor's record lives there even while its
// predecessor is retiring.
func successorPlacementOf(all []memberPlacement, member string) *memberPlacement {
	for i := range all {
		if all[i].SuccessorOf == member && !all[i].Retiring {
			return &all[i]
		}
	}
	return nil
}
