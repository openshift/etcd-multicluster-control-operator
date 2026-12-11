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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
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

// membershipDrift is the difference between live etcd membership and the
// expected member set (the target placement).
type membershipDrift struct {
	toAdd        []memberPlacement      // expected members that are neither voters nor in-flight learners
	toPromote    map[string]uint64      // memberName -> learner ID (interrupted growth to resume)
	toRemove     []*etcdserverpb.Member // live members expected nowhere (shrink targets, orphan learners)
	voterCount   int
	learnerCount int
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
// between steps.
func (r *EtcdClusterReconciler) reconcileMembership(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement) error {

	// Guard against stale snapshots: a spec change (e.g. a flip-back)
	// queued behind this reconcile must not be fought by membership
	// mutations computed from the old spec — a stale grow would re-add
	// members a fresh shrink just removed, orphaning projections. Re-read
	// and compare generations; the next reconcile re-classifies.
	var live etcdclusterv1alpha1.EtcdCluster
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(q), &live); err != nil {
		return err
	}
	logf.FromContext(ctx).Info("membership phase",
		"snapshotGeneration", q.Generation, "snapshotMembers", q.Spec.Members,
		"snapshotPlacementCurrent", len(q.Status.Placement.Current),
		"liveGeneration", live.Generation, "liveMembers", live.Spec.Members,
		"livePlacementTarget", len(live.Status.Placement.Target), "placements", len(placements))
	if live.Generation != q.Generation {
		return nil
	}

	cli, err := r.membershipProbe(ctx, q, placements)
	if err != nil {
		return err
	}
	defer func() { _ = cli.Close() }()

	// Dead-retiree exception to join-first ordering: etcd refuses to add
	// members ("etcdserver: unhealthy cluster") while a voting member is
	// down, so a replacement whose retiree is unreachable must remove it
	// first. Safe: a down member contributes nothing, and its removal
	// restores a fully healthy (smaller) quorum before the join proceeds.
	// Healthy retirees keep join-first (ADR-0005/0021).
	{
		ml, err := cli.MemberList(ctx)
		if err != nil {
			return fmt.Errorf("listing members: %w", wrapMembershipError(err))
		}
		drift := classifyMembership(ml.Members, placements)
		for _, m := range drift.toRemove {
			if memberReachable(ctx, cli, m) {
				continue
			}
			if err := r.shrinkMember(ctx, q, cli, m, placements); err != nil {
				return err
			}
		}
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
	ml, err := cli.MemberList(ctx)
	if err != nil {
		return fmt.Errorf("listing members: %w", wrapMembershipError(err))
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
		if pred != nil {
			if err := r.shrinkMember(ctx, q, cli, pred, placements); err != nil {
				return err
			}
		}
		deadPred = p.SuccessorOf
		break
	}
	if deadPred != "" {
		if idx := slices.IndexFunc(placements, func(p memberPlacement) bool { return p.Member == deadPred }); idx >= 0 {
			placements = slices.Delete(placements, idx, idx+1)
		}
	}

	// Grow (resume interrupted learners first, then new members).
	for i := range placements {
		p := &placements[i]
		cctx, cancel := etcdCallCtx(ctx)
		ml, err := cli.MemberList(cctx)
		cancel()
		if err != nil {
			return fmt.Errorf("listing members: %w", wrapMembershipError(err))
		}
		drift := classifyMembership(ml.Members, placements)
		if id, inFlight := drift.toPromote[p.Member]; inFlight {
			if err := r.growMember(ctx, q, cli, p, id, ml); err != nil {
				return err
			}
		} else if driftAdds(drift.toAdd, p.Member) {
			if err := r.growMember(ctx, q, cli, p, 0, ml); err != nil {
				return err
			}
		}
	}

	// Shrink (and orphan-learner cleanup), one member at a time.
	for {
		cctx, cancel := etcdCallCtx(ctx)
		ml, err := cli.MemberList(cctx)
		cancel()
		if err != nil {
			return fmt.Errorf("listing members: %w", wrapMembershipError(err))
		}
		drift := classifyMembership(ml.Members, placements)
		if len(drift.toRemove) == 0 {
			return nil
		}
		if err := r.shrinkMember(ctx, q, cli, drift.toRemove[0], placements); err != nil {
			return err
		}
	}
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

	if learnerID == 0 {
		cctx, cancel := etcdCallCtx(ctx)
		resp, err := cli.MemberAddAsLearner(cctx, []string{memberPeerURL(*p)})
		cancel()
		if err != nil {
			// A crash between add and classify surfaces as a duplicate
			// peer URL: adopt the existing learner instead of failing.
			if existing := findLearnerByPeerURL(ml.Members, memberPeerURL(*p)); existing != nil {
				learnerID = existing.ID
			} else {
				if wrapped := wrapMembershipError(err); wrapped != err {
					// An unhealthy-cluster refusal (#31): pace the retry
					// through the backoff instead of erroring out.
					return fmt.Errorf("%w: adding learner %s: %w", errMembershipBackoff, member, err)
				}
				return fmt.Errorf("adding learner %s: %w", member, err)
			}
		} else {
			learnerID = resp.Member.ID
		}
		r.record(q, "Normal", "MemberJoining", fmt.Sprintf("Member %s registered as learner", member))
	}

	// Joining member: current voters plus itself, state "existing" — the
	// configuration etcdctl member add prints for joiners.
	initialCluster := voterPeers(ml.Members)
	initialCluster = append(initialCluster, memberv1alpha1.MemberPeer{
		Name: member, PeerURL: memberPeerURL(*p),
	})
	if err := r.projectMember(ctx, q, etcdclusterv1alpha1.DataplaneReference{Name: p.DataPlane}, *p,
		initialCluster, clusterStateExisting, true, ""); err != nil {
		return err
	}

	// Gate: the learner starts (name appears), then promote until etcd
	// accepts — it enforces the catch-up requirement server-side.
	deadline := time.Now().Add(scaleGateTimeout)
	for time.Now().Before(deadline) {
		cctx, cancel := etcdCallCtx(ctx)
		ml2, err := cli.MemberList(cctx)
		cancel()
		if err == nil {
			if m := findMemberByID(ml2.Members, learnerID); m != nil {
				if !m.IsLearner {
					r.record(q, "Normal", "MemberPromoted", fmt.Sprintf("Member %s promoted to voter", member))
					return nil
				}
				// The learner catches up from whichever member leads,
				// wherever it runs: same-plane peers reach each other
				// pod-to-pod, their certificates naming their pod IPs
				// (#42, ND12). No leadership is moved here (ADR-0040).
				if m.Name != "" {
					pctx, pcancel := etcdCallCtx(ctx)
					_, err := cli.MemberPromote(pctx, learnerID)
					pcancel()
					if err == nil {
						r.record(q, "Normal", "MemberPromoted", fmt.Sprintf("Member %s promoted to voter", member))
						return nil
					}
				}
			} else {
				return fmt.Errorf("learner %s disappeared from the member list", member)
			}
		}
		time.Sleep(scaleGateInterval)
	}
	return fmt.Errorf("learner %s did not join and promote within %s", member, scaleGateTimeout)
}

// shrinkMember removes one member: leadership is moved off it first if
// needed (etcd refuses leader removal) — to a voter the placements still
// carry — then it is removed from etcd and its data-plane projection
// (namespace, cascading the Member, pod, and copied Secrets) is deleted.
// Gated on the remaining quorum being healthy with a leader.
func (r *EtcdClusterReconciler) shrinkMember(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, m *etcdserverpb.Member, placements []memberPlacement) error {

	name := m.Name
	if name == "" {
		name = fmt.Sprintf("unnamed member %d", m.ID)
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

	// Gate: the remaining quorum must be healthy with a leader.
	deadline := time.Now().Add(scaleGateTimeout)
	for time.Now().Before(deadline) {
		cctx, cancel := etcdCallCtx(ctx)
		ml, err := cli.MemberList(cctx)
		cancel()
		if err == nil {
			drift := classifyMembership(ml.Members, placements)
			started := true
			for _, mm := range ml.Members {
				if mm.Name == "" {
					started = false
				}
			}
			if drift.learnerCount == 0 && started {
				if lm, err := leaderOf(ctx, cli); err == nil && lm != nil {
					return nil
				}
			}
		}
		time.Sleep(scaleGateInterval)
	}
	return fmt.Errorf("quorum did not stabilize after removing %s within %s", name, scaleGateTimeout)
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
