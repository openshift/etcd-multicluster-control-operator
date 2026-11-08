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
	"path/filepath"
	"strings"
	"time"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	quorumv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-quorum-operator-control/api/v1alpha1"
	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-quorum-operator-member/api/v1alpha1"
)

const (
	scaleGateTimeout  = 180 * time.Second // per member
	scaleGateInterval = 5 * time.Second
)

// membershipDrift is the difference between live etcd membership and the
// expected member set (spec.dataPlanes).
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
		expectedByName[memberName(p.Quorum, p.DataPlane)] = p
		expectedByURL[memberPeerURL(p)] = p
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
			drift.toPromote[memberName(p.Quorum, p.DataPlane)] = uint64(m.ID)
			drift.learnerCount++
		} else {
			covered[p.DataPlane] = true
			drift.voterCount++
		}
	}
	for _, p := range placements {
		if !covered[p.DataPlane] {
			if _, inFlight := drift.toPromote[memberName(p.Quorum, p.DataPlane)]; !inFlight {
				drift.toAdd = append(drift.toAdd, p)
			}
		}
	}
	return drift
}

// membershipDrift probes the live quorum and classifies drift. Errors
// when the quorum is unreachable or not yet bootstrapped (callers skip
// membership reconciliation then; the health gate surfaces real outages).
func (r *EtcdQuorumReconciler) membershipDrift(ctx context.Context, q *quorumv1alpha1.EtcdQuorum,
	placements []memberPlacement) (membershipDrift, error) {

	cli, err := r.quorumClient(ctx, q)
	if err != nil {
		return membershipDrift{}, err
	}
	defer cli.Close()

	cctx, cancel := etcdCallCtx(ctx)
	ml, err := cli.MemberList(cctx)
	cancel()
	if err != nil {
		return membershipDrift{}, fmt.Errorf("listing members: %w", err)
	}
	return classifyMembership(ml.Members, placements), nil
}

// reconcileMembership aligns live membership with spec.dataPlanes
// (ADR-0019): growth adds members one at a time through the learner flow
// (add -> join -> catch up -> promote; ADR-0005's safe ordering), shrink
// removes members one at a time with leader safety and a health gate
// between steps.
func (r *EtcdQuorumReconciler) reconcileMembership(ctx context.Context, q *quorumv1alpha1.EtcdQuorum,
	placements []memberPlacement) error {

	// Guard against stale snapshots: a spec change (e.g. a flip-back)
	// queued behind this reconcile must not be fought by membership
	// mutations computed from the old spec — a stale grow would re-add
	// members a fresh shrink just removed, orphaning projections. Re-read
	// and compare generations; the next reconcile re-classifies.
	var live quorumv1alpha1.EtcdQuorum
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(q), &live); err != nil {
		return err
	}
	logf.FromContext(ctx).Info("membership phase",
		"snapshotGeneration", q.Generation, "snapshotMembers", q.Spec.Members,
		"snapshotDataPlanes", len(q.Spec.DataPlanes),
		"liveGeneration", live.Generation, "liveMembers", live.Spec.Members,
		"liveDataPlanes", len(live.Spec.DataPlanes), "placements", len(placements))
	if live.Generation != q.Generation {
		return nil
	}

	cli, err := r.quorumClient(ctx, q)
	if err != nil {
		return err
	}
	defer cli.Close()

	// Dead-retiree exception to join-first ordering: etcd refuses to add
	// members ("etcdserver: unhealthy cluster") while a voting member is
	// down, so a replacement whose retiree is unreachable must remove it
	// first. Safe: a down member contributes nothing, and its removal
	// restores a fully healthy (smaller) quorum before the join proceeds.
	// Healthy retirees keep join-first (ADR-0005/0021).
	{
		ml, err := cli.MemberList(ctx)
		if err != nil {
			return fmt.Errorf("listing members: %w", err)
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

	// Grow (resume interrupted learners first, then new members).
	for _, p := range placements {
		cctx, cancel := etcdCallCtx(ctx)
		ml, err := cli.MemberList(cctx)
		cancel()
		if err != nil {
			return fmt.Errorf("listing members: %w", err)
		}
		drift := classifyMembership(ml.Members, placements)
		if id, inFlight := drift.toPromote[memberName(p.Quorum, p.DataPlane)]; inFlight {
			if err := r.growMember(ctx, q, cli, p, id, ml); err != nil {
				return err
			}
		} else if containsPlacement(drift.toAdd, p.DataPlane) {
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
			return fmt.Errorf("listing members: %w", err)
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

// growMember runs the learner flow for one member: register the learner
// (unless an interrupted run already did), project the joining member
// (state=existing), then promote once etcd accepts it — etcd itself
// refuses promotion until the learner has caught up.
func (r *EtcdQuorumReconciler) growMember(ctx context.Context, q *quorumv1alpha1.EtcdQuorum,
	cli *clientv3.Client, p memberPlacement, learnerID uint64, ml *clientv3.MemberListResponse) error {

	member := memberName(p.Quorum, p.DataPlane)

	// Stale data from a previous membership makes the joiner resume a
	// dead member ID and never start (etcd ignores the --initial-* flags
	// whenever a data dir exists) — wipe it before the pod starts. A
	// started learner is already catching up on live data: skip it.
	if started := learnerID != 0 && findMemberByID(ml.Members, learnerID) != nil &&
		findMemberByID(ml.Members, learnerID).Name != ""; !started {
		if err := r.cleanMemberData(ctx, q, dataPlaneRef(q.Spec.DataPlanes, p.DataPlane), p); err != nil {
			return fmt.Errorf("cleaning stale data for %s: %w", member, err)
		}
	}

	if learnerID == 0 {
		cctx, cancel := etcdCallCtx(ctx)
		resp, err := cli.MemberAddAsLearner(cctx, []string{memberPeerURL(p)})
		cancel()
		if err != nil {
			// A crash between add and classify surfaces as a duplicate
			// peer URL: adopt the existing learner instead of failing.
			if existing := findLearnerByPeerURL(ml.Members, memberPeerURL(p)); existing != nil {
				learnerID = uint64(existing.ID)
			} else {
				return fmt.Errorf("adding learner %s: %w", member, err)
			}
		} else {
			learnerID = uint64(resp.Member.ID)
		}
		r.record(q, "Normal", "MemberJoining", fmt.Sprintf("Member %s registered as learner", member))
	}

	// Joining member: current voters plus itself, state "existing" — the
	// configuration etcdctl member add prints for joiners.
	initialCluster := voterPeers(ml.Members)
	initialCluster = append(initialCluster, memberv1alpha1.MemberPeer{
		Name: member, PeerURL: memberPeerURL(p),
	})
	if err := r.projectMember(ctx, q, dataPlaneRef(q.Spec.DataPlanes, p.DataPlane), p,
		initialCluster, "existing", true); err != nil {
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
// needed (etcd refuses leader removal), then it is removed from etcd and
// its data-plane projection (namespace, cascading the QuorumMember, pod,
// and copied Secrets) is deleted. Gated on the remaining quorum being
// healthy with a leader.
func (r *EtcdQuorumReconciler) shrinkMember(ctx context.Context, q *quorumv1alpha1.EtcdQuorum,
	cli *clientv3.Client, m *etcdserverpb.Member, placements []memberPlacement) error {

	name := m.Name
	if name == "" {
		name = fmt.Sprintf("unnamed member %d", m.ID)
	}

	if leaderID, err := currentLeader(ctx, cli, placementEndpoints(placements)); err == nil && leaderID == m.ID {
		if err := r.moveLeadership(ctx, q, cli, placements, m.ID); err != nil {
			return fmt.Errorf("moving leadership off %s: %w", name, err)
		}
	}
	rctx, rcancel := etcdCallCtx(ctx)
	_, err := cli.MemberRemove(rctx, m.ID)
	rcancel()
	if err != nil {
		return fmt.Errorf("removing member %s: %w", name, err)
	}
	r.record(q, "Normal", "MemberRemoved", fmt.Sprintf("Member %s removed from the quorum", name))

	// Delete the data plane's projection. Started members identify their
	// plane by name; unstarted learners (mid-growth flip-backs) are
	// nameless and attribute via the remembered peer URLs (ADR-0019).
	// The kubeconfig ref comes from the quorum's known history — the
	// plane is already gone from spec.
	dpName := ""
	if m.Name != "" {
		dpName = strings.TrimPrefix(m.Name, q.Name+"-")
	} else if km := knownMemberByPeerURLs(q, m.PeerURLs); km != nil {
		dpName = km.DataPlane
	}
	if dpName != "" {
		if dp, ok := resolveDataPlaneRef(q, dpName); ok {
			if remote, err := r.dataplane.dpClient(ctx, r.Client, q.Namespace, dp); err == nil {
				ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: q.Name}}
				if err := remote.Delete(ctx, ns); client.IgnoreNotFound(err) != nil {
					return fmt.Errorf("deleting namespace %s on %s: %w", q.Name, dpName, err)
				}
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
				if _, err := currentLeader(ctx, cli, placementEndpoints(placements)); err == nil {
					return nil
				}
			}
		}
		time.Sleep(scaleGateInterval)
	}
	return fmt.Errorf("quorum did not stabilize after removing %s within %s", name, scaleGateTimeout)
}

// moveLeadership transfers leadership to a surviving voter. MoveLeader
// must reach the current leader, so it runs on a one-endpoint client.
func (r *EtcdQuorumReconciler) moveLeadership(ctx context.Context, q *quorumv1alpha1.EtcdQuorum,
	cli *clientv3.Client, placements []memberPlacement, leaderID uint64) error {

	cctx, cancel := etcdCallCtx(ctx)
	ml, err := cli.MemberList(cctx)
	cancel()
	if err != nil {
		return fmt.Errorf("listing members: %w", err)
	}
	var transferee uint64
	for _, m := range ml.Members {
		if m.IsLearner || m.ID == leaderID || m.Name == "" {
			continue
		}
		for _, p := range placements {
			if m.Name == memberName(p.Quorum, p.DataPlane) {
				transferee = uint64(m.ID)
			}
		}
	}
	if transferee == 0 {
		return fmt.Errorf("no surviving voter to transfer leadership to")
	}
	mctx, mcancel := etcdCallCtx(ctx)
	_, err = cli.MoveLeader(mctx, transferee)
	mcancel()
	return err
}

// memberReachable reports whether a live member answers Status on any of
// its client URLs (bounded by the per-call timeout).
func memberReachable(ctx context.Context, cli *clientv3.Client, m *etcdserverpb.Member) bool {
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

func currentLeader(ctx context.Context, cli *clientv3.Client, endpoints []string) (uint64, error) {
	for _, ep := range endpoints {
		cctx, cancel := etcdCallCtx(ctx)
		st, err := cli.Status(cctx, ep)
		cancel()
		if err == nil && st.Leader != 0 {
			return st.Leader, nil
		}
	}
	return 0, fmt.Errorf("no leader found")
}

// cleanMemberData wipes a joining member's stale hostPath data on its
// node via a short-lived busybox pod (ADR-0019). Data left behind by a
// removed membership makes a rejoining etcd resume a dead member ID and
// never start. The cleaner runs as root against a hostPath mount of the
// data parent; production hardening (dedicated node class, scoped
// hostPath, or agent-side cleanup) is a recorded follow-up.
func (r *EtcdQuorumReconciler) cleanMemberData(ctx context.Context, q *quorumv1alpha1.EtcdQuorum,
	dp quorumv1alpha1.DataPlaneRef, p memberPlacement) error {

	remote, err := r.dataplane.dpClient(ctx, r.Client, q.Namespace, dp)
	if err != nil {
		return err
	}
	if err := ensureNamespace(ctx, remote, q.Name, dp.Name); err != nil {
		return err
	}

	member := memberName(q.Name, p.DataPlane)
	dataDir := memberDataDir(q.Name, member)
	hostPathType := corev1.HostPathDirectoryOrCreate
	runAsRoot := int64(0)
	cleaner := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: member + "-clean", Namespace: q.Name},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			NodeSelector:  map[string]string{"kubernetes.io/hostname": p.NodeName},
			Tolerations: []corev1.Toleration{{
				Key:      "node-role.kubernetes.io/control-plane",
				Operator: corev1.TolerationOpExists,
				Effect:   corev1.TaintEffectNoSchedule,
			}},
			Volumes: []corev1.Volume{{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					HostPath: &corev1.HostPathVolumeSource{
						Path: filepath.Dir(dataDir), Type: &hostPathType,
					},
				},
			}},
			Containers: []corev1.Container{{
				Name:    "clean",
				Image:   "docker.io/library/busybox:1.36",
				Command: []string{"sh", "-c", fmt.Sprintf("rm -rf /hostdata/%s && echo cleaned", member)},
				VolumeMounts: []corev1.VolumeMount{{
					Name: "data", MountPath: "/hostdata",
				}},
				SecurityContext: &corev1.SecurityContext{RunAsUser: &runAsRoot},
			}},
		},
	}

	key := client.ObjectKeyFromObject(cleaner)
	var existing corev1.Pod
	if err := remote.Get(ctx, key, &existing); err == nil {
		if err := remote.Delete(ctx, &existing); err != nil {
			return fmt.Errorf("deleting previous cleaner pod: %w", err)
		}
	}
	if err := remote.Create(ctx, cleaner); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("creating cleaner pod: %w", err)
		}
	}

	deadline := time.Now().Add(120 * time.Second)
	for time.Now().Before(deadline) {
		cctx, cancel := etcdCallCtx(ctx)
		var pod corev1.Pod
		err := remote.Get(cctx, key, &pod)
		cancel()
		if err == nil {
			switch pod.Status.Phase {
			case corev1.PodSucceeded:
				_ = remote.Delete(ctx, &pod)
				return nil
			case corev1.PodFailed:
				return fmt.Errorf("cleaner pod for %s failed", member)
			}
		}
		time.Sleep(scaleGateInterval)
	}
	return fmt.Errorf("cleaner pod for %s did not complete in time", member)
}

func findMemberByID(members []*etcdserverpb.Member, id uint64) *etcdserverpb.Member {
	for _, m := range members {
		if uint64(m.ID) == id {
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
		for _, u := range m.PeerURLs {
			if u == peerURL {
				return m
			}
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

// placementEndpoints renders the placements' client endpoints — fresh
// data, unlike possibly-stale status endpoints mid-scale.
func placementEndpoints(placements []memberPlacement) []string {
	eps := make([]string, 0, len(placements))
	for _, p := range placements {
		eps = append(eps, memberEndpoint(p))
	}
	return eps
}

func containsPlacement(placements []memberPlacement, dataPlane string) bool {
	for _, p := range placements {
		if p.DataPlane == dataPlane {
			return true
		}
	}
	return false
}
