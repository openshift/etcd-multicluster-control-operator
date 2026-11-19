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
	"slices"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
)

const conditionReadvertising = "Readvertising"

// Re-advertise on move (ADR-0036 I4). A member's advertised address is the IP
// of the node its pod runs on. When the pod's observed node IP differs from
// the adopted address — a PVC-backed pod rescheduled onto another node, or a
// node that came back with a new IP — the member is re-adopted through the
// same path as its first adoption: the serving certificate is re-issued for
// the new IP (ensurePKI, which runs first and waits for the issued Secret to
// cover it), the peer URL is changed on the live member with MemberUpdate
// through the quorum, and the new node and address are projected into the
// Member spec; the member operator rewrites the bootstrap file and the pod's
// gate starts etcd on the new address.
//
// MemberUpdate is a raft configuration change, so it needs a healthy quorum
// without the moving member: one member of three can be re-advertised, two
// moving at once cannot (a correlated move, recorded as a known limit in
// ADR-0036). A single-voter quorum cannot commit it either; there the new
// address is adopted first, so the member can start, and the peer URL is
// updated on the next pass, once it answers.

// reconcileAddresses re-advertises moved members and repairs any peer URL that
// lags the adopted address. A quorum that cannot be reached (fresh bootstrap or
// outage) skips the step — except a single-voter quorum whose lone member
// moved: its pod waits on AwaitingReadvertise before starting etcd, so no
// endpoint can answer until the new address is adopted first (ADR-0036 D11).
func (r *EtcdClusterReconciler) reconcileAddresses(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement) error {

	relevant := false
	for _, p := range placements {
		relevant = relevant || p.adopted()
	}
	if !relevant {
		return nil
	}
	if singleVoterMoving(q, placements) {
		return r.readvertise(ctx, q, nil, placements)
	}
	cli, err := r.quorumClient(ctx, q, placements)
	if err != nil {
		logf.FromContext(ctx).V(1).Info("Quorum client unavailable; skipping re-advertise", "error", err)
		return nil
	}
	defer func() { _ = cli.Close() }()
	return r.readvertise(ctx, q, cli, placements)
}

// singleVoterMoving reports a single-member quorum with no retiring member or
// replacement successor whose lone placement moved to a new node IP.
func singleVoterMoving(q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement) bool {
	return q.Spec.Members == 1 && len(placements) == 1 && !placements[0].Retiring && placements[0].moved()
}

// readvertise is reconcileAddresses against an explicit membership API, so
// the sequence can be exercised without a live etcd.
func (r *EtcdClusterReconciler) readvertise(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli clientv3.Cluster, placements []memberPlacement) error {

	// ADR-0036 D11: a single-voter quorum cannot commit MemberUpdate without
	// itself and cannot answer MemberList while its pod is gated waiting for
	// re-adoption. Adopt and project the new address offline first so etcd
	// starts; the next pass's lag branch below repairs the peer URL in raft.
	if singleVoterMoving(q, placements) {
		setCondition(ctx, r, q, conditionReadvertising, metav1.ConditionTrue, "Readvertising",
			"a member's pod runs on a different node IP than it advertises; re-advertising it")
		if err := r.adoptMovedPlacement(ctx, q, &placements[0]); err != nil {
			return err
		}
		if err := r.rememberMembers(ctx, q, placements); err != nil {
			return err
		}
		setCondition(ctx, r, q, conditionReadvertising, metav1.ConditionFalse, "Completed", "every member advertises its node's IP")
		return nil
	}

	cctx, cancel := etcdCallCtx(ctx)
	ml, err := cli.MemberList(cctx)
	cancel()
	if err != nil {
		logf.FromContext(ctx).V(1).Info("Member list unavailable; skipping re-advertise", "error", err)
		return nil
	}
	voters := 0
	for _, m := range ml.Members {
		if !m.IsLearner {
			voters++
		}
	}

	moving := false
	for _, p := range placements {
		moving = moving || p.moved()
	}
	if moving {
		setCondition(ctx, r, q, conditionReadvertising, metav1.ConditionTrue, "Readvertising",
			"a member's pod runs on a different node IP than it advertises; re-advertising it")
	}

	for i := range placements {
		p := &placements[i]
		if p.Retiring {
			continue // a member on its way out is never re-advertised
		}
		m := memberByName(ml.Members, p.Member)
		if m == nil || m.IsLearner {
			continue
		}
		name := p.Member
		switch {
		case p.moved():
			target := memberTargetPeerURL(*p)
			if voters > 1 && !slices.Contains(m.PeerURLs, target) {
				if err := r.updatePeerURL(ctx, q, cli, name, m, target); err != nil {
					setCondition(ctx, r, q, conditionReadvertising, metav1.ConditionFalse, "ReadvertiseError", err.Error())
					return err
				}
			}
			if err := r.adoptMovedPlacement(ctx, q, p); err != nil {
				return err
			}
		case p.adopted() && !slices.Contains(m.PeerURLs, memberPeerURL(*p)):
			// The address was adopted but the live peer URL still lags (the
			// single-voter order, or an interrupted run).
			if err := r.updatePeerURL(ctx, q, cli, name, m, memberPeerURL(*p)); err != nil {
				setCondition(ctx, r, q, conditionReadvertising, metav1.ConditionFalse, "ReadvertiseError", err.Error())
				return err
			}
		}
	}
	if moving {
		if err := r.rememberMembers(ctx, q, placements); err != nil {
			return err
		}
		setCondition(ctx, r, q, conditionReadvertising, metav1.ConditionFalse, "Completed", "every member advertises its node's IP")
	}
	return nil
}

// adoptMovedPlacement projects a moved member's observed node and address into
// its Member spec and updates the placement in place.
func (r *EtcdClusterReconciler) adoptMovedPlacement(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	p *memberPlacement) error {

	from := p.NodeIP
	p.adopt()
	ref := etcdclusterv1alpha1.DataplaneReference{Name: p.DataPlane}
	if err := r.projectMember(ctx, q, ref, *p, nil, clusterStateNew, false, ""); err != nil {
		setCondition(ctx, r, q, conditionReadvertising, metav1.ConditionFalse, "ReadvertiseError", err.Error())
		return err
	}
	r.record(q, "Normal", "MemberReadvertised", fmt.Sprintf(
		"Member %s re-advertised from %s to %s on node %s", p.Member, from, p.NodeIP, p.NodeName))
	return nil
}

// updatePeerURL changes a live member's peer URL through the quorum.
func (r *EtcdClusterReconciler) updatePeerURL(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli clientv3.Cluster, name string, m *etcdserverpb.Member, url string) error {

	cctx, cancel := etcdCallCtx(ctx)
	_, err := cli.MemberUpdate(cctx, m.ID, []string{url})
	cancel()
	if err != nil {
		return fmt.Errorf("updating peer URL of member %s to %s: %w", name, url, err)
	}
	r.record(q, "Normal", "MemberPeerURLUpdated", fmt.Sprintf("Member %s peer URL is now %s", name, url))
	return nil
}

func memberByName(members []*etcdserverpb.Member, name string) *etcdserverpb.Member {
	for _, m := range members {
		if m.Name == name {
			return m
		}
	}
	return nil
}
