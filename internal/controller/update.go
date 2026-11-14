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
	"slices"

	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/version"
	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

const (
	updateGateTimeout  = 180 * time.Second // per member
	updateGateInterval = 5 * time.Second
)

// observedOf builds the observed side of the update classification from
// the quorum's recorded state: the delivered version and image of the
// last successful roll, and the etcd line the members actually report.
// The operand version never comes from spec.etcdVersion — it is the
// "from" side of the etcd dimension, and only the members can say what
// they run (D9).
func observedOf(q *etcdclusterv1alpha1.EtcdCluster, status *etcdclusterv1alpha1.EtcdClusterStatus) observed {
	return observed{
		Delivered: q.Status.AppliedVersion,
		Image:     q.Status.AppliedImage,
		Etcd:      observedEtcdVersion(status),
	}
}

// declaredOf builds the declared side of the update classification from
// the quorum's spec.
func declaredOf(q *etcdclusterv1alpha1.EtcdCluster) declared {
	return declared{
		Delivered: q.Spec.DeliveredVersion,
		Etcd:      q.Spec.EtcdVersion,
		Image:     q.Spec.Image,
	}
}

// observedEtcdVersion is the etcd version the quorum runs: the highest
// parseable memberStatuses serverVersion, or "" when no member reports
// one. The highest wins because a mid-update restart must re-classify
// from the leading edge of the roll (ND5), not from a member that has
// not moved yet; an unparseable report is skipped, never guessed from a
// spec field.
func observedEtcdVersion(status *etcdclusterv1alpha1.EtcdClusterStatus) string {
	var best version.Version
	found := false
	for i := range status.MemberStatuses {
		v, ok := version.Parse(status.MemberStatuses[i].ServerVersion)
		if !ok {
			continue
		}
		if !found || best.Before(v) {
			best, found = v, true
		}
	}
	if !found {
		return ""
	}
	return best.String()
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

// rollUpdate moves the quorum to spec.image one member at a time,
// leader last, with a quorum-health gate between steps (ADR-0017).
// Membership is never mutated: the gate fails if the member list changes.
func (r *EtcdClusterReconciler) rollUpdate(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement) error {

	cli, err := r.quorumClient(ctx, q)
	if err != nil {
		return err
	}
	defer func() { _ = cli.Close() }()

	// Invariance baseline: the member set must be identical before,
	// during, and after the roll.
	baseline, err := memberIDs(ctx, cli)
	if err != nil {
		return err
	}

	// Leader last.
	leaderEp := leaderEndpoint(ctx, cli, q.Status.Endpoints)
	order := make([]memberPlacement, 0, len(placements))
	for _, p := range placements {
		if memberEndpoint(p) != leaderEp {
			order = append(order, p)
		}
	}
	for _, p := range placements {
		if memberEndpoint(p) == leaderEp {
			order = append(order, p)
		}
	}

	versionBaseline := ""
	for _, p := range order {
		member := memberName(q.Name, p.DataPlane)
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return err
		}
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: q.Name, Name: member}, &qm); err != nil {
			return fmt.Errorf("reading Member %s: %w", member, err)
		}
		if qm.Spec.Image == q.Spec.Image {
			continue // already on the target
		}
		qm.Spec.Image = q.Spec.Image
		if err := remote.Update(ctx, &qm); err != nil {
			return fmt.Errorf("patching Member %s to %s: %w", member, q.Spec.Image, err)
		}
		r.record(q, "Normal", "MemberUpdating", fmt.Sprintf("Updating member %s to %s", member, q.Spec.Image))

		if err := r.gateMember(ctx, q, cli, remote, p, baseline, q.Spec.Image, &versionBaseline); err != nil {
			return fmt.Errorf("health gate failed for %s: %w", member, err)
		}
		r.record(q, "Normal", "MemberUpdated", fmt.Sprintf("Member %s is healthy on %s", member, q.Spec.Image))
	}
	return nil
}

// gateMember waits until the rolled member is back and the quorum is
// healthy again. The gate reads only observed state: the member's status
// reports the target image with a ready pod, its raft entry is a voting
// member, the quorum is healthy with a leader and an unchanged member
// set, and the member reports the same operand version as the members
// already rolled — the first mover sets that baseline through
// versionBaseline. The expected version never comes from a spec field
// (#42): an image that does not deliver what it claims cannot pass the
// gate silently.
func (r *EtcdClusterReconciler) gateMember(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, remote client.Client, p memberPlacement,
	baseline []uint64, targetImage string, versionBaseline *string) error {

	member := memberName(q.Name, p.DataPlane)
	timeout, interval := r.gateCadence()
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: q.Name, Name: member}, &qm); err != nil {
			time.Sleep(interval)
			continue
		}

		cctx, cancel := etcdCallCtx(ctx)
		ml, err := cli.MemberList(cctx)
		cancel()
		if err != nil {
			time.Sleep(interval)
			continue
		}
		ids := memberIDsOf(ml.Members)
		snap, err := snapshotOf(ctx, cli, int(q.Spec.Members), memberListEndpoints(ml))
		if err != nil {
			time.Sleep(interval)
			continue
		}

		ok, observed := gateSatisfied(&qm, memberByName(ml.Members, member), snap, ids, baseline, targetImage, *versionBaseline)
		if !ok {
			time.Sleep(interval)
			continue
		}
		if *versionBaseline == "" {
			*versionBaseline = observed // the first mover sets the baseline
		}
		r.reportEtcdVersion(ctx, q, observed)
		return nil
	}
	return fmt.Errorf("member %s did not become healthy on %s within %s", member, targetImage, timeout)
}

// gateSatisfied evaluates one observation of the member gate, in order:
// the member's status reports the target image with a ready pod; its
// raft entry exists and is a voting member; the quorum is healthy with a
// leader and an unchanged member set; and the member reports the same
// operand version as the members already rolled (an empty versionBaseline
// means this member is the first mover and sets it). observed is the
// member's reported server version, empty when the gate does not pass.
func gateSatisfied(qm *memberv1alpha1.Member, raft *etcdserverpb.Member, snap *healthSnapshot,
	ids, baseline []uint64, targetImage, versionBaseline string) (satisfied bool, observed string) {
	if qm == nil || qm.Status.Image != targetImage || memberReady(qm) != metav1.ConditionTrue {
		return false, ""
	}
	if raft == nil || raft.IsLearner {
		return false, ""
	}
	if !snap.Healthy || !snap.HasLeader || !idsEqual(ids, baseline) {
		return false, ""
	}
	v := snap.versionOfMember(raft)
	if versionBaseline != "" && v != versionBaseline {
		return false, ""
	}
	return true, v
}

// reportEtcdVersion surfaces D9: a member whose observed operand version
// disagrees with the declared spec.etcdVersion changes no update
// decision — the disagreement is reported, never enforced.
func (r *EtcdClusterReconciler) reportEtcdVersion(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster, observed string) {
	if q.Spec.EtcdVersion == "" {
		return
	}
	if observed == q.Spec.EtcdVersion {
		setCondition(ctx, r, q, conditionEtcdVersionMismatch, metav1.ConditionTrue, "DeclaredVersionMatches",
			fmt.Sprintf("Members report the declared operand version %s", observed))
		return
	}
	setCondition(ctx, r, q, conditionEtcdVersionMismatch, metav1.ConditionFalse, "DeclaredVersionDiffers",
		fmt.Sprintf("Members report operand version %s; spec.etcdVersion declares %s", observed, q.Spec.EtcdVersion))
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

// leaderEndpoint returns the current leader's first client URL ("" when
// no leader is found — the roll then proceeds in placement order). An
// unreachable endpoint is skipped, never an error: the roll is safe in
// placement order.
func leaderEndpoint(ctx context.Context, cli quorumProbe, endpoints []string) string {
	for _, ep := range endpoints {
		cctx, cancel := etcdCallCtx(ctx)
		st, err := cli.Status(cctx, ep)
		cancel()
		if err != nil || st.Leader == 0 {
			continue
		}
		cctx, cancel = etcdCallCtx(ctx)
		ml, err := cli.MemberList(cctx)
		cancel()
		if err != nil {
			continue
		}
		for _, m := range ml.Members {
			if m.ID == st.Leader && len(m.ClientURLs) > 0 {
				return m.ClientURLs[0]
			}
		}
	}
	return ""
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
