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

	targetVersion := imageVersion(q.Spec.EtcdVersion)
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

		if err := r.gateMember(ctx, q, cli, remote, p, baseline, targetVersion); err != nil {
			return fmt.Errorf("health gate failed for %s: %w", member, err)
		}
		r.record(q, "Normal", "MemberUpdated", fmt.Sprintf("Member %s is healthy on %s", member, q.Spec.Image))
	}
	return nil
}

// gateMember waits until the rolled member is back and the quorum is
// healthy again: pod ready on the new image, all endpoints answering, a
// leader present, the member list unchanged, and the rolled member
// reporting the target etcd version.
func (r *EtcdClusterReconciler) gateMember(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli *clientv3.Client, remote client.Client, p memberPlacement,
	baseline []uint64, targetVersion string) error {

	member := memberName(q.Name, p.DataPlane)
	ep := memberEndpoint(p)
	deadline := time.Now().Add(updateGateTimeout)

	for time.Now().Before(deadline) {
		// Member status on the data plane.
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: q.Name, Name: member}, &qm); err != nil ||
			memberReady(&qm) != metav1.ConditionTrue || qm.Status.Image != q.Spec.Image {
			time.Sleep(updateGateInterval)
			continue
		}

		// Quorum health, membership invariance, and target version.
		snap, err := r.probeHealth(ctx, q, int(q.Spec.Members), q.Status.Endpoints)
		ids, idErr := memberIDs(ctx, cli)
		if err == nil && snap.Healthy && idErr == nil && idsEqual(ids, baseline) &&
			(targetVersion == "" || snap.versionFor(ep) == targetVersion) {
			return nil
		}
		time.Sleep(updateGateInterval)
	}
	return fmt.Errorf("member %s did not become healthy on %s within %s",
		member, q.Spec.Image, updateGateTimeout)
}

func memberIDs(ctx context.Context, cli *clientv3.Client) ([]uint64, error) {
	cctx, cancel := etcdCallCtx(ctx)
	ml, err := cli.MemberList(cctx)
	cancel()
	if err != nil {
		return nil, fmt.Errorf("listing members: %w", err)
	}
	ids := make([]uint64, 0, len(ml.Members))
	for _, m := range ml.Members {
		ids = append(ids, m.ID)
	}
	slices.Sort(ids)
	return ids, nil
}

// leaderEndpoint returns the current leader's first client URL ("" when
// no leader is found — the roll then proceeds in placement order). An
// unreachable endpoint is skipped, never an error: the roll is safe in
// placement order.
func leaderEndpoint(ctx context.Context, cli *clientv3.Client, endpoints []string) string {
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

// imageVersion normalizes spec.etcdVersion into the form etcd reports as
// its server version ("3.6.16"); empty when the field carries no
// parseable core, which skips the version check. The version comes from
// the explicit spec field, not the image reference — digest-pinned
// OpenShift etcd images carry no parseable tag (ADR-0025).
func imageVersion(etcdVersion string) string {
	v, ok := version.Parse(etcdVersion)
	if !ok {
		return ""
	}
	return v.String()
}
