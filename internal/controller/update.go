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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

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
)

// replacedFromAnnotation marks an in-place successor Member with the UID
// of the Member it replaced (#42 ND2).
const replacedFromAnnotation = "etcd-multicluster.managed.openshift.io/replaced-from"

// successorOfAnnotation marks a replacement successor Member with the
// name of the member it replaces (#42, ND8): the successor lands on the
// SAME Dataplane, in the same zone, as its predecessor, so the two
// coexist there for the learner catch-up. The Member object carrying
// this annotation is the in-flight record of a replacement — it is not
// added to status.placement.current (which lists settled members and
// stays at spec.members) or target (which does not move); the placement
// resolver derives placements from it instead.
const successorOfAnnotation = "etcd-multicluster.managed.openshift.io/successor-of"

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

// reconcileUpdate is the controlled-update phase (#42): it classifies
// the distance from the applied state to the declaration and runs the
// mechanic the classification selects — inPlace rolls members through
// data-retaining replacement, replace is the spare-plane mechanic. A
// fresh cluster (empty appliedImage) has nothing to update: the
// projection already runs at spec, and the first healthy pass records
// what it delivered. status.appliedImage/appliedVersion advance only on
// the success path of a roll, never by fall-through; a non-zero
// requeue result is returned for the caller to hand back unchanged.
func (r *EtcdClusterReconciler) reconcileUpdate(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, status *etcdclusterv1alpha1.EtcdClusterStatus) (ctrl.Result, error) {

	// Conditions this phase persists directly on the live object (they
	// must be visible while a roll is in flight) are mirrored into the
	// status under construction, so the caller's wholesale status
	// assignment cannot drop them.
	defer func() {
		mirrorCondition(q, status, conditionUpdating)
		mirrorCondition(q, status, conditionEtcdVersionMismatch)
	}()

	if q.Status.AppliedImage == "" {
		// Fresh cluster: classifyUpdate fail-closes on an empty observed
		// side by design, so it is never called in this state — there is
		// nothing to update and the projection runs at spec.
		status.AppliedImage = q.Spec.Image
		status.AppliedVersion = q.Spec.DeliveredVersion
		return ctrl.Result{}, nil
	}

	mech, reason := classifyUpdate(observedOf(q, status), declaredOf(q))
	switch mech {
	case noUpdate:
		// The invariant this asserts: the applied state equals the
		// declaration (the values written here are the equal ones).
		status.AppliedImage = q.Spec.Image
		status.AppliedVersion = q.Spec.DeliveredVersion
		return ctrl.Result{}, nil
	case inPlace:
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
		status.AppliedImage = q.Spec.Image
		status.AppliedVersion = q.Spec.DeliveredVersion
	case replace:
		if err := r.rollReplace(ctx, q, placements); err != nil {
			setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, "ReplacementFailed", err.Error())
			return ctrl.Result{}, err
		}
		// The replacement reports its own progress through Updating; the
		// applied state advances only when it completes.
		return ctrl.Result{}, nil
	}

	// Refresh health and versions after the roll.
	snap, err := r.probeHealth(ctx, q, int(q.Spec.Members), status.Endpoints)
	if err != nil || !snap.Healthy {
		return ctrl.Result{RequeueAfter: requeueSteady}, nil
	}
	for i := range status.MemberStatuses {
		status.MemberStatuses[i].Health = snap.healthFor(status.MemberStatuses[i].ClientEndpoint)
		status.MemberStatuses[i].ServerVersion = snap.versionFor(status.MemberStatuses[i].ClientEndpoint)
	}
	return ctrl.Result{}, nil
}

// rollReplace is the seam for the line-crossing update mechanic (#42):
// a major or minor move replaces members on spare dataplanes through the
// learner-join engine. The engine itself is tracked on work item #42;
// this seam reports the pending replacement and mutates nothing, so the
// quorum keeps serving on its applied image until the replacement runs.
func (r *EtcdClusterReconciler) rollReplace(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement) error { //nolint:unparam // the seam's error surface is fixed for the replacement engine (#42)

	setCondition(ctx, r, q, conditionUpdating, metav1.ConditionTrue, "ReplacementPending",
		fmt.Sprintf("Update to %s crosses a version line: %d members are replaced through spare dataplanes",
			q.Spec.Image, len(placements)))
	return nil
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

	cli, err := r.updateProbe(ctx, q)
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

	order := orderLeaderLast(placements, leaderEndpoint(ctx, cli, placementEndpoints(placements)))

	versionBaseline := ""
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
		if needsReplacement(qm.Spec.Image, q.Spec.Image) {
			r.record(q, "Normal", "MemberUpdating", fmt.Sprintf("Updating member %s to %s", member, q.Spec.Image))
			if err := r.replaceMemberForPatch(ctx, q, remote, member, q.Spec.Image); err != nil {
				return fmt.Errorf("replacing Member %s: %w", member, err)
			}
		}

		// The gate also covers members already on the target image (#27):
		// appliedImage advances only after every member gated in one pass.
		if err := r.gateMember(ctx, q, cli, remote, p, baseline, q.Spec.Image, &versionBaseline); err != nil {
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
// placement order first, then the leader. An empty leader endpoint (no
// leader found) keeps the placement order.
func orderLeaderLast(placements []memberPlacement, leaderEp string) []memberPlacement {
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
	return order
}

// needsReplacement reports whether the roll must replace the member: its
// spec image is not the target. A member already on the target image is
// not replaced, but the roll still gates it (#27).
func needsReplacement(image, targetImage string) bool {
	return image != targetImage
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
	// ADR-0030/0036 path.
	successor := &memberv1alpha1.Member{
		ObjectMeta: metav1.ObjectMeta{
			Name:        member,
			Namespace:   q.Name,
			Annotations: map[string]string{replacedFromAnnotation: string(live.UID)},
		},
		Spec: savedSpec,
	}
	successor.Spec.Image = targetImage
	successor.Spec.RetainData = false
	if err := remote.Create(ctx, successor); err != nil {
		return fmt.Errorf("creating successor Member %s on %s: %w", member, targetImage, err)
	}
	r.record(q, "Normal", "MemberReplacedInPlace", fmt.Sprintf(
		"Member %s replaced in place on %s, data retained (predecessor UID %s)", member, targetImage, live.UID))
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
	r.record(q, "Warning", "MemberRolledBack", fmt.Sprintf(
		"Member %s rolled back to %s after a failed health gate", member, from))
	// The rollback gate runs with its own version baseline: the member
	// now runs the applied image's operand version, which legitimately
	// differs from the one the aborted roll was moving to.
	versionBaseline := ""
	return r.gateMember(ctx, q, cli, remote, p, baseline, from, &versionBaseline)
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

	member := p.Member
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
