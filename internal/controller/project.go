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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/fleet"
	"github.com/openshift/etcd-multicluster-control-operator/internal/tuning"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-member-operator/pkg/effectiveconfig"
)

// sourceHashAnnotation carries a hash of the source Secret's data so
// cert-manager renewals re-propagate on the next reconcile (ADR-0015).
const sourceHashAnnotation = "etcd-multicluster.managed.openshift.io/source-hash"

// reasonBootstrapDiverged is the MembersReady=False reason of a
// bootstrapping quorum whose already-projected founders disagree on the
// image or the effective configuration (#15 RC): no founder pin can
// represent them, no new founder is projected and nothing is deleted — a
// human aligns the founders to resume the bootstrap.
const reasonBootstrapDiverged = "BootstrapDiverged"

// reasonDestinationContractUnsupported is the refusal of a destination
// plane whose Member API drops or rewrites spec.verifiedArchitectures
// (#15): the readback of the created object is the proof, and a plane
// that cannot carry the verified-architecture contract receives no new
// member of this quorum until its member-operator does.
const reasonDestinationContractUnsupported = "DestinationContractUnsupported"

// clusterID returns the management cluster's kube-system Namespace UID,
// the identity behind Member.spec.owner (#53, ADR-0048). Startup stamps it
// when the manager could read it; a reconciler built without one (a
// direct-reconciler test) resolves it lazily through the uncached reader
// on first use and caches the result.
func (r *EtcdClusterReconciler) clusterID(ctx context.Context) string {
	r.clusterIDMu.Lock()
	defer r.clusterIDMu.Unlock()
	if r.ClusterID != "" {
		return r.ClusterID
	}
	// A direct-reconciler test may build one with no client at all; there is
	// nothing to resolve then, and the identity falls back to the caller's
	// guard (Reconcile refuses the pass) rather than panicking here.
	reader := r.freshReader()
	if reader == nil {
		return ""
	}
	var ns corev1.Namespace
	if err := reader.Get(ctx, client.ObjectKey{Name: metav1.NamespaceSystem}, &ns); err == nil && ns.UID != "" {
		r.ClusterID = string(ns.UID)
	}
	return r.ClusterID
}

// ownerOf is the Member.spec.owner provenance of a quorum (#53, ADR-0048,
// OD-2): the management cluster's kube-system UID together with the
// EtcdCluster's namespace, name and UID. Native metadata.ownerReferences
// cannot cross clusters — the plane's garbage collector would treat the
// remote owner as missing and delete the Member — so the identity travels
// in the spec instead. A quorum that cannot be fully identified (not
// persisted, or the cluster ID unresolvable) projects no owner at all: a
// partial MemberOwner would violate the Member API's completeness rule.
func (r *EtcdClusterReconciler) ownerOf(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) memberv1alpha1.MemberOwner {
	cid := r.clusterID(ctx)
	if cid == "" || q.UID == "" || q.Namespace == "" || q.Name == "" {
		return memberv1alpha1.MemberOwner{}
	}
	return memberv1alpha1.MemberOwner{
		ClusterID: cid,
		Namespace: q.Namespace,
		Name:      q.Name,
		UID:       string(q.UID),
	}
}

// The Member's initialClusterState: founding members bootstrap a new cluster,
// joining members join an existing one.
const (
	clusterStateNew      = "new"
	clusterStateExisting = "existing"
)

// projectMembers creates, on every data plane, the per-quorum namespace,
// copies of the issued PKI Secrets, and the projected Member CR
// (ADR-0014). Idempotent: spec drift updates the CR, which the member
// operator resolves by restart-in-place.
//
// A new member is first projected as a shell — no node, no address, no
// bootstrap list — so the member operator creates its Service and its pod and
// the plane schedules it (ADR-0036). Once every founding member has been
// scheduled and has published its NodePorts, the whole founding set is
// adopted at once: each member's node and address are taken from where its
// pod landed and every member receives the same static initial cluster
// (ADR-0017). Joining members of a running quorum are adopted one at a time by
// growMember. ready is false until every member has an adopted address.
func (r *EtcdClusterReconciler) projectMembers(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, targetGroupARN string) (ready bool, err error) {

	// A founding quorum is one whose members hold no bootstrap list yet and
	// whose shells (or absent Members) are in state new; the members of a
	// running quorum that are being grown are in state existing.
	anyBootstrapped := false
	for _, p := range placements {
		anyBootstrapped = anyBootstrapped || p.Bootstrapped
	}
	state := clusterStateNew
	if anyBootstrapped {
		state = clusterStateExisting
	}
	foundingPending := false
	for _, p := range placements {
		if p.Retiring {
			continue // a retiring member is never a founder and never blocks one
		}
		if !p.Bootstrapped && ((p.Exists && p.State != clusterStateExisting) || (!p.Exists && !anyBootstrapped)) {
			foundingPending = true
		}
	}

	var initialCluster []memberv1alpha1.MemberPeer
	if foundingPending {
		initialCluster = adoptFounders(placements)
	}

	// The founder pin goes on ahead of the first partial projection (#15
	// RC): every founder this pass creates — and every founder a later
	// pass, a later operator or a recovered plane creates — converges on
	// one pinned image and configuration until the bootstrap is earned.
	if err := r.pinFounderTarget(ctx, q, placements); err != nil {
		return false, err
	}

	anyUnreachable := false
	for _, p := range placements {
		if p.Retiring {
			// Its projection is deleted with its member, not re-ensured.
			// An unreachable retiring member is skipped the same way: its
			// cleanup runs in cleanupRetiredPlanes once the plane answers
			// again (Defect A) — its raft entry left through the
			// membership engine regardless.
			continue
		}
		if p.Unreachable {
			// Defect A: the member's plane cannot be resolved, so its
			// projection cannot be ensured. Continue projecting reachable
			// planes and mark not-ready with no error — an unreachable plane
			// is not a projection failure, and health reporting owns it.
			anyUnreachable = true
			continue
		}
		hold, err := r.ungatedProjectionDestination(ctx, q, placements, p, state)
		if err != nil {
			return false, err
		}
		if hold {
			continue
		}
		dp := etcdclusterv1alpha1.DataplaneReference{Name: p.DataPlane}
		if err := r.projectMember(ctx, q, dp, p, initialCluster, state, false, targetGroupARN); err != nil {
			return false, err
		}
	}
	if anyUnreachable {
		return false, nil
	}
	for _, p := range placements {
		if !p.Retiring && !p.adopted() {
			return false, nil
		}
	}
	return true, nil
}

// adoptFounders adopts the founding set's observed addresses and renders
// its static bootstrap list once every founder has an address to adopt
// (ADR-0017/0030/0036): nil until then, so no member starts against an
// incomplete list.
func adoptFounders(placements []memberPlacement) []memberv1alpha1.MemberPeer {
	ready := true
	for _, p := range placements {
		if !p.Retiring {
			ready = ready && (p.adopted() || p.observed())
		}
	}
	if !ready {
		return nil
	}
	for i := range placements {
		if !placements[i].Retiring && !placements[i].adopted() {
			placements[i].adopt()
		}
	}
	peers, _ := bootstrapPeerList(activePlacements(placements))
	return peers
}

// ungatedProjectionDestination reports whether the projection must hold
// one member of a BOOTSTRAPPED quorum that does not exist yet (#15): the
// membership phase usually holds its own destination gate ahead of this
// pass, but a skipped membership phase (a probe the quorum could not
// answer) used to fall through and project the shell onto an unproven
// plane, whose existence the next pass would then count as destination
// permission. A pending probe holds the member alone — the rest keep
// republishing — and a refusal fails the projection. Founders are exempt
// (OD-5): state new is the founding set, and creation is never held up.
func (r *EtcdClusterReconciler) ungatedProjectionDestination(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement, p memberPlacement, state string) (bool, error) {

	if p.Exists || state != clusterStateExisting {
		return false, nil
	}
	if err := r.gateDestination(ctx, q, placements, p.DataPlane, p.Zone); err != nil {
		if errors.Is(err, errDestinationProbing) {
			return true, nil
		}
		return false, err
	}
	return false, nil
}

// projectMember ensures one data plane's namespace, copied PKI Secrets,
// and Member CR. initialCluster and clusterState are preserved on
// existing CRs only when refreshInitial is false (etcd ignores the
// --initial-* flags whenever a data dir exists, so preserving them
// avoids pointless restarts) — a joining member is (re)projected with
// refreshInitial true, because its data dir is wiped first and the
// flags then MUST match the live member set (a stale initial-cluster
// fails etcd's join validation with "member count is unequal"). On
// existing CRs the image is also deliberately NOT reconciled — a
// blanket image update would restart every member at once and drop the
// quorum. Image changes are rolled one member at a time by rollUpdate
// (ADR-0017).
// projectMember also renders the member's TargetGroupBinding when the
// quorum's aws-nlb target group is known (targetGroupARN is empty for
// provider external, which renders nothing — ADR-0031). The binding
// shares the Member's lifecycle: it lives in the per-quorum namespace, so
// unprojecting the member or moving it to another plane (namespace
// deletion) removes it.
// The Dataplane's volume claim templates are validated and stamped into a
// Member at creation; an existing member keeps the storage backing it was
// born with (see mergeMemberSpec).
func (r *EtcdClusterReconciler) projectMember(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	dp etcdclusterv1alpha1.DataplaneReference, placement memberPlacement,
	initialCluster []memberv1alpha1.MemberPeer, clusterState string, refreshInitial bool,
	targetGroupARN string) error {

	// Validation comes before any projection: a bad template must not
	// leave a half-created namespace or Member on the plane.
	templates, err := r.memberVolumeClaimTemplates(ctx, dp.Name)
	if err != nil {
		return err
	}

	remote, err := r.dataplaneClient(ctx, dp.Name)
	if err != nil {
		return err
	}
	return r.projectMemberOn(ctx, q, remote, dp, placement, initialCluster, clusterState, refreshInitial,
		targetGroupARN, templates)
}

// memberVolumeClaimTemplates reads a Dataplane's PVC templates and
// converts them to the Member API. The CRD accepts the reserved wal name
// (the seam for a separate WAL volume, #15) but only data is honored
// today, so projection rejects wal and any other name here with a clear
// error instead of silently projecting a claim the member operator would
// ignore.
func (r *EtcdClusterReconciler) memberVolumeClaimTemplates(ctx context.Context, name string) (
	[]memberv1alpha1.MemberVolumeClaimTemplate, error) {

	var dp etcdclusterv1alpha1.Dataplane
	if err := r.Get(ctx, client.ObjectKey{Name: name}, &dp); err != nil {
		return nil, fmt.Errorf("reading Dataplane %s: %w", name, err)
	}
	templates, err := convertVolumeClaimTemplates(dp.Spec.VolumeClaimTemplates)
	if err != nil {
		return nil, fmt.Errorf("dataplane %s: %w", name, err)
	}
	return templates, nil
}

// convertVolumeClaimTemplates validates a Dataplane's claim templates and
// converts them field by field to the Member API. The two APIs define
// structurally identical local types rather than importing one another,
// so the conversion is explicit.
func convertVolumeClaimTemplates(templates []etcdclusterv1alpha1.DataplaneVolumeClaimTemplate) (
	[]memberv1alpha1.MemberVolumeClaimTemplate, error) {

	if len(templates) == 0 {
		return nil, nil
	}
	out := make([]memberv1alpha1.MemberVolumeClaimTemplate, 0, len(templates))
	hasData := false
	for _, t := range templates {
		switch t.Name {
		case "data":
			hasData = true
		case "wal":
			return nil, fmt.Errorf("volume claim template %q is not supported yet (#15)", t.Name)
		default:
			return nil, fmt.Errorf("volume claim template %q is not supported: only the data claim is honored", t.Name)
		}
		if t.Spec == nil {
			return nil, fmt.Errorf("volume claim template %q has no spec", t.Name)
		}
		out = append(out, memberv1alpha1.MemberVolumeClaimTemplate{
			Name: t.Name,
			Spec: t.Spec.DeepCopy(),
		})
	}
	if !hasData {
		return nil, fmt.Errorf("volume claim templates must include a data claim")
	}
	return out, nil
}

// sizeDataClaim sizes the data claim of a member about to be created (#15):
// the largest of the Dataplane template's storage request, the quorum's
// minimumDataVolumeSize floor and twice the effective backend quota — a
// baseline 8 GiB quorum claims at least 16Gi per member — and never above
// the template's own storage limit: a request a limit undercuts would
// make every member creation fail at the API server, so the projection
// blocks in advance with the reason instead (#15 RC). The template is
// cloned, never mutated: only the data claim's request changes, a template
// already larger than every floor keeps its size, and wal (reserved) is
// left alone. A missing storage request is filled in.
func sizeDataClaim(templates []memberv1alpha1.MemberVolumeClaimTemplate,
	floor *resource.Quantity, quotaBytes int64) ([]memberv1alpha1.MemberVolumeClaimTemplate, error) {

	out := make([]memberv1alpha1.MemberVolumeClaimTemplate, len(templates))
	for i, t := range templates {
		if t.Name != "data" || t.Spec == nil {
			out[i] = t
			continue
		}
		spec := t.Spec.DeepCopy()
		want := *resource.NewQuantity(2*quotaBytes, resource.BinarySI)
		if floor != nil && floor.Cmp(want) > 0 {
			want = floor.DeepCopy()
		}
		if limit, ok := spec.Resources.Limits[corev1.ResourceStorage]; ok && limit.Cmp(want) < 0 {
			return nil, fmt.Errorf(
				"the data claim template's storage limit %s is below the %s a member of this quorum must request (the largest of the template request, minimumDataVolumeSize and twice the backend quota); raise the limit",
				limit.String(), want.String())
		}
		if spec.Resources.Requests == nil {
			spec.Resources.Requests = corev1.ResourceList{}
		}
		if request, ok := spec.Resources.Requests[corev1.ResourceStorage]; !ok || request.Cmp(want) < 0 {
			spec.Resources.Requests[corev1.ResourceStorage] = want
		}
		out[i] = memberv1alpha1.MemberVolumeClaimTemplate{Name: t.Name, Spec: spec}
	}
	return out, nil
}

// pinFounderTarget establishes the bootstrapping quorum's founder target
// (#15 RC): the image and canonical effective configuration every founder
// this quorum materializes carries, persisted ONCE, ahead of the first
// partial projection. Until the bootstrap is earned the pin is the whole
// convergence contract for founders: a spec edit between the first founder
// and the last, a controller restart or a delayed plane cannot leave the
// founding set running divergent images or configurations — a state no
// roll could recover, because the bootstrap records only what all voters
// agree on.
//
// The pin is derived from what the quorum can prove:
//
//   - a quorum this operator takes from nothing pins its own declaration
//     (spec.image and the resolved target) — no founder can exist that
//     disagrees;
//   - a quorum that already carries projected founders — partially
//     projected by an older operator, or pinned before a restart — pins
//     what those founders AGREE on, so latecomer founders match the
//     materialized set;
//   - founders that disagree are reported for human remediation: the pin
//     is not established, no new founder is projected, and nothing is
//     deleted — the founding set may hold data a human recovery needs.
//
// A plane whose founder cannot be read (unreachable, with a member
// recorded on it) holds the pin too: founding against an unknown founder
// is how divergence is made. ok is false when nothing is pinned this pass
// because the pin cannot be established safely.
func (r *EtcdClusterReconciler) pinFounderTarget(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement) error {

	if q.Status.AppliedImage != "" {
		return nil // the bootstrap is earned: the ordinary roll owns convergence
	}
	if q.Status.BootstrapTarget.Pinned() {
		return nil // pinned once, reused until the bootstrap is earned
	}
	if quorumNeverProjected(q) {
		target, err := effectiveTargetOf(q)
		if err != nil {
			return fmt.Errorf("resolving the founder target of %s/%s: %w", q.Namespace, q.Name, err)
		}
		return r.persistFounderTarget(ctx, q, q.Spec.Image, target)
	}

	// A pre-existing, partially projected quorum: the founders that already
	// exist decide the pin. A plane that cannot be read while a member is
	// recorded on it holds — founding against an unknown founder is how
	// divergence is made.
	ns := r.fleetNamespace(ctx, q)
	var image string
	var config *memberv1alpha1.MemberEffectiveConfig
	var firstFounder string
	found := false
	for _, p := range placements {
		if p.Retiring || p.SuccessorOf != "" {
			continue // a retiring member and an in-flight successor are no founder
		}
		if p.Unreachable {
			if knownMemberOnPlane(q, p.DataPlane) {
				return fmt.Errorf(
					"the founder target of %s/%s cannot be established while Dataplane %s, which hosts member %s, is unreachable: no new founder is projected until the plane answers",
					q.Namespace, q.Name, p.DataPlane, p.Member)
			}
			continue
		}
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return err
		}
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: ns, Name: p.Member}, &qm); err != nil {
			if apierrors.IsNotFound(err) {
				continue // not materialized: it takes the pin like any latecomer
			}
			return fmt.Errorf("reading founder Member %s: %w", p.Member, err)
		}
		if !found {
			image, config, firstFounder, found = qm.Spec.Image, qm.Spec.EffectiveConfig, qm.Name, true
			continue
		}
		if qm.Spec.Image != image || !equality.Semantic.DeepEqual(qm.Spec.EffectiveConfig, config) {
			msg := fmt.Sprintf(
				"the already-projected founders of %s/%s disagree: member %s runs image %s while member %s runs image %s; no new founder is projected and nothing is deleted — align the founders (delete and recreate the stray, or the whole quorum) to resume the bootstrap",
				q.Namespace, q.Name, firstFounder, image, qm.Name, qm.Spec.Image)
			r.record(q, "Warning", reasonBootstrapDiverged, msg)
			setCondition(ctx, r, q, conditionMembersReady, metav1.ConditionFalse, reasonBootstrapDiverged, msg)
			return errors.New(msg)
		}
	}
	if !found {
		// Nothing materialized and no divergence: the declaration pins.
		target, err := effectiveTargetOf(q)
		if err != nil {
			return fmt.Errorf("resolving the founder target of %s/%s: %w", q.Namespace, q.Name, err)
		}
		return r.persistFounderTarget(ctx, q, q.Spec.Image, target)
	}
	return r.persistFounderTarget(ctx, q, image, config)
}

// persistFounderTarget writes the founder pin durably, ahead of any
// projection this pass may yet run (#15 RC).
func (r *EtcdClusterReconciler) persistFounderTarget(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	image string, config *memberv1alpha1.MemberEffectiveConfig) error {

	q.Status.BootstrapTarget = etcdclusterv1alpha1.BootstrapTarget{
		Image:  image,
		Config: tuning.AppliedOf(config),
	}
	if err := r.persistStatus(ctx, q); err != nil {
		return fmt.Errorf("pinning the founder target of %s/%s: %w", q.Namespace, q.Name, err)
	}
	return nil
}

// founderTargetOf resolves the image and canonical effective
// configuration a member CREATED now carries (#15 RC): the pinned founder
// target while the quorum is still bootstrapping — so every founder
// converges on one image and one configuration across spec edits and
// controller restarts — and the live declaration once the bootstrap is
// earned. A pinned legacy bootstrap (no config on the pin) resolves nil:
// its latecomer founders keep the legacy render, matching the set they
// join.
func founderTargetOf(q *etcdclusterv1alpha1.EtcdCluster) (string, *memberv1alpha1.MemberEffectiveConfig, error) {
	if q.Status.AppliedImage == "" && q.Status.BootstrapTarget.Pinned() {
		return q.Status.BootstrapTarget.Image, tuning.MemberConfigOf(q.Status.BootstrapTarget.Config), nil
	}
	target, err := effectiveTargetOf(q)
	return q.Spec.Image, target, err
}

// knownMemberOnPlane reports whether the quorum's durable history records
// a member on the given plane (#15 RC): the placement the pin derives from
// reads live state, and this is what an unreachable plane is judged by —
// recorded fact, never a guess. KnownMembers and placement.current are the
// records of members that EXIST; placement.target is control's intent and
// proves nothing — a fresh quorum's target names planes that hold no member
// yet.
func knownMemberOnPlane(q *etcdclusterv1alpha1.EtcdCluster, dataPlane string) bool {
	for _, km := range q.Status.KnownMembers {
		if km.DataPlane == dataPlane {
			return true
		}
	}
	for _, pm := range q.Status.Placement.Current {
		if pm.Name == dataPlane {
			return true
		}
	}
	return false
}

// projectMemberOn is projectMember against an explicit plane client, so
// tests can exercise projection without a kubeconfig Secret.
func (r *EtcdClusterReconciler) projectMemberOn(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	remote client.Client, dp etcdclusterv1alpha1.DataplaneReference, placement memberPlacement,
	initialCluster []memberv1alpha1.MemberPeer, clusterState string, refreshInitial bool,
	targetGroupARN string, volumeClaimTemplates []memberv1alpha1.MemberVolumeClaimTemplate) error {

	// The per-quorum namespace and the objects inside it are named by the
	// quorum's fleet identity (#54, ADR-0049): the identity is the namespace,
	// while the Secret names inside it stay readable (they are namespace-local).
	ns := r.fleetNamespace(ctx, q)
	if err := ensureNamespace(ctx, remote, q, ns, dp.Name); err != nil {
		return err
	}

	// PKI copies (renewals re-propagate via the source hash).
	caSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: q.Namespace, Name: q.Name + "-ca-tls"}, caSecret); err != nil {
		return fmt.Errorf("reading CA secret: %w", err)
	}
	if err := copySecret(ctx, remote, caSecret, ns, q.Name+"-ca", []string{"ca.crt"}); err != nil {
		return fmt.Errorf("copying CA secret to %s: %w", dp.Name, err)
	}
	member := placement.Member
	memberSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: q.Namespace, Name: member + "-tls"}, memberSecret); err != nil {
		return fmt.Errorf("reading member secret %s: %w", member+"-tls", err)
	}
	if err := copySecret(ctx, remote, memberSecret, ns, member+"-tls",
		[]string{"tls.crt", "tls.key"}); err != nil {
		return fmt.Errorf("copying member secret to %s: %w", dp.Name, err)
	}

	// A PVC-backed member has no host path: dataDir stays empty and the
	// member operator mounts the data claim at the in-pod data directory
	// (design decision B2). Without templates the hostPath default stands.
	// The default host path is node-global, so it is keyed by the fleet
	// identity too (#54): two same-named quorums whose pods land on one node
	// must not share a data directory.
	dataDir := memberv1alpha1.DefaultDataDir(ns, member)
	if len(volumeClaimTemplates) > 0 {
		dataDir = ""
	}

	// The creation-time snapshot restore (#6, ADR-0055): while pending, the
	// founding member is the quorum's only placement, and it restores the
	// spec.restore snapshot at first start. The URL is resolved and
	// presigned HERE — on the management cluster — and travels to the data
	// plane as a short-lived Secret; the member pod's optional mount reads
	// it, downloads the snapshot and restores it before etcd starts. The
	// Secret is deleted once the restore is observed done, so a later pod
	// restart boots the restored data.
	var memberRestore memberv1alpha1.MemberRestore
	if restorePending(q) {
		restore, err := r.projectRestore(ctx, q, remote, ns)
		if err != nil {
			return err
		}
		memberRestore = restore
	}

	// The canonical effective target (#15): the resolved configuration
	// every member this pass CREATES carries — founders, joiners,
	// restorers and replacement successors alike, so all of them converge
	// on one target. A member that already exists keeps the configuration
	// it was born with (mergeMemberSpec): the field is immutable for a
	// member's life and changes roll through replacement. While the quorum
	// is still bootstrapping the founder pin decides both the image and
	// the configuration (#15 RC), so the founding set cannot diverge
	// across spec edits, restarts and delayed planes.
	image, target, err := founderTargetOf(q)
	if err != nil {
		return fmt.Errorf("resolving the effective configuration of %s/%s: %w", q.Namespace, q.Name, err)
	}

	desired := &memberv1alpha1.Member{
		ObjectMeta: metav1.ObjectMeta{Name: member, Namespace: ns},
		Spec: memberv1alpha1.MemberSpec{
			QuorumName:           q.Name,
			MemberName:           member,
			Image:                image,
			Zone:                 placement.Zone,
			Advertisement:        advertisementOf(placement),
			DataDir:              dataDir,
			VolumeClaimTemplates: volumeClaimTemplates,
			InitialClusterToken:  q.Name,
			InitialClusterState:  clusterState,
			InitialCluster:       initialCluster,
			Owner:                r.ownerOf(ctx, q),
			TLS: memberv1alpha1.MemberTLS{
				CASecretName:   q.Name + "-ca",
				CertSecretName: member + "-tls",
			},
			Restore:         memberRestore,
			EffectiveConfig: target,
		},
	}
	if placement.SuccessorOf != "" {
		// A replacement successor carries its predecessor's name from the
		// moment it exists (#42, ND8): the annotation is the in-flight
		// record the placement resolver derives placements from.
		desired.Annotations = map[string]string{successorOfAnnotation: placement.SuccessorOf}
	}
	var existing memberv1alpha1.Member
	err = remote.Get(ctx, client.ObjectKeyFromObject(desired), &existing)
	switch {
	case apierrors.IsNotFound(err):
		// The placement resolver saw this member EXIST a moment ago; the
		// object vanished between resolution and projection (#15). The
		// create is held so the next pass re-resolves and re-gates the
		// destination on fresh evidence — a shell projected from a stale
		// observation would skip the very proof the gate exists for.
		if placement.Exists {
			return fmt.Errorf(
				"member %s existed when the pass resolved its placement but is gone on %s: holding the projection for a fresh, gated pass",
				member, dp.Name)
		}
		// A member created under an effective configuration is a voter
		// change of a legacy quorum's workload enrollment (#15 RC): the
		// enrollment pin goes on BEFORE the Member exists, so a spec that
		// clears partway through the enrollment keeps resolving the
		// workload baseline instead of the legacy nil fast-path.
		if desired.Spec.EffectiveConfig != nil {
			if err := r.pinTuningEnrollment(ctx, q); err != nil {
				return err
			}
		}
		// A fresh data claim takes the largest of the Dataplane template's
		// request, the quorum's floor and twice the effective backend
		// quota (#15): a baseline 8 GiB quorum claims at least 16Gi per
		// member, so restore staging and WAL churn have headroom. Only
		// creation: a claim that already exists keeps its size — a live
		// claim is never shrunk or silently resized — and a legacy member
		// (no effective configuration) keeps the template verbatim.
		if target != nil {
			sized, err := sizeDataClaim(
				desired.Spec.VolumeClaimTemplates, q.Spec.Tuning.MinimumDataVolumeSize, target.BackendQuotaBytes)
			if err != nil {
				return err // blocks the projection before the Member is created
			}
			desired.Spec.VolumeClaimTemplates = sized
		}
		// The verified-architecture pin (#15): a member CREATED now carries
		// exactly the architectures its destination evidence proved. One
		// proven viable architecture suffices; absent evidence pins nothing
		// and holds nothing (founders project unconstrained, OD-5). The pin
		// is decided once, snapshotted, dry-run against the plane's schema
		// and read back after the create.
		pin, err := r.pinVerifiedArchitectures(ctx, q, remote, dp.Name, placement, target, image, desired)
		if err != nil {
			return err
		}
		// No tuned joiner is ever created without its proof (#15): the pin
		// is immutable for the member's life, so a JOINER of a tuned quorum
		// created without one would be refused by every later admission
		// (enforceableDestination) and could never be corrected in place.
		// The destination gate ahead of every joiner projection records the
		// evidence the pin is taken from; when it is absent (a restart
		// between the gate and this create, a zone the gate did not prove),
		// nothing is created and the next pass gates the destination again.
		// Founders (state new) project unconstrained (OD-5).
		if target != nil && len(pin) == 0 && clusterState == clusterStateExisting {
			return fmt.Errorf(
				"%w: no destination evidence stands for joiner %s on Dataplane %s (zone %q) to declare its immutable verified-architecture pin from; nothing was created, and the next pass proves the destination first",
				errDestinationProbing, member, dp.Name, placement.Zone)
		}
		if err := remote.Create(ctx, desired); err != nil {
			return fmt.Errorf("creating Member on %s: %w", dp.Name, err)
		}
		// The propagated-field readback (#15): what the plane actually
		// STORED is read back through the plane's own API — this is how a
		// legacy plane is distinguished from a validated one on a
		// mixed-version install, never a read of a management-plane CRD
		// pretending to be the dataplane's schema. The readback is bound to
		// the UID the CREATE returned: a same-name GET can name another
		// Member entirely, and a mismatched or unknown UID is never
		// credited. An unconfirmed pin or ambiguous ownership HOLDS — no
		// shell, namespace, claim or data is deleted: the member operator's
		// retention sweep owns abandoned residue, and a delete of our own
		// could wipe a claim a previous same-named incarnation retained.
		if len(pin) > 0 {
			if err := r.confirmPropagatedPin(ctx, q, remote, dp.Name, desired, pin); err != nil {
				return err
			}
		}
	case err != nil:
		return fmt.Errorf("reading Member on %s: %w", dp.Name, err)
	default:
		// Immutable-after-creation fields keep their live values — except
		// the bootstrap flags of a joining member, which must match the live
		// member set (see the comment on refreshInitial).
		desired.Spec = mergeMemberSpec(desired.Spec, existing.Spec, refreshInitial)
		if !equality.Semantic.DeepEqual(existing.Spec, desired.Spec) {
			existing.Spec = desired.Spec
			if err := remote.Update(ctx, &existing); err != nil {
				return fmt.Errorf("updating Member on %s: %w", dp.Name, err)
			}
		}
	}

	if targetGroupARN != "" {
		if r.AWSNLB == nil {
			return fmt.Errorf("projecting TargetGroupBinding for %s on %s: aws-nlb provider is not configured", member, dp.Name)
		}
		if err := ensureTargetGroupBinding(ctx, remote, ns, member, targetGroupARN, r.AWSNLB.VPCID); err != nil {
			return fmt.Errorf("projecting TargetGroupBinding for %s on %s: %w", member, dp.Name, err)
		}
	}
	return nil
}

// advertisementOf is the Member advertisement a placement agrees on: the
// adopted node and address together, or the zero value (no advertisement)
// until the placement has both. The API requires both inside a set
// advertisement, so a half-adopted placement projects as not adopted.
func advertisementOf(p memberPlacement) memberv1alpha1.MemberAdvertisement {
	if p.NodeName == "" || p.NodeIP == "" {
		return memberv1alpha1.MemberAdvertisement{}
	}
	return memberv1alpha1.MemberAdvertisement{Address: p.NodeIP, NodeName: p.NodeName}
}

// pinVerifiedArchitectures resolves, snapshots and schema-checks the
// verified-architecture pin of a member about to be CREATED (#15): the
// probe's own binary output for this image and the resolved args on this
// plane, or the predecessor's own record for a successor whose destination
// is its predecessor's presence running the same workload. The pin is
// snapshotted before anything touches the plane — Create may replace its
// argument with the admitted object, and every later comparison is against
// what was ASKED FOR — then checked with a strict server dry-run: the
// plane validates, defaults and prunes the would-be member without storing
// anything, and the admitted object comes back in its place. A pin the
// dry-run drops or rewrites cannot be enforced by the plane's schema — an
// old CRD — so the placement is refused with no side effects at all. The
// dry-run proves what the plane can STORE, never that a renderer OBEYS it:
// that proof is the rendered pod the membership engine observes before any
// removal or admission (enforceableDestination).
func (r *EtcdClusterReconciler) pinVerifiedArchitectures(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, remote client.Client, plane string,
	placement memberPlacement, target *memberv1alpha1.MemberEffectiveConfig,
	image string, desired *memberv1alpha1.Member) ([]string, error) {

	desired.Spec.VerifiedArchitectures = r.verifiedArchitecturesFor(target, placement, plane, image)
	if errs := memberv1alpha1.ValidateVerifiedArchitectures(desired.Spec.VerifiedArchitectures); len(errs) > 0 {
		return nil, fmt.Errorf("the verified architectures of member %s on %s are invalid: %w",
			placement.Member, plane, errs.ToAggregate())
	}
	pin := slices.Clone(desired.Spec.VerifiedArchitectures)
	if len(pin) == 0 {
		return pin, nil // nothing pinned: nothing to enforce
	}
	dryRun := &memberv1alpha1.Member{}
	*dryRun = *desired.DeepCopy()
	if err := remote.Create(ctx, dryRun, client.DryRunAll); err != nil {
		return nil, fmt.Errorf("dry-run creating Member %s on %s: %w", placement.Member, plane, err)
	}
	if !slices.Equal(dryRun.Spec.VerifiedArchitectures, pin) {
		msg := fmt.Sprintf(
			"Dataplane %s would drop or rewrite spec.verifiedArchitectures (%v) from the Member %s this operator projects: the plane's Member API does not carry the destination contract (#15), so no member of this quorum is placed onto it until the plane's member-operator does; nothing was created and nothing is disrupted",
			plane, pin, placement.Member)
		r.record(q, "Warning", reasonDestinationContractUnsupported, msg)
		return nil, errors.New(msg)
	}
	return pin, nil
}

// confirmPropagatedPin reads the created Member back and holds the
// placement when the plane did not store the snapshotted pin, or when the
// readback cannot be bound to the UID the CREATE returned (#15). The
// hold is deliberately NON-DESTRUCTIVE: no shell, namespace, claim or
// data is removed. A same-name Member is not necessarily the member this
// pass created — the name is reused across the -a/-b alternation and
// in-place successions — so a readback whose UID differs from the
// CREATE's is ambiguous ownership and is never credited, and neither
// incarnation is touched: the operator's own retention sweep owns
// abandoned residue, and a delete here could wipe a claim a previous
// same-named incarnation retained. The hold releases when the plane
// carries the contract (the readback then confirms) or when the retained
// incompatible shell is replaced through a roll; the refusal names both.
func (r *EtcdClusterReconciler) confirmPropagatedPin(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, remote client.Client, plane string,
	desired *memberv1alpha1.Member, pin []string) error {

	member := desired.Name
	// The UID the plane admitted: the real client decodes the CREATE
	// response into the object, and the member's identity is immutable —
	// the snapshot is the intent everything below compares against.
	admittedUID := desired.UID
	var created memberv1alpha1.Member
	err := remote.Get(ctx, client.ObjectKeyFromObject(desired), &created)
	if err != nil {
		return fmt.Errorf(
			"reading the created Member %s back on %s: %w; the placement is held and nothing is deleted",
			member, plane, err)
	}
	if admittedUID == "" || created.UID != admittedUID {
		msg := fmt.Sprintf(
			"the Member %s read back on Dataplane %s (UID %q) is not the member this pass created (admitted UID %q): the name is ambiguous, so the verified-architecture pin (%v) cannot be confirmed and neither object is credited or removed; the placement is held until the retained Member carries the pin or is replaced",
			member, plane, created.UID, admittedUID, pin)
		r.record(q, "Warning", reasonDestinationContractUnsupported, msg)
		return errors.New(msg)
	}
	if slices.Equal(created.Spec.VerifiedArchitectures, pin) {
		return nil
	}
	msg := fmt.Sprintf(
		"Dataplane %s dropped or rewrote spec.verifiedArchitectures (%v) from the created Member %s (UID %q): the plane's Member API does not stand at the destination contract (#15); the unconfirmed Member is RETAINED — no shell, namespace, claim or data is removed — and no voter is removed or learner admitted onto it until the plane's member-operator carries the field or the retained shell is replaced",
		plane, pin, member, created.UID)
	r.record(q, "Warning", reasonDestinationContractUnsupported, msg)
	return errors.New(msg)
}

// verifiedArchitecturesFor resolves the architecture pin a member CREATED
// now on plane, running image under the resolved target, carries (#15).
// The destination gate has always run before a non-founder reaches this
// point — the membership engine's, the successor's or the projection
// phase's — so the probe's answer for exactly this plane, image and
// resolved args is the pin: one proven viable architecture suffices, the
// one the probe's own binary reported, and nothing waits for architectures
// that were never probed. A member constrained to a zone takes its pin
// only from the probe constrained to that zone (verifyZonedDestination):
// a plane-wide answer may name an architecture only another zone offers.
// A TUNED member's pin is declared on that affirmative evidence alone,
// never inherited: a predecessor's record — an unpinned founder's empty
// one included — is not evidence for a new immutable pin, and a tuned
// member without evidence pins nothing (the projection then refuses to
// create it as a joiner, see pinVerifiedArchitectures). A legacy quorum
// (target nil) carries no resolved arguments to probe; its member keeps
// the exact-workload record of the placement it replaces, which for a
// legacy member is no pin at all. Evidence of an architecture control is
// not qualified to advertise is never pinned — the destination gate
// refuses it before the projection gets here.
func (r *EtcdClusterReconciler) verifiedArchitecturesFor(target *memberv1alpha1.MemberEffectiveConfig,
	placement memberPlacement, plane, image string) []string {

	if target == nil {
		if placement.RunningImage == image && placement.EffectiveConfig == nil {
			return placement.VerifiedArchitectures
		}
		return nil
	}
	args := effectiveconfig.Resolve(target).EtcdArgs()
	// The probe's evidence is bound to the plane's resolved identity (#15):
	// a display name re-pointed at another cluster by a kubeconfig rotation
	// never reuses the old cluster's answer.
	planeID := r.planeIdentity(plane)
	ev, known := r.flagChecks.lookupOn(planeFlagKey(plane, image, args), planeID)
	if placement.Zone != "" {
		ev, known = r.flagChecks.lookupConstrainedOn(
			constrainedFlagKey(plane, image, args, probeConstraint{zone: placement.Zone}), planeID)
	}
	if known && ev.accepted {
		if arch, ok := advertiseArch(ev.arch); ok {
			return []string{arch}
		}
	}
	return nil
}

// mergeMemberSpec applies the immutable-after-creation rules to an
// existing Member: the image, data dir, zone and volume claim templates are
// taken from the live object (a blanket image update would restart every
// member at once; image changes roll via rollUpdate). Storage is
// immutable for a member's life: a template change affects only members
// created after it, and a live member is never flipped between hostPath
// and PVC. The bootstrap flags are preserved only when they were already
// projected. An empty initialCluster means the Member was projected
// before it was adopted; the completed list must then be written, or the
// member would wait forever (ADR-0030, ADR-0036). The restore, like the
// owner, is immutable for the member's life (#6).
//
// The advertisement is NOT immutable: control adopts it after scheduling and
// replaces it as a whole when the member moves. It comes from the placement,
// which carries the live values until an adoption changes them; an empty
// desired advertisement never erases an adopted one.
func mergeMemberSpec(desired, existing memberv1alpha1.MemberSpec, refreshInitial bool) memberv1alpha1.MemberSpec {
	desired.Image = existing.Image
	if !refreshInitial && len(existing.InitialCluster) > 0 {
		desired.InitialCluster = existing.InitialCluster
		desired.InitialClusterState = existing.InitialClusterState
	}
	if desired.Advertisement == (memberv1alpha1.MemberAdvertisement{}) {
		desired.Advertisement = existing.Advertisement
	}
	desired.DataDir = existing.DataDir
	desired.VolumeClaimTemplates = existing.VolumeClaimTemplates
	// The zone is part of the member's identity under clusterZone (#8):
	// zone changes roll out through replacement, never in place.
	desired.Zone = existing.Zone
	// The owner is immutable for the member's life (the member webhook
	// freezes it, #53): a Member born with Owner == MemberOwner{} — before
	// projection stamped one — never gains one in place.
	desired.Owner = existing.Owner
	// The restore is immutable for the member's life (#6, ADR-0055): the
	// founding member keeps the restore it was born with — the snapshot is
	// already in its data directory, and the member pod's gate script skips
	// the restore whenever that data exists — and no other member ever
	// gains one: joiners replicate the restored data through Raft.
	desired.Restore = existing.Restore
	// The effective configuration is immutable for the member's life
	// (#15): a member keeps the configuration it was born with — the member
	// webhook freezes the field against updates, and the plane's render
	// keys its hash on it — so tuning changes roll through member
	// replacement, exactly like image changes. A Member born before the
	// field existed never gains one in place.
	desired.EffectiveConfig = existing.EffectiveConfig
	// The verified architectures are immutable for the member's life (#15)
	// and are republished EXACTLY as the live object carries them: the pin
	// is the durable record of what the member's destination evidence
	// proved, architecture changes roll out through member replacement like
	// image changes, and a Member born without a pin (a founder, a legacy
	// member) never gains one in place — its scheduling policy never
	// changes under a republish.
	desired.VerifiedArchitectures = existing.VerifiedArchitectures
	return desired
}

// copySecret upserts a subset of a source Secret's data on a remote
// cluster, keyed on a hash so unchanged copies are left alone.
func copySecret(ctx context.Context, remote client.Client, src *corev1.Secret,
	namespace, name string, keys []string) error {

	data := map[string][]byte{}
	for _, k := range keys {
		v, ok := src.Data[k]
		if !ok {
			return fmt.Errorf("source secret %s/%s lacks key %q", src.Namespace, src.Name, k)
		}
		data[k] = v
	}
	sum := sha256.Sum256(append([]byte(src.ResourceVersion), keysAsBytes(keys)...))
	hash := hex.EncodeToString(sum[:8])

	var existing corev1.Secret
	err := remote.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &existing)
	if apierrors.IsNotFound(err) {
		return remote.Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: namespace,
				Annotations: map[string]string{sourceHashAnnotation: hash},
			},
			Data: data,
		})
	}
	if err != nil {
		return err
	}
	if existing.Annotations[sourceHashAnnotation] == hash && equality.Semantic.DeepEqual(existing.Data, data) {
		return nil
	}
	existing.Data = data
	if existing.Annotations == nil {
		existing.Annotations = map[string]string{}
	}
	existing.Annotations[sourceHashAnnotation] = hash
	return remote.Update(ctx, &existing)
}

func keysAsBytes(keys []string) []byte {
	var b []byte
	for _, k := range keys {
		b = append(b, []byte(k)...)
	}
	return b
}

// ensureNamespace guarantees the per-quorum namespace on a member
// cluster (ADR-0009). The namespace is named by the quorum's fleet identity
// and labelled with its owner (#54, ADR-0049), which is what lets a plane —
// or a human — attribute the projected residue to a quorum whose EtcdCluster
// may already be gone. A namespace of that name that another quorum owns, or
// one nobody labelled, is never adopted: two hubs holding same-named
// EtcdClusters must stay disjoint. A namespace still terminating (a
// just-deleted quorum's cleanup) must finish before content can be projected
// into its replacement — surface a retryable error instead of racing the
// deletion.
func ensureNamespace(ctx context.Context, remote client.Client, q *etcdclusterv1alpha1.EtcdCluster, name, dataPlane string) error {
	var ns corev1.Namespace
	if err := remote.Get(ctx, client.ObjectKey{Name: name}, &ns); err != nil {
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("reading namespace %s on %s: %w", name, dataPlane, err)
		}
		if err := remote.Create(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:        name,
				Labels:      fleet.Labels(q.Namespace, q.Name),
				Annotations: map[string]string{fleet.AnnotationQuorumUID: string(q.UID)},
			},
		}); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("creating namespace %s on %s: %w", name, dataPlane, err)
		}
		return nil
	}
	if !ns.DeletionTimestamp.IsZero() {
		return fmt.Errorf("namespace %s on %s is still terminating", name, dataPlane)
	}
	if !fleet.Owns(ns.Labels, q.Namespace, q.Name) {
		return fmt.Errorf("namespace %s on %s belongs to quorum %s/%s, refusing to adopt it for %s/%s",
			name, dataPlane, ns.Labels[fleet.LabelQuorumNamespace], ns.Labels[fleet.LabelQuorumName],
			q.Namespace, q.Name)
	}
	return nil
}

// cleanupDataplanes removes the per-quorum namespace (and with it the
// projected Members, pods, and copied Secrets) from every data
// plane the quorum has ever used. Used by the finalizer path.
func (r *EtcdClusterReconciler) cleanupDataplanes(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) error {
	ns := r.cleanupNamespace(ctx, q)
	for _, dp := range allDataplaneRefs(q) {
		remote, err := r.dataplaneClient(ctx, dp.Name)
		if err != nil {
			// The Dataplane or its kubeconfig Secret may already be gone;
			// nothing more to do.
			continue
		}
		obj := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}
		if err := remote.Delete(ctx, obj); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("deleting namespace %s on %s: %w", ns, dp.Name, err)
		}
	}
	return nil
}

// cleanupRetiredPlanes deletes the quorum's namespace on known data
// planes that the live placement no longer includes (ADR-0021). Member
// removal skips namespace deletion when a plane is unreachable, and a
// replacement retires a plane mid-flight — this steady-state pass cleans
// the residue once the plane is reachable again. The live placement is
// re-read through the uncached API reader so a concurrent re-selection
// cannot race the deletion.
func (r *EtcdClusterReconciler) cleanupRetiredPlanes(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) {
	var live etcdclusterv1alpha1.EtcdCluster
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(q), &live); err != nil {
		return
	}
	placed := placementPlanes(&live)
	for _, dp := range q.Status.KnownDataplanes {
		if placed[dp.Name] {
			continue
		}
		remote, err := r.dataplaneClient(ctx, dp.Name)
		if err != nil {
			// Unreachable (the revived-plane case retries next reconcile)
			// or the Dataplane / kubeconfig Secret is gone; nothing to do.
			continue
		}
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: r.cleanupNamespace(ctx, q)}}
		if err := remote.Delete(ctx, ns); client.IgnoreNotFound(err) != nil {
			logf.FromContext(ctx).Error(err, "Failed to clean retired plane", "dataPlane", dp.Name)
		}
	}
}
