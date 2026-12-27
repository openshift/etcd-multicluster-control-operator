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
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/fleet"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// sourceHashAnnotation carries a hash of the source Secret's data so
// cert-manager renewals re-propagate on the next reconcile (ADR-0015).
const sourceHashAnnotation = "etcd-multicluster.managed.openshift.io/source-hash"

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
		ready := true
		for _, p := range placements {
			if p.Retiring {
				continue
			}
			ready = ready && (p.adopted() || p.observed())
		}
		if ready {
			for i := range placements {
				if !placements[i].Retiring && !placements[i].adopted() {
					placements[i].adopt()
				}
			}
			initialCluster, _ = bootstrapPeerList(activePlacements(placements))
		}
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

	desired := &memberv1alpha1.Member{
		ObjectMeta: metav1.ObjectMeta{Name: member, Namespace: ns},
		Spec: memberv1alpha1.MemberSpec{
			QuorumName:           q.Name,
			MemberName:           member,
			Image:                q.Spec.Image,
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
			Restore: memberRestore,
		},
	}
	if placement.SuccessorOf != "" {
		// A replacement successor carries its predecessor's name from the
		// moment it exists (#42, ND8): the annotation is the in-flight
		// record the placement resolver derives placements from.
		desired.Annotations = map[string]string{successorOfAnnotation: placement.SuccessorOf}
	}
	var existing memberv1alpha1.Member
	err := remote.Get(ctx, client.ObjectKeyFromObject(desired), &existing)
	switch {
	case apierrors.IsNotFound(err):
		if err := remote.Create(ctx, desired); err != nil {
			return fmt.Errorf("creating Member on %s: %w", dp.Name, err)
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
