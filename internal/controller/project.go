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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	quorumv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-quorum-operator-control/api/v1alpha1"
	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-quorum-operator-member/api/v1alpha1"
)

// sourceHashAnnotation carries a hash of the source Secret's data so
// cert-manager renewals re-propagate on the next reconcile (ADR-0015).
const sourceHashAnnotation = "quorum.io/source-hash"

// projectMembers creates, on every data plane, the per-quorum namespace,
// copies of the issued PKI Secrets, and the projected QuorumMember CR
// (ADR-0014). Idempotent: spec drift updates the CR, which the member
// operator resolves by restart-in-place.
func (r *EtcdQuorumReconciler) projectMembers(ctx context.Context, q *quorumv1alpha1.EtcdQuorum,
	placements []memberPlacement) error {

	// The full static member list, identical on every member (ADR-0017).
	initialCluster := make([]memberv1alpha1.MemberPeer, 0, len(placements))
	for _, p := range placements {
		initialCluster = append(initialCluster, memberv1alpha1.MemberPeer{
			Name:    memberName(q.Name, p.DataPlane),
			PeerURL: fmt.Sprintf("https://%s:%d", p.NodeIP, memberPeerPort),
		})
	}

	// Local PKI secrets to copy.
	caSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: q.Namespace, Name: q.Name + "-ca-tls"}, caSecret); err != nil {
		return fmt.Errorf("reading CA secret: %w", err)
	}
	memberSecrets := map[string]*corev1.Secret{}
	for _, p := range placements {
		s := &corev1.Secret{}
		name := memberName(q.Name, p.DataPlane) + "-tls"
		if err := r.Get(ctx, client.ObjectKey{Namespace: q.Namespace, Name: name}, s); err != nil {
			return fmt.Errorf("reading member secret %s: %w", name, err)
		}
		memberSecrets[p.DataPlane] = s
	}

	for _, dp := range q.Spec.DataPlanes {
		remote, err := r.dataplane.dpClient(ctx, r.Client, q.Namespace, dp)
		if err != nil {
			return err
		}
		var placement memberPlacement
		for _, p := range placements {
			if p.DataPlane == dp.Name {
				placement = p
				break
			}
		}

		// Per-quorum namespace on the member cluster (ADR-0009).
		var ns corev1.Namespace
		if err := remote.Get(ctx, client.ObjectKey{Name: q.Name}, &ns); err != nil {
			if !apierrors.IsNotFound(err) {
				return fmt.Errorf("reading namespace %s on %s: %w", q.Name, dp.Name, err)
			}
			if err := remote.Create(ctx, &corev1.Namespace{
				ObjectMeta: metav1.ObjectMeta{Name: q.Name},
			}); err != nil && !apierrors.IsAlreadyExists(err) {
				return fmt.Errorf("creating namespace %s on %s: %w", q.Name, dp.Name, err)
			}
		}

		// PKI copies (renewals re-propagate via the source hash).
		if err := copySecret(ctx, remote, caSecret, q.Name, q.Name+"-ca", []string{"ca.crt"}); err != nil {
			return fmt.Errorf("copying CA secret to %s: %w", dp.Name, err)
		}
		member := memberName(q.Name, dp.Name)
		if err := copySecret(ctx, remote, memberSecrets[dp.Name], q.Name, member+"-tls",
			[]string{"tls.crt", "tls.key"}); err != nil {
			return fmt.Errorf("copying member secret to %s: %w", dp.Name, err)
		}

		// The projected QuorumMember. NOTE: on existing CRs the image is
		// deliberately NOT reconciled here — a blanket image update would
		// restart every member at once and drop the quorum. Image changes
		// are rolled one member at a time by rollUpdate (ADR-0017).
		desired := &memberv1alpha1.QuorumMember{
			ObjectMeta: metav1.ObjectMeta{Name: member, Namespace: q.Name},
			Spec: memberv1alpha1.QuorumMemberSpec{
				QuorumName:          q.Name,
				MemberName:          member,
				Image:               q.Spec.Image,
				NodeName:            placement.NodeName,
				AdvertisedAddress:   placement.NodeIP,
				ClientPort:          memberClientPort,
				PeerPort:            memberPeerPort,
				InitialClusterToken: q.Name,
				InitialCluster:      initialCluster,
				TLS: memberv1alpha1.QuorumMemberTLS{
					CASecretName:   q.Name + "-ca",
					CertSecretName: member + "-tls",
				},
			},
		}
		var existing memberv1alpha1.QuorumMember
		err = remote.Get(ctx, client.ObjectKeyFromObject(desired), &existing)
		if apierrors.IsNotFound(err) {
			if err := remote.Create(ctx, desired); err != nil {
				return fmt.Errorf("creating QuorumMember on %s: %w", dp.Name, err)
			}
			continue
		}
		if err != nil {
			return fmt.Errorf("reading QuorumMember on %s: %w", dp.Name, err)
		}
		desired.Spec.Image = existing.Spec.Image
		if !equality.Semantic.DeepEqual(existing.Spec, desired.Spec) {
			existing.Spec = desired.Spec
			if err := remote.Update(ctx, &existing); err != nil {
				return fmt.Errorf("updating QuorumMember on %s: %w", dp.Name, err)
			}
		}
	}
	return nil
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

// cleanupDataplanes removes the per-quorum namespace (and with it the
// projected QuorumMembers, pods, and copied Secrets) from every data
// plane. Used by the finalizer path.
func (r *EtcdQuorumReconciler) cleanupDataplanes(ctx context.Context, q *quorumv1alpha1.EtcdQuorum) error {
	for _, dp := range q.Spec.DataPlanes {
		remote, err := r.dataplane.dpClient(ctx, r.Client, q.Namespace, dp)
		if err != nil {
			// kubeconfig Secret may already be gone; nothing more to do.
			continue
		}
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: q.Name}}
		if err := remote.Delete(ctx, ns); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("deleting namespace %s on %s: %w", q.Name, dp.Name, err)
		}
	}
	return nil
}
