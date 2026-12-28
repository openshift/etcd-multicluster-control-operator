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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

const (
	testDataClaimName  = "data"
	testStorageClass   = "etcd-gp3"
	testCACertKey      = "ca.crt"
	testCertKey        = "tls.crt"
	testPrivateKeyFile = "tls.key"
)

var _ = Describe("Dataplane volume claim templates", func() {
	ctx := context.Background()

	storageClass := testStorageClass

	claimSpec := func(size string) *corev1.PersistentVolumeClaimSpec {
		return &corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName: &storageClass,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse(size),
				},
			},
		}
	}
	dataTemplate := func(size string) etcdclusterv1alpha1.DataplaneVolumeClaimTemplate {
		return etcdclusterv1alpha1.DataplaneVolumeClaimTemplate{Name: testDataClaimName, Spec: claimSpec(size)}
	}

	// hubSecrets creates the PKI Secrets projectMemberOn copies onto the
	// plane, and removes them afterwards.
	hubSecrets := func(quorum, member string) {
		for _, name := range []string{quorum + "-ca-tls", member + "-tls"} {
			Expect(k8sClient.Create(ctx, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault},
				Data: map[string][]byte{
					testCACertKey: []byte("ca"), testCertKey: []byte("crt"), testPrivateKeyFile: []byte("key"),
				},
			})).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(ctx, &corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault},
				})
			})
		}
	}

	// newProjection registers a quorum's hub Secrets and returns the
	// reconciler, quorum, fake plane client and placement, so projection
	// can be exercised without a Dataplane kubeconfig (the established
	// projectMemberOn seam).
	newProjection := func(name string) (*EtcdClusterReconciler, *etcdclusterv1alpha1.EtcdCluster,
		client.Client, memberPlacement) {

		q := &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault},
		}
		placement := memberPlacement{
			Quorum: q.Name, Member: memberName(q.Name, name+"-plane"), DataPlane: name + "-plane", NodeIP: "10.0.0.1",
		}
		placement.NodeName = placement.DataPlane + "-node"
		hubSecrets(q.Name, memberName(q.Name, placement.DataPlane))
		r := &EtcdClusterReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: newDataplaneCache("", ""),
		}
		return r, q, tgbPlaneClient(), placement
	}

	// newDataplane registers a Dataplane carrying the given templates.
	newDataplane := func(name string, templates ...etcdclusterv1alpha1.DataplaneVolumeClaimTemplate) (
		*EtcdClusterReconciler, string) {

		dp := &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-plane"},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				KubeconfigSecret:     etcdclusterv1alpha1.KubeconfigSecretReference{Name: name + "-kubeconfig"},
				VolumeClaimTemplates: templates,
			},
		}
		Expect(k8sClient.Create(ctx, dp)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, dp) })
		r := &EtcdClusterReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: newDataplaneCache("", ""),
		}
		return r, dp.Name
	}

	getMember := func(remote client.Client, namespace, name string) *memberv1alpha1.Member {
		var m memberv1alpha1.Member
		Expect(remote.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &m)).To(Succeed())
		return &m
	}

	It("resolves and converts the Dataplane's data template", func() {
		r, dpName := newDataplane("vct-res", dataTemplate("8Gi"))

		got, err := r.memberVolumeClaimTemplates(ctx, dpName)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(HaveLen(1))
		Expect(got[0].Name).To(Equal(testDataClaimName))
		Expect(got[0].Spec.StorageClassName).To(Equal(&storageClass))
		Expect(got[0].Spec.Resources.Requests.Storage().String()).To(Equal("8Gi"))
	})

	It("stamps the data template into a new Member and leaves dataDir empty", func() {
		r, q, remote, p := newProjection("vct-create")
		templates := []memberv1alpha1.MemberVolumeClaimTemplate{{Name: testDataClaimName, Spec: claimSpec("8Gi")}}

		Expect(r.projectMemberOn(ctx, q, remote, etcdclusterv1alpha1.DataplaneReference{Name: p.DataPlane},
			p, nil, clusterStateNew, false, "", templates)).To(Succeed())

		m := getMember(remote, planeNS(q.Namespace, q.Name), memberName(q.Name, p.DataPlane))
		Expect(m.Spec.DataDir).To(BeEmpty(), "a PVC member has no host path")
		Expect(m.Spec.VolumeClaimTemplates).To(HaveLen(1))
		Expect(m.Spec.VolumeClaimTemplates[0].Name).To(Equal(testDataClaimName))
		Expect(m.Spec.VolumeClaimTemplates[0].Spec.StorageClassName).To(Equal(&storageClass))
		// A fresh quorum's data claim takes the largest of the template's
		// request, the quorum floor and twice the effective quota (#15):
		// the baseline 8 GiB quota doubles an 8Gi template.
		Expect(m.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests.Storage().String()).To(Equal("16Gi"))
	})

	It("keeps the templates a Member was born with when the Dataplane template changes", func() {
		r, q, remote, p := newProjection("vct-immutable")
		bornWith := []memberv1alpha1.MemberVolumeClaimTemplate{{Name: testDataClaimName, Spec: claimSpec("8Gi")}}
		changed := []memberv1alpha1.MemberVolumeClaimTemplate{{Name: testDataClaimName, Spec: claimSpec("20Gi")}}
		dp := etcdclusterv1alpha1.DataplaneReference{Name: p.DataPlane}

		Expect(r.projectMemberOn(ctx, q, remote, dp, p, nil, clusterStateNew, false, "", bornWith)).To(Succeed())
		Expect(r.projectMemberOn(ctx, q, remote, dp, p, nil, clusterStateNew, false, "", changed)).To(Succeed())

		m := getMember(remote, planeNS(q.Namespace, q.Name), memberName(q.Name, p.DataPlane))
		Expect(m.Spec.VolumeClaimTemplates).To(HaveLen(1))
		// The member was born at the #15 sizing (16Gi, twice the baseline
		// quota); the Dataplane's 20Gi template affects only members
		// created after the change.
		Expect(m.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests.Storage().String()).To(Equal("16Gi"),
			"storage changes roll out through replacement, never in place")
		Expect(m.Spec.DataDir).To(BeEmpty())
	})

	It("never flips an existing hostPath Member onto PVCs", func() {
		r, q, remote, p := newProjection("vct-hostpath")
		dp := etcdclusterv1alpha1.DataplaneReference{Name: p.DataPlane}

		Expect(r.projectMemberOn(ctx, q, remote, dp, p, nil, clusterStateNew, false, "", nil)).To(Succeed())
		Expect(r.projectMemberOn(ctx, q, remote, dp, p, nil, clusterStateNew, false, "",
			[]memberv1alpha1.MemberVolumeClaimTemplate{{Name: testDataClaimName, Spec: claimSpec("8Gi")}})).To(Succeed())

		m := getMember(remote, planeNS(q.Namespace, q.Name), memberName(q.Name, p.DataPlane))
		Expect(m.Spec.DataDir).To(Equal(memberv1alpha1.DefaultDataDir(planeNS(q.Namespace, q.Name), m.Name)))
		Expect(m.Spec.VolumeClaimTemplates).To(BeEmpty(), "a live member keeps the backing it was born with")
	})

	It("rejects a wal claim before creating anything, citing #15", func() {
		r, dpName := newDataplane("vct-wal",
			etcdclusterv1alpha1.DataplaneVolumeClaimTemplate{Name: "wal", Spec: claimSpec("8Gi")})
		q := &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "vct-wal-quorum", Namespace: metav1.NamespaceDefault},
		}

		err := r.projectMember(ctx, q, etcdclusterv1alpha1.DataplaneReference{Name: dpName},
			memberPlacement{Quorum: q.Name, DataPlane: dpName}, nil, clusterStateNew, false, "")
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("#15"))

		var ns corev1.Namespace
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKey{Name: q.Name}, &ns))).To(BeTrue(),
			"validation runs before the projection creates anything")
	})

	It("rejects a claim name other than data", func() {
		r, dpName := newDataplane("vct-unk",
			etcdclusterv1alpha1.DataplaneVolumeClaimTemplate{Name: "logs", Spec: claimSpec("8Gi")})
		q := &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "vct-unknown-quorum", Namespace: metav1.NamespaceDefault},
		}

		err := r.projectMember(ctx, q, etcdclusterv1alpha1.DataplaneReference{Name: dpName},
			memberPlacement{Quorum: q.Name, DataPlane: dpName}, nil, clusterStateNew, false, "")
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(`"logs"`))
		Expect(err.Error()).To(ContainSubstring("data"))
	})
})
