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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

// Cross-cluster provenance on projected Members (#53, ADR-0048, OD-2):
// spec.owner carries the management cluster's kube-system Namespace UID
// together with the owning EtcdCluster's namespace, name and UID, because
// native metadata.ownerReferences cannot cross clusters — the plane's
// garbage collector would delete the Member.
var _ = Describe("Member.spec.owner projection (#53)", func() {
	ctx := context.Background()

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
				_ = k8sClient.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault}})
			})
		}
	}

	kubeSystemUID := func() string {
		var ns corev1.Namespace
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: metav1.NamespaceSystem}, &ns)).To(Succeed())
		return string(ns.UID)
	}

	// project runs the established projectMemberOn seam — a fake plane
	// client, no Dataplane kubeconfig — and returns the projected Member's
	// spec.
	project := func(r *EtcdClusterReconciler, q *etcdclusterv1alpha1.EtcdCluster, planeName string) memberv1alpha1.MemberSpec {
		member := memberName(q.Name, planeName)
		remote := tgbPlaneClient()
		p := memberPlacement{Quorum: q.Name, Member: member, DataPlane: planeName}
		Expect(r.projectMemberOn(ctx, q, remote, etcdclusterv1alpha1.DataplaneReference{Name: planeName},
			p, nil, clusterStateNew, false, "", nil)).To(Succeed())
		var m memberv1alpha1.Member
		Expect(remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: member}, &m)).To(Succeed())
		return m.Spec
	}

	Describe("a persisted quorum", func() {
		var q *etcdclusterv1alpha1.EtcdCluster

		BeforeEach(func() {
			q = &etcdclusterv1alpha1.EtcdCluster{
				ObjectMeta: metav1.ObjectMeta{Name: "po-q1", Namespace: metav1.NamespaceDefault},
				Spec: etcdclusterv1alpha1.EtcdClusterSpec{
					Members: 1, Image: fixtureImage, DeliveredVersion: fixtureDeliveredVersion,
					Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: fixtureVIPHost},
				},
			}
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
			hubSecrets(q.Name, memberName(q.Name, "po-dp1"))
		})

		It("resolves kube-system lazily and stamps the full owner", func() {
			r := &EtcdClusterReconciler{
				Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: newDataplaneCache("", ""),
			}
			Expect(r.ClusterID).To(BeEmpty(), "precondition: no startup-stamped identity")

			spec := project(r, q, "po-dp1")

			Expect(spec.Owner).To(Equal(memberv1alpha1.MemberOwner{
				ClusterID: kubeSystemUID(),
				Namespace: q.Namespace,
				Name:      q.Name,
				UID:       string(q.UID),
			}), "the kube-system UID resolves once through the uncached reader")
			Expect(r.ClusterID).To(Equal(kubeSystemUID()), "the lazy resolution is cached for later owners")
		})

		It("uses the startup-stamped cluster ID when given one", func() {
			r := &EtcdClusterReconciler{
				Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: newDataplaneCache("", ""),
				ClusterID: "startup-stamped-cluster",
			}

			spec := project(r, q, "po-dp1")

			Expect(spec.Owner).To(Equal(memberv1alpha1.MemberOwner{
				ClusterID: "startup-stamped-cluster",
				Namespace: q.Namespace,
				Name:      q.Name,
				UID:       string(q.UID),
			}))
		})
	})

	It("projects no owner for a quorum that cannot be fully identified", func() {
		// A synthetic in-memory quorum: no UID, so a partial MemberOwner
		// would violate the Member API's completeness rule (every field
		// MinLength=1 when owner is set).
		q := &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "po-synth", Namespace: metav1.NamespaceDefault},
		}
		hubSecrets(q.Name, memberName(q.Name, "po-dp1"))
		r := &EtcdClusterReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: newDataplaneCache("", ""),
			ClusterID: "known-cluster",
		}

		Expect(project(r, q, "po-dp1").Owner).To(BeZero(), "owner is omitted whole, never partial")
	})

	It("projects no owner when kube-system cannot be read", func() {
		q := &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "po-noks", Namespace: metav1.NamespaceDefault},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members: 1, Image: fixtureImage, DeliveredVersion: fixtureDeliveredVersion,
				Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: fixtureVIPHost},
			},
		}
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
		hubSecrets(q.Name, memberName(q.Name, "po-dp1"))

		// The lazy lookup reads through the uncached reader; one that
		// cannot see kube-system (a unit-test fake) leaves the cluster
		// identity unknown, so no owner is stamped.
		r := &EtcdClusterReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: newDataplaneCache("", ""),
			APIReader: fake.NewClientBuilder().WithScheme(remoteScheme()).Build(),
		}

		Expect(project(r, q, "po-dp1").Owner).To(BeZero())
	})

	It("keeps the owner a Member was born with when merging specs", func() {
		born := memberv1alpha1.MemberOwner{ClusterID: "c", Namespace: "n", Name: "q", UID: "u"}
		live := memberv1alpha1.MemberSpec{Owner: born}

		got := mergeMemberSpec(memberv1alpha1.MemberSpec{
			Owner: memberv1alpha1.MemberOwner{ClusterID: "other"},
		}, live, false)
		Expect(got.Owner).To(Equal(born), "spec.owner is immutable for the member's life (member webhook)")

		got = mergeMemberSpec(memberv1alpha1.MemberSpec{Owner: born}, memberv1alpha1.MemberSpec{}, false)
		Expect(got.Owner).To(BeZero(), "a Member born before #53 never gains an owner in place")
	})
})
