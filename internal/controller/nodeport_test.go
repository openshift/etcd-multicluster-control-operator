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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

func placement(dp, ip string, clientPort, peerPort int32) memberPlacement {
	return memberPlacement{
		Quorum: "c", Member: "c-" + dp, DataPlane: dp, NodeName: dp + "-node", NodeIP: ip,
		ClientNodePort: clientPort, PeerNodePort: peerPort,
	}
}

var _ = Describe("member read-back ports", func() {
	q := &etcdclusterv1alpha1.EtcdCluster{}
	q.Name = "c"

	It("renders peer, client and placement URLs from the assigned NodePorts", func() {
		p := placement(fixtureDP2, "10.0.0.2", 31234, 31876)
		Expect(memberPeerURL(p)).To(Equal("https://10.0.0.2:31876"))
		Expect(memberEndpoint(p)).To(Equal("https://10.0.0.2:31234"))
		Expect(placementEndpoints([]memberPlacement{p})).To(Equal([]string{"https://10.0.0.2:31234"}))
	})

	It("dials only this pass's settled, adopted members", func() {
		settled := placement(fixtureDP1, "10.0.0.1", 31001, 32001)
		unadopted := placement(fixtureDP2, "", 31002, 32002)
		unpublished := placement(fixtureDP3, "10.0.0.3", 0, 0)
		retiring := placement("dp4", "10.0.0.4", 31004, 32004)
		retiring.Retiring = true
		successor := placement("dp5", "10.0.0.5", 31005, 32005)
		successor.SuccessorOf = settled.Member
		Expect(passEndpoints([]memberPlacement{settled, unadopted, unpublished, retiring, successor})).To(
			Equal([]string{"https://10.0.0.1:31001"}),
			"never https://:0, never a retiree's going-away endpoint, never a learner that may refuse the call")
	})

	It("withholds the founding initialCluster until every peer NodePort is published", func() {
		partial := []memberPlacement{
			placement(fixtureDP1, "10.0.0.1", 31001, 32001),
			placement(fixtureDP2, "10.0.0.2", 0, 0), // not projected/reconciled yet
		}
		peers, ready := bootstrapPeerList(partial)
		Expect(ready).To(BeFalse())
		Expect(peers).To(BeNil(), "no member may start against an incomplete member list")

		full := []memberPlacement{
			placement(fixtureDP1, "10.0.0.1", 31001, 32001),
			placement(fixtureDP2, "10.0.0.2", 31002, 32002),
			placement(fixtureDP3, "10.0.0.3", 31003, 32003),
		}
		peers, ready = bootstrapPeerList(full)
		Expect(ready).To(BeTrue())
		Expect(peers).To(HaveLen(3))
		Expect(peers[1].Name).To(Equal("c-dp2"))
		Expect(peers[1].PeerURL).To(Equal("https://10.0.0.2:32002"))
	})

	It("attributes a nameless learner by its read-back peer URL", func() {
		placements := []memberPlacement{
			placement(fixtureDP1, "10.0.0.1", 31001, 32001),
			placement(fixtureDP2, "10.0.0.2", 31002, 32002),
		}
		learner := &etcdserverpb.Member{ID: 7, IsLearner: true, PeerURLs: []string{"https://10.0.0.2:32002"}}
		voter := &etcdserverpb.Member{ID: 1, Name: "c-dp1", PeerURLs: []string{"https://10.0.0.1:32001"}}
		drift := classifyMembership([]*etcdserverpb.Member{voter, learner}, placements)
		Expect(drift.toPromote).To(HaveKeyWithValue("c-dp2", uint64(7)))
		Expect(drift.toAdd).To(BeEmpty())
	})
})

var _ = Describe("Endpoint port uniqueness", func() {
	ctx := context.Background()

	newQuorum := func(name, host string, port int32) *etcdclusterv1alpha1.EtcdCluster {
		return &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fixtureNamespace},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members:          1,
				Image:            fixtureImage,
				EtcdVersion:      fixtureVersion,
				DeliveredVersion: fixtureDeliveredVersion,
				Endpoint:         etcdclusterv1alpha1.EndpointSpec{Host: host, Port: port},
			},
		}
	}
	create := func(name, host string, port int32) *etcdclusterv1alpha1.EtcdCluster {
		q := newQuorum(name, host, port)
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		DeferCleanup(func() {
			var live etcdclusterv1alpha1.EtcdCluster
			if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live); err == nil {
				live.Finalizers = nil
				_ = k8sClient.Update(ctx, &live)
				_ = k8sClient.Delete(ctx, &live)
			}
		})
		return q
	}
	reconcileQuorum := func(q *etcdclusterv1alpha1.EtcdCluster) {
		r := &EtcdClusterReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(q)})
		Expect(err).NotTo(HaveOccurred())
	}
	endpointReady := func(q *etcdclusterv1alpha1.EtcdCluster) *metav1.Condition {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
		return meta.FindStatusCondition(live.Status.Conditions, etcdclusterv1alpha1.ConditionEndpointReady)
	}

	It("marks the newer quorum PortConflict when host and port collide", func() {
		create("conf-a", "vip.example.test", 22379)
		newer := create("conf-b", "vip.example.test", 22379)

		reconcileQuorum(newer)

		cond := endpointReady(newer)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("PortConflict"))
		Expect(cond.Message).To(ContainSubstring("default/conf-a"))
	})

	It("leaves the older quorum alone", func() {
		older := create("conf-a", "vip.example.test", 22379)
		create("conf-b", "vip.example.test", 22379)

		reconcileQuorum(older)

		cond := endpointReady(older)
		Expect(cond == nil || cond.Reason != "PortConflict").To(BeTrue(),
			"only the newer quorum carries the conflict")
	})

	It("lets quorums with distinct endpoint ports proceed", func() {
		create("conf-a", "vip.example.test", 22379)
		b := create("conf-b", "vip.example.test", 22381)

		reconcileQuorum(b)

		cond := endpointReady(b)
		Expect(cond == nil || cond.Reason != "PortConflict").To(BeTrue())
	})
})

var _ = Describe("newerThan", func() {
	at := func(seconds int64, name string) *etcdclusterv1alpha1.EtcdCluster {
		return &etcdclusterv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: fixtureNamespace,
			CreationTimestamp: metav1.NewTime(time.Unix(seconds, 0)),
		}}
	}

	It("uses the creation timestamp first", func() {
		Expect(newerThan(at(200, "a"), at(100, "z"))).To(BeTrue())
		Expect(newerThan(at(100, "z"), at(200, "a"))).To(BeFalse())
	})

	It("breaks equal timestamps on namespace/name", func() {
		Expect(newerThan(at(100, "b"), at(100, "a"))).To(BeTrue())
		Expect(newerThan(at(100, "a"), at(100, "b"))).To(BeFalse())
	})
})

var _ = Describe("mergeMemberSpec", func() {
	peers := []memberv1alpha1.MemberPeer{{Name: "c-dp1", PeerURL: "https://10.0.0.1:32001"}}
	otherPeers := []memberv1alpha1.MemberPeer{{Name: "c-dp2", PeerURL: "https://10.0.0.2:32002"}}
	desired := memberv1alpha1.MemberSpec{
		Image: "new", DataDir: "/desired", InitialCluster: peers, InitialClusterState: clusterStateNew,
	}
	existing := memberv1alpha1.MemberSpec{
		Image: "live", DataDir: "/live", InitialClusterState: "existing",
	}

	It("writes the completed bootstrap list onto a Member projected without one", func() {
		got := mergeMemberSpec(desired, existing, false)
		Expect(got.InitialCluster).To(Equal(peers), "an empty live list means the bootstrap is still pending")
		Expect(got.Image).To(Equal("live"), "image changes roll via rollUpdate, not projection")
		Expect(got.DataDir).To(Equal("/live"))
	})

	It("preserves a live bootstrap list for a steady member", func() {
		live := existing
		live.InitialCluster = otherPeers
		got := mergeMemberSpec(desired, live, false)
		Expect(got.InitialCluster).To(Equal(otherPeers))
	})

	It("takes fresh bootstrap flags for a joining member", func() {
		live := existing
		live.InitialCluster = otherPeers
		got := mergeMemberSpec(desired, live, true)
		Expect(got.InitialCluster).To(Equal(peers))
	})

	It("keeps the volume claim templates a member was born with", func() {
		storageClass := testStorageClass
		born := []memberv1alpha1.MemberVolumeClaimTemplate{{
			Name: testDataClaimName, Spec: &corev1.PersistentVolumeClaimSpec{StorageClassName: &storageClass},
		}}
		live := memberv1alpha1.MemberSpec{VolumeClaimTemplates: born}
		proposed := memberv1alpha1.MemberSpec{
			DataDir:              memberv1alpha1.DefaultDataDir("c", "c-dp1"),
			VolumeClaimTemplates: born,
		}
		got := mergeMemberSpec(proposed, live, false)
		Expect(got.VolumeClaimTemplates).To(Equal(born), "storage changes roll via replacement, never in place")
		Expect(got.DataDir).To(BeEmpty(), "a PVC member has no host path")
	})

	It("does not add templates to a live hostPath member", func() {
		storageClass := testStorageClass
		proposed := memberv1alpha1.MemberSpec{
			VolumeClaimTemplates: []memberv1alpha1.MemberVolumeClaimTemplate{{
				Name: testDataClaimName, Spec: &corev1.PersistentVolumeClaimSpec{StorageClassName: &storageClass},
			}},
		}
		live := memberv1alpha1.MemberSpec{DataDir: "/live"}
		got := mergeMemberSpec(proposed, live, false)
		Expect(got.VolumeClaimTemplates).To(BeEmpty(), "never flip a live member between backings")
		Expect(got.DataDir).To(Equal("/live"))
	})
})
