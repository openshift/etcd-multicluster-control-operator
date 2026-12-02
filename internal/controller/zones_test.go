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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/awssts"
	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

func zoneList(names ...string) []etcdclusterv1alpha1.DataplaneZone {
	zones := make([]etcdclusterv1alpha1.DataplaneZone, 0, len(names))
	for _, n := range names {
		zones = append(zones, etcdclusterv1alpha1.DataplaneZone{ID: "id-" + n, Name: n})
	}
	return zones
}

// zonedNode is a Ready schedulable node in a zone, with an internal IP.
func zonedNode(name, zone, ip string) corev1.Node {
	n := testNode(name, corev1.ConditionTrue, false)
	n.Labels = map[string]string{zoneLabel: zone}
	n.Status.Addresses = []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: ip}}
	return n
}

var _ = Describe("zone choice", func() {
	choose := func(planeZones []string, occupied map[string]bool) (string, error) {
		return chooseZone("plane", zoneList(planeZones...), occupied)
	}

	It("takes the alphabetically first free zone of the plane", func() {
		zone, err := choose([]string{zoneCName, zoneBName, zoneAName}, map[string]bool{})
		Expect(err).NotTo(HaveOccurred())
		Expect(zone).To(Equal(zoneAName))
	})

	It("never reuses an occupied zone", func() {
		zone, err := choose([]string{zoneAName, zoneBName, zoneCName}, map[string]bool{zoneAName: true, zoneBName: true})
		Expect(err).NotTo(HaveOccurred())
		Expect(zone).To(Equal(zoneCName))
	})

	It("needs no node anywhere: a zone is eligible by its subnets alone", func() {
		// chooseZone takes no node argument at all (ADR-0036 I1); this is the
		// guard that the choice cannot grow a node dependency without the
		// signature changing.
		zone, err := choose([]string{zoneBName}, map[string]bool{zoneAName: true})
		Expect(err).NotTo(HaveOccurred())
		Expect(zone).To(Equal(zoneBName))
	})

	It("fails, naming the occupied zones, when every zone is occupied", func() {
		_, err := choose([]string{zoneAName}, map[string]bool{zoneAName: true})
		noZone, ok := errors.AsType[*noZoneAvailableError](err)
		Expect(ok).To(BeTrue())
		Expect(noZone.occupied).To(Equal([]string{zoneAName}))
		Expect(err.Error()).To(ContainSubstring("taken"))
	})

	It("fails with no zones at all", func() {
		_, err := choose(nil, map[string]bool{})
		noZone, ok := errors.AsType[*noZoneAvailableError](err)
		Expect(ok).To(BeTrue())
		Expect(noZone.Error()).To(ContainSubstring("no zones"))
	})

	It("describes an exhausted plane", func() {
		err := &noZoneAvailableError{plane: "dp3", offered: []string{zoneAName}, occupied: []string{zoneAName, zoneBName}}
		Expect(err.Error()).To(And(ContainSubstring("dp3"), ContainSubstring(zoneBName), ContainSubstring("taken")))
	})
})

var _ = Describe("placement verification", func() {
	member := func(name, plane, zone string) etcdclusterv1alpha1.MemberStatus {
		return etcdclusterv1alpha1.MemberStatus{Name: name, DataPlane: plane, Zone: zone}
	}

	// anchored: every member's anchor node sits in its pod's zone.
	anchored := byPlane("c-dp1", zoneAName, "c-dp2", zoneBName, "c-dp3", zoneCName)

	It("reports an anchor node in another zone than the member's pod", func() {
		// dp2's pod is in b but it is advertised through a node in c: losing c
		// takes dp2 out as well as dp3, however healthy b is.
		v := evaluatePlacement(etcdclusterv1alpha1.FailureDomainClusterZone, []etcdclusterv1alpha1.MemberStatus{
			member("c-dp1", "dp1", zoneAName), member("c-dp2", "dp2", zoneBName), member("c-dp3", "dp3", zoneCName),
		}, byPlane("c-dp1", zoneAName, "c-dp2", zoneCName, "c-dp3", zoneCName), nil)
		Expect(v.status).To(Equal(metav1.ConditionFalse))
		Expect(v.reason).To(Equal(reasonAnchorZoneMismatch))
		Expect(v.message).To(And(ContainSubstring("c-dp2"), ContainSubstring(zoneBName), ContainSubstring(zoneCName)))
	})

	It("reports an unobserved anchor zone as unknown", func() {
		v := evaluatePlacement(etcdclusterv1alpha1.FailureDomainClusterZone, []etcdclusterv1alpha1.MemberStatus{
			member("c-dp1", "dp1", zoneAName), member("c-dp2", "dp2", zoneBName),
		}, byPlane("c-dp1", zoneAName), nil)
		Expect(v.reason).To(Equal(reasonZoneUnknown))
		Expect(v.message).To(ContainSubstring("c-dp2"))
	})

	It("verifies distinct planes under cluster, whatever the zones", func() {
		v := evaluatePlacement(etcdclusterv1alpha1.FailureDomainCluster, []etcdclusterv1alpha1.MemberStatus{
			member("c-dp1", "dp1", zoneAName), member("c-dp2", "dp2", zoneAName), member("c-dp3", "dp3", ""),
		}, nil, nil)
		Expect(v.status).To(Equal(metav1.ConditionTrue))
		Expect(v.reason).To(Equal(reasonDistinctPlanes))
	})

	It("verifies distinct zones under clusterZone", func() {
		v := evaluatePlacement(etcdclusterv1alpha1.FailureDomainClusterZone, []etcdclusterv1alpha1.MemberStatus{
			member("c-dp1", "dp1", zoneAName), member("c-dp2", "dp2", zoneBName), member("c-dp3", "dp3", zoneCName),
		}, anchored, nil)
		Expect(v.status).To(Equal(metav1.ConditionTrue))
		Expect(v.reason).To(Equal(reasonDistinctZones))
	})

	It("reports a zone collision, naming the members and the zone", func() {
		v := evaluatePlacement(etcdclusterv1alpha1.FailureDomainClusterZone, []etcdclusterv1alpha1.MemberStatus{
			member("c-dp1", "dp1", zoneAName), member("c-dp2", "dp2", zoneAName), member("c-dp3", "dp3", zoneCName),
		}, anchored, nil)
		Expect(v.status).To(Equal(metav1.ConditionFalse))
		Expect(v.reason).To(Equal(reasonZoneCollision))
		Expect(v.message).To(And(ContainSubstring("c-dp1"), ContainSubstring("c-dp2"), ContainSubstring(zoneAName)))
	})

	It("reports an unobserved zone", func() {
		v := evaluatePlacement(etcdclusterv1alpha1.FailureDomainClusterZone, []etcdclusterv1alpha1.MemberStatus{
			member("c-dp1", "dp1", zoneAName), member("c-dp2", "dp2", ""), member("c-dp3", "dp3", zoneCName),
		}, anchored, nil)
		Expect(v.status).To(Equal(metav1.ConditionFalse))
		Expect(v.reason).To(Equal(reasonZoneUnknown))
		Expect(v.message).To(ContainSubstring("c-dp2"))
	})

	It("ranks a definite collision over an unknown zone", func() {
		v := evaluatePlacement(etcdclusterv1alpha1.FailureDomainClusterZone, []etcdclusterv1alpha1.MemberStatus{
			member("c-dp1", "dp1", zoneAName), member("c-dp2", "dp2", zoneAName), member("c-dp3", "dp3", ""),
		}, anchored, nil)
		Expect(v.reason).To(Equal(reasonZoneCollision))
	})

	It("reports two members on one plane under either policy", func() {
		v := evaluatePlacement(etcdclusterv1alpha1.FailureDomainCluster, []etcdclusterv1alpha1.MemberStatus{
			member("c-a", "dp1", ""), member("c-b", "dp1", ""),
		}, nil, nil)
		Expect(v.status).To(Equal(metav1.ConditionFalse))
		Expect(v.reason).To(Equal(reasonPlaneCollision))
	})

	Context("a member being retired (#42, ND8/ND11)", func() {
		// A same-plane replacement: the successor c-dp1-b and its
		// predecessor c-dp1-a share plane dp1 and zone a for the duration
		// of the learner catch-up.
		overlap := []etcdclusterv1alpha1.MemberStatus{
			member("c-dp1-a", "dp1", zoneAName), member("c-dp1-b", "dp1", zoneAName), member("c-dp2", "dp2", zoneBName),
		}
		retiringA := map[string]bool{"c-dp1-a": true}

		It("reports the overlap as Replacing, naming the pair", func() {
			v := evaluatePlacement(etcdclusterv1alpha1.FailureDomainClusterZone, overlap, nil, retiringA)
			Expect(v.status).To(Equal(metav1.ConditionTrue))
			Expect(v.reason).To(Equal(reasonReplacing))
			Expect(v.message).To(ContainSubstring("c-dp1-a is being replaced by c-dp1-b"))
		})

		It("reports a cross-plane replacement sharing only the zone as Replacing too", func() {
			v := evaluatePlacement(etcdclusterv1alpha1.FailureDomainClusterZone, []etcdclusterv1alpha1.MemberStatus{
				member("c-dp1-a", "dp1", zoneAName), member("c-dp4-b", "dp4", zoneAName), member("c-dp2", "dp2", zoneBName),
			}, nil, map[string]bool{"c-dp1-a": true})
			Expect(v.status).To(Equal(metav1.ConditionTrue))
			Expect(v.reason).To(Equal(reasonReplacing))
			Expect(v.message).To(ContainSubstring("c-dp1-a is being replaced by c-dp4-b"))
		})

		It("still fails a duplicate that is not a replacement", func() {
			// Two members nothing is retiring share a plane: the
			// collision is a policy violation, not an overlap.
			v := evaluatePlacement(etcdclusterv1alpha1.FailureDomainCluster, []etcdclusterv1alpha1.MemberStatus{
				member("c-dp1-a", "dp1", ""), member("c-dp1-b", "dp1", ""), member("c-dp2", "dp2", ""),
			}, nil, map[string]bool{"c-dp2": true})
			Expect(v.status).To(Equal(metav1.ConditionFalse))
			Expect(v.reason).To(Equal(reasonPlaneCollision))
		})

		It("excludes the retiring member from the strict zone checks", func() {
			// The predecessor holds zone a; the successor is observed in
			// zone a as well (the catch-up overlap) and a third member
			// holds b - clean once the predecessor is excluded.
			v := evaluatePlacement(etcdclusterv1alpha1.FailureDomainClusterZone, overlap, nil, retiringA)
			Expect(v.reason).To(Equal(reasonReplacing), "not a ZoneCollision")
		})
	})

	Context("conditions and events", func() {
		var (
			r      *EtcdClusterReconciler
			events *record.FakeRecorder
			q      *etcdclusterv1alpha1.EtcdCluster
		)

		BeforeEach(func() {
			events = record.NewFakeRecorder(10)
			r = &EtcdClusterReconciler{Recorder: events}
			q = &etcdclusterv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{Name: "pv", Namespace: metav1.NamespaceDefault, Generation: 3}}
		})

		verify := func(members ...etcdclusterv1alpha1.MemberStatus) *metav1.Condition {
			status := q.Status.DeepCopy()
			status.MemberStatuses = members
			r.verifyPlacement(q, status, etcdclusterv1alpha1.FailureDomainClusterZone,
				map[string]string{"m1": zoneAName, "m2": zoneBName}, members, nil)
			q.Status = *status
			return meta.FindStatusCondition(q.Status.Conditions, etcdclusterv1alpha1.ConditionPlacementVerified)
		}
		good := []etcdclusterv1alpha1.MemberStatus{
			member("m1", "dp1", zoneAName), member("m2", "dp2", zoneBName),
		}
		collide := []etcdclusterv1alpha1.MemberStatus{
			member("m1", "dp1", zoneAName), member("m2", "dp2", zoneAName),
		}

		It("emits a Warning only on the transition to False", func() {
			cond := verify(good...)
			Expect(cond.Status).To(Equal(metav1.ConditionTrue))
			Expect(cond.ObservedGeneration).To(Equal(int64(3)))
			Expect(events.Events).To(BeEmpty())

			cond = verify(collide...)
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(events.Events).To(Receive(ContainSubstring(reasonZoneCollision)))

			verify(collide...)
			Expect(events.Events).To(BeEmpty(), "no repeat event while the verdict stands")

			cond = verify(good...)
			Expect(cond.Status).To(Equal(metav1.ConditionTrue), "recovers when the placement is fixed")
		})
	})
})

var _ = Describe("zone assignment at member creation (#8)", func() {
	ctx := context.Background()

	// plane describes one fake data plane.
	type plane struct {
		nodes   []corev1.Node
		zones   []string // status.zones names; nil = no reconciled zones
		pvc     bool     // PVC-backed members (the aws profile) vs hostPath
		members []memberv1alpha1.Member
	}

	var (
		r      *EtcdClusterReconciler
		remote map[string]client.Client // by EKS cluster name
	)

	BeforeEach(func() {
		remote = map[string]client.Client{}
		cache := newDataplaneCache(testAWSRegion, "")
		cache.buildSTS = func(_ context.Context, cfg awssts.Config) (client.Client, string, error) {
			c, ok := remote[cfg.ClusterName]
			if !ok {
				return nil, "", errors.New("no such plane " + cfg.ClusterName)
			}
			return c, "https://" + cfg.ClusterName, nil
		}
		r = &EtcdClusterReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache}
	})

	// setup registers the planes as Dataplane objects (STS profile, zones in
	// status) backed by fake plane clients, and returns a quorum on them.
	setup := func(policy string, planes map[string]plane, order ...string) *etcdclusterv1alpha1.EtcdCluster {
		q := &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "zq", Namespace: metav1.NamespaceDefault},
			Spec:       etcdclusterv1alpha1.EtcdClusterSpec{FailureDomain: policy, DeliveredVersion: fixtureDeliveredVersion},
		}
		for _, name := range order {
			p := planes[name]
			dp := &etcdclusterv1alpha1.Dataplane{
				ObjectMeta: metav1.ObjectMeta{Name: name},
				Spec: etcdclusterv1alpha1.DataplaneSpec{
					STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + name, RoleARN: testRoleARN},
				},
			}
			if p.pvc {
				dp.Spec.VolumeClaimTemplates = []etcdclusterv1alpha1.DataplaneVolumeClaimTemplate{{
					Name: testDataClaimName, Spec: &corev1.PersistentVolumeClaimSpec{},
				}}
			}
			Expect(k8sClient.Create(ctx, dp)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, dp) })
			if len(p.zones) > 0 { // an empty status is rejected by the CRD
				dp.Status.Zones = zoneList(p.zones...)
				Expect(k8sClient.Status().Update(ctx, dp)).To(Succeed())
			}

			objs := make([]client.Object, 0, len(p.nodes)+len(p.members))
			for i := range p.nodes {
				objs = append(objs, &p.nodes[i])
			}
			for i := range p.members {
				objs = append(objs, &p.members[i])
			}
			remote["eqo-"+name] = fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(objs...).Build()
			// The planes this pass's target converges on; zones are left
			// empty so resolvePlacements assigns them (#8).
			q.Status.Placement.Target = append(q.Status.Placement.Target, etcdclusterv1alpha1.PlacementMember{
				Name: name, Member: memberName("zq", name),
			})
		}
		q.Spec.Members = int32(len(order))
		return q
	}

	// existing is a Member already projected on a plane.
	existing := func(plane, zone, node string) memberv1alpha1.Member {
		m := memberv1alpha1.Member{
			ObjectMeta: metav1.ObjectMeta{Namespace: planeNS(metav1.NamespaceDefault, "zq"), Name: memberName("zq", plane)},
			Spec:       memberv1alpha1.MemberSpec{Advertisement: memberv1alpha1.MemberAdvertisement{NodeName: node}, Zone: zone},
		}
		m.Spec.VolumeClaimTemplates = []memberv1alpha1.MemberVolumeClaimTemplate{{Name: testDataClaimName, Spec: &corev1.PersistentVolumeClaimSpec{}}}
		return m
	}

	zonesOf := func(ps []memberPlacement) map[string]string {
		got := map[string]string{}
		for _, p := range ps {
			got[p.DataPlane] = p.Zone
		}
		return got
	}
	all := []string{zoneAName, zoneBName, zoneCName}

	It("assigns every new member a distinct zone at launch with no node anywhere", func() {
		planes := map[string]plane{}
		for _, n := range []string{"za-dp1", "za-dp2", "za-dp3"} {
			planes[n] = plane{pvc: true, zones: all} // zero nodes on every plane
		}
		q := setup(etcdclusterv1alpha1.FailureDomainClusterZone, planes, "za-dp1", "za-dp2", "za-dp3")

		got, err := r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		Expect(zonesOf(got)).To(Equal(map[string]string{"za-dp1": zoneAName, "za-dp2": zoneBName, "za-dp3": zoneCName}))
		for _, p := range got {
			Expect(p.NodeName).To(BeEmpty(), "control selects no node (I1)")
			Expect(p.NodeIP).To(BeEmpty())
			Expect(p.adopted()).To(BeFalse())
		}
	})

	It("does not look at nodes: planes with nodes in other zones place the same", func() {
		planes := map[string]plane{
			"zb-dp1": {pvc: true, zones: all, nodes: []corev1.Node{zonedNode("zb-dp1-c", zoneCName, "10.2.1.3")}},
			"zb-dp2": {pvc: false, zones: all, nodes: []corev1.Node{zonedNode("zb-dp2-c", zoneCName, "10.2.2.3")}},
		}
		q := setup(etcdclusterv1alpha1.FailureDomainClusterZone, planes, "zb-dp1", "zb-dp2")

		got, err := r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		Expect(zonesOf(got)).To(Equal(map[string]string{"zb-dp1": zoneAName, "zb-dp2": zoneBName}),
			"a zone with zero nodes is eligible; the only node being in c changes nothing")
	})

	It("reads an existing member's adopted and observed placement from its Member", func() {
		m := existing("zc-dp1", zoneAName, "adopted-node")
		m.Spec.Advertisement.Address = "10.3.1.1"
		m.Spec.InitialCluster = []memberv1alpha1.MemberPeer{{Name: "x", PeerURL: "https://10.3.1.1:1"}}
		m.Spec.InitialClusterState = clusterStateNew
		m.Status = memberv1alpha1.MemberStatus{
			NodeName: "other-node", NodeIP: "10.3.1.9", ClientNodePort: 30001, PeerNodePort: 30002,
		}
		planes := map[string]plane{"zc-dp1": {pvc: true, zones: all, members: []memberv1alpha1.Member{m}}}
		q := setup(etcdclusterv1alpha1.FailureDomainClusterZone, planes, "zc-dp1")

		got, err := r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		p := got[0]
		Expect(p.NodeName).To(Equal("adopted-node"))
		Expect(p.NodeIP).To(Equal("10.3.1.1"))
		Expect(p.ObservedNodeName).To(Equal("other-node"))
		Expect(p.ObservedNodeIP).To(Equal("10.3.1.9"))
		Expect(p.PeerNodePort).To(Equal(int32(30002)))
		Expect(p.Bootstrapped).To(BeTrue())
		Expect(p.PVCBacked).To(BeTrue())
		Expect(p.moved()).To(BeTrue())
	})

	It("re-derives a recreated member's zone from the members that never left", func() {
		planes := map[string]plane{
			"zd-dp1": {pvc: true, zones: all},
			"zd-dp2": {pvc: true, zones: all, members: []memberv1alpha1.Member{existing("zd-dp2", zoneBName, "")}},
			"zd-dp3": {pvc: true, zones: all, members: []memberv1alpha1.Member{existing("zd-dp3", zoneCName, "")}},
		}
		q := setup(etcdclusterv1alpha1.FailureDomainClusterZone, planes, "zd-dp1", "zd-dp2", "zd-dp3")

		got, err := r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		Expect(zonesOf(got)).To(Equal(map[string]string{"zd-dp1": zoneAName, "zd-dp2": zoneBName, "zd-dp3": zoneCName}))
	})

	It("counts the retiring member's zone free: its plane is no longer in spec", func() {
		// dp1 held zone a and was swapped out for dp4; dp2 and dp3 never left.
		planes := map[string]plane{
			"zr-dp4": {pvc: true, zones: all},
			"zr-dp2": {pvc: true, zones: all, members: []memberv1alpha1.Member{existing("zr-dp2", zoneBName, "")}},
			"zr-dp3": {pvc: true, zones: all, members: []memberv1alpha1.Member{existing("zr-dp3", zoneCName, "")}},
		}
		q := setup(etcdclusterv1alpha1.FailureDomainClusterZone, planes, "zr-dp4", "zr-dp2", "zr-dp3")

		got, err := r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		Expect(got[0].Zone).To(Equal(zoneAName))
	})

	It("keeps an existing member's zone even when its plane's zones changed", func() {
		planes := map[string]plane{
			"ze-dp1": {pvc: true, zones: []string{zoneBName},
				members: []memberv1alpha1.Member{existing("ze-dp1", zoneAName, "")}},
		}
		q := setup(etcdclusterv1alpha1.FailureDomainClusterZone, planes, "ze-dp1")

		got, err := r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		Expect(got[0].Zone).To(Equal(zoneAName), "Member.spec.zone is immutable; zone changes roll through replacement")
	})

	It("withholds the member with NoZoneAvailable when the plane's zones are exhausted", func() {
		planes := map[string]plane{
			"zg-dp1": {pvc: true, zones: all, members: []memberv1alpha1.Member{existing("zg-dp1", zoneAName, "")}},
			// dp2 only reaches the zone dp1 already holds.
			"zg-dp2": {pvc: true, zones: []string{zoneAName}},
		}
		q := setup(etcdclusterv1alpha1.FailureDomainClusterZone, planes, "zg-dp1", "zg-dp2")

		_, err := r.resolvePlacements(ctx, q)
		noZone, ok := errors.AsType[*noZoneAvailableError](err)
		Expect(ok).To(BeTrue(), "got %v", err)
		Expect(noZone.plane).To(Equal("zg-dp2"))
		Expect(noZone.occupied).To(Equal([]string{zoneAName}))
	})

	It("withholds a member of a plane that has no reconciled zones", func() {
		planes := map[string]plane{"zi-dp1": {pvc: true}}
		q := setup(etcdclusterv1alpha1.FailureDomainClusterZone, planes, "zi-dp1")

		_, err := r.resolvePlacements(ctx, q)
		_, ok := errors.AsType[*noZoneAvailableError](err)
		Expect(ok).To(BeTrue(), "got %v", err)
	})

	It("assigns no zone under cluster", func() {
		d1, d2 := "zj-dp1", "zj-dp2"
		planes := map[string]plane{d1: {}, d2: {zones: all}}
		q := setup(etcdclusterv1alpha1.FailureDomainCluster, planes, d1, d2)
		none := map[string]string{d1: "", d2: ""}

		got, err := r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		Expect(zonesOf(got)).To(Equal(none))

		q.Spec.FailureDomain = "" // omitted means cluster
		got, err = r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		Expect(zonesOf(got)).To(Equal(none))
	})

	It("keeps the live zone when merging a Member spec", func() {
		Expect(mergeMemberSpec(memberv1alpha1.MemberSpec{Zone: zoneBName}, memberv1alpha1.MemberSpec{Zone: zoneAName}, false).Zone).
			To(Equal(zoneAName))
		Expect(mergeMemberSpec(memberv1alpha1.MemberSpec{Zone: zoneBName}, memberv1alpha1.MemberSpec{}, false).Zone).To(BeEmpty(),
			"a member born without a zone never gains one in place")
	})

	It("lets control replace the advertisement of a live Member but never erase it", func() {
		const oldIP, newIP = "10.5.5.1", "10.5.5.2"
		live := memberv1alpha1.MemberSpec{Advertisement: memberv1alpha1.MemberAdvertisement{NodeName: "node-old", Address: oldIP}, Image: "image-live", Zone: zoneAName}
		got := mergeMemberSpec(memberv1alpha1.MemberSpec{Advertisement: memberv1alpha1.MemberAdvertisement{NodeName: "node-new", Address: newIP}, Image: "image-other"}, live, false)
		Expect(got.Advertisement.NodeName).To(Equal("node-new"), "re-adoption writes the new node")
		Expect(got.Advertisement.Address).To(Equal(newIP))
		Expect(got.Image).To(Equal("image-live"), "the image still rolls only through rollUpdate")

		got = mergeMemberSpec(memberv1alpha1.MemberSpec{}, live, false)
		Expect(got.Advertisement.NodeName).To(Equal("node-old"), "an unadopted placement must not blank an adopted member")
		Expect(got.Advertisement.Address).To(Equal(oldIP))
	})

	It("projects the assigned zone onto the Member at creation", func() {
		for _, name := range []string{"zq-ca-tls", "zq-zk-dp1-tls"} {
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
		q := &etcdclusterv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{Name: "zq", Namespace: metav1.NamespaceDefault}}
		p := memberPlacement{Quorum: "zq", Member: memberName("zq", "zk-dp1"), DataPlane: "zk-dp1", Zone: zoneBName}
		plane := tgbPlaneClient()
		dp := etcdclusterv1alpha1.DataplaneReference{Name: p.DataPlane}

		Expect(r.projectMemberOn(ctx, q, plane, dp, p, nil, clusterStateNew, false, "", nil)).To(Succeed())
		var m memberv1alpha1.Member
		Expect(plane.Get(ctx, client.ObjectKey{Namespace: planeNS(metav1.NamespaceDefault, "zq"), Name: memberName("zq", p.DataPlane)}, &m)).To(Succeed())
		Expect(m.Spec.Zone).To(Equal(zoneBName))
		Expect(m.Spec.Advertisement).To(BeZero(), "projected as a shell: no advertisement")
		Expect(m.Spec.InitialCluster).To(BeEmpty())

		p.Zone = zoneCName // a later reconcile would assign differently; the live value wins
		Expect(r.projectMemberOn(ctx, q, plane, dp, p, nil, clusterStateNew, false, "", nil)).To(Succeed())
		Expect(plane.Get(ctx, client.ObjectKey{Namespace: planeNS(metav1.NamespaceDefault, "zq"), Name: memberName("zq", p.DataPlane)}, &m)).To(Succeed())
		Expect(m.Spec.Zone).To(Equal(zoneBName))
	})
})

var _ = Describe("zone observation under cluster (#53)", func() {
	ctx := context.Background()

	// failingRemote fails every API call: under cluster the observation
	// must spend none.
	failingRemote := func() client.Client {
		return interceptor.NewClient(
			fake.NewClientBuilder().WithScheme(remoteScheme()).Build(),
			interceptor.Funcs{
				Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
					return errors.New("cluster spends no plane API call on zones")
				},
				List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
					return errors.New("cluster spends no plane API call on zones")
				},
			})
	}

	It("reports the member's spec.zone with no plane API call", func() {
		qm := &memberv1alpha1.Member{Spec: memberv1alpha1.MemberSpec{Zone: zoneBName}}
		pod, anchor := observeZones(ctx, failingRemote(), qm, etcdclusterv1alpha1.FailureDomainCluster)
		Expect(pod).To(Equal(zoneBName))
		Expect(anchor).To(BeEmpty())

		pod, anchor = observeZones(ctx, failingRemote(), qm, "") // omitted policy is cluster
		Expect(pod).To(Equal(zoneBName))
		Expect(anchor).To(BeEmpty())
	})

	It("keeps Current[].Zone at Member.spec.zone, so the pass that copies current back into target never wipes it", func() {
		// Trap 1: under cluster the selector assigns Target[].Zone
		// opportunistically on zoned planes; if the observation reported
		// "" instead of Member.spec.zone, pass 1 would empty
		// Current[].Zone and pass 2 would copy that emptiness back into
		// target, hiding the member's zone from every later load
		// calculation.
		const quorum, planeName = "trap1", "t1-dp1"
		remote := map[string]client.Client{}
		cache := newDataplaneCache(testAWSRegion, "")
		cache.buildSTS = func(_ context.Context, cfg awssts.Config) (client.Client, string, error) {
			c, ok := remote[cfg.ClusterName]
			if !ok {
				return nil, "", errors.New("no such plane " + cfg.ClusterName)
			}
			return c, "https://" + cfg.ClusterName, nil
		}
		r := &EtcdClusterReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache}
		dp := &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: planeName},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + planeName, RoleARN: testRoleARN},
			},
		}
		Expect(k8sClient.Create(ctx, dp)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, dp) })
		m := &memberv1alpha1.Member{
			ObjectMeta: metav1.ObjectMeta{Namespace: planeNS(metav1.NamespaceDefault, quorum), Name: memberName(quorum, planeName)},
			Spec:       memberv1alpha1.MemberSpec{Zone: zoneBName, Advertisement: memberv1alpha1.MemberAdvertisement{NodeName: "node-2b"}},
		}
		remote["eqo-"+planeName] = fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(m).Build()

		q := &etcdclusterv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{Name: quorum, Namespace: metav1.NamespaceDefault}}
		q.Spec.Members = 1
		var status etcdclusterv1alpha1.EtcdClusterStatus
		_, _ = r.observeMembers(ctx, q, []memberPlacement{{Quorum: quorum, Member: m.Name, DataPlane: planeName}},
			etcdclusterv1alpha1.FailureDomainCluster, &status, map[string]string{})
		Expect(status.Placement.Current).To(HaveLen(1))
		Expect(status.Placement.Current[0].Zone).To(Equal(zoneBName), "Current[].Zone is Member.spec.zone under cluster")

		By("pass 2: the settled quorum's target keeps the zone (zero churn)")
		q.Status.Placement.Current = status.Placement.Current
		q.Status.Placement.Target = append([]etcdclusterv1alpha1.PlacementMember{}, status.Placement.Current...)
		target, note, err := selectTarget(q, []etcdclusterv1alpha1.Dataplane{dpWith(planeName, metav1.ConditionTrue, false)}, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(note).To(BeEmpty())
		Expect(target).To(Equal(q.Status.Placement.Current), "the zone survives the copy back into target")
	})
})
