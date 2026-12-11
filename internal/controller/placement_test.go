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
	"fmt"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
)

func testNode(name string, ready corev1.ConditionStatus, unschedulable bool) corev1.Node {
	return corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       corev1.NodeSpec{Unschedulable: unschedulable},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{
			{Type: corev1.NodeReady, Status: ready},
		}},
	}
}

var _ = Describe("member placement and adoption (ADR-0036)", func() {
	const (
		ipOld, ipNew   = "10.8.8.1", "10.8.8.2"
		podOld, podNew = "10.244.8.1", "10.244.8.2"
		plane          = "placement-plane"
		nodeA          = "placement-node-a"
		nodeB          = "placement-node-b"
	)
	adopted := func(pvc bool) memberPlacement {
		return memberPlacement{
			Quorum: "q", DataPlane: plane, NodeName: nodeA, NodeIP: ipOld, PeerNodePort: 30002, ClientNodePort: 30001,
			ObservedNodeName: nodeA, ObservedNodeIP: ipOld, ObservedPodIP: podOld,
			Exists: true, Bootstrapped: true, PVCBacked: pvc,
		}
	}

	It("has no address until adopted and adopts what was observed", func() {
		p := memberPlacement{Quorum: "q", DataPlane: plane, ClientNodePort: 30001, PeerNodePort: 30002}
		Expect(p.adopted()).To(BeFalse())
		Expect(p.observed()).To(BeFalse(), "an unscheduled pod has no node IP to adopt")
		Expect(memberPeerURL(p)).To(BeEmpty())
		Expect(p.targetIP()).To(BeEmpty())

		p.ObservedNodeName, p.ObservedNodeIP = nodeA, ipOld
		Expect(p.observed()).To(BeFalse(), "a scheduled pod that has not reported its own IP is not adoptable yet (#42, ND12)")
		p.ObservedPodIP = podOld
		Expect(p.observed()).To(BeTrue())
		Expect(p.targetIP()).To(Equal(ipOld), "the certificate is issued for the observed IP before it is adopted")
		Expect(p.targetNode()).To(Equal(nodeA))

		p.adopt()
		Expect(p.adopted()).To(BeTrue())
		Expect(memberPeerURL(p)).To(Equal("https://" + ipOld + ":30002"))
	})

	It("is not observed until the Service has published both NodePorts", func() {
		p := memberPlacement{ObservedNodeIP: ipOld, ObservedPodIP: podOld, PeerNodePort: 30002}
		Expect(p.observed()).To(BeFalse())
	})

	It("reads a PVC member on another node IP as moved and re-advertises to it", func() {
		p := adopted(true)
		Expect(p.moved()).To(BeFalse())
		p.ObservedNodeName, p.ObservedNodeIP = nodeB, ipNew
		Expect(p.moved()).To(BeTrue())
		Expect(p.targetIP()).To(Equal(ipNew))
		Expect(memberPeerURL(p)).To(Equal("https://"+ipOld+":30002"), "the adopted URL until it is re-adopted")
		Expect(memberTargetPeerURL(p)).To(Equal("https://" + ipNew + ":30002"))
	})

	It("re-advertises a hostPath member only when the SAME node came back with a new IP", func() {
		p := adopted(false)
		p.ObservedNodeIP = ipNew // same node name
		Expect(p.moved()).To(BeTrue())
		Expect(p.targetIP()).To(Equal(ipNew))
	})

	It("does not re-advertise a hostPath member observed on another node: that is the replace case", func() {
		p := adopted(false)
		p.ObservedNodeName, p.ObservedNodeIP = nodeB, ipNew
		Expect(p.moved()).To(BeFalse(), "its data is on node-a; a pod elsewhere has none")
		Expect(p.targetIP()).To(Equal(ipOld), "no certificate is issued for the other node")
	})

	It("is not moved while the pod is pending after a node loss", func() {
		p := adopted(true)
		p.ObservedNodeName, p.ObservedNodeIP = "", ""
		Expect(p.moved()).To(BeFalse())
		Expect(p.targetIP()).To(Equal(ipOld))
	})
})

var _ = Describe("member name minting (ND11)", func() {
	It("mints the -a suffix for a plane without a member of the quorum", func() {
		name, err := memberNameFor("q", "dp1", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(name).To(Equal("q-dp1-a"))
	})

	It("alternates to -b while -a is live, and flips back once -a is gone", func() {
		name, err := memberNameFor("q", "dp1", []string{"q-dp1-a"})
		Expect(err).NotTo(HaveOccurred())
		Expect(name).To(Equal("q-dp1-b"), "a successor coexists with the member it replaces")

		name, err = memberNameFor("q", "dp1", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(name).To(Equal("q-dp1-a"), "the alternation flips back once -a is gone")
	})

	It("refuses a third member name on one plane", func() {
		_, err := memberNameFor("q", "dp1", []string{"q-dp1-a", "q-dp1-b"})
		Expect(err).To(MatchError(ContainSubstring("a third is refused")))
	})

	It("refuses a name that would not fit an etcd member name", func() {
		long := "dp" + strings.Repeat("x", 60)
		_, err := memberNameFor("quorum", long, nil)
		Expect(err).To(MatchError(ContainSubstring("at most 63")))
	})

	It("mints exactly the member-name budget at the quorum and plane bounds, and refuses one more on either side", func() {
		quorum := strings.Repeat("q", MaxQuorumNameLength())
		plane := strings.Repeat("p", MaxPlaneNameLength)

		name, err := memberNameFor(quorum, plane, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(name).To(HaveLen(MaxMemberNameLength))

		_, err = memberNameFor(quorum+"q", plane, nil)
		Expect(err).To(MatchError(ContainSubstring("at most 63")), "one more quorum character")
		_, err = memberNameFor(quorum, plane+"p", nil)
		Expect(err).To(MatchError(ContainSubstring("at most 63")), "one more plane character")
	})

	It("does not mint against remembered history: a plane that hosted both suffixes stays placeable", func() {
		// KnownMembers is append-only attribution (ADR-0019): once a plane
		// has cycled through -a and -b, consulting it would refuse a third
		// name forever. The liveness signal is the placement the selector
		// sees — with nothing current or target on the plane, -a is minted
		// again (ND11 flip-back; the join-time wipe clears the earlier
		// incarnation's data).
		q := clusterOn(fixtureDP1, fixtureDP2, fixtureDP3)
		q.Status.KnownMembers = []etcdclusterv1alpha1.KnownMember{
			{MemberName: "q-dp4-a", DataPlane: fixtureDP4, PeerURL: "https://10.0.0.1:30000"},
			{MemberName: "q-dp4-b", DataPlane: fixtureDP4, PeerURL: "https://10.0.0.2:30001"},
		}
		Expect(memberNamesOn(q, fixtureDP4)).To(BeEmpty())
		name, err := memberNameFor("q", fixtureDP4, memberNamesOn(q, fixtureDP4))
		Expect(err).NotTo(HaveOccurred())
		Expect(name).To(Equal("q-dp4-a"))
	})
})

var _ = Describe("placement selection (#42)", func() {
	const selq = "selq"

	// current builds a quorum whose members run on the named planes.
	current := func(planes ...string) *etcdclusterv1alpha1.EtcdCluster {
		q := clusterOn(planes...)
		q.Name = selq
		for i := range q.Status.Placement.Current {
			q.Status.Placement.Current[i].Member = memberName(selq, q.Status.Placement.Current[i].Name)
		}
		q.Spec.Members = int32(len(planes))
		return q
	}

	// settled mirrors a quorum whose target equals its current and whose
	// health has caught up with its generation: the state an evacuation
	// may act on (notEvacuable is empty).
	settled := func(planes ...string) *etcdclusterv1alpha1.EtcdCluster {
		q := current(planes...)
		q.Status.Placement.Target = append([]etcdclusterv1alpha1.PlacementMember{}, q.Status.Placement.Current...)
		q.Generation = 1
		q.Status.Conditions = []metav1.Condition{{
			Type: conditionQuorumHealthy, Status: metav1.ConditionTrue,
			ObservedGeneration: 1, LastTransitionTime: metav1.Now(),
		}}
		return q
	}

	names := func(target []etcdclusterv1alpha1.PlacementMember) []string {
		out := make([]string, 0, len(target))
		for _, t := range target {
			out = append(out, t.Name)
		}
		return out
	}
	members := func(target []etcdclusterv1alpha1.PlacementMember) []string {
		out := make([]string, 0, len(target))
		for _, t := range target {
			out = append(out, t.Member)
		}
		return out
	}

	fleet := func(dps ...etcdclusterv1alpha1.Dataplane) []etcdclusterv1alpha1.Dataplane { return dps }

	It("selects the founding set of a fresh quorum at once, name-ordered, with -a names", func() {
		q := current() // no placement yet
		q.Spec.Members = 3
		target, note, err := selectTarget(q, fleet(
			dpWith(fixtureDP2, metav1.ConditionTrue, false),
			dpWith(fixtureDP1, metav1.ConditionTrue, false),
			dpWith(fixtureDP3, metav1.ConditionTrue, false),
		), nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(names(target)).To(Equal([]string{fixtureDP1, fixtureDP2, fixtureDP3}))
		Expect(members(target)).To(Equal([]string{selq + "-" + fixtureDP1 + "-a", selq + "-" + fixtureDP2 + "-a", selq + "-" + fixtureDP3 + "-a"}))
		Expect(note).To(ContainSubstring("founding"))
	})

	It("refuses, naming the reason, when fewer eligible planes exist than members", func() {
		q := current()
		q.Spec.Members = 3
		_, _, err := selectTarget(q, fleet(
			dpWith(fixtureDP1, metav1.ConditionTrue, false),
			dpWith(fixtureDP2, metav1.ConditionFalse, false),
			dpWith(fixtureDP3, metav1.ConditionTrue, true),
		), nil)
		expectPlacementError(err, "only 1 eligible Dataplane")
	})

	It("keeps a settled quorum's target equal to its current", func() {
		q := settled(fixtureDP1, fixtureDP2, fixtureDP3)
		target, note, err := selectTarget(q, fleet(
			dpWith(fixtureDP1, metav1.ConditionTrue, false),
			dpWith(fixtureDP2, metav1.ConditionTrue, false),
			dpWith(fixtureDP3, metav1.ConditionTrue, false),
		), nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(note).To(BeEmpty())
		Expect(target).To(Equal(q.Status.Placement.Current), "nothing moves a settled placement")
	})

	It("leaves placement untouched across a version-update write (ND8)", func() {
		q := settled(fixtureDP1, fixtureDP2, fixtureDP3)
		q.Spec.Image = "quay.io/openshift/origin-etcd@sha256:9999999999999999999999999999999999999999999999999999999999999999"
		q.Spec.DeliveredVersion = "5.2.0"
		target, _, err := selectTarget(q, fleet(
			dpWith(fixtureDP1, metav1.ConditionTrue, false),
			dpWith(fixtureDP2, metav1.ConditionTrue, false),
			dpWith(fixtureDP3, metav1.ConditionTrue, false),
		), nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(target).To(Equal(q.Status.Placement.Current), "a version update never changes placement")
	})

	DescribeTable("re-selects only on a gap, admitting exactly one plane per pass",
		func(gap func(dp etcdclusterv1alpha1.Dataplane) etcdclusterv1alpha1.Dataplane) {
			q := settled(fixtureDP1, fixtureDP2, fixtureDP3)
			dps := fleet(
				gap(dpWith(fixtureDP1, metav1.ConditionTrue, false)),
				dpWith(fixtureDP2, metav1.ConditionTrue, false),
				dpWith(fixtureDP3, metav1.ConditionTrue, false),
				dpWith(fixtureDP4, metav1.ConditionTrue, false),
			)
			target, note, err := selectTarget(q, dps, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(note).To(ContainSubstring("admitted " + fixtureDP4 + " to replace " + fixtureDP1))
			Expect(names(target)).To(Equal([]string{fixtureDP2, fixtureDP3, fixtureDP4}), "the gapped plane leaves target")

			By("a second gap while the first replacement is in flight admits nothing")
			q.Status.Placement.Target = target
			dps[1] = dpWith(fixtureDP2, metav1.ConditionTrue, true) // dp2 now deleting too
			target2, note2, err := selectTarget(q, dps, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(note2).To(BeEmpty(), "one plane is admitted per pass")
			Expect(names(target2)).To(ConsistOf(fixtureDP2, fixtureDP3, fixtureDP4),
				"the second gap keeps its member until the first replacement lands")
		},
		Entry("a deleting plane", func(dp etcdclusterv1alpha1.Dataplane) etcdclusterv1alpha1.Dataplane {
			return dpWith(dp.Name, metav1.ConditionTrue, true)
		}),
		Entry("a not-Ready plane", func(dp etcdclusterv1alpha1.Dataplane) etcdclusterv1alpha1.Dataplane {
			return dpWith(dp.Name, metav1.ConditionFalse, false)
		}),
		Entry("a missing plane", func(dp etcdclusterv1alpha1.Dataplane) etcdclusterv1alpha1.Dataplane {
			return dpWith("gone-"+dp.Name, metav1.ConditionTrue, false)
		}),
	)

	It("keeps the gapped plane in target when no replacement exists", func() {
		q := settled(fixtureDP1, fixtureDP2, fixtureDP3)
		target, _, err := selectTarget(q, fleet(
			dpWith(fixtureDP1, metav1.ConditionTrue, true), // deleting, no spare exists
			dpWith(fixtureDP2, metav1.ConditionTrue, false),
			dpWith(fixtureDP3, metav1.ConditionTrue, false),
		), nil)
		expectPlacementError(err, "no ready Dataplane")
		Expect(names(target)).To(ConsistOf(fixtureDP1, fixtureDP2, fixtureDP3),
			"a healthy quorum is never shrunk on a guess")
	})

	It("holds a deleting-plane replacement while the quorum is not evacuable", func() {
		q := settled(fixtureDP1, fixtureDP2, fixtureDP3)
		q.Generation = 4
		q.Status.Conditions = []metav1.Condition{{
			Type: conditionQuorumHealthy, Status: metav1.ConditionTrue, ObservedGeneration: 3,
		}}
		target, note, err := selectTarget(q, fleet(
			dpWith(fixtureDP1, metav1.ConditionTrue, true),
			dpWith(fixtureDP2, metav1.ConditionTrue, false),
			dpWith(fixtureDP3, metav1.ConditionTrue, false),
			dpWith(fixtureDP4, metav1.ConditionTrue, false),
		), nil)
		Expect(err).NotTo(HaveOccurred(), "not evacuable is a hold, not a refusal")
		Expect(note).To(ContainSubstring("holding the replacement of " + fixtureDP1))
		Expect(names(target)).To(ConsistOf(fixtureDP1, fixtureDP2, fixtureDP3))
	})

	It("grows one plane per pass", func() {
		q := settled(fixtureDP1)
		q.Spec.Members = 3
		target, note, err := selectTarget(q, fleet(
			dpWith(fixtureDP1, metav1.ConditionTrue, false),
			dpWith(fixtureDP2, metav1.ConditionTrue, false),
			dpWith(fixtureDP3, metav1.ConditionTrue, false),
		), nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(note).To(ContainSubstring("growing to 3 members"))
		Expect(names(target)).To(Equal([]string{fixtureDP1, fixtureDP2}), "one plane is admitted per pass")
	})

	It("shrinks to spec.members, keeping the first current planes", func() {
		q := settled(fixtureDP1, fixtureDP2, fixtureDP3)
		q.Spec.Members = 1
		target, _, err := selectTarget(q, fleet(
			dpWith(fixtureDP1, metav1.ConditionTrue, false),
			dpWith(fixtureDP2, metav1.ConditionTrue, false),
			dpWith(fixtureDP3, metav1.ConditionTrue, false),
		), nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(names(target)).To(Equal([]string{fixtureDP1}))
	})

	It("admits the same plane set to a second quorum: planes are shared hosting (ND10)", func() {
		fleet := fleet(
			dpWith(fixtureDP1, metav1.ConditionTrue, false),
			dpWith(fixtureDP2, metav1.ConditionTrue, false),
			dpWith(fixtureDP3, metav1.ConditionTrue, false),
		)
		first := current()
		first.Spec.Members = 3
		t1, _, err := selectTarget(first, fleet, nil)
		Expect(err).NotTo(HaveOccurred())
		first.Status.Placement.Target = t1

		// The second quorum runs a full placement of its own on the same
		// planes; the first quorum's admission is read only as load (#53)
		// — with exactly three planes in the fleet, every plane carries
		// one member of the first quorum, so the load-aware queue still
		// admits the same set to the second, set-wise.
		second := current()
		second.Name = "selq2"
		second.Spec.Members = 3
		t2, _, err := selectTarget(second, fleet, []etcdclusterv1alpha1.EtcdCluster{*first})
		Expect(err).NotTo(HaveOccurred())
		Expect(names(t2)).To(ConsistOf(names(t1)), "another quorum's members are load, never a refusal")

		By("a settled quorum is not moved by a second quorum selecting the same planes")
		t1again, _, err := selectTarget(first, fleet, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(names(t1again)).To(Equal(names(t1)))
	})

	Context("under clusterZone", func() {
		zonedFleet := fleet(
			withZones(dpWith(fixtureDP1, metav1.ConditionTrue, false), zoneAName),
			withZones(dpWith(fixtureDP2, metav1.ConditionTrue, false), zoneAName, zoneBName),
			withZones(dpWith(fixtureDP3, metav1.ConditionTrue, false), zoneAName, zoneBName, zoneCName),
		)

		It("assigns distinct zones across the founding set", func() {
			q := current()
			q.Spec.Members = 3
			q.Spec.FailureDomain = etcdclusterv1alpha1.FailureDomainClusterZone
			target, _, err := selectTarget(q, zonedFleet, nil)
			Expect(err).NotTo(HaveOccurred())
			zones := map[string]string{}
			for _, t := range target {
				zones[t.Name] = t.Zone
			}
			Expect(zones).To(Equal(map[string]string{
				fixtureDP1: zoneAName, fixtureDP2: zoneBName, fixtureDP3: zoneCName,
			}), "a plane's first free zone, distinct across the set")
		})

		It("refuses when the fleet offers no distinct zones", func() {
			q := current()
			q.Spec.Members = 3
			q.Spec.FailureDomain = etcdclusterv1alpha1.FailureDomainClusterZone
			_, _, err := selectTarget(q, fleet(
				withZones(dpWith(fixtureDP1, metav1.ConditionTrue, false), zoneAName),
				withZones(dpWith(fixtureDP2, metav1.ConditionTrue, false), zoneAName),
				withZones(dpWith(fixtureDP3, metav1.ConditionTrue, false), zoneAName),
			), nil)
			expectPlacementError(err, "no availability zone available")
		})

		It("admits a replacement offering a zone no surviving member holds", func() {
			q := settled(fixtureDP1, fixtureDP2, fixtureDP3)
			q.Spec.FailureDomain = etcdclusterv1alpha1.FailureDomainClusterZone
			zoned := q.Status.Placement.Current
			zoned[0].Zone, zoned[1].Zone, zoned[2].Zone = zoneAName, zoneBName, zoneCName
			q.Status.Placement.Target = append([]etcdclusterv1alpha1.PlacementMember{}, zoned...)

			dps := fleet(
				withZones(dpWith(fixtureDP1, metav1.ConditionTrue, true), zoneAName),
				withZones(dpWith(fixtureDP2, metav1.ConditionTrue, false), zoneBName),
				withZones(dpWith(fixtureDP3, metav1.ConditionTrue, false), zoneCName),
				// dp4 offers only the retiring member's zone: free once the
				// replacement lands.
				withZones(dpWith(fixtureDP4, metav1.ConditionTrue, false), zoneAName),
			)
			target, _, err := selectTarget(q, dps, nil)
			Expect(err).NotTo(HaveOccurred())
			for _, t := range target {
				if t.Name == fixtureDP4 {
					Expect(t.Zone).To(Equal(zoneAName), "the retiring member's zone counts free")
				}
			}
			Expect(names(target)).To(ConsistOf(fixtureDP2, fixtureDP3, fixtureDP4))
		})

		It("blocks a replacement whose zones the survivors all hold", func() {
			q := settled(fixtureDP1, fixtureDP2, fixtureDP3)
			q.Spec.FailureDomain = etcdclusterv1alpha1.FailureDomainClusterZone
			zoned := q.Status.Placement.Current
			zoned[0].Zone, zoned[1].Zone, zoned[2].Zone = zoneAName, zoneBName, zoneCName
			q.Status.Placement.Target = append([]etcdclusterv1alpha1.PlacementMember{}, zoned...)

			_, _, err := selectTarget(q, fleet(
				withZones(dpWith(fixtureDP1, metav1.ConditionTrue, true), zoneAName),
				withZones(dpWith(fixtureDP2, metav1.ConditionTrue, false), zoneBName),
				withZones(dpWith(fixtureDP3, metav1.ConditionTrue, false), zoneCName),
				withZones(dpWith(fixtureDP4, metav1.ConditionTrue, false), zoneBName, zoneCName),
			), nil)
			expectPlacementError(err, "rejected planes: dp4")
		})
	})
})

// expectPlacementError asserts err is the selector's typed refusal and
// carries the given per-candidate reason text.
func expectPlacementError(err error, want ...string) {
	ExpectWithOffset(1, err).To(HaveOccurred())
	pe, ok := err.(*placementError)
	ExpectWithOffset(1, ok).To(BeTrue(), "a typed placement refusal, got %T", err)
	for _, w := range want {
		ExpectWithOffset(1, pe.Error()).To(ContainSubstring(w))
	}
}

var _ = Describe("load-aware placement (#53)", func() {
	// unzonedROSADP is the kubeconfig-profile ROSA plane: Ready, shared,
	// and reporting no zones.
	const unzonedROSADP = "dp0-rosa"

	// fresh is a new quorum with no placement yet. What it selects is
	// appended to clusters — the state a hub's next selection reads — so
	// a sequence of fresh calls replays a batch apply the way reconciles
	// would persist it.
	fresh := func(name string, members int32) *etcdclusterv1alpha1.EtcdCluster {
		q := &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fixtureNamespace},
		}
		q.Spec.Members = members
		return q
	}

	// zonedPlane is a Ready plane offering 2a..2c with its own member
	// counts: the plane total and one count per zone, in zone order.
	zonedPlane := func(name string, total int32, perZone ...int32) etcdclusterv1alpha1.Dataplane {
		dp := withZones(dpWith(name, metav1.ConditionTrue, false), zoneAName, zoneBName, zoneCName)
		members := total
		dp.Status.Members = &members
		for i := range dp.Status.Zones {
			count := int32(0)
			if i < len(perZone) {
				count = perZone[i]
			}
			dp.Status.Zones[i].Members = &count
		}
		return dp
	}

	// admitted runs one quorum's founding selection against the fleet and
	// the hub's accumulated clusters, then records the admission on the
	// quorum — the state the hub's next selection reads.
	admitted := func(q *etcdclusterv1alpha1.EtcdCluster, dps []etcdclusterv1alpha1.Dataplane,
		clusters []etcdclusterv1alpha1.EtcdCluster) []etcdclusterv1alpha1.PlacementMember {

		target, _, err := selectTarget(q, dps, clusters)
		ExpectWithOffset(1, err).NotTo(HaveOccurred())
		q.Status.Placement.Target = target
		return target
	}

	// settledOn is a quorum settled on the named planes: current equals
	// target and the members are minted and healthy for its generation.
	settledOn := func(name string, planeNames ...string) *etcdclusterv1alpha1.EtcdCluster {
		q := fresh(name, int32(len(planeNames)))
		for _, p := range planeNames {
			q.Status.Placement.Current = append(q.Status.Placement.Current, etcdclusterv1alpha1.PlacementMember{
				Name: p, Member: memberName(name, p) + memberSuffixA,
			})
		}
		q.Generation = 1
		q.Status.Placement.Target = append([]etcdclusterv1alpha1.PlacementMember{}, q.Status.Placement.Current...)
		q.Status.Conditions = []metav1.Condition{{
			Type: conditionQuorumHealthy, Status: metav1.ConditionTrue,
			ObservedGeneration: 1, LastTransitionTime: metav1.Now(),
		}}
		return q
	}

	planes := func(target []etcdclusterv1alpha1.PlacementMember) []string {
		out := make([]string, 0, len(target))
		for _, t := range target {
			out = append(out, t.Name)
		}
		return out
	}

	It("spreads nine 1-member quorums evenly over three unzoned planes", func() {
		dps := []etcdclusterv1alpha1.Dataplane{
			dpWith(fixtureDP1, metav1.ConditionTrue, false),
			dpWith(fixtureDP2, metav1.ConditionTrue, false),
			dpWith(fixtureDP3, metav1.ConditionTrue, false),
		}
		clusters := make([]etcdclusterv1alpha1.EtcdCluster, 0, 9)
		counts := map[string]int{}
		for i := range 9 {
			q := fresh(fmt.Sprintf("lw-flat-%02d", i), 1)
			target := admitted(q, dps, clusters)
			counts[target[0].Name]++
			clusters = append(clusters, *q)
		}
		Expect(counts).To(Equal(map[string]int{fixtureDP1: 3, fixtureDP2: 3, fixtureDP3: 3}),
			"every admission lands on the least-loaded plane")
	})

	DescribeTable("spreads twelve 1-member quorums one per (plane, zone) cell",
		func(policy string) {
			dps := []etcdclusterv1alpha1.Dataplane{
				zonedPlane(fixtureDP1, 0), zonedPlane(fixtureDP2, 0), zonedPlane(fixtureDP3, 0), zonedPlane(fixtureDP4, 0),
			}
			clusters := make([]etcdclusterv1alpha1.EtcdCluster, 0, 12)
			perPlane, perZone, cells := map[string]int{}, map[string]int{}, map[string]bool{}
			for i := range 12 {
				name := fmt.Sprintf("lw-%s-%02d", policy, i)
				q := fresh(name, 1)
				q.Spec.FailureDomain = policy
				target := admitted(q, dps, clusters)
				perPlane[target[0].Name]++
				perZone[target[0].Zone]++
				cells[target[0].Name+"/"+target[0].Zone] = true
				clusters = append(clusters, *q)
			}
			Expect(perPlane).To(Equal(map[string]int{fixtureDP1: 3, fixtureDP2: 3, fixtureDP3: 3, fixtureDP4: 3}))
			Expect(perZone).To(Equal(map[string]int{zoneAName: 4, zoneBName: 4, zoneCName: 4}))
			Expect(cells).To(HaveLen(12), "every (plane, zone) cell hosts exactly one member")
		},
		Entry("under cluster", etcdclusterv1alpha1.FailureDomainCluster),
		Entry("under clusterZone", etcdclusterv1alpha1.FailureDomainClusterZone),
	)

	DescribeTable("spreads three sequential 3-member quorums across planes and zones",
		func(policy string) {
			dps := []etcdclusterv1alpha1.Dataplane{
				zonedPlane(fixtureDP1, 0), zonedPlane(fixtureDP2, 0), zonedPlane(fixtureDP3, 0), zonedPlane(fixtureDP4, 0),
			}
			clusters := make([]etcdclusterv1alpha1.EtcdCluster, 0, 3)
			want := [][]etcdclusterv1alpha1.PlacementMember{
				{{Name: fixtureDP1, Zone: zoneAName}, {Name: fixtureDP2, Zone: zoneBName}, {Name: fixtureDP3, Zone: zoneCName}},
				{{Name: fixtureDP4, Zone: zoneAName}, {Name: fixtureDP1, Zone: zoneBName}, {Name: fixtureDP2, Zone: zoneCName}},
				{{Name: fixtureDP3, Zone: zoneAName}, {Name: fixtureDP4, Zone: zoneBName}, {Name: fixtureDP1, Zone: zoneCName}},
			}
			for i := range 3 {
				name := fmt.Sprintf("lw-3-%s-%d", policy, i+1)
				q := fresh(name, 3)
				q.Spec.FailureDomain = policy
				target := admitted(q, dps, clusters)
				Expect(planes(target)).To(Equal(planes(want[i])), "quorum %d", i+1)
				for j, t := range target {
					Expect(t.Zone).To(Equal(want[i][j].Zone), "quorum %d member %d", i+1, j)
				}
				clusters = append(clusters, *q)
			}
		},
		Entry("under cluster", etcdclusterv1alpha1.FailureDomainCluster),
		Entry("under clusterZone", etcdclusterv1alpha1.FailureDomainClusterZone),
	)

	Context("a mixed zoned and unzoned fleet", func() {
		// dp0-rosa is the kubeconfig-profile ROSA plane: Ready, hosting
		// one member, and reporting no zones. dp1..dp3 are EKS planes,
		// each hosting Pilot B's one member in its own zone.
		mixedFleet := func() ([]etcdclusterv1alpha1.Dataplane, []etcdclusterv1alpha1.EtcdCluster) {
			dps := []etcdclusterv1alpha1.Dataplane{
				dpWith(unzonedROSADP, metav1.ConditionTrue, false),
				zonedPlane(fixtureDP1, 1, 1, 0, 0),
				zonedPlane(fixtureDP2, 1, 0, 1, 0),
				zonedPlane(fixtureDP3, 1, 0, 0, 1),
			}
			dps[0].Status.Members = countOf(1)
			pilotA := fresh("pilot-a", 1)
			pilotA.Status.Placement.Current = []etcdclusterv1alpha1.PlacementMember{{Name: unzonedROSADP, Member: "pilot-a-dp0-rosa-a"}}
			pilotA.Status.Placement.Target = pilotA.Status.Placement.Current
			pilotB := fresh("pilot-b", 3)
			pilotB.Status.Placement.Current = []etcdclusterv1alpha1.PlacementMember{
				{Name: fixtureDP1, Member: "pilot-b-dp1-a", Zone: zoneAName},
				{Name: fixtureDP2, Member: "pilot-b-dp2-a", Zone: zoneBName},
				{Name: fixtureDP3, Member: "pilot-b-dp3-a", Zone: zoneCName},
			}
			pilotB.Status.Placement.Target = pilotB.Status.Placement.Current
			return dps, []etcdclusterv1alpha1.EtcdCluster{*pilotA, *pilotB}
		}

		It("places a first 1-member quorum on the unzoned plane", func() {
			dps, clusters := mixedFleet()
			q := admitted(fresh("pilot-c0", 1), dps, clusters)
			Expect(planes(q)).To(Equal([]string{unzonedROSADP}))
			Expect(q[0].Zone).To(BeEmpty(), "an unzoned plane assigns no zone")
		})

		It("does not starve the unzoned plane at equal plane load (OD-3)", func() {
			dps, clusters := mixedFleet()
			q := fresh("pilot-c", 3)
			target := admitted(q, dps, clusters)
			// The unzoned plane carries no plane-zone or fleet-zone load
			// of its own, so it wins the first pop at planeLoad 1 against
			// every empty zone of the zoned planes. The remaining pops
			// follow the OD-3 sort: (dp1,2b) ties on plane load, plane
			// zone load and fleet zone load and loses only the zone-name
			// tie-break to nothing; the third pop ties at fleet zone load
			// 1 across (dp2,2a), (dp2,2c) and (dp3,2a) and takes the
			// plane-then-zone name order.
			Expect(planes(target)).To(Equal([]string{unzonedROSADP, fixtureDP1, fixtureDP2}))
			Expect(target[0].Zone).To(BeEmpty())
			Expect(target[1].Zone).To(Equal(zoneBName))
			Expect(target[2].Zone).To(Equal(zoneAName))
			Expect(planeZones(target)).To(ConsistOf(zoneBName, zoneAName),
				"the two zoned members take distinct zones")
		})

		It("excludes the unzoned plane under clusterZone and keeps distinct zones", func() {
			dps, clusters := mixedFleet()
			q := fresh("pilot-cz", 3)
			q.Spec.FailureDomain = etcdclusterv1alpha1.FailureDomainClusterZone
			target := admitted(q, dps, clusters)
			Expect(planes(target)).To(Equal([]string{fixtureDP1, fixtureDP2, fixtureDP3}))
			Expect(target[0].Zone).To(Equal(zoneBName))
			Expect(target[1].Zone).To(Equal(zoneAName))
			Expect(target[2].Zone).To(Equal(zoneCName))
		})
	})

	It("respects a foreign hub's members without double-counting (OD-4)", func() {
		// dp1 hosts five members another hub projected (status.members=5,
		// no local EtcdCluster); dp2 and dp3 host none. Six fresh local
		// 1-member quorums, still unprojected, must fill dp2 and dp3 to 3
		// each before touching dp1.
		dps := []etcdclusterv1alpha1.Dataplane{
			dpWith(fixtureDP1, metav1.ConditionTrue, false),
			dpWith(fixtureDP2, metav1.ConditionTrue, false),
			dpWith(fixtureDP3, metav1.ConditionTrue, false),
		}
		dps[0].Status.Members = countOf(5)
		clusters := make([]etcdclusterv1alpha1.EtcdCluster, 0, 6)
		counts := map[string]int{}
		for i := range 6 {
			q := fresh(fmt.Sprintf("lw-foreign-%02d", i), 1)
			target := admitted(q, dps, clusters)
			counts[target[0].Name]++
			clusters = append(clusters, *q)
		}
		Expect(counts).To(Equal(map[string]int{fixtureDP2: 3, fixtureDP3: 3}),
			"dp1's five foreign members hold until dp2 and dp3 carry as many")
	})

	It("never moves a settled quorum when the fleet's counts change under it", func() {
		q := settledOn("lw-stable", fixtureDP1, fixtureDP2, fixtureDP3)
		dps := []etcdclusterv1alpha1.Dataplane{
			zonedPlane(fixtureDP1, 9, 3, 3, 3),
			zonedPlane(fixtureDP2, 0),
			zonedPlane(fixtureDP3, 0),
		}
		other := settledOn("lw-other", "lw-other-1", "lw-other-2", "lw-other-3")
		target, note, err := selectTarget(q, dps, []etcdclusterv1alpha1.EtcdCluster{*other})
		Expect(err).NotTo(HaveOccurred())
		Expect(note).To(BeEmpty())
		Expect(target).To(Equal(q.Status.Placement.Current), "load is for admissions, never a move")
	})

	It("admits the least-loaded spare for a replacement", func() {
		dps := []etcdclusterv1alpha1.Dataplane{
			dpWith(fixtureDP1, metav1.ConditionTrue, true), // retiring
			func() etcdclusterv1alpha1.Dataplane {
				dp := dpWith(fixtureDP2, metav1.ConditionTrue, false)
				dp.Status.Members = countOf(5)
				return dp
			}(),
			dpWith(fixtureDP3, metav1.ConditionTrue, false),
		}
		got := pickReplacement(dps, nil, clusterOn(fixtureDP1), fixtureDP1)
		Expect(got.name).To(Equal(fixtureDP3), "plane load outranks the name order")
		Expect(got.reason).To(BeEmpty())
	})

	It("admits the least zone-loaded (plane, zone) slot on equal plane load", func() {
		loaded := withZones(dpWith(fixtureDP2, metav1.ConditionTrue, false), zoneAName, zoneBName)
		loaded.Status.Members = countOf(2)
		loaded.Status.Zones[0].Members = countOf(1)
		loaded.Status.Zones[1].Members = countOf(1)
		dps := []etcdclusterv1alpha1.Dataplane{
			dpWith(fixtureDP1, metav1.ConditionTrue, true), // retiring
			loaded,
			zonedPlane(fixtureDP3, 2, 0, 0, 0),
		}
		got := pickReplacement(dps, nil, clusterOn(fixtureDP1), fixtureDP1)
		// dp2's every zone hosts a member and dp3's none: the queue
		// crosses to dp3 and its only fleet-empty zone, 2c.
		Expect(got.name).To(Equal(fixtureDP3), "plane zone load outranks the name order")
		Expect(got.zone).To(Equal(zoneCName), "fleet zone load outranks the zone name order")
	})

	It("assigns the chosen zone opportunistically under cluster (OD-1)", func() {
		dps := []etcdclusterv1alpha1.Dataplane{
			dpWith(fixtureDP1, metav1.ConditionTrue, true), // retiring
			zonedPlane(fixtureDP2, 0),
			dpWith(fixtureDP4, metav1.ConditionTrue, false), // unzoned, fine under cluster
		}
		c := zonedClusterOn(nil, fixtureDP1)
		c.Spec.FailureDomain = etcdclusterv1alpha1.FailureDomainCluster
		got := pickReplacement(dps, nil, c, fixtureDP1)
		Expect(got.name).To(Equal(fixtureDP2))
		Expect(got.zone).To(Equal(zoneAName), "a zoned plane's slot carries its zone even under cluster")
	})
})

// countOf boxes a member count for a Dataplane status fixture.
func countOf(v int32) *int32 { return new(v) }

// planeZones returns the non-empty zones of a placement set.
func planeZones(target []etcdclusterv1alpha1.PlacementMember) []string {
	var zones []string
	for _, t := range target {
		if t.Zone != "" {
			zones = append(zones, t.Zone)
		}
	}
	return zones
}
