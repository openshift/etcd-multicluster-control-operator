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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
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

var _ = Describe("member node selection", func() {
	It("picks an ordinary Ready worker (no control-plane label needed)", func() {
		n, err := selectNode([]corev1.Node{testNode("ip-10-21-1-5", corev1.ConditionTrue, false)}, "", "dp1", nil, 0)
		Expect(err).NotTo(HaveOccurred())
		Expect(n.Name).To(Equal("ip-10-21-1-5"))
	})

	It("skips NotReady and unschedulable nodes for a new member", func() {
		n, err := selectNode([]corev1.Node{
			testNode("a", corev1.ConditionFalse, false),
			testNode("b", corev1.ConditionTrue, true),
			testNode("c", corev1.ConditionTrue, false),
		}, "", "dp1", nil, 0)
		Expect(err).NotTo(HaveOccurred())
		Expect(n.Name).To(Equal("c"))
	})

	It("keeps the member's current node while it stays Ready", func() {
		n, err := selectNode([]corev1.Node{
			testNode("a", corev1.ConditionTrue, false),
			testNode("z", corev1.ConditionTrue, false),
		}, "z", "dp1", nil, 0)
		Expect(err).NotTo(HaveOccurred())
		Expect(n.Name).To(Equal("z"))
	})

	It("moves off a current node that is no longer Ready or has gone", func() {
		n, err := selectNode([]corev1.Node{
			testNode("a", corev1.ConditionTrue, false),
			testNode("z", corev1.ConditionFalse, false),
		}, "z", "dp1", nil, 0)
		Expect(err).NotTo(HaveOccurred())
		Expect(n.Name).To(Equal("a"))

		n, err = selectNode([]corev1.Node{testNode("a", corev1.ConditionTrue, false)}, "gone", "dp1", nil, 0)
		Expect(err).NotTo(HaveOccurred())
		Expect(n.Name).To(Equal("a"))
	})

	It("is deterministic across list order", func() {
		n, err := selectNode([]corev1.Node{
			testNode("b", corev1.ConditionTrue, false),
			testNode("a", corev1.ConditionTrue, false),
		}, "", "dp1", nil, 0)
		Expect(err).NotTo(HaveOccurred())
		Expect(n.Name).To(Equal("a"))
	})

	It("fails when no node qualifies", func() {
		_, err := selectNode([]corev1.Node{testNode("a", corev1.ConditionFalse, false)}, "", "dp1", nil, 0)
		Expect(err).To(HaveOccurred())
		_, err = selectNode(nil, "", "dp1", nil, 0)
		Expect(err).To(HaveOccurred())
	})
})

var _ = Describe("density-aware node selection", func() {
	nodes := func(names ...string) []corev1.Node {
		out := make([]corev1.Node, 0, len(names))
		for _, n := range names {
			out = append(out, testNode(n, corev1.ConditionTrue, false))
		}
		return out
	}

	It("prefers the least-occupied node over the lowest name", func() {
		n, err := selectNode(nodes("a", "b"),
			"", "dp1", map[string]int{"a": 2, "b": 0}, 3)
		Expect(err).NotTo(HaveOccurred())
		Expect(n.Name).To(Equal("b"), "lowest name loses to fewer members")
	})

	It("breaks ties on the lowest name", func() {
		n, err := selectNode(nodes("b", "a"),
			"", "dp1", map[string]int{"a": 1, "b": 1}, 3)
		Expect(err).NotTo(HaveOccurred())
		Expect(n.Name).To(Equal("a"))
	})

	It("stickiness wins over density", func() {
		n, err := selectNode(nodes("a", "z"),
			"z", "dp1", map[string]int{"a": 0, "z": 5}, 2)
		Expect(err).NotTo(HaveOccurred())
		Expect(n.Name).To(Equal("z"))
	})

	It("refuses a node at the per-node cap", func() {
		_, err := selectNode(nodes("a"), "", "dp1", map[string]int{"a": 2}, 2)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("all nodes on dp1 at member density cap (2)"))
	})

	It("treats a zero cap as uncapped (the kind single-node shape)", func() {
		n, err := selectNode(nodes("a"), "", "dp1", map[string]int{"a": 3}, 0)
		Expect(err).NotTo(HaveOccurred())
		Expect(n.Name).To(Equal("a"))
	})
})

var _ = Describe("default member data dir", func() {
	It("lives under /var/lib/kubelet, from the single member-API definition", func() {
		Expect(memberv1alpha1.DefaultDataDir("cluster1", "cluster1-dp1")).
			To(Equal("/var/lib/kubelet/etcd-multicluster/cluster1/cluster1-dp1"))
	})
})
