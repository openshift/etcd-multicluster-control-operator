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
		ipOld, ipNew = "10.8.8.1", "10.8.8.2"
		plane        = "placement-plane"
		nodeA        = "placement-node-a"
		nodeB        = "placement-node-b"
	)
	adopted := func(pvc bool) memberPlacement {
		return memberPlacement{
			Quorum: "q", DataPlane: plane, NodeName: nodeA, NodeIP: ipOld, PeerNodePort: 30002, ClientNodePort: 30001,
			ObservedNodeName: nodeA, ObservedNodeIP: ipOld, Exists: true, Bootstrapped: true, PVCBacked: pvc,
		}
	}

	It("has no address until adopted and adopts what was observed", func() {
		p := memberPlacement{Quorum: "q", DataPlane: plane, ClientNodePort: 30001, PeerNodePort: 30002}
		Expect(p.adopted()).To(BeFalse())
		Expect(p.observed()).To(BeFalse(), "an unscheduled pod has no node IP to adopt")
		Expect(memberPeerURL(p)).To(BeEmpty())
		Expect(p.targetIP()).To(BeEmpty())

		p.ObservedNodeName, p.ObservedNodeIP = nodeA, ipOld
		Expect(p.observed()).To(BeTrue())
		Expect(p.targetIP()).To(Equal(ipOld), "the certificate is issued for the observed IP before it is adopted")
		Expect(p.targetNode()).To(Equal(nodeA))

		p.adopt()
		Expect(p.adopted()).To(BeTrue())
		Expect(memberPeerURL(p)).To(Equal("https://" + ipOld + ":30002"))
	})

	It("is not observed until the Service has published both NodePorts", func() {
		p := memberPlacement{ObservedNodeIP: ipOld, PeerNodePort: 30002}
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
