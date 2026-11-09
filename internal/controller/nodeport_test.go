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

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
)

func placement(dp, ip string, clientPort, peerPort int32) memberPlacement {
	return memberPlacement{
		Quorum: "c", DataPlane: dp, NodeName: dp + "-node", NodeIP: ip,
		ClientNodePort: clientPort, PeerNodePort: peerPort,
	}
}

var _ = Describe("member read-back ports", func() {
	q := &etcdclusterv1alpha1.EtcdCluster{}
	q.Name = "c"

	It("renders peer, client and placement URLs from the assigned NodePorts", func() {
		p := placement("dp2", "10.0.0.2", 31234, 31876)
		Expect(memberPeerURL(p)).To(Equal("https://10.0.0.2:31876"))
		Expect(memberEndpoint(p)).To(Equal("https://10.0.0.2:31234"))
		Expect(placementEndpoints([]memberPlacement{p})).To(Equal([]string{"https://10.0.0.2:31234"}))
	})

	It("withholds the founding initialCluster until every peer NodePort is published", func() {
		partial := []memberPlacement{
			placement("dp1", "10.0.0.1", 31001, 32001),
			placement("dp2", "10.0.0.2", 0, 0), // not projected/reconciled yet
		}
		peers, ready := bootstrapPeerList(q, partial)
		Expect(ready).To(BeFalse())
		Expect(peers).To(BeNil(), "no member may start against an incomplete member list")

		full := []memberPlacement{
			placement("dp1", "10.0.0.1", 31001, 32001),
			placement("dp2", "10.0.0.2", 31002, 32002),
			placement("dp3", "10.0.0.3", 31003, 32003),
		}
		peers, ready = bootstrapPeerList(q, full)
		Expect(ready).To(BeTrue())
		Expect(peers).To(HaveLen(3))
		Expect(peers[1].Name).To(Equal("c-dp2"))
		Expect(peers[1].PeerURL).To(Equal("https://10.0.0.2:32002"))
	})

	It("attributes a nameless learner by its read-back peer URL", func() {
		placements := []memberPlacement{
			placement("dp1", "10.0.0.1", 31001, 32001),
			placement("dp2", "10.0.0.2", 31002, 32002),
		}
		learner := &etcdserverpb.Member{ID: 7, IsLearner: true, PeerURLs: []string{"https://10.0.0.2:32002"}}
		voter := &etcdserverpb.Member{ID: 1, Name: "c-dp1", PeerURLs: []string{"https://10.0.0.1:32001"}}
		drift := classifyMembership([]*etcdserverpb.Member{voter, learner}, placements)
		Expect(drift.toPromote).To(HaveKeyWithValue("c-dp2", uint64(7)))
		Expect(drift.toAdd).To(BeEmpty())
	})
})
