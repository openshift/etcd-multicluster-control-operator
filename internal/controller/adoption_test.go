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
	"fmt"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awssts"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// fakeClusterID is the raft cluster ID the membership fakes report: the
// drift restart's committed identity must be nonzero (#68), so the fakes
// answer the linearizable MemberList with this one, and the specs that
// need a mismatch build their own responses. It is the fixture's cluster
// (#15): every per-endpoint Status answer is bound to the listing header's
// identity, so the roster and the fixture answers must name one cluster.
const fakeClusterID = fixtureClusterID

// fakeCluster is the membership API of a live quorum: it answers MemberList
// from a fixed member set and records every change, calling hook first so a
// spec can assert what the plane looked like at that instant.
type fakeCluster struct {
	members    []*etcdserverpb.Member
	updates    []string // "id=url"
	added      []string
	listErr    error
	updateErr  error
	hook       func()
	nextLearnr uint64
}

func (f *fakeCluster) MemberList(context.Context, ...clientv3.OpOption) (*clientv3.MemberListResponse, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	// A real etcd names the cluster in the listing's response header (#15
	// CY): the identity every per-endpoint answer is then bound to. Fakes
	// answer with the fixture's cluster the same way.
	return &clientv3.MemberListResponse{
		Header:  &etcdserverpb.ResponseHeader{ClusterId: fakeClusterID},
		Members: f.members,
	}, nil
}

// Close and Status satisfy quorumProbe for the membership engine's
// leadership helpers: the bare fake carries no per-endpoint health, so
// they see no leader and no-op (gateProbe overrides both where a
// leader matters).
func (f *fakeCluster) Close() error { return nil }

func (f *fakeCluster) Status(context.Context, string) (*clientv3.StatusResponse, error) {
	return nil, errors.New("no status in the bare fake")
}

func (f *fakeCluster) MemberAdd(context.Context, []string) (*clientv3.MemberAddResponse, error) {
	return nil, errors.New("not used")
}

func (f *fakeCluster) MemberAddAsLearner(_ context.Context, urls []string) (*clientv3.MemberAddResponse, error) {
	if f.hook != nil {
		f.hook()
	}
	f.added = append(f.added, urls...)
	// The learner is already a voter when the gate looks: the spec exercises
	// the adoption and projection order, not etcd's catch-up.
	f.members = append(f.members, &etcdserverpb.Member{ID: f.nextLearnr, Name: "joined", PeerURLs: urls})
	return &clientv3.MemberAddResponse{Member: &etcdserverpb.Member{ID: f.nextLearnr, IsLearner: true, PeerURLs: urls}}, nil
}

func (f *fakeCluster) MemberRemove(context.Context, uint64) (*clientv3.MemberRemoveResponse, error) {
	return nil, errors.New("not used")
}

func (f *fakeCluster) MemberUpdate(_ context.Context, id uint64, urls []string) (*clientv3.MemberUpdateResponse, error) {
	if f.hook != nil {
		f.hook()
	}
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	for _, m := range f.members {
		if m.ID == id {
			m.PeerURLs = urls
		}
	}
	f.updates = append(f.updates, fmt.Sprintf("%d=%s", id, urls[0]))
	return &clientv3.MemberUpdateResponse{}, nil
}

func (f *fakeCluster) MemberPromote(_ context.Context, id uint64) (*clientv3.MemberPromoteResponse, error) {
	// The promotion lands: etcd flips the learner to a voter, so the fake
	// must too — the grow loop polls until it sees the flip.
	for _, m := range f.members {
		if m.ID == id {
			m.IsLearner = false
		}
	}
	return &clientv3.MemberPromoteResponse{}, nil
}

func voter(id uint64, name, peerURL string) *etcdserverpb.Member {
	return &etcdserverpb.Member{ID: id, Name: name, PeerURLs: []string{peerURL}}
}

var _ = Describe("address adoption and re-advertise (ADR-0036)", func() {
	ctx := context.Background()

	const (
		quorum   = "adq"
		peerPort = int32(30002)

		// testMemberImage is digest-shaped: the EtcdCluster spec it also
		// fills goes through the API server, whose CRD pins spec.image by
		// digest (#44, OD-2).
		testMemberImage = "quay.io/openshift/origin-etcd@sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	)
	plane := func(i int) string { return fmt.Sprintf("ad-dp%d", i) }
	node := func(i int) string { return fmt.Sprintf("n%d", i) }
	ip := func(i int) string { return fmt.Sprintf("10.9.0.%d", i) }
	peerURL := func(addr string) string { return fmt.Sprintf("https://%s:%d", addr, peerPort) }

	var (
		r      *EtcdClusterReconciler
		events *record.FakeRecorder
		remote map[string]client.Client
		q      *etcdclusterv1alpha1.EtcdCluster
		planes []string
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
		events = record.NewFakeRecorder(50)
		r = &EtcdClusterReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache, Recorder: events}
		planes = nil
		q = &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: quorum, Namespace: metav1.NamespaceDefault, UID: "adq-uid"},
			Spec:       etcdclusterv1alpha1.EtcdClusterSpec{Image: testMemberImage, DeliveredVersion: fixtureDeliveredVersion},
		}
	})

	// newPlane registers a Dataplane object and a fake plane client with the
	// given Members, and the hub's PKI Secrets projection copies.
	newPlane := func(name string, members ...*memberv1alpha1.Member) {
		dp := &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + name, RoleARN: testRoleARN},
			},
		}
		Expect(k8sClient.Create(ctx, dp)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, dp) })
		objs := make([]client.Object, 0, len(members))
		for _, m := range members {
			objs = append(objs, m)
		}
		remote["eqo-"+name] = fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(objs...).Build()
		q.Status.Placement.Target = append(q.Status.Placement.Target, etcdclusterv1alpha1.PlacementMember{
			Name: name, Member: memberName(quorum, name),
		})
		q.Spec.Members = int32(len(q.Status.Placement.Target))
		planes = append(planes, name)

		for _, sn := range []string{quorum + "-ca-tls", memberName(quorum, name) + "-tls"} {
			sec := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: sn, Namespace: metav1.NamespaceDefault},
				Data:       map[string][]byte{testCACertKey: []byte("ca"), testCertKey: []byte("crt"), testPrivateKeyFile: []byte("key")},
			}
			if err := k8sClient.Create(ctx, sec); err == nil {
				DeferCleanup(func() { _ = k8sClient.Delete(ctx, sec) })
			}
		}
	}

	// persist stores the quorum so condition and status writes have an
	// object. The placement target is restored after the create: the
	// apiserver returns a created object with an empty status, which
	// would otherwise wipe it.
	persist := func() {
		q.Spec.Endpoint = etcdclusterv1alpha1.EndpointSpec{Host: "vip.adq.local"}
		target := append([]etcdclusterv1alpha1.PlacementMember{}, q.Status.Placement.Target...)
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		q.Status.Placement.Target = target
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
	}

	member := func(pl string) *memberv1alpha1.Member {
		var m memberv1alpha1.Member
		Expect(remote["eqo-"+pl].Get(ctx, client.ObjectKey{Namespace: planeNS(fixtureNamespace, quorum), Name: memberName(quorum, pl)}, &m)).To(Succeed())
		return &m
	}
	setStatus := func(pl, nodeName, addr string) {
		m := member(pl)
		m.Status.NodeName, m.Status.NodeIP = nodeName, addr
		// The scheduled pod's own IP (#42, ND12): same last octet as the
		// node IP, on the pod network.
		m.Status.PodIP = "10.244.0." + addr[strings.LastIndexByte(addr, '.')+1:]
		m.Status.ClientNodePort, m.Status.PeerNodePort = 30001, peerPort
		Expect(remote["eqo-"+pl].Update(ctx, m)).To(Succeed())
	}
	placements := func() []memberPlacement {
		ps, err := r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		return ps
	}
	// liveMember builds an adopted, bootstrapped Member.
	liveMember := func(pl, nodeName, addr string, pvc bool) *memberv1alpha1.Member {
		m := &memberv1alpha1.Member{
			ObjectMeta: metav1.ObjectMeta{Namespace: planeNS(fixtureNamespace, quorum), Name: memberName(quorum, pl)},
			Spec: memberv1alpha1.MemberSpec{
				QuorumName: quorum, MemberName: memberName(quorum, pl), Image: testMemberImage,
				Advertisement:       memberv1alpha1.MemberAdvertisement{NodeName: nodeName, Address: addr},
				InitialClusterState: clusterStateNew,
				InitialCluster:      []memberv1alpha1.MemberPeer{{Name: memberName(quorum, pl), PeerURL: peerURL(addr)}},
			},
			Status: memberv1alpha1.MemberStatus{
				NodeName: nodeName, NodeIP: addr, ClientNodePort: 30001, PeerNodePort: peerPort,
			},
		}
		if pvc {
			m.Spec.VolumeClaimTemplates = []memberv1alpha1.MemberVolumeClaimTemplate{{Name: testDataClaimName, Spec: &corev1.PersistentVolumeClaimSpec{}}}
		}
		return m
	}

	Context("founding", func() {
		BeforeEach(func() {
			for _, n := range []string{plane(1), plane(2), plane(3)} {
				newPlane(n)
			}
			// The founder pin persists status ahead of the first partial
			// projection (#15 RC): the founding tests' quorum must exist
			// on the server the way every reconciled quorum does.
			persist()
		})

		It("projects shells first and adopts nothing while any pod is unscheduled", func() {
			ps := placements()
			ready, err := r.projectMembers(ctx, q, ps, "")
			Expect(err).NotTo(HaveOccurred())
			Expect(ready).To(BeFalse())
			for _, n := range planes {
				m := member(n)
				Expect(m.Spec.Advertisement.NodeName).To(BeEmpty(), "control selects no node")
				Expect(m.Spec.Advertisement.Address).To(BeEmpty())
				Expect(m.Spec.InitialCluster).To(BeEmpty(), "etcd must not be given a bootstrap list before its address exists")
				Expect(m.Spec.InitialClusterState).To(Equal(clusterStateNew))
			}

			By("two of three scheduled: still nothing adopted")
			setStatus(plane(1), node(1), ip(1))
			setStatus(plane(2), node(2), ip(2))
			ready, err = r.projectMembers(ctx, q, placements(), "")
			Expect(err).NotTo(HaveOccurred())
			Expect(ready).To(BeFalse())
			for _, n := range planes {
				Expect(member(n).Spec.Advertisement.Address).To(BeEmpty(), "the founding set is adopted together or not at all")
				Expect(member(n).Spec.InitialCluster).To(BeEmpty())
			}
		})

		It("adopts the founding set at once from the scheduled pods and projects one static list", func() {
			_, err := r.projectMembers(ctx, q, placements(), "")
			Expect(err).NotTo(HaveOccurred())
			setStatus(plane(1), node(1), ip(1))
			setStatus(plane(2), node(2), ip(2))
			setStatus(plane(3), node(3), ip(3))

			ready, err := r.projectMembers(ctx, q, placements(), "")
			Expect(err).NotTo(HaveOccurred())
			Expect(ready).To(BeTrue())
			want := []memberv1alpha1.MemberPeer{
				{Name: memberName(quorum, plane(1)), PeerURL: peerURL(ip(1))},
				{Name: memberName(quorum, plane(2)), PeerURL: peerURL(ip(2))},
				{Name: memberName(quorum, plane(3)), PeerURL: peerURL(ip(3))},
			}
			for i, n := range planes {
				m := member(n)
				Expect(m.Spec.Advertisement.NodeName).To(Equal(node(i + 1)))
				Expect(m.Spec.Advertisement.Address).To(Equal(ip(i + 1)))
				Expect(m.Spec.InitialCluster).To(Equal(want))
				Expect(m.Spec.InitialClusterState).To(Equal(clusterStateNew))
			}

			By("a later pass changes nothing: adoption is idempotent")
			ready, err = r.projectMembers(ctx, q, placements(), "")
			Expect(err).NotTo(HaveOccurred())
			Expect(ready).To(BeTrue())
			Expect(member(plane(2)).Spec.Advertisement.Address).To(Equal(ip(2)))
		})
	})

	Context("a shrunk-out member returning moved", func() {
		var cl *fakeCluster

		BeforeEach(func() {
			newPlane(plane(1), liveMember(plane(1), node(1), ip(1), true))
			newPlane(plane(2), liveMember(plane(2), node(2), ip(2), true))
			// The joiner carries an adopted address from before the plane
			// outage: its voter was shrunk out of the quorum while the node
			// was down, and the node came back with a new IP.
			newPlane(plane(4), liveMember(plane(4), node(4), ip(5), false))
			cl = &fakeCluster{
				nextLearnr: 99,
				members: []*etcdserverpb.Member{
					voter(1, memberName(quorum, plane(1)), peerURL(ip(1))), voter(2, memberName(quorum, plane(2)), peerURL(ip(2))),
				},
			}
		})

		movedJoiner := func(ps []memberPlacement) *memberPlacement {
			for i := range ps {
				if ps[i].DataPlane == plane(4) {
					return &ps[i]
				}
			}
			return nil
		}

		It("adopts the observed address before registering the learner, never the dead one", func() {
			setStatus(plane(4), node(4), ip(4)) // same node, new IP

			ps := placements()
			Expect(movedJoiner(ps).moved()).To(BeTrue(), "same node name, different IP: the member moved")
			ml, _ := cl.MemberList(ctx)
			Expect(r.growMember(ctx, q, cl, movedJoiner(ps), 0, ml)).To(Succeed())

			Expect(cl.added).To(Equal([]string{peerURL(ip(4))}),
				"the learner is registered under the observed address; the adopted one died with the old node")
			m := member(plane(4))
			Expect(m.Spec.Advertisement.Address).To(Equal(ip(4)))
			Expect(m.Spec.Advertisement.NodeName).To(Equal(node(4)))
			Expect(m.Spec.InitialClusterState).To(Equal(clusterStateExisting))
			Expect(m.Spec.InitialCluster).To(ContainElement(
				memberv1alpha1.MemberPeer{Name: memberName(quorum, plane(4)), PeerURL: peerURL(ip(4))}))
		})
	})

	Context("growth", func() {
		var cl *fakeCluster

		BeforeEach(func() {
			newPlane(plane(1), liveMember(plane(1), node(1), ip(1), true))
			newPlane(plane(2), liveMember(plane(2), node(2), ip(2), true))
			newPlane(plane(4)) // the joiner: no Member yet
			cl = &fakeCluster{
				nextLearnr: 99,
				members: []*etcdserverpb.Member{
					voter(1, memberName(quorum, plane(1)), peerURL(ip(1))), voter(2, memberName(quorum, plane(2)), peerURL(ip(2))),
				},
			}
		})

		joiner := func(ps []memberPlacement) *memberPlacement {
			for i := range ps {
				if ps[i].DataPlane == plane(4) {
					return &ps[i]
				}
			}
			return nil
		}

		It("waits for the joiner's pod: shell projected in state existing, no learner registered", func() {
			ps := placements()
			ml, _ := cl.MemberList(ctx)
			err := r.growMember(ctx, q, cl, joiner(ps), 0, ml)
			Expect(err).To(MatchError(errAwaitingScheduling))
			Expect(cl.added).To(BeEmpty(), "no peer URL exists to register yet")
			m := member(plane(4))
			Expect(m.Spec.InitialClusterState).To(Equal(clusterStateExisting), "the pod must carry the join wipe from its first start")
			Expect(m.Spec.Advertisement.Address).To(BeEmpty())
			Expect(m.Spec.InitialCluster).To(BeEmpty())
		})

		It("registers the learner under the adopted address, then opens the gate with the join list", func() {
			ml, _ := cl.MemberList(ctx)
			Expect(r.growMember(ctx, q, cl, joiner(placements()), 0, ml)).To(MatchError(errAwaitingScheduling))
			setStatus(plane(4), node(4), ip(4))

			ps := placements()
			Expect(joiner(ps).observed()).To(BeTrue())
			cl.hook = func() {
				Expect(member(plane(4)).Spec.Advertisement.Address).To(BeEmpty(),
					"the learner is registered before the member is given its address and bootstrap list")
			}
			ml, _ = cl.MemberList(ctx)
			Expect(r.growMember(ctx, q, cl, joiner(ps), 0, ml)).To(Succeed())

			Expect(cl.added).To(Equal([]string{peerURL(ip(4))}))
			m := member(plane(4))
			Expect(m.Spec.Advertisement.NodeName).To(Equal(node(4)))
			Expect(m.Spec.Advertisement.Address).To(Equal(ip(4)))
			Expect(m.Spec.InitialClusterState).To(Equal(clusterStateExisting))
			Expect(m.Spec.InitialCluster).To(ConsistOf(
				memberv1alpha1.MemberPeer{Name: memberName(quorum, plane(1)), PeerURL: peerURL(ip(1))},
				memberv1alpha1.MemberPeer{Name: memberName(quorum, plane(2)), PeerURL: peerURL(ip(2))},
				memberv1alpha1.MemberPeer{Name: memberName(quorum, plane(4)), PeerURL: peerURL(ip(4))},
			))
		})

		It("recognises a learner registered under the observed address before adoption", func() {
			// A crash between MemberAddAsLearner and the projection leaves a
			// nameless learner under the observed URL: it must classify as the
			// joiner (resume), not as an orphan to remove.
			ml, _ := cl.MemberList(ctx)
			Expect(r.growMember(ctx, q, cl, joiner(placements()), 0, ml)).To(MatchError(errAwaitingScheduling))
			setStatus(plane(4), node(4), ip(4))
			cl.members = append(cl.members, &etcdserverpb.Member{ID: 77, IsLearner: true, PeerURLs: []string{peerURL(ip(4))}})

			drift := classifyMembership(cl.members, placements())
			Expect(drift.toRemove).To(BeEmpty())
			Expect(drift.toPromote).To(HaveKeyWithValue(memberName(quorum, plane(4)), uint64(77)))
		})
	})

	Context("re-advertise", func() {
		var cl *fakeCluster

		threeVoters := func() *fakeCluster {
			return &fakeCluster{members: []*etcdserverpb.Member{
				voter(1, memberName(quorum, plane(1)), peerURL(ip(1))),
				voter(2, memberName(quorum, plane(2)), peerURL(ip(2))),
				voter(3, memberName(quorum, plane(3)), peerURL(ip(3))),
			}}
		}
		setup := func(pvc bool) {
			newPlane(plane(1), liveMember(plane(1), node(1), ip(1), pvc))
			newPlane(plane(2), liveMember(plane(2), node(2), ip(2), pvc))
			newPlane(plane(3), liveMember(plane(3), node(3), ip(3), pvc))
			persist()
			cl = threeVoters()
		}

		It("updates the peer URL through the quorum, then projects the new node and address (PVC member rescheduled)", func() {
			setup(true)
			setStatus(plane(2), node(2)+"-new", ip(22))
			cl.hook = func() {
				Expect(member(plane(2)).Spec.Advertisement.Address).To(Equal(ip(2)),
					"the quorum learns the new peer URL before the member is told to start on it")
			}

			ps := placements()
			Expect(ps[1].moved()).To(BeTrue())
			Expect(r.readvertise(ctx, q, cl, ps)).To(Succeed())

			Expect(cl.updates).To(Equal([]string{"2=https://10.9.0.22:30002"}))
			m := member(plane(2))
			Expect(m.Spec.Advertisement.NodeName).To(Equal(node(2) + "-new"))
			Expect(m.Spec.Advertisement.Address).To(Equal(ip(22)))
			Expect(m.Spec.InitialCluster).To(HaveLen(1), "the bootstrap list is untouched; etcd ignores it with data")
			Expect(ps[1].NodeIP).To(Equal(ip(22)), "the in-memory placement follows, so status and projection see the new address")
			Expect(member(plane(1)).Spec.Advertisement.Address).To(Equal(ip(1)), "other members are untouched")
			Expect(events.Events).To(Receive(ContainSubstring("MemberPeerURLUpdated")))
		})

		It("re-advertises a hostPath member whose same node came back with a new IP", func() {
			setup(false)
			setStatus(plane(1), node(1), ip(11)) // same node name, new IP

			ps := placements()
			Expect(r.readvertise(ctx, q, cl, ps)).To(Succeed())
			Expect(cl.updates).To(Equal([]string{"1=https://10.9.0.11:30002"}))
			m := member(plane(1))
			Expect(m.Spec.Advertisement.NodeName).To(Equal(node(1)))
			Expect(m.Spec.Advertisement.Address).To(Equal(ip(11)))
		})

		It("does NOT re-advertise a hostPath member observed on another node: its data is not there", func() {
			setup(false)
			setStatus(plane(3), node(3)+"-other", ip(33))

			Expect(r.readvertise(ctx, q, cl, placements())).To(Succeed())
			Expect(cl.updates).To(BeEmpty())
			Expect(member(plane(3)).Spec.Advertisement.Address).To(Equal(ip(3)), "the replace case, owned by the replace flow")
		})

		It("changes nothing for members that did not move", func() {
			setup(true)
			Expect(r.readvertise(ctx, q, cl, placements())).To(Succeed())
			Expect(cl.updates).To(BeEmpty())
		})

		It("leaves the spec alone and reports when the quorum cannot take the update", func() {
			setup(true)
			setStatus(plane(2), node(2)+"-new", ip(22))
			cl.updateErr = errors.New("etcdserver: no leader")

			err := r.readvertise(ctx, q, cl, placements())
			Expect(err).To(MatchError(ContainSubstring("no leader")))
			Expect(member(plane(2)).Spec.Advertisement.Address).To(Equal(ip(2)),
				"the member must not start on an address the quorum does not know")
		})

		It("leaves a multi-voter member's spec alone when MemberList is unavailable", func() {
			setup(true)
			setStatus(plane(2), node(2)+"-new", ip(22))
			cl.listErr = context.DeadlineExceeded

			Expect(r.readvertise(ctx, q, cl, placements())).To(Succeed())
			Expect(cl.updates).To(BeEmpty())
			Expect(member(plane(2)).Spec.Advertisement.Address).To(Equal(ip(2)),
				"a multi-voter member must not start on an address the quorum has not learned via MemberUpdate")
		})

		It("adopts first even while the lone voter is down awaiting re-adoption, and repairs the peer URL next pass (#36 CP-C, ADR-0036 D11)", func() {
			// Live finding (CP-C run 3, perf-033 & perf-055): when a
			// single-voter PVC-backed pod is rescheduled onto another node
			// during an in-place roll, the pod stops at AwaitingReadvertise
			// before etcd starts, so MemberList times out (and no endpoint is
			// reachable). Gating single-voter adoption on MemberList deadlocks
			// forever. D11 requires adopting offline first so the lone voter
			// can start, then repairing the lagging peer URL once it answers.
			newPlane(plane(1), liveMember(plane(1), node(1), ip(1), true))
			persist()
			cl = &fakeCluster{
				members: []*etcdserverpb.Member{voter(1, memberName(quorum, plane(1)), peerURL(ip(1)))},
				listErr: context.DeadlineExceeded,
			}
			setStatus(plane(1), node(1)+"-new", ip(11))

			ps := placements()
			Expect(r.readvertise(ctx, q, cl, ps)).To(Succeed())
			Expect(cl.updates).To(BeEmpty(), "one voter is down awaiting re-adoption and cannot commit MemberUpdate without itself")
			Expect(member(plane(1)).Spec.Advertisement.Address).To(Equal(ip(11)), "adopted offline so the lone voter can start")
			Expect(member(plane(1)).Spec.Advertisement.NodeName).To(Equal(node(1) + "-new"))
			Expect(ps[0].NodeIP).To(Equal(ip(11)), "in-memory placement follows for downstream projection in the same pass")

			By("reconcileAddresses itself also adopts when no client endpoint can be built yet")
			setStatus(plane(1), node(1)+"-third", ip(12))
			ps2 := placements()
			ps2[0].ClientNodePort = 0 // quorumClient fails ("no member endpoints")
			Expect(r.reconcileAddresses(ctx, q, ps2)).To(Succeed())
			Expect(member(plane(1)).Spec.Advertisement.Address).To(Equal(ip(12)))
			Expect(ps2[0].NodeIP).To(Equal(ip(12)))

			By("once the lone voter starts on the adopted address, the next pass repairs its lagging peer URL")
			cl.listErr = nil
			Expect(r.readvertise(ctx, q, cl, placements())).To(Succeed())
			Expect(cl.updates).To(Equal([]string{"1=https://10.9.0.12:30002"}))
		})
	})
})
