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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	cmmeta "github.com/cert-manager/cert-manager/pkg/apis/meta/v1"
	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awssts"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// signLeaf issues a leaf with the given IP SANs from ca and returns its
// PEM with the private key, so a projected member Secret carries tls.key
// too (projection copies both).
func signLeaf(ca *testCA, ips ...string) (crt, key []byte) {
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	Expect(err).NotTo(HaveOccurred())
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		NotBefore:    time.Now(), NotAfter: time.Now().Add(time.Hour),
	}
	for _, ip := range ips {
		tmpl.IPAddresses = append(tmpl.IPAddresses, net.ParseIP(ip))
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &k.PublicKey, ca.key)
	Expect(err).NotTo(HaveOccurred())
	derKey, err := x509.MarshalPKCS8PrivateKey(k)
	Expect(err).NotTo(HaveOccurred())
	return pem.EncodeToMemory(&pem.Block{Type: pemTypeCertificate, Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: pemTypePrivateKey, Bytes: derKey})
}

// readyCert is a cert-manager Certificate that reports Ready, the way the
// whole-Reconcile fixtures' issued certificates do.
func readyCert(name string) *certmanagerv1.Certificate {
	return &certmanagerv1.Certificate{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault},
		Status: certmanagerv1.CertificateStatus{Conditions: []certmanagerv1.CertificateCondition{{
			Type: certmanagerv1.CertificateConditionReady, Status: cmmeta.ConditionTrue,
		}}},
	}
}

// driftQuorumFake is the functional etcd fake of the #68 whole-Reconcile
// specs: ONE live membership every probe the pass builds reads and
// mutates — the fleet probe, the membership probe and the pinned return
// probe all answer from it. MemberList answers with a nonzero cluster
// ID — and fails under listErr, the way a quorum that lost its majority
// cannot serve the linearizable read; Status answers on the endpoints of
// the members the serving set names, each naming its own raft identity
// and the fake's current leader — a member outside the set is
// unreachable, the way a restarting pod is — and claims a learner role
// for the members statusLearners names, the direct contradiction of a
// voting list the return proof must reject; MemberRemove takes a voter
// out of the membership and is recorded, re-electing the first surviving
// started voter when the leader goes; MoveLeader moves the recorded
// leadership and is recorded.
type driftQuorumFake struct {
	*fakeCluster
	leader         uint64
	serving        map[uint64]bool
	statusLearners map[uint64]bool
	removed        []uint64
	moved          []uint64
}

// Status answers for the members in the serving set, each with its own
// raft identity and the fake's current leader.
func (f *driftQuorumFake) Status(_ context.Context, ep string) (*clientv3.StatusResponse, error) {
	for _, m := range f.members {
		if !slices.Contains(m.ClientURLs, ep) {
			continue
		}
		if !f.serving[m.ID] {
			return nil, fmt.Errorf("endpoint %s unreachable", ep)
		}
		return &clientv3.StatusResponse{
			Version: fixtureVersion, Leader: f.leader, IsLearner: f.statusLearners[m.ID],
			Header: &etcdserverpb.ResponseHeader{ClusterId: fakeClusterID, MemberId: m.ID},
		}, nil
	}
	return nil, fmt.Errorf("endpoint %s unknown", ep)
}

// MemberRemove takes the voter out of the membership and is recorded;
// removing the leader re-elects the first surviving started voter.
func (f *driftQuorumFake) MemberRemove(_ context.Context, id uint64) (*clientv3.MemberRemoveResponse, error) {
	remaining := make([]*etcdserverpb.Member, 0, len(f.members))
	for _, m := range f.members {
		if m.ID != id {
			remaining = append(remaining, m)
		}
	}
	f.removed = append(f.removed, id)
	f.members = remaining
	if f.leader == id {
		f.leader = 0
		for _, m := range f.members {
			if !m.IsLearner && m.Name != "" {
				f.leader = m.ID
				break
			}
		}
	}
	return &clientv3.MemberRemoveResponse{}, nil
}

// MoveLeader moves the recorded leadership and is recorded.
func (f *driftQuorumFake) MoveLeader(_ context.Context, id uint64) (*clientv3.MoveLeaderResponse, error) {
	f.moved = append(f.moved, id)
	f.leader = id
	return &clientv3.MoveLeaderResponse{}, nil
}

// pinnedAt is the single-endpoint view of the fake the pinned-probe
// builder hands the pass (#68): MemberList can be served only by the
// endpoint the view is pinned to — it fails while that member does not
// serve — while Status still dials whatever endpoint it is given,
// exactly clientv3's semantics.
func (f *driftQuorumFake) pinnedAt(ep string) quorumProbe {
	return &pinnedDriftProbe{driftQuorumFake: f, ep: ep}
}

type pinnedDriftProbe struct {
	*driftQuorumFake
	ep string
}

func (p *pinnedDriftProbe) MemberList(ctx context.Context, opts ...clientv3.OpOption) (*clientv3.MemberListResponse, error) {
	for _, m := range p.members {
		if !slices.Contains(m.ClientURLs, p.ep) {
			continue
		}
		if !p.serving[m.ID] {
			return nil, fmt.Errorf("endpoint %s unreachable", p.ep)
		}
		return p.driftQuorumFake.MemberList(ctx, opts...)
	}
	return nil, fmt.Errorf("endpoint %s unknown", p.ep)
}

// dialProbe is the endpoint-aware etcd fake of the #68 loss-recovery
// spec: the linearizable MemberList can be served ONLY when one of the
// client's actually configured dial endpoints is reachable AND the
// quorum still holds a majority of its voters — no omniscient list —
// and Status answers only on the reachable endpoints, exactly the
// semantics a client configured with just those endpoints has.
type dialProbe struct {
	*driftQuorumFake
	dial []string
}

// newDialProbeFactory returns a health-probe factory the spec injects
// through healthProbeFor: every client is configured with the exact
// endpoint set the pass computed — recorded, so the spec can assert the
// production-computed addresses — and answers through dialProbe.
func newDialProbeFactory(f *driftQuorumFake) (func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
	[]string) (quorumProbe, error), func() [][]string) {

	var dials [][]string
	factory := func(_ context.Context, _ *etcdclusterv1alpha1.EtcdCluster, endpoints []string) (quorumProbe, error) {
		dials = append(dials, append([]string{}, endpoints...))
		return &dialProbe{driftQuorumFake: f, dial: append([]string{}, endpoints...)}, nil
	}
	return factory, func() [][]string { return dials }
}

// MemberList succeeds only through a reachable configured endpoint while
// a majority of the roster serves; anything less cannot answer the
// linearizable read.
func (p *dialProbe) MemberList(ctx context.Context, opts ...clientv3.OpOption) (*clientv3.MemberListResponse, error) {
	serving := 0
	for _, m := range p.members {
		if p.serving[m.ID] {
			serving++
		}
	}
	reachable := false
	for _, ep := range p.dial {
		for _, m := range p.members {
			if slices.Contains(m.ClientURLs, ep) && p.serving[m.ID] {
				reachable = true
			}
		}
	}
	if !reachable || 2*serving <= len(p.members) {
		return nil, fmt.Errorf("etcdserver: no reachable endpoint with a majority")
	}
	return p.driftQuorumFake.MemberList(ctx, opts...)
}

// deleteRefuser is a plane client whose Delete always answers err (nil
// succeeds): the committed delete's Conflict and NotFound paths run
// without a plane.
type deleteRefuser struct {
	client.Client
	err error
}

func (d *deleteRefuser) Delete(context.Context, client.Object, ...client.DeleteOption) error {
	return d.err
}

// The coordinated drift roll (#48, ADR-0042 §6.7 part 2): the member
// operator reports template drift (PodTemplateStale) and keeps the pod
// serving; the sequencer here restarts the stale members one at a time,
// leader last, behind the health gate, by deleting the pod and letting
// the member operator's pod-missing recreate land the current template.
//
// The #68 regressions drive the same flow with the restart COMMITTED to
// the durable intent: the deletion's exact pod identity and UID
// precondition are asserted, the return windows (pod gone with the old
// Member conditions still standing, new pod not Ready, Ready but not
// serving, serving) are crossed with controller restarts that lose every
// in-memory tracker between passes, and the next voter's pod stays
// untouched until the member is proven back as the expected voter.
var _ = Describe("coordinated drift roll (#48)", func() {
	ctx := context.Background()

	const (
		driftQuorum     = "dr"
		driftQuorumAlt  = "drx"
		driftQuorumOne  = "dr1"
		driftClientPort = int32(30001)
		driftPeerPort   = int32(30002)
		// driftOtherImage is a second digest-shaped reference: the applied
		// state names it to make a version roll due.
		driftOtherImage = "quay.io/openshift/origin-etcd@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		// driftReasonReady is the Dataplane Ready condition's reason in
		// the fixtures; driftReasonTemplateChanged names the drifted area
		// of the member operator's PodTemplateStale report.
		driftReasonReady           = "Ready"
		driftReasonTemplateChanged = "TemplateChanged"
	)

	plane := func(quorum string, i int) string { return fmt.Sprintf("%s-dp%d", quorum, i) }
	stsName := func(quorum string, i int) string { return "eqo-" + plane(quorum, i) }
	node := func(i int) string { return fmt.Sprintf("dn%d", i) }
	ip := func(i int) string { return fmt.Sprintf("10.13.0.%d", i) }
	clientEp := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), driftClientPort) }
	peerURL := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), driftPeerPort) }
	member := func(quorum string, i int) string { return memberName(quorum, plane(quorum, i)) }
	uid := func(quorum string, i int) types.UID { return types.UID(fmt.Sprintf("drift-uid-%s-%d", quorum, i)) }
	podName := func(quorum string, i int) string { return fmt.Sprintf("pod-%s-%d", quorum, i) }
	// podUID is the identity of the member pod's gen'th incarnation: the
	// drift restart's return must be a DIFFERENT pod, so every recreation
	// the fixtures land carries a fresh one (#68).
	podUID := func(quorum string, i, gen int) types.UID {
		return types.UID(fmt.Sprintf("drift-pod-uid-%s-%d-v%d", quorum, i, gen))
	}
	quorumKey := func(quorum string) client.ObjectKey {
		return client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: quorum}
	}

	var (
		r      *EtcdClusterReconciler
		events *record.FakeRecorder
		remote map[string]client.Client
	)

	// newDriftReconciler builds a controller with no memory of any earlier
	// one: a fresh dataplane cache and drift tracker over the same planes.
	// The specs call it between passes to cross the return windows the way
	// a controller restart does (#68) — every in-memory tracker is lost.
	newDriftReconciler := func() *EtcdClusterReconciler {
		cache := newDataplaneCache(testAWSRegion, "")
		cache.buildSTS = func(_ context.Context, cfg awssts.Config) (client.Client, string, error) {
			c, ok := remote[cfg.ClusterName]
			if !ok {
				return nil, "", fmt.Errorf("no such plane %s", cfg.ClusterName)
			}
			return c, "https://" + cfg.ClusterName, nil
		}
		return &EtcdClusterReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache, Recorder: events,
			drift: newDriftTracker(),
		}
	}

	BeforeEach(func() {
		remote = map[string]client.Client{}
		events = record.NewFakeRecorder(200)
		r = newDriftReconciler()
	})

	newCluster := func(name string, members int32) *etcdclusterv1alpha1.EtcdCluster {
		return &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault, UID: types.UID(name + "-uid")},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members: members, Image: fixtureImage, DeliveredVersion: fixtureDeliveredVersion,
				Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: name + "-vip.quorum.local"},
			},
		}
	}

	// newPlaneFor registers the Dataplane and its plane client for member
	// i of the quorum, carrying the Member m and its pod, and records the
	// target placement on q.
	newPlaneFor := func(q *etcdclusterv1alpha1.EtcdCluster, i int, m *memberv1alpha1.Member, pod *corev1.Pod) *planeClient {
		dp := &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: plane(q.Name, i)},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				STS: etcdclusterv1alpha1.STSAuth{ClusterName: stsName(q.Name, i), RoleARN: testRoleARN},
			},
		}
		Expect(k8sClient.Create(ctx, dp)).To(Succeed())
		dp.Status.Conditions = []metav1.Condition{{
			Type: etcdclusterv1alpha1.ConditionDataplaneReady, Status: metav1.ConditionTrue,
			Reason: driftReasonReady, LastTransitionTime: metav1.Now(),
		}}
		Expect(k8sClient.Status().Update(ctx, dp)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, dp) })
		q.Status.Placement.Target = append(q.Status.Placement.Target, etcdclusterv1alpha1.PlacementMember{
			Name: plane(q.Name, i), Member: m.Name,
		})
		builder := fake.NewClientBuilder().WithScheme(remoteScheme())
		if m != nil {
			builder = builder.WithObjects(m)
		}
		if pod != nil {
			builder = builder.WithObjects(pod)
		}
		pc := &planeClient{Client: builder.Build()}
		remote[stsName(q.Name, i)] = pc
		return pc
	}

	// staleMember builds a settled Member the way the member operator
	// reports template drift (#48, M1): the pod is running and serving,
	// and PodTemplateStale=True says the rendered template differs from
	// it. The stamp is set: the pod predates the drift or not, either way
	// the member reports its measured version.
	staleMember := func(quorum string, i int, ready bool) *memberv1alpha1.Member {
		m := &memberv1alpha1.Member{
			ObjectMeta: metav1.ObjectMeta{Namespace: planeNS(fixtureNamespace, quorum), Name: member(quorum, i), UID: uid(quorum, i)},
			Spec: memberv1alpha1.MemberSpec{
				QuorumName: quorum, MemberName: member(quorum, i), Image: fixtureImage,
				Advertisement:       memberv1alpha1.MemberAdvertisement{NodeName: node(i), Address: ip(i)},
				InitialClusterState: clusterStateNew,
				InitialCluster:      []memberv1alpha1.MemberPeer{{Name: member(quorum, i), PeerURL: peerURL(i)}},
				ClientPort:          2379, PeerPort: 2380,
				DataDir: "/var/lib/kubelet/etcd-multicluster/" + quorum + "/" + member(quorum, i),
				TLS:     memberv1alpha1.MemberTLS{CASecretName: quorum + "-ca", CertSecretName: member(quorum, i) + "-tls"},
			},
			Status: memberv1alpha1.MemberStatus{
				NodeName: node(i), NodeIP: ip(i), PodName: podName(quorum, i),
				ClientNodePort: driftClientPort, PeerNodePort: driftPeerPort,
				Image: fixtureImage, EtcdVersion: fixtureVersion,
			},
		}
		if ready {
			m.Status.Conditions = []metav1.Condition{
				{Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now()},
				{Type: conditionPodTemplateStale, Status: metav1.ConditionTrue, Reason: driftReasonTemplateChanged, LastTransitionTime: metav1.Now()},
			}
		}
		return m
	}

	// memberPod is the member's pod as the member operator renders it:
	// owned by the Member (the controller owner reference its create path
	// sets), Running and Ready, in its gen'th incarnation.
	memberPod := func(quorum string, i, gen int) *corev1.Pod {
		isController := true
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Namespace: planeNS(fixtureNamespace, quorum), Name: podName(quorum, i),
			UID:    podUID(quorum, i, gen),
			Labels: map[string]string{quorumLabel: quorum},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: memberv1alpha1.GroupVersion.String(), Kind: memberKind,
				Name: member(quorum, i), UID: uid(quorum, i), Controller: &isController,
			}},
		}}
	}

	readyPodStatus := func() corev1.PodStatus {
		return corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{
			Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now(),
		}}}
	}

	// persistCluster creates the quorum at steady state: the applied
	// state equals the declaration, so the update phase has nothing to
	// roll and the drift roll owns the pass.
	persistCluster := func(q *etcdclusterv1alpha1.EtcdCluster) {
		target := append([]etcdclusterv1alpha1.PlacementMember{}, q.Status.Placement.Target...)
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		q.Status.Placement.Target = target
		q.Status.AppliedImage = q.Spec.Image
		q.Status.AppliedVersion = q.Spec.DeliveredVersion
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
	}

	// driftProbeServing answers a three-voter quorum led by `leader`
	// (member IDs 1..3 in plane order); only the members serving lists
	// answer Status, and each answer's header names the raft member and
	// cluster that gave it — the identities the #68 return proof matches.
	driftProbeServing := func(quorum string, leader int, serving ...int) *gateProbe {
		g := &gateProbe{fakeCluster: &fakeCluster{}, statuses: map[string]*clientv3.StatusResponse{}}
		set := map[int]bool{}
		for _, i := range serving {
			set[i] = true
		}
		for i := 1; i <= 3; i++ {
			m := voter(uint64(i), member(quorum, i), peerURL(i))
			m.ClientURLs = []string{clientEp(i)}
			g.members = append(g.members, m)
			if set[i] {
				// voterStatus names fixtureClusterID, which fakeClusterID
				// aliases: the #68 return proof and the #15 identity
				// verdicts both bind this answer to the listed cluster.
				g.statuses[clientEp(i)] = voterStatus(uint64(i), uint64(leader))
			}
		}
		return g
	}

	// driftProbe answers a fully serving three-voter quorum led by
	// `leader`.
	driftProbe := func(quorum string, leader int) *gateProbe {
		return driftProbeServing(quorum, leader, 1, 2, 3)
	}

	buildStatus := func(quorum string) *etcdclusterv1alpha1.EtcdClusterStatus {
		st := &etcdclusterv1alpha1.EtcdClusterStatus{}
		for i := 1; i <= 3; i++ {
			st.MemberStatuses = append(st.MemberStatuses, etcdclusterv1alpha1.MemberStatus{
				Name: member(quorum, i), DataPlane: plane(quorum, i),
				ClientEndpoint: clientEp(i), ServerVersion: fixtureVersion,
			})
			st.Endpoints = append(st.Endpoints, clientEp(i))
		}
		return st
	}

	runDrift := func(quorum string, probe quorumProbe) (*etcdclusterv1alpha1.EtcdClusterStatus, ctrl.Result, error) {
		var q etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, quorumKey(quorum), &q)).To(Succeed())
		r.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
			return probe, nil
		}
		// The pinned probe the return proof dials: the same fake, whose
		// answers carry the identities the proof validates.
		r.buildPinnedProbe = func(_ context.Context, _ *etcdclusterv1alpha1.EtcdCluster, _ string) (quorumProbe, error) {
			return probe, nil
		}
		ps, err := r.resolvePlacements(ctx, &q)
		Expect(err).NotTo(HaveOccurred())
		st := buildStatus(quorum)
		res, err := r.reconcileDrift(ctx, &q, ps, st)
		return st, res, err
	}

	liveCluster := func(quorum string) *etcdclusterv1alpha1.EtcdCluster {
		var q etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, quorumKey(quorum), &q)).To(Succeed())
		return &q
	}

	driftCond := func(quorum string) *metav1.Condition {
		return meta.FindStatusCondition(liveCluster(quorum).Status.Conditions, conditionDriftRolling)
	}

	// driftIntentOf reads the quorum's committed drift-restart intent.
	driftIntentOf := func(quorum string) (*driftIntent, bool) {
		intent, ok, err := parseDriftIntent(liveCluster(quorum))
		Expect(err).NotTo(HaveOccurred())
		return intent, ok
	}

	podsOn := func(quorum string, i int) []corev1.Pod {
		var pods corev1.PodList
		Expect(remote[stsName(quorum, i)].List(ctx, &pods, client.InNamespace(planeNS(fixtureNamespace, quorum)))).To(Succeed())
		return pods.Items
	}

	// podDeletesOn reads the pod deletions the plane saw, each with the
	// UID precondition it carried (#68).
	podDeletesOn := func(quorum string, i int) []podDelete {
		return remote[stsName(quorum, i)].(*planeClient).podDeletes
	}

	memberAt := func(quorum string, i int) *memberv1alpha1.Member {
		var m memberv1alpha1.Member
		Expect(remote[stsName(quorum, i)].Get(ctx, client.ObjectKey{Namespace: planeNS(fixtureNamespace, quorum), Name: member(quorum, i)}, &m)).To(Succeed())
		return &m
	}

	// podOnPlane lands a pod on the plane the way the member operator
	// would, its status written through the subresource the fake serves.
	podOnPlane := func(quorum string, i int, pod *corev1.Pod, status corev1.PodStatus) {
		pc := remote[stsName(quorum, i)].(*planeClient)
		Expect(pc.Create(ctx, pod)).To(Succeed())
		pod.Status = status
		Expect(pc.Status().Update(ctx, pod)).To(Succeed())
	}

	// memberReportsReady updates the Member's conditions the way the member
	// operator reports the recreated pod: PodRunning=True, with or without
	// the stale report still standing.
	memberReportsReady := func(quorum string, i int, stillStale bool) {
		pc := remote[stsName(quorum, i)].(*planeClient)
		m := memberAt(quorum, i)
		m.Status.Conditions = []metav1.Condition{{
			Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
		}}
		if stillStale {
			m.Status.Conditions = append(m.Status.Conditions, metav1.Condition{
				Type: conditionPodTemplateStale, Status: metav1.ConditionTrue, Reason: driftReasonTemplateChanged,
				LastTransitionTime: metav1.Now(),
			})
		}
		Expect(pc.Update(ctx, m)).To(Succeed())
	}

	// memberBack simulates the member operator's side of the drift
	// restart (#48): the missing pod is recreated from the template the
	// plane currently renders — a NEW pod under the same name, owned by
	// the same Member, Running and Ready — the rendered spec matches the
	// live pod again, so the member operator clears PodTemplateStale
	// itself, and the new pod's etcd-version stamp lands with it.
	// stillStale keeps the condition set: the plane's operator build
	// changed between the delete and the recreate.
	memberBack := func(quorum string, i int, stillStale bool) {
		podOnPlane(quorum, i, memberPod(quorum, i, 2), readyPodStatus())
		memberReportsReady(quorum, i, stillStale)
	}

	// memberRecreating lands the member's replacement pod while the
	// Member's conditions still describe the deleted one (#68's stale
	// conditions window): the pod exists under the same name with a NEW
	// uid, ready or not, and the member operator has not caught up.
	memberRecreating := func(quorum string, i int, ready bool) {
		status := corev1.PodStatus{Phase: corev1.PodPending}
		if ready {
			status = readyPodStatus()
		}
		podOnPlane(quorum, i, memberPod(quorum, i, 2), status)
	}

	// markPodReady flips the member's replacement pod to Running/Ready
	// (#68's Ready-but-not-serving window).
	markPodReady := func(quorum string, i int) {
		pc := remote[stsName(quorum, i)].(*planeClient)
		var pod corev1.Pod
		Expect(pc.Get(ctx, client.ObjectKey{Namespace: planeNS(fixtureNamespace, quorum), Name: podName(quorum, i)}, &pod)).To(Succeed())
		pod.Status = readyPodStatus()
		Expect(pc.Status().Update(ctx, &pod)).To(Succeed())
	}

	// memberAway simulates the member operator's view while the deleted
	// pod is missing: the member reports not ready, its recreation under
	// way — the drift report may still stand.
	memberAway := func(quorum string, i int) {
		pc := remote[stsName(quorum, i)].(*planeClient)
		m := memberAt(quorum, i)
		m.Status.Conditions = []metav1.Condition{
			{Type: updPodRunning, Status: metav1.ConditionFalse, Reason: updPodStarting, LastTransitionTime: metav1.Now()},
			{Type: conditionPodTemplateStale, Status: metav1.ConditionTrue, Reason: driftReasonTemplateChanged, LastTransitionTime: metav1.Now()},
		}
		Expect(pc.Update(ctx, m)).To(Succeed())
	}

	// expectEvent waits for a recorded event containing substr.
	expectEvent := func(substr string) {
		for {
			select {
			case e := <-events.Events:
				if strings.Contains(e, substr) {
					return
				}
			default:
				Fail("no event recorded containing " + substr)
			}
		}
	}

	// expectNoEvent asserts no recorded event contains substr.
	expectNoEvent := func(substr string) {
		for {
			select {
			case e := <-events.Events:
				if strings.Contains(e, substr) {
					Fail("unexpected event recorded containing " + substr)
				}
			default:
				return
			}
		}
	}

	threeStalePlanes := func(quorum string) *etcdclusterv1alpha1.EtcdCluster {
		q := newCluster(quorum, 3)
		for i := 1; i <= 3; i++ {
			newPlaneFor(q, i, staleMember(quorum, i, true), memberPod(quorum, i, 0))
		}
		persistCluster(q)
		return q
	}

	// newOuterDriftQuorum builds the whole-Reconcile fixture of the #68
	// specs: the management cluster as a fake — the production entrypoint
	// runs its whole gate order against it (fleet identity, endpoint tier,
	// placement, a fully issued PKI, status writes and the intent CAS)
	// with only the backing clients faked, the way every other spec fakes
	// the planes — plus ONE functional etcd membership, the
	// driftQuorumFake, that every probe the pass builds reads and mutates:
	// the fleet probe, the membership probe and the pinned return probe
	// all answer from it, so a membership mutation one phase makes is
	// visible to the next. The quorum starts all-stale, steady against its
	// declaration; the plane clients land in the suite's remote map so the
	// member and pod helpers keep working. leader is the member index that
	// leads; serving the indexes that answer.
	newOuterDriftQuorum := func(quorum string, leader int, serving ...int) (*EtcdClusterReconciler, *driftQuorumFake) {
		mgmtScheme := runtime.NewScheme()
		Expect(corev1.AddToScheme(mgmtScheme)).To(Succeed())
		Expect(certmanagerv1.AddToScheme(mgmtScheme)).To(Succeed())
		Expect(etcdclusterv1alpha1.AddToScheme(mgmtScheme)).To(Succeed())

		ca := newTestCA()
		caKey, err := x509.MarshalPKCS8PrivateKey(ca.key)
		Expect(err).NotTo(HaveOccurred())

		q := newCluster(quorum, 3)
		target := []etcdclusterv1alpha1.PlacementMember{}
		objects := []client.Object{
			// The quorum CA, adopted by ensureQuorumCA unchanged.
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: quorum + "-ca-tls", Namespace: metav1.NamespaceDefault},
				Type: corev1.SecretTypeTLS,
				Data: map[string][]byte{
					corev1.TLSCertKey:       ca.certPEM,
					corev1.TLSPrivateKeyKey: pem.EncodeToMemory(&pem.Block{Type: pemTypePrivateKey, Bytes: caKey}),
					testCACertKey:           ca.certPEM,
				}},
			readyCert(quorum + "-client"),
			// The client Secret carries the chain but no tls.key: nothing
			// builds a live client from it, every probe is the fake below.
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: quorum + "-client-tls", Namespace: metav1.NamespaceDefault},
				Data: map[string][]byte{testCertKey: ca.sign(), testCACertKey: ca.certPEM}},
		}
		for i := 1; i <= 3; i++ {
			m := staleMember(quorum, i, true)
			crt, key := signLeaf(ca, ip(i))
			target = append(target, etcdclusterv1alpha1.PlacementMember{Name: plane(quorum, i), Member: m.Name})
			objects = append(objects,
				&etcdclusterv1alpha1.Dataplane{
					ObjectMeta: metav1.ObjectMeta{Name: plane(quorum, i)},
					Spec: etcdclusterv1alpha1.DataplaneSpec{
						STS: etcdclusterv1alpha1.STSAuth{ClusterName: stsName(quorum, i), RoleARN: testRoleARN},
					},
					Status: etcdclusterv1alpha1.DataplaneStatus{Conditions: []metav1.Condition{{
						Type: etcdclusterv1alpha1.ConditionDataplaneReady, Status: metav1.ConditionTrue,
						Reason: driftReasonReady, LastTransitionTime: metav1.Now(),
					}}},
				},
				readyCert(m.Name),
				&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: m.Name + "-tls", Namespace: metav1.NamespaceDefault},
					Data: map[string][]byte{testCertKey: crt, corev1.TLSPrivateKeyKey: key, testCACertKey: ca.certPEM}},
			)
			builder := fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(m, memberPod(quorum, i, 0))
			remote[stsName(quorum, i)] = &planeClient{Client: builder.Build()}
		}
		q.Status.Placement.Target = target
		q.Status.Placement.Current = append([]etcdclusterv1alpha1.PlacementMember{}, target...)
		q.Status.AppliedImage = q.Spec.Image
		q.Status.AppliedVersion = q.Spec.DeliveredVersion
		q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: fixtureImage, EtcdVersion: fixtureVersion}
		mgmt := fake.NewClientBuilder().WithScheme(mgmtScheme).
			WithStatusSubresource(&etcdclusterv1alpha1.EtcdCluster{}, &etcdclusterv1alpha1.Dataplane{}).
			WithObjects(append(objects, q)...).Build()

		cache := newDataplaneCache(testAWSRegion, "")
		cache.buildSTS = func(_ context.Context, cfg awssts.Config) (client.Client, string, error) {
			c, ok := remote[cfg.ClusterName]
			if !ok {
				return nil, "", fmt.Errorf("no such plane %s", cfg.ClusterName)
			}
			return c, "https://" + cfg.ClusterName, nil
		}
		rr := &EtcdClusterReconciler{
			Client: mgmt, Scheme: mgmtScheme, Recorder: events, ClusterID: managementClusterID(),
			// APIReader: the phases that re-read the quorum outside the
			// cache (the membership guard, the retired-plane cleanup) run
			// against the same fake the manager's reader would be.
			APIReader: mgmt, dataplane: cache, drift: newDriftTracker(),
		}
		fake := &driftQuorumFake{
			fakeCluster: &fakeCluster{}, leader: uint64(leader),
			serving: map[uint64]bool{}, statusLearners: map[uint64]bool{},
		}
		for _, i := range serving {
			fake.serving[uint64(i)] = true
		}
		for i := 1; i <= 3; i++ {
			m := voter(uint64(i), member(quorum, i), peerURL(i))
			m.ClientURLs = []string{clientEp(i)}
			fake.members = append(fake.members, m)
		}
		rr.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
			return fake, nil
		}
		rr.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster, []memberPlacement) (quorumProbe, error) {
			return fake, nil
		}
		rr.buildPinnedProbe = func(_ context.Context, _ *etcdclusterv1alpha1.EtcdCluster, ep string) (quorumProbe, error) {
			return fake.pinnedAt(ep), nil
		}
		return rr, fake
	}

	// outerHelpers is the whole-Reconcile specs' read-and-reconcile kit
	// over one fixture quorum: a reconcile that must not error, and the
	// live-object readers the assertions use.
	outerHelpers := func(rr *EtcdClusterReconciler, quorum string) (func() ctrl.Result, func() *etcdclusterv1alpha1.EtcdCluster) {
		reconcile := func() ctrl.Result {
			res, err := rr.Reconcile(ctx, ctrl.Request{NamespacedName: quorumKey(quorum)})
			Expect(err).NotTo(HaveOccurred())
			return res
		}
		liveOn := func() *etcdclusterv1alpha1.EtcdCluster {
			var live etcdclusterv1alpha1.EtcdCluster
			Expect(rr.Get(ctx, quorumKey(quorum), &live)).To(Succeed())
			return &live
		}
		return reconcile, liveOn
	}

	// freshDriftController rebuilds the reconciler the way an operator
	// restart does: the same management cluster, planes and probe wiring,
	// every in-memory tracker lost — the durable intent on the quorum is
	// the only state that survives (#68).
	freshDriftController := func(rr *EtcdClusterReconciler) *EtcdClusterReconciler {
		fresh := &EtcdClusterReconciler{
			Client: rr.Client, Scheme: rr.Scheme, Recorder: events, ClusterID: rr.ClusterID,
			APIReader: rr.APIReader, dataplane: rr.dataplane, drift: newDriftTracker(),
		}
		fresh.buildQuorumProbe = rr.buildQuorumProbe
		fresh.buildMembershipProbe = rr.buildMembershipProbe
		fresh.buildPinnedProbe = rr.buildPinnedProbe
		fresh.healthProbeFor = rr.healthProbeFor
		return fresh
	}

	It("restarts the stale members one at a time, leader last, and completes", func() {
		threeStalePlanes(driftQuorum)
		probe := &moverProbe{gateProbe: driftProbe(driftQuorum, 2)} // member 2 leads

		// Snapshot the members: the roll must restart pods, never touch
		// the Members themselves.
		specs := map[int]*memberv1alpha1.MemberSpec{}
		for i := 1; i <= 3; i++ {
			specs[i] = memberAt(driftQuorum, i).Spec.DeepCopy()
		}

		By("the first pass restarts one non-leader and commits the restart's exact target")
		st, res, err := runDrift(driftQuorum, probe)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(podsOn(driftQuorum, 1)).To(BeEmpty(), "member 1's pod is deleted")
		Expect(podsOn(driftQuorum, 2)).To(HaveLen(1), "the leader's pod stays")
		Expect(podsOn(driftQuorum, 3)).To(HaveLen(1), "one member per pass")
		Expect(podDeletesOn(driftQuorum, 1)).To(Equal([]podDelete{
			{name: podName(driftQuorum, 1), uid: string(podUID(driftQuorum, 1, 0))},
		}), "the deletion named the pod's exact UID")
		intent, ok := driftIntentOf(driftQuorum)
		Expect(ok).To(BeTrue(), "the restart is committed before the delete")
		Expect(intent.Member).To(Equal(member(driftQuorum, 1)))
		Expect(intent.MemberUID).To(Equal(string(uid(driftQuorum, 1))))
		Expect(intent.PodUID).To(Equal(string(podUID(driftQuorum, 1, 0))))
		Expect(intent.ClusterID).To(Equal(fakeClusterID), "the freshly measured cluster the return must prove")
		Expect(intent.RaftID).To(Equal(uint64(1)), "the expected voter the return must prove")
		cond := driftCond(driftQuorum)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
		Expect(cond.Reason).To(Equal(reasonDriftRolling))
		// The persistence trap: the condition this phase persisted
		// mid-pass must survive the caller's wholesale status assignment.
		Expect(meta.FindStatusCondition(st.Conditions, conditionDriftRolling)).NotTo(BeNil())
		expectEvent("MemberDriftRestart")

		By("the second pass waits for member 1's return, then restarts member 3")
		memberAway(driftQuorum, 1)
		_, res, err = runDrift(driftQuorum, probe)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(podsOn(driftQuorum, 2)).To(HaveLen(1), "still no second restart while one is pending")
		Expect(podsOn(driftQuorum, 3)).To(HaveLen(1))
		memberBack(driftQuorum, 1, false)
		_, res, err = runDrift(driftQuorum, probe)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(podsOn(driftQuorum, 3)).To(BeEmpty(), "member 3 restarts after member 1 returned")
		_, ok = driftIntentOf(driftQuorum)
		Expect(ok).To(BeTrue(), "the next restart is committed")
		intent, _ = driftIntentOf(driftQuorum)
		Expect(intent.Member).To(Equal(member(driftQuorum, 3)))

		By("the leader restarts last, its leadership moved off first")
		memberBack(driftQuorum, 3, false)
		_, res, err = runDrift(driftQuorum, probe)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(probe.attempts).To(Equal(1), "the leadership moved off the leader before its restart")
		Expect(probe.movedTo).To(Equal(uint64(1)))
		Expect(podsOn(driftQuorum, 2)).To(BeEmpty(), "the leader restarts last")
		expectEvent("LeadershipMoved")

		By("every member back: the roll completes and the condition clears")
		memberBack(driftQuorum, 2, false)
		_, res, err = runDrift(driftQuorum, probe)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))
		cond = driftCond(driftQuorum)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("Completed"))
		_, ok = driftIntentOf(driftQuorum)
		Expect(ok).To(BeFalse(), "the last intent is spent")

		By("the Members are untouched: same identity, same spec, no Member writes")
		for i := 1; i <= 3; i++ {
			m := memberAt(driftQuorum, i)
			Expect(m.UID).To(Equal(uid(driftQuorum, i)))
			Expect(m.Spec).To(Equal(*specs[i]))
			Expect(m.Annotations).To(BeEmpty())
			// The only plane write is the pod delete: the member operator
			// recreates from the template, the two controllers never
			// fight.
			Expect(remote[stsName(driftQuorum, i)].(*planeClient).actions).To(Equal([]string{actDelete}))
		}
	})

	It("waits out the return windows across controller restarts and never deletes the replacement", func() {
		threeStalePlanes(driftQuorum)

		By("the first controller restarts member 1 and commits the intent")
		_, res, err := runDrift(driftQuorum, driftProbe(driftQuorum, 2))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(podsOn(driftQuorum, 1)).To(BeEmpty())
		intent, ok := driftIntentOf(driftQuorum)
		Expect(ok).To(BeTrue())
		Expect(intent.PodUID).To(Equal(string(podUID(driftQuorum, 1, 0))))

		By("the pod is gone while the Member still reports Ready and stale: a restarted controller holds")
		r = newDriftReconciler() // the restart loses every in-memory tracker
		_, res, err = runDrift(driftQuorum, driftProbe(driftQuorum, 2))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(podsOn(driftQuorum, 2)).To(HaveLen(1), "the next voter is untouched")
		Expect(podsOn(driftQuorum, 3)).To(HaveLen(1), "the next voter is untouched")
		_, ok = driftIntentOf(driftQuorum)
		Expect(ok).To(BeTrue(), "a read of a missing pod preserves the intent")
		Expect(driftCond(driftQuorum).Status).To(Equal(metav1.ConditionTrue))

		By("the replacement pod is visible under the same name but not Ready: still held")
		memberRecreating(driftQuorum, 1, false)
		r = newDriftReconciler()
		_, res, err = runDrift(driftQuorum, driftProbe(driftQuorum, 2))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(podsOn(driftQuorum, 1)).To(HaveLen(1), "the not-yet-Ready replacement is left alone")
		Expect(podsOn(driftQuorum, 3)).To(HaveLen(1), "no second disruption")
		Expect(podDeletesOn(driftQuorum, 1)).To(HaveLen(1), "the replacement pod was never deleted")

		By("the replacement is Ready but not serving: still held")
		markPodReady(driftQuorum, 1)
		r = newDriftReconciler()
		_, res, err = runDrift(driftQuorum, driftProbeServing(driftQuorum, 2, 2, 3))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(podsOn(driftQuorum, 1)).To(HaveLen(1), "a Ready pod that does not serve is not a return")
		Expect(podsOn(driftQuorum, 3)).To(HaveLen(1))
		Expect(podDeletesOn(driftQuorum, 1)).To(HaveLen(1))

		By("the replacement serves as the expected voter: the roll proceeds to the next member")
		r = newDriftReconciler()
		_, res, err = runDrift(driftQuorum, driftProbe(driftQuorum, 2))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		// The Member's stale report was never cleared in this window, so the
		// proven return is a STILL-stale one: the member is held out of the
		// rest of THIS pass — its report can describe the pod the restart
		// deleted — and backed off, and the roll moves to the next member
		// instead of deleting the replacement. Deterministic, whatever the
		// backoff clock says: the same-pass hold is not time-based.
		expectEvent(reasonDriftRestartBacked)
		Expect(podDeletesOn(driftQuorum, 1)).To(Equal([]podDelete{
			{name: podName(driftQuorum, 1), uid: string(podUID(driftQuorum, 1, 0))},
		}), "member 1's replacement pod was never deleted, through every window")
		Expect(podsOn(driftQuorum, 1)).To(HaveLen(1), "member 1's replacement keeps serving")
		intent, ok = driftIntentOf(driftQuorum)
		Expect(ok).To(BeTrue())
		Expect(intent.Member).To(Equal(member(driftQuorum, 3)), "member 3's restart is the next committed")
		Expect(podDeletesOn(driftQuorum, 3)).To(Equal([]podDelete{
			{name: podName(driftQuorum, 3), uid: string(podUID(driftQuorum, 3, 0))},
		}), "the next voter's pod was deleted only after the return was proven")
		Expect(podsOn(driftQuorum, 2)).To(HaveLen(1), "the leader restarts last, still untouched")

		By("the membership and the members' identity survive the roll")
		for i := 1; i <= 3; i++ {
			m := memberAt(driftQuorum, i)
			Expect(m.UID).To(Equal(uid(driftQuorum, i)))
			Expect(m.Spec.InitialCluster).To(HaveLen(1), "no membership write: the raft seat is retained")
		}
	})

	It("adopts a disruption already under way without authorizing another", func() {
		threeStalePlanes(driftQuorum)

		By("member 1's pod is already gone when the roll reaches it: no restart of control's own")
		pc := remote[stsName(driftQuorum, 1)].(*planeClient)
		var pod corev1.Pod
		Expect(pc.Get(ctx, client.ObjectKey{
			Namespace: planeNS(fixtureNamespace, driftQuorum), Name: podName(driftQuorum, 1),
		}, &pod)).To(Succeed())
		// The bare embedded client, not the recording wrapper: the spec's
		// own delete must not count as one of control's.
		Expect(pc.Client.Delete(ctx, &pod)).To(Succeed())

		_, res, err := runDrift(driftQuorum, driftProbe(driftQuorum, 2))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		intent, ok := driftIntentOf(driftQuorum)
		Expect(ok).To(BeTrue(), "the disruption is tracked in the durable intent")
		Expect(intent.Member).To(Equal(member(driftQuorum, 1)))
		Expect(intent.PodUID).To(BeEmpty(), "the gone pod's UID was never recorded")
		Expect(intent.ClusterID).To(Equal(fakeClusterID), "the membership was measured for the return proof")
		Expect(intent.RaftID).To(Equal(uint64(1)))
		Expect(podDeletesOn(driftQuorum, 1)).To(BeEmpty(), "control deleted nothing: the delete was the spec's own")
		expectNoEvent("MemberDriftRestart")
		Expect(podsOn(driftQuorum, 2)).To(HaveLen(1), "no second disruption on the back of an unproven one")
		Expect(podsOn(driftQuorum, 3)).To(HaveLen(1))

		By("the member returns proven and the roll proceeds")
		memberBack(driftQuorum, 1, false)
		_, res, err = runDrift(driftQuorum, driftProbe(driftQuorum, 2))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		intent, ok = driftIntentOf(driftQuorum)
		Expect(ok).To(BeTrue())
		Expect(intent.Member).To(Equal(member(driftQuorum, 3)), "the next restart is committed only after the proof")
		Expect(podDeletesOn(driftQuorum, 3)).To(Equal([]podDelete{
			{name: podName(driftQuorum, 3), uid: string(podUID(driftQuorum, 3, 0))},
		}))
	})

	It("retries the committed delete after a crash before it, and never stalls", func() {
		threeStalePlanes(driftQuorum)

		By("a crash between the intent write and the delete leaves the pod running")
		q := liveCluster(driftQuorum)
		intent := &driftIntent{
			DataPlane: plane(driftQuorum, 1), Namespace: planeNS(fixtureNamespace, driftQuorum),
			Member: member(driftQuorum, 1), MemberUID: string(uid(driftQuorum, 1)),
			PodName: podName(driftQuorum, 1), PodUID: string(podUID(driftQuorum, 1, 0)),
			ClusterID: fakeClusterID, RaftID: 1,
		}
		raw, err := json.Marshal(intent)
		Expect(err).NotTo(HaveOccurred())
		q.Annotations = map[string]string{driftIntentAnnotation: string(raw)}
		Expect(k8sClient.Update(ctx, q)).To(Succeed())

		By("the restarted controller retries the same-UID delete, idempotently")
		r = newDriftReconciler()
		_, res, err := runDrift(driftQuorum, driftProbe(driftQuorum, 2))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(podsOn(driftQuorum, 1)).To(BeEmpty(), "the committed delete landed")
		Expect(podDeletesOn(driftQuorum, 1)).To(Equal([]podDelete{
			{name: podName(driftQuorum, 1), uid: string(podUID(driftQuorum, 1, 0))},
		}), "the retry deleted the recorded pod, under its UID precondition")
		expectEvent("MemberDriftRestart")
		_, ok := driftIntentOf(driftQuorum)
		Expect(ok).To(BeTrue(), "the intent stands until the return is proven")

		By("repeated passes over the missing pod are safe: held, nothing deleted")
		_, res, err = runDrift(driftQuorum, driftProbe(driftQuorum, 2))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(podDeletesOn(driftQuorum, 1)).To(HaveLen(1))
		Expect(podsOn(driftQuorum, 2)).To(HaveLen(1))

		By("the member returns proven and the roll proceeds")
		memberBack(driftQuorum, 1, false)
		_, res, err = runDrift(driftQuorum, driftProbe(driftQuorum, 2))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		intent, ok = driftIntentOf(driftQuorum)
		Expect(ok).To(BeTrue())
		Expect(intent.Member).To(Equal(member(driftQuorum, 3)))
	})

	It("keeps a different standing intent untouched through every CAS", func() {
		threeStalePlanes(driftQuorum)

		// A restart for member 3 stands on the server — written by a newer
		// pass than the one whose decisions the specs below carry.
		standing := &driftIntent{
			DataPlane: plane(driftQuorum, 3), Namespace: planeNS(fixtureNamespace, driftQuorum),
			Member: member(driftQuorum, 3), MemberUID: string(uid(driftQuorum, 3)),
			PodName: podName(driftQuorum, 3), PodUID: string(podUID(driftQuorum, 3, 0)),
			ClusterID: fakeClusterID, RaftID: 3,
		}
		raw, err := json.Marshal(standing)
		Expect(err).NotTo(HaveOccurred())
		q := liveCluster(driftQuorum)
		q.Annotations = map[string]string{driftIntentAnnotation: string(raw)}
		Expect(k8sClient.Update(ctx, q)).To(Succeed())

		other := &driftIntent{
			DataPlane: plane(driftQuorum, 1), Namespace: planeNS(fixtureNamespace, driftQuorum),
			Member: member(driftQuorum, 1), MemberUID: string(uid(driftQuorum, 1)),
			PodName: podName(driftQuorum, 1), PodUID: string(podUID(driftQuorum, 1, 0)),
			ClusterID: fakeClusterID, RaftID: 1,
		}

		By("a commit over a different standing record is refused, the record kept")
		committed, err := r.commitDriftIntent(ctx, liveCluster(driftQuorum), other)
		Expect(err).NotTo(HaveOccurred())
		Expect(committed).To(BeFalse())
		kept, ok := driftIntentOf(driftQuorum)
		Expect(ok).To(BeTrue())
		Expect(equalDriftIntents(kept, standing)).To(BeTrue(), "the standing record wins untouched")

		By("a release of a record that is not the standing one is refused")
		released, err := r.releaseDriftIntent(ctx, liveCluster(driftQuorum), other)
		Expect(err).NotTo(HaveOccurred())
		Expect(released).To(BeFalse())
		kept, ok = driftIntentOf(driftQuorum)
		Expect(ok).To(BeTrue())
		Expect(equalDriftIntents(kept, standing)).To(BeTrue())

		By("committing the standing record again is idempotent; releasing it clears it")
		committed, err = r.commitDriftIntent(ctx, liveCluster(driftQuorum), standing)
		Expect(err).NotTo(HaveOccurred())
		Expect(committed).To(BeTrue())
		released, err = r.releaseDriftIntent(ctx, liveCluster(driftQuorum), standing)
		Expect(err).NotTo(HaveOccurred())
		Expect(released).To(BeTrue())
		_, ok = driftIntentOf(driftQuorum)
		Expect(ok).To(BeFalse(), "the spent record is gone")
	})

	It("drives the committed restart through the whole Reconcile pass", func() {
		const drr = "drr"

		// The management cluster as a fake: the production entrypoint runs
		// its whole gate order against it — fleet identity, endpoint tier,
		// placement, a fully issued PKI, status writes and the intent CAS —
		// with only the backing clients faked, the way every other spec
		// fakes the planes.
		mgmtScheme := runtime.NewScheme()
		Expect(corev1.AddToScheme(mgmtScheme)).To(Succeed())
		Expect(certmanagerv1.AddToScheme(mgmtScheme)).To(Succeed())
		Expect(etcdclusterv1alpha1.AddToScheme(mgmtScheme)).To(Succeed())

		ca := newTestCA()
		caKey, err := x509.MarshalPKCS8PrivateKey(ca.key)
		Expect(err).NotTo(HaveOccurred())

		q := newCluster(drr, 3)
		target := []etcdclusterv1alpha1.PlacementMember{}
		objects := []client.Object{
			// The quorum CA, adopted by ensureQuorumCA unchanged.
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: drr + "-ca-tls", Namespace: metav1.NamespaceDefault},
				Type: corev1.SecretTypeTLS,
				Data: map[string][]byte{
					corev1.TLSCertKey:       ca.certPEM,
					corev1.TLSPrivateKeyKey: pem.EncodeToMemory(&pem.Block{Type: pemTypePrivateKey, Bytes: caKey}),
					testCACertKey:           ca.certPEM,
				}},
			readyCert(drr + "-client"),
			// The client Secret carries the chain but no tls.key: the
			// quorum client cannot be built from it, so the re-advertise and
			// membership steps skip the way an unreachable quorum makes them.
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: drr + "-client-tls", Namespace: metav1.NamespaceDefault},
				Data: map[string][]byte{testCertKey: ca.sign(), testCACertKey: ca.certPEM}},
		}
		for i := 1; i <= 3; i++ {
			m := staleMember(drr, i, true)
			crt, key := signLeaf(ca, ip(i))
			target = append(target, etcdclusterv1alpha1.PlacementMember{Name: plane(drr, i), Member: m.Name})
			objects = append(objects,
				&etcdclusterv1alpha1.Dataplane{
					ObjectMeta: metav1.ObjectMeta{Name: plane(drr, i)},
					Spec: etcdclusterv1alpha1.DataplaneSpec{
						STS: etcdclusterv1alpha1.STSAuth{ClusterName: stsName(drr, i), RoleARN: testRoleARN},
					},
					Status: etcdclusterv1alpha1.DataplaneStatus{Conditions: []metav1.Condition{{
						Type: etcdclusterv1alpha1.ConditionDataplaneReady, Status: metav1.ConditionTrue,
						Reason: driftReasonReady, LastTransitionTime: metav1.Now(),
					}}},
				},
				readyCert(m.Name),
				&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: m.Name + "-tls", Namespace: metav1.NamespaceDefault},
					Data: map[string][]byte{testCertKey: crt, corev1.TLSPrivateKeyKey: key, testCACertKey: ca.certPEM}},
			)
			builder := fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(m, memberPod(drr, i, 0))
			remote[stsName(drr, i)] = &planeClient{Client: builder.Build()}
		}
		q.Status.Placement.Target = target
		q.Status.Placement.Current = append([]etcdclusterv1alpha1.PlacementMember{}, target...)
		q.Status.AppliedImage = q.Spec.Image
		q.Status.AppliedVersion = q.Spec.DeliveredVersion
		q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: fixtureImage, EtcdVersion: fixtureVersion}
		mgmt := fake.NewClientBuilder().WithScheme(mgmtScheme).
			WithStatusSubresource(&etcdclusterv1alpha1.EtcdCluster{}, &etcdclusterv1alpha1.Dataplane{}).
			WithObjects(append(objects, q)...).Build()

		cache := newDataplaneCache(testAWSRegion, "")
		cache.buildSTS = func(_ context.Context, cfg awssts.Config) (client.Client, string, error) {
			c, ok := remote[cfg.ClusterName]
			if !ok {
				return nil, "", fmt.Errorf("no such plane %s", cfg.ClusterName)
			}
			return c, "https://" + cfg.ClusterName, nil
		}
		rr := &EtcdClusterReconciler{
			Client: mgmt, Scheme: mgmtScheme, Recorder: events, ClusterID: managementClusterID(),
			dataplane: cache, drift: newDriftTracker(),
		}
		serving := []int{1, 2, 3}
		rr.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
			return driftProbeServing(drr, 2, serving...), nil
		}
		rr.buildPinnedProbe = func(_ context.Context, _ *etcdclusterv1alpha1.EtcdCluster, _ string) (quorumProbe, error) {
			return driftProbeServing(drr, 2, serving...), nil
		}
		reconcile := func() ctrl.Result {
			res, err := rr.Reconcile(ctx, ctrl.Request{NamespacedName: quorumKey(drr)})
			Expect(err).NotTo(HaveOccurred())
			return res
		}
		liveOn := func() *etcdclusterv1alpha1.EtcdCluster {
			var live etcdclusterv1alpha1.EtcdCluster
			Expect(mgmt.Get(ctx, quorumKey(drr), &live)).To(Succeed())
			return &live
		}
		condOn := func(t string) *metav1.Condition {
			return meta.FindStatusCondition(liveOn().Status.Conditions, t)
		}
		intentOn := func() (*driftIntent, bool) {
			intent, ok, err := parseDriftIntent(liveOn())
			Expect(err).NotTo(HaveOccurred())
			return intent, ok
		}

		By("the first pass runs the whole gate order and commits member 1's restart")
		res := reconcile()
		Expect(res.RequeueAfter).To(Equal(requeuePKI))
		Expect(podsOn(drr, 1)).To(BeEmpty(), "member 1's pod is deleted")
		Expect(podsOn(drr, 2)).To(HaveLen(1), "the leader's pod stays")
		Expect(podsOn(drr, 3)).To(HaveLen(1), "one member per pass")
		Expect(podDeletesOn(drr, 1)).To(Equal([]podDelete{
			{name: podName(drr, 1), uid: string(podUID(drr, 1, 0))},
		}), "the deletion named the pod's exact UID")
		intent, ok := intentOn()
		Expect(ok).To(BeTrue(), "the restart is committed on the quorum")
		Expect(intent.Member).To(Equal(member(drr, 1)))
		Expect(intent.PodUID).To(Equal(string(podUID(drr, 1, 0))))
		Expect(intent.ClusterID).To(Equal(fakeClusterID))
		Expect(intent.RaftID).To(Equal(uint64(1)))

		By("the return window: the pass reports the wait, not an unhealthy quorum")
		memberAway(drr, 1)
		serving = []int{2, 3}
		res = reconcile()
		Expect(res.RequeueAfter).To(Equal(requeuePKI))
		drifting := condOn(conditionDriftRolling)
		Expect(drifting).NotTo(BeNil())
		Expect(drifting.Status).To(Equal(metav1.ConditionTrue))
		Expect(drifting.Message).To(ContainSubstring(member(drr, 1)))
		Expect(condOn(conditionQuorumHealthy)).To(BeNil(),
			"no fresh proof for the restarting member is not an established loss")
		Expect(podsOn(drr, 2)).To(HaveLen(1))
		Expect(podsOn(drr, 3)).To(HaveLen(1), "the next voter is untouched until the return is proven")
		_, ok = intentOn()
		Expect(ok).To(BeTrue(), "the wait preserves the committed restart")

		By("the replacement pod is visible but not Ready: still held, never deleted")
		memberRecreating(drr, 1, false)
		res = reconcile()
		Expect(res.RequeueAfter).To(Equal(requeuePKI))
		Expect(podsOn(drr, 1)).To(HaveLen(1), "the not-yet-Ready replacement is left alone")
		Expect(podDeletesOn(drr, 1)).To(HaveLen(1))

		By("the replacement is Ready and reported, but not serving: still no disruption")
		markPodReady(drr, 1)
		memberReportsReady(drr, 1, false)
		res = reconcile()
		Expect(podsOn(drr, 1)).To(HaveLen(1), "a Ready pod that does not serve is not a return")
		Expect(podsOn(drr, 3)).To(HaveLen(1))
		Expect(podDeletesOn(drr, 1)).To(HaveLen(1))
		_, ok = intentOn()
		Expect(ok).To(BeTrue())

		By("the replacement serves as the expected voter: the pass proves it and rolls on")
		serving = []int{1, 2, 3}
		res = reconcile()
		Expect(res.RequeueAfter).To(Equal(requeuePKI))
		intent, ok = intentOn()
		Expect(ok).To(BeTrue())
		Expect(intent.Member).To(Equal(member(drr, 3)), "member 3's restart is the next committed")
		Expect(intent.PodUID).To(Equal(string(podUID(drr, 3, 0))))
		Expect(podDeletesOn(drr, 1)).To(Equal([]podDelete{
			{name: podName(drr, 1), uid: string(podUID(drr, 1, 0))},
		}), "member 1's replacement pod was never deleted, through every window")
		Expect(podsOn(drr, 1)).To(HaveLen(1), "member 1's replacement keeps serving")
		Expect(podsOn(drr, 3)).To(BeEmpty(), "the next voter's pod was deleted only after the proof")
		Expect(podsOn(drr, 2)).To(HaveLen(1), "the leader restarts last, still untouched")
	})

	It("holds every mutation behind the pending restart until the pinned proof, through the whole Reconcile", func() {
		const drp = "drp"
		rr, fake := newOuterDriftQuorum(drp, 2, 1, 2, 3) // member 2 leads; every voter serves
		reconcile, liveOn := outerHelpers(rr, drp)
		intentOn := func() (*driftIntent, bool) {
			intent, ok, err := parseDriftIntent(liveOn())
			Expect(err).NotTo(HaveOccurred())
			return intent, ok
		}

		By("the first pass restarts the follower member 1 and commits its measured identity")
		res := reconcile()
		Expect(res.RequeueAfter).To(Equal(requeuePKI))
		Expect(podsOn(drp, 1)).To(BeEmpty(), "member 1's pod is deleted")
		Expect(podsOn(drp, 2)).To(HaveLen(1), "the leader's pod stays")
		Expect(podsOn(drp, 3)).To(HaveLen(1), "one member per pass")
		Expect(fake.removed).To(BeEmpty(), "no membership mutation")
		intent, ok := intentOn()
		Expect(ok).To(BeTrue(), "the restart is committed on the quorum")
		Expect(intent.Member).To(Equal(member(drp, 1)))
		Expect(intent.ClusterID).To(Equal(fakeClusterID), "the freshly measured cluster the return must prove")
		Expect(intent.RaftID).To(Equal(uint64(1)), "the expected voter the return must prove")
		expectEvent("MemberDriftRestart")

		By("member 1 is back and Ready, but its pinned RPC fails while another voter serves: held")
		memberBack(drp, 1, false)
		fake.serving[1] = false
		reconcile()
		Expect(podsOn(drp, 2)).To(HaveLen(1), "no second disruption while the return is unproven")
		Expect(podsOn(drp, 3)).To(HaveLen(1))
		Expect(podDeletesOn(drp, 2)).To(BeEmpty())
		Expect(podDeletesOn(drp, 3)).To(BeEmpty())
		Expect(fake.removed).To(BeEmpty())
		_, ok = intentOn()
		Expect(ok).To(BeTrue(), "the intent stands until the return is proven")

		By("the replacement pod is not the Member's own: still held, never deleted")
		fake.serving[1] = true
		pc := remote[stsName(drp, 1)].(*planeClient)
		var owned corev1.Pod
		Expect(pc.Get(ctx, client.ObjectKey{
			Namespace: planeNS(fixtureNamespace, drp), Name: podName(drp, 1),
		}, &owned)).To(Succeed())
		isController := true
		owned.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: memberv1alpha1.GroupVersion.String(), Kind: memberKind,
			Name: member(drp, 1), UID: types.UID("someone-elses"), Controller: &isController,
		}}
		Expect(pc.Update(ctx, &owned)).To(Succeed())
		reconcile()
		Expect(podsOn(drp, 1)).To(HaveLen(1), "a pod the Member does not own is never deleted")
		Expect(podDeletesOn(drp, 1)).To(HaveLen(1), "only the original committed delete ever ran")
		Expect(podsOn(drp, 2)).To(HaveLen(1))
		Expect(fake.removed).To(BeEmpty())
		_, ok = intentOn()
		Expect(ok).To(BeTrue())
		expectEvent(reasonDriftPodNotOwned)
		owned.OwnerReferences = memberPod(drp, 1, 2).OwnerReferences
		Expect(pc.Update(ctx, &owned)).To(Succeed())

		By("the pinned RPC answers, but leaderless: not a serving proof")
		fake.leader = 0
		reconcile()
		Expect(podsOn(drp, 2)).To(HaveLen(1))
		Expect(podsOn(drp, 3)).To(HaveLen(1))
		Expect(podDeletesOn(drp, 2)).To(BeEmpty())
		Expect(podDeletesOn(drp, 3)).To(BeEmpty())
		Expect(fake.removed).To(BeEmpty())
		_, ok = intentOn()
		Expect(ok).To(BeTrue())

		By("the returning follower is the leader now, but its raft entry changed underneath: still held")
		fake.leader = 1
		for _, m := range fake.members {
			if m.Name == member(drp, 1) {
				m.ID = 42 // a membership change: not the recorded voter
			}
		}
		reconcile()
		Expect(podsOn(drp, 2)).To(HaveLen(1))
		Expect(podsOn(drp, 3)).To(HaveLen(1))
		Expect(fake.removed).To(BeEmpty())
		_, ok = intentOn()
		Expect(ok).To(BeTrue())

		By("the recorded voter serves, but its own Status claims a learner role: a contradiction, not a proof")
		for _, m := range fake.members {
			if m.Name == member(drp, 1) {
				m.ID = 1
			}
		}
		fake.statusLearners[1] = true
		reconcile()
		Expect(podsOn(drp, 2)).To(HaveLen(1))
		Expect(podsOn(drp, 3)).To(HaveLen(1))
		Expect(fake.removed).To(BeEmpty())
		_, ok = intentOn()
		Expect(ok).To(BeTrue(), "a Status that contradicts the voting list is not a serving proof")

		By("the recorded identity serves as the voter it is: the proof passes and the roll proceeds")
		delete(fake.statusLearners, 1)
		res = reconcile()
		Expect(res.RequeueAfter).To(Equal(requeuePKI))
		intent, ok = intentOn()
		Expect(ok).To(BeTrue())
		Expect(intent.Member).To(Equal(member(drp, 2)), "the next stale follower restarts after the proof")
		Expect(podDeletesOn(drp, 2)).To(Equal([]podDelete{
			{name: podName(drp, 2), uid: string(podUID(drp, 2, 0))},
		}), "the next restart ran only after the return was proven")
		Expect(podsOn(drp, 1)).To(HaveLen(1), "member 1's replacement keeps serving")
	})

	It("gates a queued scale-down behind the pending restart through the whole Reconcile", func() {
		const drs = "drs"
		rr, fake := newOuterDriftQuorum(drs, 2, 1, 2, 3) // member 2 leads; every voter serves
		reconcile, liveOn := outerHelpers(rr, drs)
		intentOn := func() (*driftIntent, bool) {
			intent, ok, err := parseDriftIntent(liveOn())
			Expect(err).NotTo(HaveOccurred())
			return intent, ok
		}

		By("the first pass restarts the follower member 1")
		reconcile()
		Expect(podsOn(drs, 1)).To(BeEmpty())

		By("the user asks for one member while member 1 is away, and the majority is genuinely lost")
		memberAway(drs, 1)
		fake.serving = map[uint64]bool{}
		fake.listErr = errors.New("etcdserver: no quorum")
		live := liveOn()
		live.Spec.Members = 1
		Expect(rr.Update(ctx, live)).To(Succeed())

		By("an established majority loss is reported even while the restart is pending")
		res := reconcile()
		Expect(res.RequeueAfter).To(BeNumerically(">", 0), "a retry is scheduled")
		// The linearizable read dies with the majority — the fake must not
		// answer it — so the #21 floor judges against the members the
		// quorum actually had and reports the loss to the runbook. The
		// pending record still gates every disrupter: the loss never
		// leapfrogs the restart into a shrink or a replacement.
		lostPass := liveOn()
		lost := meta.FindStatusCondition(lostPass.Status.Conditions, etcdclusterv1alpha1.ConditionQuorumLost)
		Expect(lost).NotTo(BeNil())
		Expect(lost.Status).To(Equal(metav1.ConditionTrue), "the established loss is reported")
		unhealthy := meta.FindStatusCondition(lostPass.Status.Conditions, conditionQuorumHealthy)
		Expect(unhealthy).NotTo(BeNil())
		Expect(unhealthy.Status).To(Equal(metav1.ConditionFalse))
		Expect(unhealthy.Reason).To(Equal("QuorumLost"))
		drifting := meta.FindStatusCondition(lostPass.Status.Conditions, conditionDriftRolling)
		Expect(drifting).NotTo(BeNil())
		Expect(drifting.Status).To(Equal(metav1.ConditionTrue))
		Expect(drifting.Message).To(ContainSubstring(member(drs, 1)), "the pending restart is still named beside the loss")
		Expect(fake.removed).To(BeEmpty(), "no MemberRemove while the return is unproven, loss or not")
		Expect(podsOn(drs, 2)).To(HaveLen(1))
		Expect(podsOn(drs, 3)).To(HaveLen(1))
		Expect(podDeletesOn(drs, 2)).To(BeEmpty())
		Expect(podDeletesOn(drs, 3)).To(BeEmpty())
		intent, ok := intentOn()
		Expect(ok).To(BeTrue())
		Expect(intent.Member).To(Equal(member(drs, 1)))

		By("two of the still-current three voters serve again: no loss, only the wait")
		fake.listErr = nil
		fake.serving[2] = true
		fake.serving[3] = true
		res = reconcile()
		Expect(res.RequeueAfter).To(BeNumerically(">", 0), "a retry is scheduled")
		// The pending window evaluates disruption against the actual
		// roster — the linearizable list's members and their advertised
		// addresses — never the one-member desired set the queued
		// scale-down converges on: a serving majority of the not-yet-
		// shrunk roster is not a loss. The pass reports the wait; it
		// writes no fresh healthy verdict of its own.
		held := liveOn()
		drifting = meta.FindStatusCondition(held.Status.Conditions, conditionDriftRolling)
		Expect(drifting).NotTo(BeNil())
		Expect(drifting.Status).To(Equal(metav1.ConditionTrue))
		Expect(drifting.Message).To(ContainSubstring(member(drs, 1)))
		intact := meta.FindStatusCondition(held.Status.Conditions, etcdclusterv1alpha1.ConditionQuorumLost)
		Expect(intact).NotTo(BeNil())
		Expect(intact.Status).To(Equal(metav1.ConditionFalse),
			"a serving majority of the actual roster is not a loss")
		Expect(fake.removed).To(BeEmpty(), "still no MemberRemove while the return is unproven")
		Expect(podsOn(drs, 2)).To(HaveLen(1))
		Expect(podsOn(drs, 3)).To(HaveLen(1))
		Expect(podDeletesOn(drs, 2)).To(BeEmpty())
		Expect(podDeletesOn(drs, 3)).To(BeEmpty())
		intent, ok = intentOn()
		Expect(ok).To(BeTrue())
		Expect(intent.Member).To(Equal(member(drs, 1)))

		By("the member returns proven: the shrink proceeds on the same pass")
		memberBack(drs, 1, false)
		fake.serving[1] = true
		res = reconcile()
		Expect(res.RequeueAfter).To(BeNumerically(">", 0), "the pass schedules its next step")
		Expect(fake.removed).To(Equal([]uint64{2, 3}), "the retired voters leave raft only after the proof")
		Expect(fake.moved).To(Equal([]uint64{1}), "the leadership moved off the retiring leader before its removal")
		Expect(podDeletesOn(drs, 2)).To(BeEmpty(), "the shrink removes voters, never deletes pods")
		Expect(podDeletesOn(drs, 3)).To(BeEmpty())
		// Recovery reporting: the wait and the loss verdict both clear on
		// the pass that proved the return.
		recovered := liveOn()
		drifting = meta.FindStatusCondition(recovered.Status.Conditions, conditionDriftRolling)
		Expect(drifting).NotTo(BeNil())
		Expect(drifting.Status).To(Equal(metav1.ConditionFalse))
		Expect(drifting.Reason).To(Equal("Completed"))
		healthy := meta.FindStatusCondition(recovered.Status.Conditions, conditionQuorumHealthy)
		Expect(healthy).NotTo(BeNil())
		Expect(healthy.Status).To(Equal(metav1.ConditionTrue))
	})

	It("drift interlock: the committed retry waits for a live nondeparting majority", func() {
		const drq = "drq"
		rr, fake := newOuterDriftQuorum(drq, 2, 1, 2, 3) // member 2 leads; every voter serves
		reconcile, liveOn := outerHelpers(rr, drq)

		// The crash window: the restart is committed but its delete never
		// landed — the original pod still stands, owned, nonterminating.
		intent := &driftIntent{
			DataPlane: plane(drq, 1), Namespace: planeNS(fixtureNamespace, drq),
			Member: member(drq, 1), MemberUID: string(uid(drq, 1)),
			PodName: podName(drq, 1), PodUID: string(podUID(drq, 1, 0)),
			ClusterID: fakeClusterID, RaftID: 1,
		}
		raw, err := json.Marshal(intent)
		Expect(err).NotTo(HaveOccurred())
		live := liveOn()
		live.Annotations = map[string]string{driftIntentAnnotation: string(raw)}
		Expect(rr.Update(ctx, live)).To(Succeed())

		By("another voting peer is unreachable; the leader and the target still serve the member list")
		fake.serving[3] = false
		reconcile()

		// Deleting the target now would leave the quorum one serving
		// voter: the restart's own gate must wait for the majority that
		// is NOT departing.
		Expect(podsOn(drq, 1)).To(HaveLen(1),
			"RETRY_SURVIVOR_GUARD: the still-serving follower's pod was deleted while a voting peer was unreachable")
		Expect(podDeletesOn(drq, 1)).To(BeEmpty(),
			"the same-UID retry must not run without the live nondeparting majority")
		Expect(fake.removed).To(BeEmpty(), "no membership mutation while the return is unproven")
		kept, ok, perr := parseDriftIntent(liveOn())
		Expect(perr).NotTo(HaveOccurred())
		Expect(ok).To(BeTrue(), "the pending intent stands unchanged")
		Expect(equalDriftIntents(kept, intent)).To(BeTrue())

		By("the peer is back: the retry deletes exactly the recorded pod")
		fake.serving[3] = true
		res := reconcile()
		Expect(res.RequeueAfter).To(BeNumerically(">", 0), "a retry is scheduled")
		Expect(podsOn(drq, 1)).To(BeEmpty(), "the committed retry ran once the majority was live")
		Expect(podDeletesOn(drq, 1)).To(Equal([]podDelete{
			{name: podName(drq, 1), uid: string(podUID(drq, 1, 0))},
		}), "the retry deleted the recorded pod under its UID precondition")
		_, ok, perr = parseDriftIntent(liveOn())
		Expect(perr).NotTo(HaveOccurred())
		Expect(ok).To(BeTrue(), "the intent stands until the return is proven")
	})

	It("drift interlock: the rollback watchdog waits out a pending drift restart", func() {
		const drw = "drw"
		rr, fake := newOuterDriftQuorum(drw, 2, 1, 2, 3) // member 2 leads; every voter serves
		reconcile, liveOn := outerHelpers(rr, drw)
		// The watchdog's bounded successor waits stay bounded in the spec.
		rr.updatePortTimeout = 10 * time.Millisecond

		// A roll is due — the applied image is behind the declaration —
		// so the pre-gate watchdog is armed.
		live := liveOn()
		live.Spec.Image = driftOtherImage
		Expect(rr.Update(ctx, live)).To(Succeed())

		// stallSuccessor turns member 2 into the watchdog's exact
		// target: replaced-from lineage, retargeted onto the spec image,
		// its creation stamp past the step deadline, still reporting the
		// applied image — every predicate of the destructive branch.
		stallSuccessor := func() {
			m := memberAt(drw, 2)
			m.Annotations = map[string]string{memberv1alpha1.AnnotationReplacedFrom: "drw-predecessor-uid"}
			m.Spec.Image = driftOtherImage
			m.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Hour))
			Expect(remote[stsName(drw, 2)].(*planeClient).Update(ctx, m)).To(Succeed())
		}
		stallSuccessor()

		By("absent any pending restart, the watchdog does roll the stalled successor back")
		_, _ = rr.Reconcile(ctx, ctrl.Request{NamespacedName: quorumKey(drw)})
		Expect(memberAt(drw, 2).Spec.Image).To(Equal(fixtureImage),
			"the stalled successor is eligible: without a pending restart the watchdog rolls it back")
		expectEvent("MemberRolledBack")

		By("voter A's drift restart is pending and A is away")
		stallSuccessor()
		bBefore := memberAt(drw, 2)
		intent := &driftIntent{
			DataPlane: plane(drw, 1), Namespace: planeNS(fixtureNamespace, drw),
			Member: member(drw, 1), MemberUID: string(uid(drw, 1)),
			PodName: podName(drw, 1), PodUID: string(podUID(drw, 1, 0)),
			ClusterID: fakeClusterID, RaftID: 1,
		}
		raw, err := json.Marshal(intent)
		Expect(err).NotTo(HaveOccurred())
		live = liveOn()
		live.Annotations = map[string]string{driftIntentAnnotation: string(raw)}
		Expect(rr.Update(ctx, live)).To(Succeed())
		pcA := remote[stsName(drw, 1)].(*planeClient)
		var podA corev1.Pod
		Expect(pcA.Get(ctx, client.ObjectKey{
			Namespace: planeNS(fixtureNamespace, drw), Name: podName(drw, 1),
		}, &podA)).To(Succeed())
		Expect(pcA.Client.Delete(ctx, &podA)).To(Succeed())
		memberAway(drw, 1)

		By("the watchdog leaves the other Member alone while A is away")
		_, _ = rr.Reconcile(ctx, ctrl.Request{NamespacedName: quorumKey(drw)})
		var b memberv1alpha1.Member
		Expect(remote[stsName(drw, 2)].(*planeClient).Get(ctx, client.ObjectKey{
			Namespace: planeNS(fixtureNamespace, drw), Name: member(drw, 2),
		}, &b)).To(Succeed())
		Expect(string(b.UID)).To(Equal(string(bBefore.UID)),
			"WATCHDOG_DRIFT_GUARD: the other Member was deleted and replaced while the drift restart was pending")
		Expect(b.Spec.Image).To(Equal(driftOtherImage),
			"WATCHDOG_DRIFT_GUARD: the other Member was rolled back while the drift restart was pending")
		Expect(b.Spec.RetainData).To(BeFalse(),
			"WATCHDOG_DRIFT_GUARD: the rollback latched retention on the other Member while the drift restart was pending")
		Expect(fake.removed).To(BeEmpty())
		kept, ok, perr := parseDriftIntent(liveOn())
		Expect(perr).NotTo(HaveOccurred())
		Expect(ok).To(BeTrue())
		Expect(equalDriftIntents(kept, intent)).To(BeTrue())

		By("once A's return is proven, the watchdog proceeds")
		memberBack(drw, 1, false)
		reconcile() // proves A's return; the watchdog held B for this pass
		Expect(memberAt(drw, 2).Spec.Image).To(Equal(driftOtherImage),
			"the watchdog waits out the pass that proves the return")
		_, _ = rr.Reconcile(ctx, ctrl.Request{NamespacedName: quorumKey(drw)})
		Expect(memberAt(drw, 2).Spec.Image).To(Equal(fixtureImage),
			"with the restart resolved the watchdog rolls the stalled successor back")
	})

	It("drift interlock: a false loss clears on the recovered retired voters, the shrink waits for the verified target", func() {
		const drl = "drl"
		rr, fake := newOuterDriftQuorum(drl, 2, 1, 2, 3) // member 2 leads; every voter serves
		factory, dials := newDialProbeFactory(fake)
		rr.healthProbeFor = factory
		reconcile, liveOn := outerHelpers(rr, drl)

		By("the first pass restarts the retained voter 1, and the user asks for one member")
		reconcile()
		Expect(podsOn(drl, 1)).To(BeEmpty())
		memberAway(drl, 1)
		fake.serving = map[uint64]bool{}
		live := liveOn()
		live.Spec.Members = 1
		Expect(rr.Update(ctx, live)).To(Succeed())

		By("a complete outage is a true majority loss: reported, gated")
		res := reconcile()
		Expect(res.RequeueAfter).To(BeNumerically(">", 0), "a retry is scheduled")
		lostPass := liveOn()
		lost := meta.FindStatusCondition(lostPass.Status.Conditions, etcdclusterv1alpha1.ConditionQuorumLost)
		Expect(lost).NotTo(BeNil())
		Expect(lost.Status).To(Equal(metav1.ConditionTrue), "an unavailable majority is reported to the runbook")
		unhealthy := meta.FindStatusCondition(lostPass.Status.Conditions, conditionQuorumHealthy)
		Expect(unhealthy).NotTo(BeNil())
		Expect(unhealthy.Status).To(Equal(metav1.ConditionFalse))
		Expect(unhealthy.Reason).To(Equal("QuorumLost"))
		Expect(fake.removed).To(BeEmpty(), "no MemberRemove while the return is unproven, loss or not")
		Expect(podDeletesOn(drl, 2)).To(BeEmpty())
		Expect(podDeletesOn(drl, 3)).To(BeEmpty())
		intent, ok, perr := parseDriftIntent(liveOn())
		Expect(perr).NotTo(HaveOccurred())
		Expect(ok).To(BeTrue())
		Expect(intent.Member).To(Equal(member(drl, 1)))

		By("a fresh controller; one recovered retiree alone is still no majority")
		rr = freshDriftController(rr)
		reconcile, liveOn = outerHelpers(rr, drl)
		fake.serving[2] = true
		res = reconcile()
		Expect(res.RequeueAfter).To(BeNumerically(">", 0), "a retry is scheduled")
		insufficient := meta.FindStatusCondition(liveOn().Status.Conditions, etcdclusterv1alpha1.ConditionQuorumLost)
		Expect(insufficient).NotTo(BeNil())
		Expect(insufficient.Status).To(Equal(metav1.ConditionTrue),
			"one voter of three cannot commit: the loss verdict stands")
		Expect(fake.removed).To(BeEmpty())
		Expect(podDeletesOn(drl, 2)).To(BeEmpty())
		Expect(podDeletesOn(drl, 3)).To(BeEmpty())

		By("both retired voters recover while the target stays down: the loss is false and must clear")
		fake.serving[3] = true
		res = reconcile()
		Expect(res.RequeueAfter).To(BeNumerically(">", 0), "a retry is scheduled")
		intact := meta.FindStatusCondition(liveOn().Status.Conditions, etcdclusterv1alpha1.ConditionQuorumLost)
		Expect(intact).NotTo(BeNil())
		Expect(intact.Status).To(Equal(metav1.ConditionFalse),
			"RESTORED_ENDPOINTS_GUARD: the loss verdict did not clear when two actual voters recovered")
		// The client the pass built must dial the recovered voters'
		// addresses — a probe configured with the silent target alone
		// cannot see the serving majority.
		lastDial := dials()[len(dials())-1]
		Expect(lastDial).To(ContainElements(clientEp(2), clientEp(3)),
			"the health probe must be configured with the recovered voters' addresses")
		Expect(fake.removed).To(BeEmpty(), "still no MemberRemove while the return is unproven")
		Expect(podDeletesOn(drl, 2)).To(BeEmpty())
		Expect(podDeletesOn(drl, 3)).To(BeEmpty())
		intent, ok, perr = parseDriftIntent(liveOn())
		Expect(perr).NotTo(HaveOccurred())
		Expect(ok).To(BeTrue())
		Expect(intent.Member).To(Equal(member(drl, 1)))

		By("only after the target is verified does the shrink run")
		memberBack(drl, 1, false)
		fake.serving[1] = true
		res = reconcile()
		Expect(res.RequeueAfter).To(BeNumerically(">", 0), "the pass schedules its next step")
		Expect(fake.removed).To(Equal([]uint64{2, 3}), "the retirees leave raft only after the target is verified")
		Expect(fake.moved).To(Equal([]uint64{1}), "the leadership moved off the retiring leader before its removal")
		Expect(podDeletesOn(drl, 2)).To(BeEmpty(), "the shrink removes voters, never deletes pods")
		Expect(podDeletesOn(drl, 3)).To(BeEmpty())
		_, ok, perr = parseDriftIntent(liveOn())
		Expect(perr).NotTo(HaveOccurred())
		Expect(ok).To(BeFalse(), "the restart is resolved before the shrink")
	})

	It("drift interlock: a retiree the held passes dropped from current proves the shrink only while its record holds it", func() {
		const drm = "drm"
		rr, fake := newOuterDriftQuorum(drm, 2, 1, 2, 3) // member 2 leads; every voter serves
		reconcile, liveOn := outerHelpers(rr, drm)

		By("the first pass restarts the follower member 1, and the user asks for one member while the majority is lost")
		reconcile()
		Expect(podsOn(drm, 1)).To(BeEmpty())
		memberAway(drm, 1)
		fake.serving = map[uint64]bool{}
		fake.listErr = errors.New("etcdserver: no quorum")
		live := liveOn()
		live.Spec.Members = 1
		Expect(rr.Update(ctx, live)).To(Succeed())

		By("the held pass persists the observed placement: the retirees leave current while they are still voters")
		reconcile()
		// The observation the shrink must survive: status.placement.current
		// lists settled members only, and the pending restart skipped the
		// membership engine, so the retirees are gone from current — and
		// from the next pass's placements — while raft still lists them.
		Expect(currentMemberNames(liveOn())).To(Equal([]string{member(drm, 1)}))
		Expect(fake.members).To(HaveLen(3), "the skipped engine removed nobody")
		Expect(fake.removed).To(BeEmpty())

		By("two of the still-current three voters serve again: only the wait")
		fake.listErr = nil
		fake.serving[2] = true
		fake.serving[3] = true
		reconcile()
		Expect(fake.removed).To(BeEmpty())

		By("retiree 3's Member is gone from its plane, though it still answers: its answer proves nothing")
		Expect(remote[stsName(drm, 3)].Delete(ctx, memberAt(drm, 3))).To(Succeed())
		memberBack(drm, 1, false)
		fake.serving[1] = true
		res := reconcile()
		Expect(res.RequeueAfter).To(BeNumerically(">", 0), "the held removal requeues through the backoff")
		_, ok, perr := parseDriftIntent(liveOn())
		Expect(perr).NotTo(HaveOccurred())
		Expect(ok).To(BeFalse(), "the return was proven and released")
		Expect(fake.removed).To(BeEmpty(),
			"removing member 2 leaves {1, 3}; with no record holding 3 only one of the two answers counts")
		Expect(fake.moved).To(BeEmpty(), "the leadership never moves for a removal the evidence holds")
		scaling := meta.FindStatusCondition(liveOn().Status.Conditions, conditionScaling)
		Expect(scaling).NotTo(BeNil())
		Expect(scaling.Status).To(Equal(metav1.ConditionTrue))
		Expect(scaling.Reason).To(Equal(reasonAwaitingHealthyQuorum))
		Expect(scaling.Message).To(ContainSubstring("answered distinctly"))
		Expect(podDeletesOn(drm, 2)).To(BeEmpty())
		Expect(podDeletesOn(drm, 3)).To(BeEmpty())

		By("the record holds retiree 3 again: the next pass removes both retirees, one proven step at a time")
		Expect(remote[stsName(drm, 3)].Create(ctx, staleMember(drm, 3, true))).To(Succeed())
		rr.membershipBackoff.reset(clusterKey(liveOn())) // the backoff's wait has elapsed
		reconcile()
		Expect(fake.removed).To(Equal([]uint64{2, 3}),
			"step one is proven by 1 and the remembered 3; step two by 1, its own majority")
		Expect(fake.moved).To(Equal([]uint64{1}), "the leadership moved off the retiring leader before its removal")
		Expect(podDeletesOn(drm, 2)).To(BeEmpty(), "the shrink removes voters, never deletes pods")
		Expect(podDeletesOn(drm, 3)).To(BeEmpty())
		Expect(podDeletesOn(drm, 1)).To(Equal([]podDelete{
			{name: podName(drm, 1), uid: string(podUID(drm, 1, 0))},
		}), "the retained voter's pod was deleted only by its own committed restart")
		Expect(podsOn(drm, 1)).To(HaveLen(1), "the retained voter keeps serving")
	})

	It("never touches a same-name recreated EtcdCluster's record", func() {
		threeStalePlanes(driftQuorum)
		intent := &driftIntent{
			DataPlane: plane(driftQuorum, 1), Namespace: planeNS(fixtureNamespace, driftQuorum),
			Member: member(driftQuorum, 1), MemberUID: string(uid(driftQuorum, 1)),
			PodName: podName(driftQuorum, 1), PodUID: string(podUID(driftQuorum, 1, 0)),
			ClusterID: fakeClusterID, RaftID: 1,
		}
		oldQ := liveCluster(driftQuorum)
		committed, err := r.commitDriftIntent(ctx, oldQ, intent)
		Expect(err).NotTo(HaveOccurred())
		Expect(committed).To(BeTrue())

		By("the cluster is deleted and recreated under the same name, with another UID")
		Expect(k8sClient.Delete(ctx, oldQ)).To(Succeed())
		Eventually(func() bool {
			var probe etcdclusterv1alpha1.EtcdCluster
			return apierrors.IsNotFound(k8sClient.Get(ctx, quorumKey(driftQuorum), &probe))
		}).Should(BeTrue())
		recreated := newCluster(driftQuorum, 3)
		recreated.UID = types.UID(driftQuorum + "-uid-recreated")
		Expect(k8sClient.Create(ctx, recreated)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, recreated) })

		By("the stale pass's claim and release against the OLD object are both refused")
		other := &driftIntent{
			DataPlane: plane(driftQuorum, 2), Namespace: planeNS(fixtureNamespace, driftQuorum),
			Member: member(driftQuorum, 2), MemberUID: string(uid(driftQuorum, 2)),
			PodName: podName(driftQuorum, 2), PodUID: string(podUID(driftQuorum, 2, 0)),
			ClusterID: fakeClusterID, RaftID: 2,
		}
		committed, err = r.commitDriftIntent(ctx, oldQ, other)
		Expect(err).NotTo(HaveOccurred())
		Expect(committed).To(BeFalse(), "a same-name recreated cluster is not the old one")
		released, rerr := r.releaseDriftIntent(ctx, oldQ, intent)
		Expect(rerr).NotTo(HaveOccurred())
		Expect(released).To(BeFalse())

		By("the recreated cluster carries no record: its own passes are free")
		fresh, ok, perr := parseDriftIntent(liveCluster(driftQuorum))
		Expect(perr).NotTo(HaveOccurred())
		Expect(ok).To(BeFalse())
		Expect(fresh).To(BeNil())
	})

	It("never claims a Conflict or NotFound delete as the restart's success", func() {
		q := newCluster(driftQuorum, 3)
		intent := &driftIntent{
			DataPlane: plane(driftQuorum, 1), Namespace: planeNS(fixtureNamespace, driftQuorum),
			Member: member(driftQuorum, 1), MemberUID: string(uid(driftQuorum, 1)),
			PodName: podName(driftQuorum, 1), PodUID: string(podUID(driftQuorum, 1, 0)),
			ClusterID: fakeClusterID, RaftID: 1,
		}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Namespace: planeNS(fixtureNamespace, driftQuorum), Name: podName(driftQuorum, 1),
			UID: podUID(driftQuorum, 1, 0),
		}}

		By("a NotFound delete is not a success")
		Expect(r.retryCommittedDelete(ctx, &deleteRefuser{
			err: apierrors.NewNotFound(corev1.Resource("pods"), pod.Name),
		}, q, intent, pod)).To(Succeed())
		expectNoEvent("MemberDriftRestart")

		By("a Conflict delete is not a success either")
		Expect(r.retryCommittedDelete(ctx, &deleteRefuser{
			err: apierrors.NewConflict(corev1.Resource("pods"), pod.Name, errors.New("the pod was replaced")),
		}, q, intent, pod)).To(Succeed())
		expectNoEvent("MemberDriftRestart")

		By("a successful delete is")
		Expect(r.retryCommittedDelete(ctx, &deleteRefuser{}, q, intent, pod)).To(Succeed())
		expectEvent("MemberDriftRestart")
	})

	It("holds a version roll due behind a pending drift restart, never leapfrogging it", func() {
		threeStalePlanes(driftQuorum)

		By("the drift roll restarts member 1")
		_, res, err := runDrift(driftQuorum, driftProbe(driftQuorum, 2))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(podsOn(driftQuorum, 1)).To(BeEmpty())

		By("a version roll becomes due while member 1 is away")
		memberAway(driftQuorum, 1)
		live := liveCluster(driftQuorum)
		live.Status.AppliedImage = driftOtherImage
		Expect(k8sClient.Status().Update(ctx, live)).To(Succeed())

		By("the update phase holds the roll and still lets the pass reach the drift phase")
		actionsBefore := map[int][]string{}
		for i := 1; i <= 3; i++ {
			actionsBefore[i] = remote[stsName(driftQuorum, i)].(*planeClient).actions
		}
		q := liveCluster(driftQuorum)
		ps, err := r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		st := buildStatus(driftQuorum)
		res, err = r.reconcileUpdate(ctx, q, ps, st)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}), "the held roll requeues nothing: the same pass still resolves the intent")
		for i := 1; i <= 3; i++ {
			Expect(remote[stsName(driftQuorum, i)].(*planeClient).actions).To(Equal(actionsBefore[i]),
				"no roll step, no canary: the roll did not start beside the restart")
		}

		By("the drift phase reports the pending restart and restarts nothing else")
		_, res, err = runDrift(driftQuorum, driftProbe(driftQuorum, 2))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(podsOn(driftQuorum, 2)).To(HaveLen(1))
		Expect(podsOn(driftQuorum, 3)).To(HaveLen(1))
		cond := driftCond(driftQuorum)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
		Expect(cond.Message).To(ContainSubstring(member(driftQuorum, 1)))

		By("once the member is proven back, the roll owns the pass and coalesces the remaining drift")
		memberBack(driftQuorum, 1, false)
		_, res, err = runDrift(driftQuorum, driftProbe(driftQuorum, 2))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}), "the drift roll yields to the version roll")
		cond = driftCond(driftQuorum)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal(reasonDriftHeldForRoll))
		Expect(podsOn(driftQuorum, 2)).To(HaveLen(1), "no drift restart beside the roll")
		Expect(podsOn(driftQuorum, 3)).To(HaveLen(1))
		_, ok := driftIntentOf(driftQuorum)
		Expect(ok).To(BeFalse(), "the restart was resolved before the roll took over")
	})

	It("reports the pending drift restart during the return window, not an unhealthy quorum", func() {
		threeStalePlanes(driftQuorum)

		By("the drift roll restarts member 1 and the pre-restart pass had the quorum healthy")
		_, res, err := runDrift(driftQuorum, driftProbe(driftQuorum, 2))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		live := liveCluster(driftQuorum)
		live.Status.Conditions = append(live.Status.Conditions, metav1.Condition{
			Type: conditionQuorumHealthy, Status: metav1.ConditionTrue, Reason: "Healthy",
			Message: "Quorum of 3 members healthy with leader", LastTransitionTime: metav1.Now(),
		})
		Expect(k8sClient.Status().Update(ctx, live)).To(Succeed())
		memberAway(driftQuorum, 1)

		By("the serving majority answers: the pass reports the wait, not an unhealthy quorum")
		q := liveCluster(driftQuorum)
		r.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
			return driftProbeServing(driftQuorum, 2, 2, 3), nil
		}
		ps, err := r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		health := r.observeHealth(ctx, q, ps)
		res, err = r.reconcilePostHealth(ctx, q, ps, &health, false, true, false)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(requeuePKI))
		after := liveCluster(driftQuorum)
		drifting := meta.FindStatusCondition(after.Status.Conditions, conditionDriftRolling)
		Expect(drifting).NotTo(BeNil())
		Expect(drifting.Status).To(Equal(metav1.ConditionTrue))
		Expect(drifting.Message).To(ContainSubstring(member(driftQuorum, 1)))
		qh := meta.FindStatusCondition(after.Status.Conditions, conditionQuorumHealthy)
		Expect(qh).NotTo(BeNil())
		Expect(qh.Status).To(Equal(metav1.ConditionTrue),
			"no fresh proof for the restarting member is not an established loss")
		Expect(qh.Reason).To(Equal("Healthy"), "the Unhealthy verdict is not written across the restart window")

		By("an actual loss is still reported: no majority answers, no leader anywhere")
		r.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
			return driftProbeServing(driftQuorum, 0, 3), nil
		}
		q = liveCluster(driftQuorum)
		ps, err = r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		health = r.observeHealth(ctx, q, ps)
		res, err = r.reconcilePostHealth(ctx, q, ps, &health, false, true, false)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(requeueSteady))
		after = liveCluster(driftQuorum)
		qh = meta.FindStatusCondition(after.Status.Conditions, conditionQuorumHealthy)
		Expect(qh).NotTo(BeNil())
		Expect(qh.Status).To(Equal(metav1.ConditionFalse), "a lost majority is an established loss")
		Expect(qh.Reason).To(Equal("QuorumLost"))
	})

	It("reports an unhealthy quorum during pending drift when all Members are ready", func() {
		threeStalePlanes(driftQuorum)

		_, _, err := runDrift(driftQuorum, driftProbe(driftQuorum, 2))
		Expect(err).NotTo(HaveOccurred())
		_, pending := driftIntentOf(driftQuorum)
		Expect(pending).To(BeTrue())
		live := liveCluster(driftQuorum)
		meta.SetStatusCondition(&live.Status.Conditions, metav1.Condition{
			Type: conditionQuorumHealthy, Status: metav1.ConditionTrue, Reason: testHealthHealthy,
			Message: "The previous pass observed a healthy quorum",
		})
		Expect(k8sClient.Status().Update(ctx, live)).To(Succeed())
		memberBack(driftQuorum, 1, false)

		r.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
			return driftProbeServing(driftQuorum, 2, 2, 3), nil
		}
		q := liveCluster(driftQuorum)
		ps, err := r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		health := r.observeHealth(ctx, q, ps)
		Expect(health.allReady).To(BeTrue())
		Expect(health.snap.Healthy).To(BeFalse())
		Expect(health.snap.HasLeader).To(BeTrue())

		res, err := r.reconcilePostHealth(ctx, q, ps, &health, false, true, false)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(requeuePKI))
		after := liveCluster(driftQuorum)
		qh := meta.FindStatusCondition(after.Status.Conditions, conditionQuorumHealthy)
		Expect(qh).NotTo(BeNil())
		Expect(qh.Status).To(Equal(metav1.ConditionFalse))
		Expect(qh.Reason).To(Equal("Unhealthy"))
		_, pending = driftIntentOf(driftQuorum)
		Expect(pending).To(BeTrue())
	})

	It("lands the template through the member operator's pod recreation, never fighting it", func() {
		threeStalePlanes(driftQuorum)

		By("control's whole interaction is one pod deletion, under its UID precondition")
		_, _, err := runDrift(driftQuorum, driftProbe(driftQuorum, 3))
		Expect(err).NotTo(HaveOccurred())
		Expect(podsOn(driftQuorum, 1)).To(BeEmpty())
		pc := remote[stsName(driftQuorum, 1)].(*planeClient)
		Expect(pc.actions).To(Equal([]string{actDelete}), "no Member create, patch or delete: only the pod")
		Expect(podDeletesOn(driftQuorum, 1)).To(Equal([]podDelete{
			{name: podName(driftQuorum, 1), uid: string(podUID(driftQuorum, 1, 0))},
		}))

		By("the member operator recreates the missing pod from the current template and clears its own report")
		memberBack(driftQuorum, 1, false)
		m := memberAt(driftQuorum, 1)
		Expect(m.UID).To(Equal(uid(driftQuorum, 1)), "the SAME Member: raft id, claim and Service unchanged")
		Expect(meta.FindStatusCondition(m.Status.Conditions, conditionPodTemplateStale)).To(BeNil(),
			"the recreated pod matches the rendered template: the report clears, no error condition appears")
		Expect(m.Status.PodName).To(Equal(podName(driftQuorum, 1)))
		Expect(podsOn(driftQuorum, 1)).To(HaveLen(1), "the pod is back")
	})

	It("holds while a version roll is in flight, never double-restarting", func() {
		threeStalePlanes(driftQuorum)
		// A roll is due: the applied image differs from the declaration.
		live := liveCluster(driftQuorum)
		live.Status.AppliedImage = driftOtherImage
		Expect(k8sClient.Status().Update(ctx, live)).To(Succeed())

		_, res, err := runDrift(driftQuorum, driftProbe(driftQuorum, 3))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}), "the hold needs no requeue: the version roll drives the cadence")
		for i := 1; i <= 3; i++ {
			Expect(podsOn(driftQuorum, i)).To(HaveLen(1), "no drift restart runs beside a version roll")
		}
		cond := driftCond(driftQuorum)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal(reasonDriftHeldForRoll))
	})

	It("reports drift an unhealthy quorum holds, and restarts nothing", func() {
		threeStalePlanes(driftQuorum)
		q := liveCluster(driftQuorum)
		ps, err := r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred())

		st := buildStatus(driftQuorum)
		r.reportHeldDrift(ctx, q, ps, st)

		cond := meta.FindStatusCondition(st.Conditions, conditionDriftRolling)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal(reasonQuorumUnhealthy))
		expectEvent(reasonQuorumUnhealthy)
		for i := 1; i <= 3; i++ {
			Expect(podsOn(driftQuorum, i)).To(HaveLen(1), "an unhealthy quorum is never restarted out of")
		}
	})

	It("restarts a single-member quorum directly and proves its return", func() {
		q := newCluster(driftQuorumOne, 1)
		newPlaneFor(q, 1, staleMember(driftQuorumOne, 1, true), memberPod(driftQuorumOne, 1, 0))
		persistCluster(q)
		g := &gateProbe{fakeCluster: &fakeCluster{}, statuses: map[string]*clientv3.StatusResponse{}}
		m := voter(1, member(driftQuorumOne, 1), peerURL(1))
		m.ClientURLs = []string{clientEp(1)}
		g.members = append(g.members, m)
		g.statuses[clientEp(1)] = voterStatus(1, 1)

		_, res, err := runDrift(driftQuorumOne, g)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(podsOn(driftQuorumOne, 1)).To(BeEmpty(), "nothing to sequence: the only member restarts directly")
		cond := driftCond(driftQuorumOne)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
		expectEvent("MemberDriftRestart")
		intent, ok := driftIntentOf(driftQuorumOne)
		Expect(ok).To(BeTrue())
		Expect(intent.Member).To(Equal(member(driftQuorumOne, 1)))

		By("the lone voter returns: the restart is proven and the roll completes")
		memberBack(driftQuorumOne, 1, false)
		_, res, err = runDrift(driftQuorumOne, g)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))
		cond = driftCond(driftQuorumOne)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("Completed"))
		_, ok = driftIntentOf(driftQuorumOne)
		Expect(ok).To(BeFalse())
	})

	It("rolls quorums in parallel, serially within one", func() {
		threeStalePlanes(driftQuorum)
		threeStalePlanes(driftQuorumAlt)

		By("each quorum restarts its own first member")
		_, res, err := runDrift(driftQuorum, driftProbe(driftQuorum, 3))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(podsOn(driftQuorum, 1)).To(BeEmpty())
		_, res, err = runDrift(driftQuorumAlt, driftProbe(driftQuorumAlt, 3))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(podsOn(driftQuorumAlt, 1)).To(BeEmpty(), "the other quorum's pending restart blocks nothing here")

		By("within one quorum no second restart starts while the first is pending")
		memberAway(driftQuorum, 1)
		_, res, err = runDrift(driftQuorum, driftProbe(driftQuorum, 3))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(podsOn(driftQuorum, 2)).To(HaveLen(1))
		Expect(podsOn(driftQuorum, 3)).To(HaveLen(1))
	})

	It("backs off a member that returns from its drift restart still stale", func() {
		// A backoff curve the test can see: the first still-stale return
		// holds the member for an hour.
		r.drift.limiter = workqueue.NewTypedItemExponentialFailureRateLimiter[string](time.Hour, 2*time.Hour)
		threeStalePlanes(driftQuorum)

		By("the first restart runs")
		_, _, err := runDrift(driftQuorum, driftProbe(driftQuorum, 3))
		Expect(err).NotTo(HaveOccurred())
		Expect(podsOn(driftQuorum, 1)).To(BeEmpty())

		By("the member returns still stale: it is not restarted again, the next member proceeds")
		memberBack(driftQuorum, 1, true)
		_, res, err := runDrift(driftQuorum, driftProbe(driftQuorum, 3))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(podsOn(driftQuorum, 1)).To(HaveLen(1), "the still-stale member is held by its backoff, not looped on")
		Expect(podsOn(driftQuorum, 2)).To(BeEmpty(), "the roll proceeds with the next member")
		expectEvent(reasonDriftRestartBacked)

		By("once the backoff elapses, a later pass retries the member")
		memberBack(driftQuorum, 2, false)
		r.drift.mu.Lock()
		for k := range r.drift.notBefore {
			r.drift.notBefore[k] = time.Now().Add(-time.Minute)
		}
		r.drift.mu.Unlock()
		_, res, err = runDrift(driftQuorum, driftProbe(driftQuorum, 3))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(podsOn(driftQuorum, 1)).To(BeEmpty(), "the backed-off member is retried on a later pass")
	})

	It("never deletes a pod the Member does not own", func() {
		threeStalePlanes(driftQuorum)

		By("member 1's pod loses its owner reference")
		pc := remote[stsName(driftQuorum, 1)].(*planeClient)
		var pod corev1.Pod
		Expect(pc.Get(ctx, client.ObjectKey{
			Namespace: planeNS(fixtureNamespace, driftQuorum), Name: podName(driftQuorum, 1),
		}, &pod)).To(Succeed())
		pod.OwnerReferences = nil
		Expect(pc.Update(ctx, &pod)).To(Succeed())

		By("the drift roll fails closed: no deletion, a reported hold")
		_, res, err := runDrift(driftQuorum, driftProbe(driftQuorum, 2))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(podsOn(driftQuorum, 1)).To(HaveLen(1), "a pod the Member does not own is never deleted")
		Expect(podDeletesOn(driftQuorum, 1)).To(BeEmpty())
		expectEvent(reasonDriftPodNotOwned)
		cond := driftCond(driftQuorum)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
	})
})
