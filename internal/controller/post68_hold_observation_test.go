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

// Held quorum observation after #68 (#15). A pass that holds every
// disruptive operation — behind a defrag claim or its durable recovery
// hold, behind a latched pinned rollback whose new delete has no fresh
// evidence, or behind a pending drift restart whose live listing does not
// answer — still observes the quorum: QuorumLost and the survivors'
// telemetry follow what the voters answer now, a measured loss is
// published, and a recovery clears it. Nothing in any of it deletes a pod
// or a Member, changes the raft membership, rewrites a durable record,
// creates a backup Job or builds the maintenance phase's driver, and
// ambiguous evidence is never read as an authoritative loss or as
// permission to act.

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awssts"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

const (
	// heldObsRaftTerm is the raft term every answer carries unless a spec
	// splits the terms.
	heldObsRaftTerm uint64 = 7
	// heldObsForeignCluster is the raft cluster a rebuilt (or re-pointed)
	// membership answers for: never the fixture's.
	heldObsForeignCluster uint64 = 0x5eedbeefcafe0002
	// heldObsForeignLeader is a raft member ID no roster of the fixture holds.
	heldObsForeignLeader uint64 = 9
	// heldObsForwardImage is the image a forward in-place step moved member 1
	// to before its successor failed.
	heldObsForwardImage = "kind-registry:5000/etcd-payload@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

// errHeldObsListUnavailable is what the linearizable MemberList answers
// while it cannot be served: a timeout, never an empty roster.
var errHeldObsListUnavailable = errors.New("etcdserver: request timed out: the linearizable member list is unavailable")

// errHeldObsNoDriver is every maintenance driver build's answer: the specs
// count the builds, and a held pass must never reach the maintenance phase.
var errHeldObsNoDriver = errors.New("no maintenance driver can be built: the quorum is held")

// heldObsEtcd is the functional etcd fake of the held-observation specs:
// ONE live membership every probe the pass builds reads. It answers the
// way driftQuorumFake does — MemberList with the fixture's cluster header
// (failing under listErr), Status on the endpoints of serving members,
// each naming its own raft identity and the current leader — and adds the
// evidence a held pass must judge: a raft term per answering member
// (terms), a fresh raft index and store revision per epoch, so a published
// telemetry value names the pass that observed it, a learner role claimed
// by an answer (learnerAnswers), an answer for another cluster
// (answerCluster), an endpoint answering as another member (answerAs),
// and a listing answered by another cluster (listCluster). MemberRemove
// and MoveLeader are recorded.
type heldObsEtcd struct {
	*fakeCluster
	leader         uint64
	serving        map[uint64]bool
	learnerAnswers map[uint64]bool
	terms          map[uint64]uint64
	answerCluster  map[uint64]uint64
	answerAs       map[string]uint64
	listCluster    uint64
	epoch          int64
	removed        []uint64
	moved          []uint64
}

// endpointOwner is the listed member that advertises ep, nil when none.
func (f *heldObsEtcd) endpointOwner(ep string) *etcdserverpb.Member {
	for _, m := range f.members {
		if slices.Contains(m.ClientURLs, ep) {
			return m
		}
	}
	return nil
}

// servingVoters counts the listed members that serve.
func (f *heldObsEtcd) servingVoters() int {
	n := 0
	for _, m := range f.members {
		if f.serving[m.ID] {
			n++
		}
	}
	return n
}

// Status answers on the endpoint of a serving member with that member's
// raft identity (or the one answerAs names), the current leader, its raft
// term and this epoch's raft index and revision.
func (f *heldObsEtcd) Status(_ context.Context, ep string) (*clientv3.StatusResponse, error) {
	owner := f.endpointOwner(ep)
	if owner == nil {
		return nil, fmt.Errorf("endpoint %s unknown", ep)
	}
	if !f.serving[owner.ID] {
		return nil, fmt.Errorf("endpoint %s unreachable", ep)
	}
	id := owner.ID
	if as, ok := f.answerAs[ep]; ok {
		id = as
	}
	term := heldObsRaftTerm
	if t, ok := f.terms[id]; ok {
		term = t
	}
	cluster := fakeClusterID
	if c, ok := f.answerCluster[id]; ok {
		cluster = c
	}
	index := uint64(f.epoch)*100 + id
	return &clientv3.StatusResponse{
		Version: fixtureVersion, Leader: f.leader, IsLearner: f.learnerAnswers[id],
		RaftTerm: term, RaftIndex: index, RaftAppliedIndex: index,
		Header: &etcdserverpb.ResponseHeader{
			ClusterId: cluster, MemberId: id, RaftTerm: term, Revision: f.epoch*1000 + int64(id),
		},
	}, nil
}

// MemberList answers with the fixture's roster under the fixture's cluster
// header (failing under listErr) — or, under listCluster, with a listing
// another cluster answers.
func (f *heldObsEtcd) MemberList(ctx context.Context, opts ...clientv3.OpOption) (*clientv3.MemberListResponse, error) {
	if f.listCluster != 0 {
		return &clientv3.MemberListResponse{
			Header:  &etcdserverpb.ResponseHeader{ClusterId: f.listCluster},
			Members: f.members,
		}, nil
	}
	return f.fakeCluster.MemberList(ctx, opts...)
}

// MemberRemove takes the voter out of the membership and is recorded.
func (f *heldObsEtcd) MemberRemove(_ context.Context, id uint64) (*clientv3.MemberRemoveResponse, error) {
	remaining := make([]*etcdserverpb.Member, 0, len(f.members))
	for _, m := range f.members {
		if m.ID != id {
			remaining = append(remaining, m)
		}
	}
	f.removed = append(f.removed, id)
	f.members = remaining
	return &clientv3.MemberRemoveResponse{}, nil
}

// MoveLeader moves the recorded leadership and is recorded.
func (f *heldObsEtcd) MoveLeader(_ context.Context, id uint64) (*clientv3.MoveLeaderResponse, error) {
	f.moved = append(f.moved, id)
	f.leader = id
	return &clientv3.MoveLeaderResponse{}, nil
}

// heldObsPinned is the single-endpoint view the pinned-probe builder hands
// the pass: MemberList is served only through the pinned endpoint while
// its member serves; Status dials whatever endpoint it is given.
type heldObsPinned struct {
	*heldObsEtcd
	ep string
}

func (p *heldObsPinned) MemberList(ctx context.Context, opts ...clientv3.OpOption) (*clientv3.MemberListResponse, error) {
	owner := p.endpointOwner(p.ep)
	if owner == nil {
		return nil, fmt.Errorf("endpoint %s unknown", p.ep)
	}
	if !p.serving[owner.ID] {
		return nil, fmt.Errorf("endpoint %s unreachable", p.ep)
	}
	return p.heldObsEtcd.MemberList(ctx, opts...)
}

// heldObsDial is the endpoint-aware health probe: the linearizable list is
// served only through a configured, reachable endpoint while a majority of
// the roster serves (a foreign cluster answering the listing needs only
// the reachable endpoint), and Status answers on the reachable endpoints.
type heldObsDial struct {
	*heldObsEtcd
	dial []string
}

func (p *heldObsDial) MemberList(ctx context.Context, opts ...clientv3.OpOption) (*clientv3.MemberListResponse, error) {
	reachable := false
	for _, ep := range p.dial {
		if m := p.endpointOwner(ep); m != nil && p.serving[m.ID] {
			reachable = true
		}
	}
	if !reachable {
		return nil, errors.New("etcdserver: no configured endpoint is reachable")
	}
	if p.listCluster == 0 && 2*p.servingVoters() <= len(p.members) {
		return nil, errors.New("etcdserver: no reachable endpoint with a majority")
	}
	return p.heldObsEtcd.MemberList(ctx, opts...)
}

// newHeldObsDialFactory is the health-probe factory the specs inject
// through healthProbeFor: every client is configured with the exact
// endpoint set the pass computed — recorded — and answers through
// heldObsDial.
func newHeldObsDialFactory(f *heldObsEtcd) (func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
	[]string) (quorumProbe, error), func() [][]string) {

	var dials [][]string
	factory := func(_ context.Context, _ *etcdclusterv1alpha1.EtcdCluster, endpoints []string) (quorumProbe, error) {
		dials = append(dials, append([]string{}, endpoints...))
		return &heldObsDial{heldObsEtcd: f, dial: append([]string{}, endpoints...)}, nil
	}
	return factory, func() [][]string { return dials }
}

var (
	_ quorumProbe = (*heldObsEtcd)(nil)
	_ quorumProbe = (*heldObsPinned)(nil)
	_ quorumProbe = (*heldObsDial)(nil)
	_ leaderMover = (*heldObsEtcd)(nil)
)

// heldObsFixture is one whole-Reconcile quorum of the held-observation
// specs: the management cluster as a fake running the production gate
// order, three planes behind their API boundaries (pendingHealthPlane,
// which records every Pod and Member delete and every Member create), ONE
// functional etcd membership every probe reads, and the counted
// maintenance driver builds — the gate's own recovery probe (no
// placements) apart from the maintenance phase's (with them).
type heldObsFixture struct {
	mgmt        client.Client
	scheme      *runtime.Scheme
	etcd        *heldObsEtcd
	health      func(context.Context, *etcdclusterv1alpha1.EtcdCluster, []string) (quorumProbe, error)
	dials       func() [][]string
	planes      map[int]*planeClient
	edges       map[int]*pendingHealthPlane
	gateBuilds  int
	phaseBuilds int
}

var _ = Describe("post68 held quorum observation", func() {
	ctx := context.Background()

	const (
		hoClientPort = int32(30101)
		hoPeerPort   = int32(30102)
		hoReady      = "Ready"
		hoTemplate   = "TemplateChanged"
	)

	clock := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)

	plane := func(quorum string, i int) string { return fmt.Sprintf("%s-dp%d", quorum, i) }
	stsName := func(quorum string, i int) string { return "eqo-" + plane(quorum, i) }
	node := func(i int) string { return fmt.Sprintf("hn%d", i) }
	ip := func(i int) string { return fmt.Sprintf("10.16.0.%d", i) }
	clientEp := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), hoClientPort) }
	peerURL := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), hoPeerPort) }
	member := func(quorum string, i int) string { return memberName(quorum, plane(quorum, i)) }
	uid := func(quorum string, i int) types.UID { return types.UID(fmt.Sprintf("ho-uid-%s-%d", quorum, i)) }
	failedUID := func(quorum string) types.UID { return types.UID("ho-failed-successor-uid-" + quorum) }
	podName := func(quorum string, i int) string { return fmt.Sprintf("pod-%s-%d", quorum, i) }
	podUID := func(quorum string, i, gen int) types.UID {
		return types.UID(fmt.Sprintf("ho-pod-uid-%s-%d-v%d", quorum, i, gen))
	}
	quorumKey := func(quorum string) client.ObjectKey {
		return client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: quorum}
	}
	memberKey := func(quorum string, i int) client.ObjectKey {
		return client.ObjectKey{Namespace: planeNS(fixtureNamespace, quorum), Name: member(quorum, i)}
	}

	var (
		events *record.FakeRecorder
		remote map[string]client.Client
	)

	BeforeEach(func() {
		remote = map[string]client.Client{}
		events = record.NewFakeRecorder(1000)
	})

	newCache := func() *dataplaneCache {
		cache := newDataplaneCache(testAWSRegion, "")
		cache.buildSTS = func(_ context.Context, cfg awssts.Config) (client.Client, string, error) {
			c, ok := remote[cfg.ClusterName]
			if !ok {
				return nil, "", fmt.Errorf("no such plane %s", cfg.ClusterName)
			}
			return c, "https://" + cfg.ClusterName, nil
		}
		return cache
	}

	servingMember := func(quorum string, i int, stale bool) *memberv1alpha1.Member {
		conds := []metav1.Condition{
			{Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now()},
		}
		if stale {
			conds = append(conds, metav1.Condition{
				Type: conditionPodTemplateStale, Status: metav1.ConditionTrue, Reason: hoTemplate, LastTransitionTime: metav1.Now(),
			})
		}
		return &memberv1alpha1.Member{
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
				ClientNodePort: hoClientPort, PeerNodePort: hoPeerPort,
				Image: fixtureImage, EtcdVersion: fixtureVersion,
				Conditions: conds,
			},
		}
	}

	memberPod := func(quorum string, i, gen int) *corev1.Pod {
		gvk, err := apiutil.GVKForObject(&memberv1alpha1.Member{}, remoteScheme())
		Expect(err).NotTo(HaveOccurred())
		isController := true
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Namespace: planeNS(fixtureNamespace, quorum), Name: podName(quorum, i),
			UID:    podUID(quorum, i, gen),
			Labels: map[string]string{quorumLabel: quorum},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: gvk.GroupVersion().String(), Kind: gvk.Kind,
				Name: member(quorum, i), UID: uid(quorum, i), Controller: &isController,
			}},
		}}
	}

	// newFixture is an already-bootstrapped, settled three-voter quorum at
	// its declared image — the #68 whole-Reconcile fixture — with the
	// held-observation etcd fake behind every probe.
	newFixture := func(quorum string, leader int, stale map[int]bool) *heldObsFixture {
		mgmtScheme := runtime.NewScheme()
		Expect(corev1.AddToScheme(mgmtScheme)).To(Succeed())
		Expect(batchv1.AddToScheme(mgmtScheme)).To(Succeed())
		Expect(certmanagerv1.AddToScheme(mgmtScheme)).To(Succeed())
		Expect(etcdclusterv1alpha1.AddToScheme(mgmtScheme)).To(Succeed())

		ca := newTestCA()
		caKey, err := x509.MarshalPKCS8PrivateKey(ca.key)
		Expect(err).NotTo(HaveOccurred())

		q := &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: quorum, Namespace: metav1.NamespaceDefault, UID: types.UID(quorum + "-uid")},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members: 3, Image: fixtureImage, DeliveredVersion: fixtureDeliveredVersion,
				Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: quorum + "-vip.quorum.local"},
			},
		}
		target := []etcdclusterv1alpha1.PlacementMember{}
		objects := []client.Object{
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: quorum + "-ca-tls", Namespace: metav1.NamespaceDefault},
				Type: corev1.SecretTypeTLS,
				Data: map[string][]byte{
					corev1.TLSCertKey:       ca.certPEM,
					corev1.TLSPrivateKeyKey: pem.EncodeToMemory(&pem.Block{Type: pemTypePrivateKey, Bytes: caKey}),
					testCACertKey:           ca.certPEM,
				}},
			readyCert(quorum + "-client"),
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: quorum + "-client-tls", Namespace: metav1.NamespaceDefault},
				Data: map[string][]byte{testCertKey: ca.sign(), testCACertKey: ca.certPEM}},
		}
		fx := &heldObsFixture{planes: map[int]*planeClient{}, edges: map[int]*pendingHealthPlane{}}
		for i := 1; i <= 3; i++ {
			m := servingMember(quorum, i, stale[i])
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
						Reason: hoReady, LastTransitionTime: metav1.Now(),
					}}},
				},
				readyCert(m.Name),
				&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: m.Name + "-tls", Namespace: metav1.NamespaceDefault},
					Data: map[string][]byte{testCertKey: crt, corev1.TLSPrivateKeyKey: key, testCACertKey: ca.certPEM}},
			)
			pc := &planeClient{Client: fake.NewClientBuilder().WithScheme(remoteScheme()).
				WithObjects(m, memberPod(quorum, i, 0)).Build()}
			edge := &pendingHealthPlane{Client: pc}
			fx.planes[i] = pc
			fx.edges[i] = edge
			remote[stsName(quorum, i)] = edge
		}
		q.Status.Placement.Target = target
		q.Status.Placement.Current = append([]etcdclusterv1alpha1.PlacementMember{}, target...)
		q.Status.AppliedImage = q.Spec.Image
		q.Status.AppliedVersion = q.Spec.DeliveredVersion
		q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: fixtureImage, EtcdVersion: fixtureVersion}
		fx.mgmt = fake.NewClientBuilder().WithScheme(mgmtScheme).
			WithStatusSubresource(&etcdclusterv1alpha1.EtcdCluster{}, &etcdclusterv1alpha1.Dataplane{}).
			WithObjects(append(objects, q)...).Build()
		fx.scheme = mgmtScheme

		fx.etcd = &heldObsEtcd{
			fakeCluster: &fakeCluster{}, leader: uint64(leader),
			serving:        map[uint64]bool{1: true, 2: true, 3: true},
			learnerAnswers: map[uint64]bool{}, terms: map[uint64]uint64{},
			answerCluster: map[uint64]uint64{}, answerAs: map[string]uint64{},
			epoch: 1,
		}
		for i := 1; i <= 3; i++ {
			v := voter(uint64(i), member(quorum, i), peerURL(i))
			v.ClientURLs = []string{clientEp(i)}
			fx.etcd.members = append(fx.etcd.members, v)
		}
		fx.health, fx.dials = newHeldObsDialFactory(fx.etcd)
		return fx
	}

	// freshReconciler is a newly started controller over the fixture: fresh
	// caches, nothing carried in memory, the maintenance clock fixed, and
	// every maintenance driver build counted and refused.
	freshReconciler := func(fx *heldObsFixture) *EtcdClusterReconciler {
		rr := &EtcdClusterReconciler{
			Client: fx.mgmt, Scheme: fx.scheme, Recorder: events, ClusterID: managementClusterID(),
			APIReader: fx.mgmt, dataplane: newCache(), drift: newDriftTracker(),
			failures: newFailureTracker(), measurements: newMeasurementCache(),
			OperatorImage:  testOperatorImage,
			MaintenanceNow: func() time.Time { return clock },
		}
		etcd := fx.etcd
		rr.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
			return etcd, nil
		}
		rr.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster, []memberPlacement) (quorumProbe, error) {
			return etcd, nil
		}
		rr.buildPinnedProbe = func(_ context.Context, _ *etcdclusterv1alpha1.EtcdCluster, ep string) (quorumProbe, error) {
			return &heldObsPinned{heldObsEtcd: etcd, ep: ep}, nil
		}
		rr.healthProbeFor = fx.health
		rr.buildMaintenanceDriver = func(_ context.Context, _ *etcdclusterv1alpha1.EtcdCluster,
			placements []memberPlacement) (maintenanceDriver, error) {
			if placements == nil {
				fx.gateBuilds++
			} else {
				fx.phaseBuilds++
			}
			return nil, errHeldObsNoDriver
		}
		return rr
	}

	pass := func(rr *EtcdClusterReconciler, quorum string) (ctrl.Result, error) {
		return rr.Reconcile(ctx, ctrl.Request{NamespacedName: quorumKey(quorum)})
	}
	liveOn := func(rr *EtcdClusterReconciler, quorum string) *etcdclusterv1alpha1.EtcdCluster {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(rr.Get(ctx, quorumKey(quorum), &live)).To(Succeed())
		return &live
	}
	condOn := func(rr *EtcdClusterReconciler, quorum, t string) *metav1.Condition {
		return meta.FindStatusCondition(liveOn(rr, quorum).Status.Conditions, t)
	}
	condString := func(c *metav1.Condition) string {
		if c == nil {
			return condAbsent
		}
		return fmt.Sprintf("%s/%s (%q)", c.Status, c.Reason, c.Message)
	}
	lastDial := func(fx *heldObsFixture) []string {
		all := fx.dials()
		Expect(all).NotTo(BeEmpty(), "the health phase built a probe")
		return all[len(all)-1]
	}
	memberOn := func(fx *heldObsFixture, quorum string, i int) *memberv1alpha1.Member {
		var m memberv1alpha1.Member
		Expect(fx.planes[i].Client.Get(ctx, memberKey(quorum, i), &m)).To(Succeed())
		return &m
	}
	membersOf := func(fx *heldObsFixture, quorum string) map[int]*memberv1alpha1.Member {
		out := map[int]*memberv1alpha1.Member{}
		for i := 1; i <= 3; i++ {
			out[i] = memberOn(fx, quorum, i)
		}
		return out
	}
	rosterOf := func(fx *heldObsFixture) []string {
		out := make([]string, 0, len(fx.etcd.members))
		for _, m := range fx.etcd.members {
			out = append(out, fmt.Sprintf("%d/%s/learner=%t/%v", m.ID, m.Name, m.IsLearner, m.PeerURLs))
		}
		return out
	}
	jobsOf := func(rr *EtcdClusterReconciler) int {
		var jobs batchv1.JobList
		Expect(rr.List(ctx, &jobs, client.InNamespace(metav1.NamespaceDefault))).To(Succeed())
		return len(jobs.Items)
	}

	memberAway := func(fx *heldObsFixture, quorum string, i int) {
		var m memberv1alpha1.Member
		Expect(fx.planes[i].Get(ctx, memberKey(quorum, i), &m)).To(Succeed())
		m.Status.Conditions = []metav1.Condition{
			{Type: updPodRunning, Status: metav1.ConditionFalse, Reason: updPodStarting, LastTransitionTime: metav1.Now()},
		}
		Expect(fx.planes[i].Update(ctx, &m)).To(Succeed())
	}
	podGone := func(fx *heldObsFixture, quorum string, i int) {
		var pod corev1.Pod
		Expect(fx.planes[i].Get(ctx, client.ObjectKey{Namespace: planeNS(fixtureNamespace, quorum), Name: podName(quorum, i)}, &pod)).To(Succeed())
		Expect(fx.planes[i].Client.Delete(ctx, &pod)).To(Succeed())
	}

	// writeUnmeasuredRecord stands a drift-restart record that never
	// measured its voting roster — the shape written before the roster was
	// recorded — and returns its raw value.
	writeUnmeasuredRecord := func(rr *EtcdClusterReconciler, quorum string) string {
		raw, err := json.Marshal(map[string]any{
			"dataPlane": plane(quorum, 1), "namespace": planeNS(fixtureNamespace, quorum), "member": member(quorum, 1),
			"memberUID": string(uid(quorum, 1)), "podName": podName(quorum, 1), "podUID": string(podUID(quorum, 1, 0)),
			"clusterID": fakeClusterID, "raftID": 1,
		})
		Expect(err).NotTo(HaveOccurred())
		live := liveOn(rr, quorum)
		if live.Annotations == nil {
			live.Annotations = map[string]string{}
		}
		live.Annotations[driftIntentAnnotation] = string(raw)
		Expect(rr.Update(ctx, live)).To(Succeed())
		intent, ok, perr := parseDriftIntent(liveOn(rr, quorum))
		Expect(perr).NotTo(HaveOccurred(), "fixture premise: the unmeasured record decodes")
		Expect(ok).To(BeTrue())
		Expect(intent.Voters).To(BeEmpty(), "fixture premise: the record carries no measured roster")
		return string(raw)
	}

	// saneRequeue: a held pass comes back on its own, freshly — a bounded
	// RequeueAfter with no error; a zero result would park the quorum.
	saneRequeue := func(tag string, res ctrl.Result, err error) {
		Expect(err).NotTo(HaveOccurred(), "%s: the held pass is no error", tag)
		Expect(res.RequeueAfter).To(BeNumerically(">", 0),
			"%s: a held pass must requeue itself; a zero result waits for an unrelated event", tag)
		Expect(res.RequeueAfter).To(BeNumerically("<=", requeueSteady), "%s: the requeue is bounded", tag)
	}

	expectNoReplacement := func(rr *EtcdClusterReconciler, quorum, tag string) {
		c := condOn(rr, quorum, etcdclusterv1alpha1.ConditionAutoReplacement)
		if c == nil {
			return
		}
		Expect(c.Status).NotTo(Equal(metav1.ConditionTrue), "%s: no replacement is suggested or started: %s", tag, condString(c))
		Expect(c.Reason).NotTo(BeElementOf(reasonAutoReplaceReplacing, reasonAutoReplaceSuggested))
	}

	// expectNoDisruption is the whole hold's side-effect check: no Pod or
	// Member delete attempted beyond a committed drift restart's one delete,
	// no Member created, the Members (when given) exactly as they stood —
	// UID, annotations and spec, so storage and projection are untouched —
	// the raft membership exactly as it stood with no remove, add, update or
	// leadership move, no roll, no replacement and no backup Job.
	expectNoDisruption := func(fx *heldObsFixture, rr *EtcdClusterReconciler, quorum, tag string, committedDelete bool,
		members map[int]*memberv1alpha1.Member, roster []string) {

		for i := 1; i <= 3; i++ {
			wantAttempts := []string{}
			var wantDeletes []podDelete
			if i == 1 && committedDelete {
				wantAttempts = []string{"Pod/" + podName(quorum, 1)}
				wantDeletes = []podDelete{{name: podName(quorum, 1), uid: string(podUID(quorum, 1, 0))}}
			}
			Expect(fx.edges[i].deleteAttempts()).To(Equal(wantAttempts),
				"%s: plane %d: no Pod or Member delete is attempted beyond a committed restart's", tag, i)
			if wantDeletes == nil {
				Expect(fx.planes[i].podDeletes).To(BeEmpty(), "%s: plane %d: no pod deleted", tag, i)
			} else {
				Expect(fx.planes[i].podDeletes).To(Equal(wantDeletes), "%s: plane %d: only the committed UID-preconditioned delete", tag, i)
			}
			Expect(fx.edges[i].memberCreateAttempts()).To(BeEmpty(), "%s: plane %d: no Member is created", tag, i)
			if members != nil {
				now, was := memberOn(fx, quorum, i), members[i]
				Expect(now.UID).To(Equal(was.UID), "%s: member %d keeps its UID", tag, i)
				Expect(now.Annotations).To(Equal(was.Annotations), "%s: member %d keeps its lineage annotations", tag, i)
				Expect(equality.Semantic.DeepEqual(now.Spec, was.Spec)).To(BeTrue(),
					"%s: member %d's spec — image, storage, retention, advertisement — is not re-projected", tag, i)
			}
		}
		Expect(fx.etcd.removed).To(BeEmpty(), "%s: no MemberRemove", tag)
		Expect(fx.etcd.added).To(BeEmpty(), "%s: no MemberAdd", tag)
		Expect(fx.etcd.updates).To(BeEmpty(), "%s: no MemberUpdate", tag)
		Expect(fx.etcd.moved).To(BeEmpty(), "%s: no leadership move", tag)
		Expect(rosterOf(fx)).To(Equal(roster), "%s: the raft membership is exactly as it stood", tag)
		if c := condOn(rr, quorum, conditionUpdating); c != nil {
			Expect(c.Status).NotTo(Equal(metav1.ConditionTrue), "%s: no roll runs: %s", tag, condString(c))
		}
		expectNoReplacement(rr, quorum, tag)
		Expect(jobsOf(rr)).To(BeZero(), "%s: no backup Job is created", tag)
	}

	// expectFresh: the persisted member statuses carry THIS pass's
	// telemetry for every answering member — the raft index and revision of
	// the epoch the probe answered in, never a previous pass's — and none
	// for each silent one.
	expectFresh := func(rr *EtcdClusterReconciler, quorum, tag string, epoch int64, answering, silent []int) {
		live := liveOn(rr, quorum)
		for _, i := range answering {
			ms := memberStatusOf(&live.Status, member(quorum, i))
			Expect(ms).NotTo(BeNil(), "%s: member %d's status is published", tag, i)
			Expect(ms.Health).To(Equal("Healthy"), "%s: member %d answered", tag, i)
			Expect(ms.RaftTerm).NotTo(BeNil(), "%s: member %d's raft term is published", tag, i)
			Expect(ms.RaftIndex).NotTo(BeNil(), "%s: member %d's raft index is published", tag, i)
			Expect(*ms.RaftIndex).To(Equal(epoch*100+int64(i)),
				"%s: member %d's raft index is this observation's, not a stale one", tag, i)
			Expect(ms.Revision).NotTo(BeNil(), "%s: member %d's revision is published", tag, i)
			Expect(*ms.Revision).To(Equal(epoch*1000+int64(i)),
				"%s: member %d's revision is this observation's, not a stale one", tag, i)
		}
		for _, i := range silent {
			ms := memberStatusOf(&live.Status, member(quorum, i))
			Expect(ms).NotTo(BeNil(), "%s: the silent member %d's status is published", tag, i)
			Expect(ms.Health).NotTo(Equal("Healthy"), "%s: member %d did not answer", tag, i)
			Expect(ms.RaftTerm).To(BeNil(), "%s: no telemetry is kept or invented for the silent member %d", tag, i)
		}
	}

	// healthyPass is the quorum's genuine last observation before the hold:
	// every voter answers at epoch 1, QuorumLost reads False/QuorumIntact,
	// QuorumHealthy True, and every member's telemetry is published.
	healthyPass := func(fx *heldObsFixture, quorum, tag string) *EtcdClusterReconciler {
		rr := freshReconciler(fx)
		res, err := pass(rr, quorum)
		Expect(err).NotTo(HaveOccurred(), "%s premise: the healthy pass succeeds", tag)
		Expect(res.RequeueAfter).To(BeNumerically(">", 0))
		lost := condOn(rr, quorum, etcdclusterv1alpha1.ConditionQuorumLost)
		Expect(lost).NotTo(BeNil(), "%s premise: the healthy pass reported the floor", tag)
		Expect(lost.Status).To(Equal(metav1.ConditionFalse), "%s premise: %s", tag, condString(lost))
		Expect(lost.Reason).To(Equal("QuorumIntact"))
		Expect(condOn(rr, quorum, conditionQuorumHealthy)).To(HaveField("Status", metav1.ConditionTrue),
			"%s premise: the quorum starts healthy", tag)
		expectFresh(rr, quorum, tag+" premise", 1, []int{1, 2, 3}, nil)
		return rr
	}

	// enableHeldPhases makes every disruptive steady phase due: an S3 backup
	// policy with no snapshot taken yet, and the hub-coordinated defrag on.
	// A pass that is truly held reaches neither.
	enableHeldPhases := func(rr *EtcdClusterReconciler, quorum string) {
		live := liveOn(rr, quorum)
		live.Spec.Tuning.Maintenance = etcdclusterv1alpha1.MaintenanceAutomatic
		live.Spec.Backup = etcdclusterv1alpha1.BackupSpec{
			Storage: etcdclusterv1alpha1.BackupStorageSpec{
				StorageType: etcdclusterv1alpha1.BackupStorageTypeS3,
				S3:          etcdclusterv1alpha1.S3BackupStorage{Bucket: testBackupBucket, Region: testBackupRegion},
			},
		}
		Expect(rr.Update(ctx, live)).To(Succeed())
	}

	// writeMaintenance lands a maintenance state on the quorum's status the
	// way the dispatcher's compare-and-set does, and returns it as stored.
	writeMaintenance := func(rr *EtcdClusterReconciler, quorum string, mutate func(*etcdclusterv1alpha1.MaintenanceStatus)) etcdclusterv1alpha1.MaintenanceStatus {
		live := liveOn(rr, quorum)
		mutate(&live.Status.Maintenance)
		Expect(rr.Status().Update(ctx, live)).To(Succeed())
		return liveOn(rr, quorum).Status.Maintenance
	}

	actionFor := func(quorum string, i int, started time.Time) etcdclusterv1alpha1.MaintenanceAction {
		return etcdclusterv1alpha1.MaintenanceAction{
			MemberID: fmt.Sprintf("%x", i), Name: member(quorum, i), Endpoint: clientEp(i),
			StartedAt: &metav1.Time{Time: started}, Deadline: &metav1.Time{Time: started.Add(maintenanceActionTimeout)},
			ClusterID: fmt.Sprintf("%x", fixtureClusterID),
		}
	}

	Context("a defrag claim holds the pass", func() {

		It("positive control: with no claim, the same loss reaches the health phase and is published", func() {
			const q = "hom0"
			fx := newFixture(q, 3, nil)
			healthyPass(fx, q, "MAINTENANCE control")
			members, roster := membersOf(fx, q), rosterOf(fx)

			rr := freshReconciler(fx)
			fx.etcd.serving = map[uint64]bool{3: true}
			fx.etcd.leader = 0
			fx.etcd.epoch = 2
			dialsBefore := len(fx.dials())
			res, err := pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(len(fx.dials())).To(BeNumerically(">", dialsBefore), "the stimulus reaches the health phase")
			lost := condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).To(Equal(metav1.ConditionTrue), "one of three answering is a loss: %s", condString(lost))
			Expect(lost.Reason).To(Equal("QuorumLost"))
			Expect(lost.Message).To(ContainSubstring(member(q, 3) + "@" + plane(q, 3) + " term="))
			expectFresh(rr, q, "MAINTENANCE control", 2, []int{3}, []int{1, 2})
			saneRequeue("MAINTENANCE control", res, err)
			expectNoDisruption(fx, rr, q, "MAINTENANCE control", false, members, roster)
		})

		It("an in-flight defrag claim holds every disruptive operation, yet QuorumLost and the survivors follow the measured loss and the recovery", func() {
			const q = "hom1"
			fx := newFixture(q, 3, nil)
			rr := healthyPass(fx, q, "MAINTENANCE")

			By("the hub dispatched a defragment of voter 1; its claim stands until its deadline")
			enableHeldPhases(rr, q)
			started := clock.Add(20*time.Second - maintenanceActionTimeout)
			claim := writeMaintenance(rr, q, func(m *etcdclusterv1alpha1.MaintenanceStatus) {
				m.Action = actionFor(q, 1, started)
			})
			Expect(claim.Action.Configured()).To(BeTrue(), "fixture premise: the claim is recorded")
			Expect(clock.Before(claim.Action.Deadline.Time)).To(BeTrue(), "fixture premise: the claim is in flight")
			members, roster := membersOf(fx, q), rosterOf(fx)

			By("voters 1 and 2 fall silent while the claim stands: one of the three answers")
			rr = freshReconciler(fx)
			fx.etcd.serving = map[uint64]bool{3: true}
			fx.etcd.leader = 0
			fx.etcd.epoch = 2
			dialsBefore, gateBefore, phaseBefore := len(fx.dials()), fx.gateBuilds, fx.phaseBuilds
			res, err := pass(rr, q)
			Expect(err).NotTo(HaveOccurred(), "the held pass is no error")
			defrag := condOn(rr, q, etcdclusterv1alpha1.ConditionMaintenanceDefrag)
			Expect(defrag).NotTo(BeNil(), "fixture premise: the pass reached the defrag gate")
			Expect(defrag.Status).To(Equal(metav1.ConditionTrue), "fixture premise: the claim holds the pass: %s", condString(defrag))
			Expect(defrag.Reason).To(Equal(reasonMaintenanceDefragmenting))
			lost := condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).To(Equal(metav1.ConditionTrue),
				"MAINTENANCE_OBSERVATION: one of the three voters answers while the defrag claim holds the pass; the hold must "+
					"still observe and publish the measured QuorumLost, not keep the previous verdict; got %s", condString(lost))
			Expect(lost.Reason).To(Equal("QuorumLost"))
			Expect(lost.Message).To(ContainSubstring(member(q, 3)+"@"+plane(q, 3)+" term="), "the survivor and its telemetry are named")
			Expect(len(fx.dials())).To(BeNumerically(">", dialsBefore), "the held pass probed afresh")
			Expect(lastDial(fx)).To(ContainElements(clientEp(1), clientEp(2), clientEp(3)))
			expectFresh(rr, q, "MAINTENANCE loss", 2, []int{3}, []int{1, 2})
			healthy := condOn(rr, q, conditionQuorumHealthy)
			Expect(healthy).NotTo(BeNil())
			Expect(healthy.Status).NotTo(Equal(metav1.ConditionTrue), "a stale QuorumHealthy=True is withdrawn: %s", condString(healthy))
			saneRequeue("MAINTENANCE loss", res, err)
			Expect(liveOn(rr, q).Status.Maintenance).To(Equal(claim), "the claim stands exactly: no recovery, no new dispatch")
			Expect(fx.gateBuilds).To(Equal(gateBefore), "an in-flight claim builds no probe of its own")
			Expect(fx.phaseBuilds).To(Equal(phaseBefore), "the maintenance phase is never reached: nothing is defragmented")
			expectNoDisruption(fx, rr, q, "MAINTENANCE loss", false, members, roster)

			By("the voters return while the claim still stands: the loss is cleared from the current observation")
			fx.etcd.serving = map[uint64]bool{1: true, 2: true, 3: true}
			fx.etcd.leader = 3
			fx.etcd.epoch = 3
			res, err = pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			lost = condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).To(Equal(metav1.ConditionFalse),
				"MAINTENANCE_OBSERVATION (recovery): every voter answers with a leader; got %s", condString(lost))
			Expect(lost.Reason).To(Equal("QuorumIntact"))
			expectFresh(rr, q, "MAINTENANCE recovery", 3, []int{1, 2, 3}, nil)
			saneRequeue("MAINTENANCE recovery", res, err)
			Expect(liveOn(rr, q).Status.Maintenance).To(Equal(claim), "the claim still stands exactly until its deadline")
			Expect(fx.gateBuilds).To(Equal(gateBefore))
			Expect(fx.phaseBuilds).To(Equal(phaseBefore), "the maintenance phase is still never reached")
			expectNoDisruption(fx, rr, q, "MAINTENANCE recovery", false, members, roster)
		})

		It("a durable defrag recovery hold that cannot be released still observes the measured loss and the recovery", func() {
			const q = "hom2"
			fx := newFixture(q, 3, nil)
			rr := healthyPass(fx, q, "MAINTENANCE recovery hold")

			By("an earlier claim expired without an outcome: the durable recovery hold stands")
			enableHeldPhases(rr, q)
			expired := actionFor(q, 1, clock.Add(-maintenanceActionTimeout-2*time.Minute))
			hold := writeMaintenance(rr, q, func(m *etcdclusterv1alpha1.MaintenanceStatus) {
				m.Recovery = recoveryFromAction(expired)
				m.CooldownUntil = &metav1.Time{Time: clock.Add(8 * time.Minute)}
			})
			Expect(hold.Recovery.Held()).To(BeTrue(), "fixture premise: the recovery hold is recorded")
			Expect(hold.Recovery.Complete()).To(BeTrue(), "fixture premise: the hold carries its whole lineage")
			members, roster := membersOf(fx, q), rosterOf(fx)

			By("voters 1 and 2 fall silent: the hold's own probe cannot be built, and one of three answers")
			rr = freshReconciler(fx)
			fx.etcd.serving = map[uint64]bool{3: true}
			fx.etcd.leader = 0
			fx.etcd.epoch = 2
			gateBefore, phaseBefore := fx.gateBuilds, fx.phaseBuilds
			res, err := pass(rr, q)
			Expect(err).NotTo(HaveOccurred(), "the held pass is no error")
			defrag := condOn(rr, q, etcdclusterv1alpha1.ConditionMaintenanceDefrag)
			Expect(defrag).NotTo(BeNil(), "fixture premise: the pass reached the defrag gate")
			Expect(defrag.Status).To(Equal(metav1.ConditionFalse), "fixture premise: %s", condString(defrag))
			Expect(defrag.Reason).To(Equal(reasonMaintenanceHolding), "fixture premise: the recovery hold stands")
			Expect(fx.gateBuilds).To(BeNumerically(">", gateBefore), "fixture premise: the hold attempted its own release probe")
			lost := condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).To(Equal(metav1.ConditionTrue),
				"MAINTENANCE_OBSERVATION (durable recovery): one of the three voters answers while the recovery hold stands; "+
					"QuorumLost must be published; got %s", condString(lost))
			Expect(lost.Reason).To(Equal("QuorumLost"))
			Expect(lost.Message).To(ContainSubstring(member(q, 3) + "@" + plane(q, 3) + " term="))
			expectFresh(rr, q, "MAINTENANCE recovery-hold loss", 2, []int{3}, []int{1, 2})
			saneRequeue("MAINTENANCE recovery-hold loss", res, err)
			Expect(liveOn(rr, q).Status.Maintenance).To(Equal(hold), "the durable hold stands exactly")
			Expect(fx.phaseBuilds).To(Equal(phaseBefore), "the maintenance phase is never reached")
			expectNoDisruption(fx, rr, q, "MAINTENANCE recovery-hold loss", false, members, roster)

			By("the voters return; the hold's release probe still cannot be built: intact, still held")
			fx.etcd.serving = map[uint64]bool{1: true, 2: true, 3: true}
			fx.etcd.leader = 3
			fx.etcd.epoch = 3
			res, err = pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			lost = condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).To(Equal(metav1.ConditionFalse), "%s", condString(lost))
			Expect(lost.Reason).To(Equal("QuorumIntact"))
			expectFresh(rr, q, "MAINTENANCE recovery-hold recovery", 3, []int{1, 2, 3}, nil)
			saneRequeue("MAINTENANCE recovery-hold recovery", res, err)
			Expect(liveOn(rr, q).Status.Maintenance).To(Equal(hold), "only fresh release evidence ends the hold")
			Expect(fx.phaseBuilds).To(Equal(phaseBefore))
			expectNoDisruption(fx, rr, q, "MAINTENANCE recovery-hold recovery", false, members, roster)
		})
	})

	Context("a latched pinned rollback holds its new predecessor delete", func() {

		// rollbackFixture drives one quorum to the latched pinned rollback: a
		// genuine healthy observation, then the forward in-place step on
		// member 1 replaced its Member with a successor (production's own
		// constructors) that never ran — its pod pending, voter 1 silent —
		// and the watchdog's rollback of it latched retention on exactly
		// that UID before its delete. The rollback's intent and step record
		// are persisted by production's writer. It returns the raw records.
		rollbackFixture := func(q string) (*heldObsFixture, string, string) {
			fx := newFixture(q, 2, nil)
			rr := healthyPass(fx, q, "ROLLBACK")
			enableHeldPhases(rr, q)
			owner := rr.ownerOf(ctx, liveOn(rr, q))

			original := memberOn(fx, q, 1)
			forward := newInPlaceIntent(plane(q, 1), original, heldObsForwardImage, nil, owner)
			failed := successorMemberFromIntent(forward)
			failed.UID = failedUID(q)
			failed.Spec.RetainData = true
			failed.Status = memberv1alpha1.MemberStatus{
				NodeName: node(1), NodeIP: ip(1), PodName: podName(q, 1),
				ClientNodePort: hoClientPort, PeerNodePort: hoPeerPort, Image: heldObsForwardImage,
				Conditions: []metav1.Condition{{
					Type: updPodRunning, Status: metav1.ConditionFalse, Reason: "PodPending", LastTransitionTime: metav1.Now(),
				}},
			}
			var pod corev1.Pod
			Expect(fx.planes[1].Client.Get(ctx, client.ObjectKey{Namespace: planeNS(fixtureNamespace, q), Name: podName(q, 1)}, &pod)).To(Succeed())
			Expect(fx.planes[1].Client.Delete(ctx, &pod)).To(Succeed())
			Expect(fx.planes[1].Client.Delete(ctx, original)).To(Succeed())
			Expect(fx.planes[1].Client.Create(ctx, failed)).To(Succeed())
			pending := memberPod(q, 1, 1)
			pending.OwnerReferences[0].UID = failedUID(q)
			Expect(fx.planes[1].Client.Create(ctx, pending)).To(Succeed())
			fx.etcd.serving[1] = false

			probe := freshReconciler(fx)
			planeClientOf, err := probe.dataplaneClient(ctx, plane(q, 1))
			Expect(err).NotTo(HaveOccurred())
			planeID := probe.planeIdentity(plane(q, 1))
			Expect(planeID).NotTo(BeEmpty(), "fixture premise: the plane's identity is resolved")
			live := memberOn(fx, q, 1)
			Expect(live.UID).To(Equal(failedUID(q)))
			Expect(live.Annotations).To(HaveKeyWithValue(memberv1alpha1.AnnotationReplacedFrom, string(uid(q, 1))))
			quorum := liveOn(probe, q)
			rb := newInPlaceIntent(plane(q, 1), live, fixtureImage, nil, owner)
			rb.RetainedDataOf = string(uid(q, 1))
			rb.LatchedUID = string(live.UID)
			rb.Binding = &retainedBinding{
				QuorumUID: string(quorum.UID), PlaneID: planeID,
				Node: live.Spec.Advertisement.NodeName, Arch: "amd64", Pin: []string{"amd64"},
				Image: fixtureImage, DataDir: live.Spec.DataDir,
			}
			Expect(probe.setInPlaceIntent(ctx, quorum, rb)).To(Succeed())

			quorum = liveOn(probe, q)
			intent, ok, perr := parseInPlaceIntent(quorum)
			Expect(perr).NotTo(HaveOccurred())
			Expect(ok).To(BeTrue(), "fixture premise: the rollback's intent is recorded")
			Expect(intent.pinnedRollback()).To(BeTrue(), "fixture premise: a pinned rollback")
			Expect(intent.LatchedUID).To(Equal(string(failedUID(q))), "fixture premise: latched on exactly the failed successor")
			why, err := probe.latchedTargetWhy(ctx, quorum, planeClientOf, intent, live)
			Expect(err).NotTo(HaveOccurred())
			Expect(why).To(BeEmpty(), "fixture premise: the live Member is exactly the latched target on its recorded storage")
			_, pendingDrift, _ := parseDriftIntent(quorum)
			Expect(pendingDrift).To(BeFalse(), "fixture premise: no drift restart stands")
			return fx, quorum.Annotations[inPlaceIntentAnnotation], quorum.Annotations[inPlaceStepAnnotation]
		}

		expectRollbackHeld := func(fx *heldObsFixture, rr *EtcdClusterReconciler, q, tag, intentRaw, stepRaw string,
			members map[int]*memberv1alpha1.Member, roster []string, phaseBefore int) {

			live := liveOn(rr, q)
			Expect(live.Annotations[inPlaceIntentAnnotation]).To(Equal(intentRaw), "%s: the exact rollback intent stands", tag)
			Expect(live.Annotations[inPlaceStepAnnotation]).To(Equal(stepRaw), "%s: the exact step record stands", tag)
			Expect(live.Status.Maintenance.Action.Configured()).To(BeFalse(), "%s: no defrag is claimed", tag)
			Expect(live.Status.Maintenance.Recovery.Held()).To(BeFalse(), "%s: no defrag recovery is entered", tag)
			Expect(fx.phaseBuilds).To(Equal(phaseBefore), "%s: the maintenance phase is never reached", tag)
			expectNoDisruption(fx, rr, q, tag, false, members, roster)
		}

		It("positive control: with fresh, term-agreeing survivor evidence the replay reaches its delete", func() {
			const q = "hor0"
			fx, _, _ := rollbackFixture(q)
			fx.etcd.serving = map[uint64]bool{2: true, 3: true}
			fx.etcd.leader = 2
			fx.etcd.epoch = 2
			probe := freshReconciler(fx)
			Expect(probe.replaySurvivorsWhy(ctx, liveOn(probe, q), member(q, 1))).To(BeEmpty(),
				"control premise: the surviving voters prove a majority")
			rr := freshReconciler(fx)
			res, err := pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).To(Equal(requeueInPlaceRecovery), "the replay ends the pass behind its delete")
			Expect(fx.edges[1].deleteAttempts()).To(Equal([]string{"Member/" + member(q, 1)}),
				"the stimuli reach the replay: the latched failed successor is deleted once")
			Expect(fx.edges[2].deleteAttempts()).To(BeEmpty())
			Expect(fx.edges[3].deleteAttempts()).To(BeEmpty())
		})

		It("keeps the exact rollback and every Member, Pod, raft, backup and maintenance action held, yet publishes the reachable voters' loss and recovery", func() {
			const q = "hor1"
			fx, intentRaw, stepRaw := rollbackFixture(q)
			members, roster := membersOf(fx, q), rosterOf(fx)

			By("voter 3 falls silent too: only voter 2 answers, and no fresh evidence stands for the new delete")
			fx.etcd.serving = map[uint64]bool{2: true}
			fx.etcd.leader = 0
			fx.etcd.epoch = 2
			probe := freshReconciler(fx)
			Expect(probe.replaySurvivorsWhy(ctx, liveOn(probe, q), member(q, 1))).NotTo(BeEmpty(),
				"fixture premise: no majority of the surviving voters is proven")
			rr := freshReconciler(fx)
			dialsBefore, phaseBefore := len(fx.dials()), fx.phaseBuilds
			res, err := pass(rr, q)
			Expect(err).NotTo(HaveOccurred(), "the held pass is no error")
			updating := condOn(rr, q, conditionUpdating)
			Expect(updating).NotTo(BeNil(), "fixture premise: the pass reached the rollback's hold")
			Expect(updating.Status).To(Equal(metav1.ConditionFalse), "fixture premise: %s", condString(updating))
			Expect(updating.Reason).To(Equal(reasonRollbackUnproven))
			lost := condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).To(Equal(metav1.ConditionTrue),
				"ROLLBACK_OBSERVATION: one of the three voters answers while the latched rollback holds its new delete; the "+
					"hold must still publish the measured QuorumLost, not keep the previous verdict; got %s", condString(lost))
			Expect(lost.Reason).To(Equal("QuorumLost"))
			Expect(lost.Message).To(ContainSubstring(member(q, 2)+"@"+plane(q, 2)+" term="), "the reachable survivor is named")
			Expect(len(fx.dials())).To(BeNumerically(">", dialsBefore), "the held pass probed afresh")
			expectFresh(rr, q, "ROLLBACK loss", 2, []int{2}, []int{3})
			if ms := memberStatusOf(&liveOn(rr, q).Status, member(q, 1)); ms != nil {
				Expect(ms.Health).NotTo(Equal("Healthy"), "the failed successor never answered")
				Expect(ms.RaftTerm).To(BeNil(), "no telemetry is invented for the failed successor")
			}
			healthy := condOn(rr, q, conditionQuorumHealthy)
			Expect(healthy).NotTo(BeNil())
			Expect(healthy.Status).NotTo(Equal(metav1.ConditionTrue), "a stale QuorumHealthy=True is withdrawn: %s", condString(healthy))
			saneRequeue("ROLLBACK loss", res, err)
			expectRollbackHeld(fx, rr, q, "ROLLBACK loss", intentRaw, stepRaw, members, roster, phaseBefore)

			By("voters 2 and 3 answer with one leader but split raft terms: intact, and still no evidence for the delete")
			fx.etcd.serving = map[uint64]bool{2: true, 3: true}
			fx.etcd.leader = 2
			fx.etcd.epoch = 3
			fx.etcd.terms = map[uint64]uint64{2: heldObsRaftTerm + 2, 3: heldObsRaftTerm + 3}
			Expect(probe.replaySurvivorsWhy(ctx, liveOn(probe, q), member(q, 1))).To(ContainSubstring("raft term"),
				"fixture premise: the survivors' answers span a leadership change")
			res, err = pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			updating = condOn(rr, q, conditionUpdating)
			Expect(updating).NotTo(BeNil())
			Expect(updating.Reason).To(Equal(reasonRollbackUnproven), "the rollback's hold stands: %s", condString(updating))
			lost = condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).To(Equal(metav1.ConditionFalse),
				"ROLLBACK_OBSERVATION (recovery): a reachable majority answers with one leader; got %s", condString(lost))
			Expect(lost.Reason).To(Equal("QuorumIntact"))
			expectFresh(rr, q, "ROLLBACK recovery", 3, []int{2, 3}, nil)
			saneRequeue("ROLLBACK recovery", res, err)
			expectRollbackHeld(fx, rr, q, "ROLLBACK recovery", intentRaw, stepRaw, members, roster, phaseBefore)
		})
	})

	Context("a pending drift restart whose live listing does not answer", func() {

		// committedRestart drives the #68 commit: the first pass commits
		// member 1's drift restart against its freshly measured three-voter
		// roster and deletes its pod once; the member operator then reports
		// the pod missing and voter 1 is silent.
		committedRestart := func(q string) (*heldObsFixture, *EtcdClusterReconciler, string, []string) {
			fx := newFixture(q, 2, map[int]bool{1: true})
			roster := rosterOf(fx)
			rr := freshReconciler(fx)
			res, err := pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).To(Equal(requeuePKI), "fixture premise: the restart is committed")
			live := liveOn(rr, q)
			intent, pending, perr := parseDriftIntent(live)
			Expect(perr).NotTo(HaveOccurred())
			Expect(pending).To(BeTrue())
			Expect(intent.Member).To(Equal(member(q, 1)))
			Expect(intent.PodUID).To(Equal(string(podUID(q, 1, 0))))
			Expect(intent.ClusterID).To(Equal(fakeClusterID), "fixture premise: the measured cluster")
			Expect(intent.RaftID).To(Equal(uint64(1)), "fixture premise: the measured voter seat")
			Expect(intent.Voters).To(HaveLen(3), "fixture premise: the measured three-voter roster")
			ids := make([]uint64, 0, len(intent.Voters))
			for _, v := range intent.Voters {
				ids = append(ids, v.ID)
			}
			Expect(ids).To(ConsistOf(uint64(1), uint64(2), uint64(3)), "fixture premise: the original cluster's voters")
			raw := live.Annotations[driftIntentAnnotation]
			expectNoDisruption(fx, rr, q, "commit", true, nil, roster)
			memberAway(fx, q, 1)
			fx.etcd.serving[1] = false
			return fx, rr, raw, roster
		}

		expectDriftHeld := func(fx *heldObsFixture, rr *EtcdClusterReconciler, q, tag, raw string, roster []string) {
			live := liveOn(rr, q)
			Expect(live.Annotations[driftIntentAnnotation]).To(Equal(raw), "%s: the exact committed record stands", tag)
			_, pending, perr := parseDriftIntent(live)
			Expect(perr).NotTo(HaveOccurred())
			Expect(pending).To(BeTrue(), "%s: the unproven return is not released", tag)
			drifting := meta.FindStatusCondition(live.Status.Conditions, conditionDriftRolling)
			Expect(drifting).NotTo(BeNil(), "%s: the drift roll is reported", tag)
			Expect(drifting.Status).To(Equal(metav1.ConditionTrue), "%s: the roll is still waiting: %s", tag, condString(drifting))
			Expect(drifting.Reason).NotTo(Equal("Completed"))
			expectNoDisruption(fx, rr, q, tag, true, nil, roster)
		}

		It("reads False/QuorumIntact from two recorded voters agreeing on a recorded leader, while the roll and every membership action stay held", func() {
			const q = "hos1"
			fx, rr, raw, roster := committedRestart(q)

			By("current positive control: the listing answers, member 1 is away; the hold observes intact")
			fx.etcd.epoch = 2
			res, err := pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			lost := condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).To(Equal(metav1.ConditionFalse), "control: the stimuli reach the health phase: %s", condString(lost))
			saneRequeue("ROSTER control", res, err)
			expectDriftHeld(fx, rr, q, "ROSTER control", raw, roster)

			By("a fresh controller; the linearizable listing stops answering while voters 2 and 3 answer with leader 2")
			rr = freshReconciler(fx)
			fx.etcd.listErr = errHeldObsListUnavailable
			fx.etcd.epoch = 3
			_, lerr := fx.etcd.MemberList(ctx)
			Expect(lerr).To(HaveOccurred(), "fixture premise: the membership cannot be listed")
			st, serr := fx.etcd.Status(ctx, clientEp(3))
			Expect(serr).NotTo(HaveOccurred())
			Expect(st.Header.ClusterId).To(Equal(fakeClusterID), "fixture premise: the original cluster answers")
			Expect(st.IsLearner).To(BeFalse(), "fixture premise: a nonlearner answers")
			dialsBefore := len(fx.dials())
			res, err = pass(rr, q)
			Expect(err).NotTo(HaveOccurred(), "the held pass is no error")
			Expect(len(fx.dials())).To(BeNumerically(">", dialsBefore), "fixture premise: the pass reached the health phase")
			lost = condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).To(Equal(metav1.ConditionFalse),
				"ROSTER_OBSERVATION: two distinct nonlearner voters of the measured three-voter roster answer for the recorded "+
					"cluster and agree on recorded voter 2 as leader; QuorumLost must read False/QuorumIntact as on merged #68 even "+
					"though the listing does not answer; got %s", condString(lost))
			Expect(lost.Reason).To(Equal("QuorumIntact"))
			Expect(lastDial(fx)).To(ContainElements(clientEp(1), clientEp(2), clientEp(3)), "the recorded roster is dialed")
			expectFresh(rr, q, "ROSTER observation", 3, []int{2, 3}, []int{1})
			saneRequeue("ROSTER observation", res, err)
			expectDriftHeld(fx, rr, q, "ROSTER observation", raw, roster)
		})

		It("replaces an Unknown with the current observation: a measured loss, then an intact recorded majority", func() {
			const q = "hos2"
			fx, _, raw, roster := committedRestart(q)
			rr := freshReconciler(fx)
			fx.etcd.listErr = errHeldObsListUnavailable

			By("voters 2 and 3 answer but name a leader no recorded voter is: never intact")
			fx.etcd.serving = map[uint64]bool{2: true, 3: true}
			fx.etcd.leader = heldObsForeignLeader
			fx.etcd.epoch = 2
			res, err := pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			lost := condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).NotTo(Equal(metav1.ConditionFalse), "a foreign leader is never intact: %s", condString(lost))
			saneRequeue("ROSTER foreign leader", res, err)
			expectDriftHeld(fx, rr, q, "ROSTER foreign leader", raw, roster)

			By("voter 3 falls silent: one of the measured three answers — a current QuorumLost")
			fx.etcd.serving = map[uint64]bool{2: true}
			fx.etcd.leader = 0
			fx.etcd.epoch = 3
			res, err = pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			lost = condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).To(Equal(metav1.ConditionTrue), "the previous verdict is replaced by the measured loss: %s", condString(lost))
			Expect(lost.Reason).To(Equal("QuorumLost"))
			Expect(lost.Message).To(ContainSubstring(member(q, 2) + "@" + plane(q, 2) + " term="))
			expectFresh(rr, q, "ROSTER loss", 3, []int{2}, []int{1, 3})
			saneRequeue("ROSTER loss", res, err)
			expectDriftHeld(fx, rr, q, "ROSTER loss", raw, roster)

			By("voter 3 returns and both agree on recorded voter 2 as leader: the loss is replaced by intact")
			fx.etcd.serving = map[uint64]bool{2: true, 3: true}
			fx.etcd.leader = 2
			fx.etcd.epoch = 4
			res, err = pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			lost = condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).To(Equal(metav1.ConditionFalse),
				"ROSTER_OBSERVATION (unknown replaced): two recorded voters agree on a recorded leader; got %s", condString(lost))
			Expect(lost.Reason).To(Equal("QuorumIntact"))
			expectFresh(rr, q, "ROSTER recovered", 4, []int{2, 3}, []int{1})
			saneRequeue("ROSTER recovered", res, err)
			expectDriftHeld(fx, rr, q, "ROSTER recovered", raw, roster)
		})

		// The controls: ambiguous evidence under the same unanswered listing
		// is never read as an intact quorum, and nothing it shows is
		// permission to act.
		type rosterControl struct {
			name     string
			quorum   string
			stimulus func(e *heldObsEtcd)
			premise  func(fx *heldObsFixture)
			after    func(fx *heldObsFixture, rr *EtcdClusterReconciler, q string)
		}
		controls := []rosterControl{
			{
				name: "a listing answered under another cluster's header is not a serving majority", quorum: "hoc1",
				stimulus: func(e *heldObsEtcd) {
					e.serving = map[uint64]bool{2: true}
					e.leader = 2
					e.listCluster = heldObsForeignCluster
				},
				premise: func(fx *heldObsFixture) {
					ml, err := (&heldObsDial{heldObsEtcd: fx.etcd, dial: []string{clientEp(2)}}).MemberList(ctx)
					Expect(err).NotTo(HaveOccurred(), "control premise: a listing answers")
					Expect(ml.Header.ClusterId).To(Equal(heldObsForeignCluster), "control premise: for another cluster")
				},
			},
			{
				name: "answers for a rebuilt cluster are not the recorded voters", quorum: "hoc2",
				stimulus: func(e *heldObsEtcd) {
					e.serving = map[uint64]bool{2: true, 3: true}
					e.leader = 2
					e.answerCluster = map[uint64]uint64{2: heldObsForeignCluster, 3: heldObsForeignCluster}
				},
				premise: func(fx *heldObsFixture) {
					st, err := fx.etcd.Status(ctx, clientEp(2))
					Expect(err).NotTo(HaveOccurred())
					Expect(st.Header.ClusterId).To(Equal(heldObsForeignCluster), "control premise: a rebuilt cluster answers")
				},
				after: func(fx *heldObsFixture, rr *EtcdClusterReconciler, q string) {
					live := liveOn(rr, q)
					for _, i := range []int{2, 3} {
						if ms := memberStatusOf(&live.Status, member(q, i)); ms != nil {
							Expect(ms.RaftTerm).To(BeNil(), "a foreign cluster's answer is never member %d's telemetry", i)
						}
					}
				},
			},
			{
				name: "one voter answering on two endpoints is one voter", quorum: "hoc3",
				stimulus: func(e *heldObsEtcd) {
					e.serving = map[uint64]bool{2: true, 3: true}
					e.leader = 2
					e.answerAs = map[string]uint64{clientEp(3): 2}
				},
				premise: func(fx *heldObsFixture) {
					st, err := fx.etcd.Status(ctx, clientEp(3))
					Expect(err).NotTo(HaveOccurred())
					Expect(st.Header.MemberId).To(Equal(uint64(2)), "control premise: voter 3's endpoint answers as voter 2")
				},
			},
			{
				name: "a learner's answer never counts toward the majority", quorum: "hoc4",
				stimulus: func(e *heldObsEtcd) {
					e.serving = map[uint64]bool{2: true, 3: true}
					e.leader = 2
					e.learnerAnswers = map[uint64]bool{3: true}
				},
				premise: func(fx *heldObsFixture) {
					st, err := fx.etcd.Status(ctx, clientEp(3))
					Expect(err).NotTo(HaveOccurred())
					Expect(st.IsLearner).To(BeTrue(), "control premise: voter 3 answers as a learner")
				},
			},
			{
				name: "a learner named as leader is no credible leader", quorum: "hoc5",
				stimulus: func(e *heldObsEtcd) {
					e.serving = map[uint64]bool{2: true, 3: true}
					e.leader = 2
					e.learnerAnswers = map[uint64]bool{2: true}
				},
				premise: func(fx *heldObsFixture) {
					st, err := fx.etcd.Status(ctx, clientEp(2))
					Expect(err).NotTo(HaveOccurred())
					Expect(st.IsLearner).To(BeTrue(), "control premise: the named leader answers as a learner")
					Expect(st.Leader).To(Equal(uint64(2)))
				},
			},
			{
				name: "a leader outside the recorded roster is no leader", quorum: "hoc6",
				stimulus: func(e *heldObsEtcd) {
					e.serving = map[uint64]bool{2: true, 3: true}
					e.leader = heldObsForeignLeader
				},
				premise: func(fx *heldObsFixture) {
					st, err := fx.etcd.Status(ctx, clientEp(2))
					Expect(err).NotTo(HaveOccurred())
					Expect(st.Leader).To(Equal(heldObsForeignLeader), "control premise: a foreign leader is named")
				},
			},
		}
		for _, c := range controls {
			It("control: "+c.name, func() {
				fx, _, raw, roster := committedRestart(c.quorum)
				rr := freshReconciler(fx)
				fx.etcd.listErr = errHeldObsListUnavailable
				fx.etcd.epoch = 2
				c.stimulus(fx.etcd)
				c.premise(fx)
				res, err := pass(rr, c.quorum)
				Expect(err).NotTo(HaveOccurred())
				lost := condOn(rr, c.quorum, etcdclusterv1alpha1.ConditionQuorumLost)
				Expect(lost).NotTo(BeNil())
				Expect(lost.Status).NotTo(Equal(metav1.ConditionFalse),
					"%s: ambiguous evidence is never an intact quorum: %s", c.name, condString(lost))
				if c.after != nil {
					c.after(fx, rr, c.quorum)
				}
				saneRequeue(c.name, res, err)
				expectDriftHeld(fx, rr, c.quorum, c.name, raw, roster)
			})
		}

		It("control: a record that never measured its roster stays Unknown/QuorumEvidenceIncomplete without a listing", func() {
			const q = "hoc7"
			fx := newFixture(q, 2, nil)
			rr := freshReconciler(fx)
			_, err := pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)).To(HaveField("Status", metav1.ConditionFalse),
				"control premise: the verdict before the window is intact")
			roster := rosterOf(fx)
			raw := writeUnmeasuredRecord(rr, q)
			podGone(fx, q, 1)
			memberAway(fx, q, 1)

			rr = freshReconciler(fx)
			fx.etcd.serving = map[uint64]bool{2: true, 3: true}
			fx.etcd.leader = 2
			fx.etcd.listErr = errHeldObsListUnavailable
			fx.etcd.epoch = 2
			res, err := pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			lost := condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).To(Equal(metav1.ConditionUnknown),
				"no measured roster and no listing: neither loss nor health is claimed: %s", condString(lost))
			Expect(lost.Reason).To(Equal(reasonQuorumEvidenceIncomplete))
			saneRequeue("ROSTER absent", res, err)
			Expect(liveOn(rr, q).Annotations[driftIntentAnnotation]).To(Equal(raw), "the unmeasured record stands")
			expectNoDisruption(fx, rr, q, "ROSTER absent", false, nil, roster)
		})

		It("guard: with no drift record the same unanswered listing stays Unknown — the recorded-roster reading is not broadened", func() {
			const q = "hoc8"
			fx := newFixture(q, 2, nil)
			healthyPass(fx, q, "ROSTER guard")
			roster := rosterOf(fx)

			rr := freshReconciler(fx)
			fx.etcd.serving = map[uint64]bool{2: true, 3: true}
			fx.etcd.leader = 2
			fx.etcd.listErr = errHeldObsListUnavailable
			fx.etcd.epoch = 2
			res, err := pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			_, pending, _ := parseDriftIntent(liveOn(rr, q))
			Expect(pending).To(BeFalse(), "guard premise: no drift restart stands")
			lost := condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).To(Equal(metav1.ConditionUnknown),
				"without a recorded roster nothing attributes the answers: %s", condString(lost))
			Expect(lost.Reason).To(Equal(reasonQuorumUnknown))
			saneRequeue("ROSTER guard", res, err)
			expectNoDisruption(fx, rr, q, "ROSTER guard", false, nil, roster)
		})
	})
})
