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

// Retiree membership before namespace cleanup after #68 (#15). A queued
// scale-down that coincides with a pending drift restart leaves the
// retirees out of status.placement.current while they are still voters:
// the membership engine is skipped while the restart's record stands. A
// retired plane's per-quorum namespace — and with it the retiree's Member,
// pod and data — may only leave once raft no longer lists that voter. The
// specs drive the production entrypoint (Reconcile) over a three-voter
// quorum: the management cluster and the three planes are controller-runtime
// fake clients behind their API boundaries, and ONE functional etcd
// membership answers every probe the pass builds. Every Namespace delete a
// plane receives is recorded with the raft roster at that instant, in one
// ordered event log alongside the pinned return-probe attempts, the health
// probe, the membership probe, the drift-intent CAS writes, MemberRemove and
// MoveLeader. Only the management-cluster identity is read from the envtest
// API server (managementClusterID); the EtcdCluster, its Dataplanes and the
// plane objects live in the fakes.

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	clientv3 "go.etcd.io/etcd/client/v3"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
	"github.com/openshift/etcd-multicluster-control-operator/internal/fleet"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// errRetireeNotCaughtUp is what a pinned return probe answers on an attempt
// the restarted member cannot serve yet: its pod is Ready and its local
// Status answers, but the linearizable member list routed through it alone
// times out until it has caught up with the leader's commit index.
var errRetireeNotCaughtUp = errors.New(
	"etcdserver: request timed out: the restarted member has not caught up with the leader's commit index yet")

// errRetireeNoDriver is every maintenance driver build's answer: the
// fixture's maintenance is off, and a build is counted, never served.
var errRetireeNoDriver = errors.New("no maintenance driver is built in the retiree cleanup fixture")

// retireeLog is the fixture's one ordered event log: every boundary the
// pass crosses appends to it, so the specs read the order of the early
// hold, the health probe, the late proof, the release, the membership
// phase and every Namespace delete — each delete carrying the raft roster
// of that instant.
type retireeLog struct {
	mu      sync.Mutex
	events  []string
	deletes []retireeNamespaceDelete
}

// retireeNamespaceDelete is one Namespace delete a plane received.
type retireeNamespaceDelete struct {
	seq         int
	plane       int
	namespace   string
	owned       bool
	voterListed bool
	roster      []uint64
	removed     []uint64
	leader      uint64
}

func (l *retireeLog) add(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, fmt.Sprintf(format, args...))
}

// mark opens a pass in the log and returns its index.
func (l *retireeLog) mark(tag string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, "pass:"+tag)
	return len(l.events) - 1
}

func (l *retireeLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.events)
}

func (l *retireeLog) dump() string {
	return strings.Join(l.all(), "\n")
}

func (l *retireeLog) recordDelete(d retireeNamespaceDelete) {
	l.mu.Lock()
	defer l.mu.Unlock()
	d.seq = len(l.events)
	l.events = append(l.events, fmt.Sprintf("ns-delete:dp%d|listed=%t|owned=%t|roster=%v|removed=%v|leader=%d",
		d.plane, d.voterListed, d.owned, d.roster, d.removed, d.leader))
	l.deletes = append(l.deletes, d)
}

func (l *retireeLog) namespaceDeletes() []retireeNamespaceDelete {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.deletes)
}

// retireeIndexOf is the index of the first event at or after from that
// starts with prefix, -1 when none does.
func retireeIndexOf(events []string, prefix string, from int) int {
	if from < 0 {
		return -1
	}
	for i := from; i < len(events); i++ {
		if strings.HasPrefix(events[i], prefix) {
			return i
		}
	}
	return -1
}

// retireeEtcd is the fixture's one functional etcd membership (the
// held-observation fake), with MemberRemove and MoveLeader appended to the
// ordered log together with the leadership and roster they acted on.
type retireeEtcd struct {
	*heldObsEtcd
	log *retireeLog
}

func (e *retireeEtcd) rosterIDs() []uint64 {
	ids := make([]uint64, 0, len(e.members))
	for _, m := range e.members {
		ids = append(ids, m.ID)
	}
	return ids
}

func (e *retireeEtcd) MemberRemove(ctx context.Context, id uint64) (*clientv3.MemberRemoveResponse, error) {
	e.log.add("member-remove:%d|leader=%d|roster=%v", id, e.leader, e.rosterIDs())
	return e.heldObsEtcd.MemberRemove(ctx, id)
}

func (e *retireeEtcd) MoveLeader(ctx context.Context, id uint64) (*clientv3.MoveLeaderResponse, error) {
	e.log.add("move-leader:%d|from=%d", id, e.leader)
	return e.heldObsEtcd.MoveLeader(ctx, id)
}

// retireePinned is one pinned return-probe client (#68): the
// held-observation pinned view of the member's own endpoint, refusing its
// linearizable listing on the attempts the spec scripts as not caught up.
// Each attempt is a distinct client with its own number.
type retireePinned struct {
	*heldObsPinned
	attempt int
	refuse  bool
	log     *retireeLog
}

func (p *retireePinned) MemberList(ctx context.Context, opts ...clientv3.OpOption) (*clientv3.MemberListResponse, error) {
	if p.refuse {
		p.log.add("pinned#%d:refused", p.attempt)
		return nil, errRetireeNotCaughtUp
	}
	ml, err := p.heldObsPinned.MemberList(ctx, opts...)
	if err != nil {
		p.log.add("pinned#%d:failed|%v", p.attempt, err)
	} else {
		p.log.add("pinned#%d:served", p.attempt)
	}
	return ml, err
}

var (
	_ quorumProbe = (*retireeEtcd)(nil)
	_ quorumProbe = (*retireePinned)(nil)
	_ leaderMover = (*retireeEtcd)(nil)
)

// retireePlane is one data plane's Kubernetes API boundary: every call is
// forwarded to the plane's fake client, and every Namespace, Pod and Member
// delete is appended to the ordered log first — a Namespace delete with
// whether the namespace existed and was the quorum's own, and the raft
// roster at that instant.
type retireePlane struct {
	client.Client
	index int
	fx    *retireeFixture
}

func (p *retireePlane) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	switch o := obj.(type) {
	case *corev1.Namespace:
		var ns corev1.Namespace
		err := p.Get(ctx, client.ObjectKey{Name: o.Name}, &ns)
		roster := p.fx.etcd.rosterIDs()
		p.fx.log.recordDelete(retireeNamespaceDelete{
			plane:       p.index,
			namespace:   o.Name,
			owned:       err == nil && fleet.Owns(ns.Labels, metav1.NamespaceDefault, p.fx.quorum),
			voterListed: slices.Contains(roster, uint64(p.index)),
			roster:      roster,
			removed:     slices.Clone(p.fx.etcd.removed),
			leader:      p.fx.etcd.leader,
		})
	case *corev1.Pod:
		p.fx.log.add("pod-delete:dp%d:%s", p.index, o.Name)
	case *memberv1alpha1.Member:
		p.fx.log.add("member-delete:dp%d:%s", p.index, o.Name)
	}
	return p.Client.Delete(ctx, obj, opts...)
}

// retireeMgmt is the management cluster's API boundary: every call goes to
// the backing fake, and an EtcdCluster update that writes or removes the
// drift-restart intent (the CAS of #68) is appended to the ordered log.
type retireeMgmt struct {
	client.Client
	log *retireeLog
}

func (m *retireeMgmt) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	q, ok := obj.(*etcdclusterv1alpha1.EtcdCluster)
	if !ok {
		return m.Client.Update(ctx, obj, opts...)
	}
	var before etcdclusterv1alpha1.EtcdCluster
	had := false
	if err := m.Get(ctx, client.ObjectKeyFromObject(q), &before); err == nil {
		_, had = before.Annotations[driftIntentAnnotation]
	}
	_, has := q.Annotations[driftIntentAnnotation]
	if err := m.Client.Update(ctx, obj, opts...); err != nil {
		return err
	}
	switch {
	case !had && has:
		m.log.add("intent:committed")
	case had && !has:
		m.log.add("intent:released")
	}
	return nil
}

// retireeFixture is one whole-Reconcile quorum: the recording management
// boundary over its backing fake, three recording plane boundaries over
// their fakes, the one etcd membership, and the pinned-probe script.
type retireeFixture struct {
	quorum string
	mgmt   client.Client
	raw    client.Client
	scheme *runtime.Scheme
	etcd   *retireeEtcd
	health func(context.Context, *etcdclusterv1alpha1.EtcdCluster, []string) (quorumProbe, error)
	planes map[int]*planeClient
	edges  map[int]*retireePlane
	log    *retireeLog

	// pinnedAttempts counts every pinned return-probe client built;
	// pinnedScript says, attempt by attempt from the next one on, whether
	// the attempt is refused (not caught up). An exhausted script serves.
	pinnedAttempts int
	pinnedScript   []bool
	driverBuilds   int
}

var _ = Describe("post68 membership before namespace cleanup", func() {
	ctx := context.Background()

	const (
		rcClientPort = int32(30201)
		rcPeerPort   = int32(30202)
		rcReady      = "Ready"
		rcTemplate   = "TemplateChanged"
		// rcPassBound bounds the passes the convergence may take after the
		// pass under test: one suffices for the membership engine, the rest
		// are slack — never a poll and never a sleep.
		rcPassBound = 4
	)

	clock := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)

	plane := func(quorum string, i int) string { return fmt.Sprintf("%s-dp%d", quorum, i) }
	stsName := func(quorum string, i int) string { return "eqo-" + plane(quorum, i) }
	node := func(i int) string { return fmt.Sprintf("rn%d", i) }
	ip := func(i int) string { return fmt.Sprintf("10.17.0.%d", i) }
	clientEp := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), rcClientPort) }
	peerURL := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), rcPeerPort) }
	member := func(quorum string, i int) string { return memberName(quorum, plane(quorum, i)) }
	uid := func(quorum string, i int) types.UID { return types.UID(fmt.Sprintf("rc-uid-%s-%d", quorum, i)) }
	podName := func(quorum string, i int) string { return fmt.Sprintf("pod-%s-%d", quorum, i) }
	podUID := func(quorum string, i, gen int) types.UID {
		return types.UID(fmt.Sprintf("rc-pod-uid-%s-%d-v%d", quorum, i, gen))
	}
	quorumKey := func(quorum string) client.ObjectKey {
		return client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: quorum}
	}
	nsName := func(quorum string) string { return planeNS(fixtureNamespace, quorum) }
	memberKey := func(quorum string, i int) client.ObjectKey {
		return client.ObjectKey{Namespace: nsName(quorum), Name: member(quorum, i)}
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
				Type: conditionPodTemplateStale, Status: metav1.ConditionTrue, Reason: rcTemplate, LastTransitionTime: metav1.Now(),
			})
		}
		return &memberv1alpha1.Member{
			ObjectMeta: metav1.ObjectMeta{Namespace: nsName(quorum), Name: member(quorum, i), UID: uid(quorum, i)},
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
				ClientNodePort: rcClientPort, PeerNodePort: rcPeerPort,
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
			Namespace: nsName(quorum), Name: podName(quorum, i),
			UID:    podUID(quorum, i, gen),
			Labels: map[string]string{quorumLabel: quorum},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: gvk.GroupVersion().String(), Kind: gvk.Kind,
				Name: member(quorum, i), UID: uid(quorum, i), Controller: &isController,
			}},
		}}
	}

	// newFixture is an already-bootstrapped, settled three-voter quorum at
	// its declared image, member 1 reporting a stale pod template and
	// member 2 leading: the first pass commits member 1's drift restart.
	newFixture := func(quorum string) *retireeFixture {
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
		fx := &retireeFixture{
			quorum: quorum, planes: map[int]*planeClient{}, edges: map[int]*retireePlane{}, log: &retireeLog{},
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
		for i := 1; i <= 3; i++ {
			m := servingMember(quorum, i, i == 1)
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
						Reason: rcReady, LastTransitionTime: metav1.Now(),
					}}},
				},
				readyCert(m.Name),
				&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: m.Name + "-tls", Namespace: metav1.NamespaceDefault},
					Data: map[string][]byte{testCertKey: crt, corev1.TLSPrivateKeyKey: key, testCACertKey: ca.certPEM}},
			)
			pc := &planeClient{Client: fake.NewClientBuilder().WithScheme(remoteScheme()).
				WithObjects(m, memberPod(quorum, i, 0)).Build()}
			edge := &retireePlane{Client: pc, index: i, fx: fx}
			fx.planes[i] = pc
			fx.edges[i] = edge
			remote[stsName(quorum, i)] = edge
		}
		q.Status.Placement.Target = target
		q.Status.Placement.Current = append([]etcdclusterv1alpha1.PlacementMember{}, target...)
		q.Status.AppliedImage = q.Spec.Image
		q.Status.AppliedVersion = q.Spec.DeliveredVersion
		q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: fixtureImage, EtcdVersion: fixtureVersion}
		fx.raw = fake.NewClientBuilder().WithScheme(mgmtScheme).
			WithStatusSubresource(&etcdclusterv1alpha1.EtcdCluster{}, &etcdclusterv1alpha1.Dataplane{}).
			WithObjects(append(objects, q)...).Build()
		fx.mgmt = &retireeMgmt{Client: fx.raw, log: fx.log}
		fx.scheme = mgmtScheme

		fx.etcd = &retireeEtcd{
			heldObsEtcd: &heldObsEtcd{
				fakeCluster: &fakeCluster{}, leader: 2,
				serving:        map[uint64]bool{1: true, 2: true, 3: true},
				learnerAnswers: map[uint64]bool{}, terms: map[uint64]uint64{},
				answerCluster: map[uint64]uint64{}, answerAs: map[string]uint64{},
				epoch: 1,
			},
			log: fx.log,
		}
		for i := 1; i <= 3; i++ {
			v := voter(uint64(i), member(quorum, i), peerURL(i))
			v.ClientURLs = []string{clientEp(i)}
			fx.etcd.members = append(fx.etcd.members, v)
		}
		dial, _ := newHeldObsDialFactory(fx.etcd.heldObsEtcd)
		fx.health = func(c context.Context, qq *etcdclusterv1alpha1.EtcdCluster, endpoints []string) (quorumProbe, error) {
			fx.log.add("health-probe|endpoints=%v|roster=%v", endpoints, fx.etcd.rosterIDs())
			return dial(c, qq, endpoints)
		}
		return fx
	}

	// reconcilerFor is the controller over the fixture, every probe wired to
	// the one membership and logged; it runs every pass of a spec, the way
	// one operator process would.
	reconcilerFor := func(fx *retireeFixture) *EtcdClusterReconciler {
		rr := &EtcdClusterReconciler{
			Client: fx.mgmt, Scheme: fx.scheme, Recorder: events, ClusterID: managementClusterID(),
			APIReader: fx.raw, dataplane: newCache(), drift: newDriftTracker(),
			failures: newFailureTracker(), measurements: newMeasurementCache(),
			OperatorImage:  testOperatorImage,
			MaintenanceNow: func() time.Time { return clock },
		}
		rr.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
			fx.log.add("quorum-probe|roster=%v", fx.etcd.rosterIDs())
			return fx.etcd, nil
		}
		rr.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster, []memberPlacement) (quorumProbe, error) {
			fx.log.add("membership-probe|roster=%v", fx.etcd.rosterIDs())
			return fx.etcd, nil
		}
		rr.buildPinnedProbe = func(_ context.Context, _ *etcdclusterv1alpha1.EtcdCluster, ep string) (quorumProbe, error) {
			fx.pinnedAttempts++
			refuse := false
			if len(fx.pinnedScript) > 0 {
				refuse, fx.pinnedScript = fx.pinnedScript[0], fx.pinnedScript[1:]
			}
			fx.log.add("pinned#%d:dial|ep=%s|roster=%v", fx.pinnedAttempts, ep, fx.etcd.rosterIDs())
			return &retireePinned{
				heldObsPinned: &heldObsPinned{heldObsEtcd: fx.etcd.heldObsEtcd, ep: ep},
				attempt:       fx.pinnedAttempts, refuse: refuse, log: fx.log,
			}, nil
		}
		rr.healthProbeFor = fx.health
		rr.buildMaintenanceDriver = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
			[]memberPlacement) (maintenanceDriver, error) {
			fx.driverBuilds++
			fx.log.add("maintenance-driver")
			return nil, errRetireeNoDriver
		}
		return rr
	}

	pass := func(fx *retireeFixture, rr *EtcdClusterReconciler, tag string) (int, ctrl.Result, error) {
		start := fx.log.mark(tag)
		res, err := rr.Reconcile(ctx, ctrl.Request{NamespacedName: quorumKey(fx.quorum)})
		return start, res, err
	}
	liveOn := func(fx *retireeFixture) *etcdclusterv1alpha1.EtcdCluster {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(fx.raw.Get(ctx, quorumKey(fx.quorum), &live)).To(Succeed())
		return &live
	}
	condOn := func(fx *retireeFixture, t string) *metav1.Condition {
		return meta.FindStatusCondition(liveOn(fx).Status.Conditions, t)
	}
	condString := func(c *metav1.Condition) string {
		if c == nil {
			return condAbsent
		}
		return fmt.Sprintf("%s/%s (%q)", c.Status, c.Reason, c.Message)
	}
	targetNames := func(q *etcdclusterv1alpha1.EtcdCluster) []string {
		names := make([]string, 0, len(q.Status.Placement.Target))
		for _, pm := range q.Status.Placement.Target {
			names = append(names, pm.Member)
		}
		return names
	}
	memberOn := func(fx *retireeFixture, i int) *memberv1alpha1.Member {
		var m memberv1alpha1.Member
		Expect(fx.planes[i].Get(ctx, memberKey(fx.quorum, i), &m)).To(Succeed())
		return &m
	}
	namespaceOn := func(fx *retireeFixture, i int) (*corev1.Namespace, error) {
		var ns corev1.Namespace
		err := fx.planes[i].Get(ctx, client.ObjectKey{Name: nsName(fx.quorum)}, &ns)
		return &ns, err
	}
	expectOwnedNamespace := func(fx *retireeFixture, i int, tag string) {
		ns, err := namespaceOn(fx, i)
		Expect(err).NotTo(HaveOccurred(), "%s: the quorum's namespace stands on %s", tag, plane(fx.quorum, i))
		Expect(fleet.Owns(ns.Labels, metav1.NamespaceDefault, fx.quorum)).To(BeTrue(),
			"%s: the namespace on %s is the quorum's own", tag, plane(fx.quorum, i))
	}
	intentPending := func(fx *retireeFixture) bool {
		_, pending, perr := parseDriftIntent(liveOn(fx))
		Expect(perr).NotTo(HaveOccurred())
		return pending
	}

	// commitRestart runs the first pass: member 1's drift restart is
	// committed against its freshly measured three-voter roster and its pod
	// deleted once under the UID precondition; projection has created the
	// quorum's namespace on every plane, and every plane is remembered.
	commitRestart := func(fx *retireeFixture, rr *EtcdClusterReconciler) {
		q := fx.quorum
		start, res, err := pass(fx, rr, "commit")
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(requeuePKI), "fixture premise: the first pass commits the restart; log:\n%s", fx.log.dump())
		intent, pending, perr := parseDriftIntent(liveOn(fx))
		Expect(perr).NotTo(HaveOccurred())
		Expect(pending).To(BeTrue(), "fixture premise: the restart is recorded")
		Expect(intent.Member).To(Equal(member(q, 1)))
		Expect(intent.PodUID).To(Equal(string(podUID(q, 1, 0))))
		Expect(intent.ClusterID).To(Equal(fakeClusterID), "fixture premise: the measured cluster")
		Expect(intent.RaftID).To(Equal(uint64(1)), "fixture premise: the measured voter seat")
		Expect(intent.Voters).To(HaveLen(3), "fixture premise: the measured three-voter roster")
		Expect(retireeIndexOf(fx.log.all(), "intent:committed", start)).To(BeNumerically(">", start),
			"fixture premise: the commit crossed the management boundary")
		Expect(fx.planes[1].podDeletes).To(Equal([]podDelete{{name: podName(q, 1), uid: string(podUID(q, 1, 0))}}),
			"fixture premise: member 1's pod was deleted once under its UID precondition")
		knownDataplanes := liveOn(fx).Status.KnownDataplanes
		known := make([]string, 0, len(knownDataplanes))
		for _, k := range knownDataplanes {
			known = append(known, k.Name)
		}
		Expect(known).To(ContainElements(plane(q, 1), plane(q, 2), plane(q, 3)),
			"fixture premise: every plane the quorum used is remembered")
		for i := 1; i <= 3; i++ {
			expectOwnedNamespace(fx, i, "fixture premise")
		}
		Expect(fx.log.namespaceDeletes()).To(BeEmpty(), "fixture premise: no namespace was deleted")
		Expect(fx.etcd.removed).To(BeEmpty(), "fixture premise: no voter was removed")
	}

	// memberAway is the member operator's view while the deleted pod is
	// missing: not running, the drift report still standing; voter 1 is
	// silent.
	memberAway := func(fx *retireeFixture) {
		m := memberOn(fx, 1)
		m.Status.Conditions = []metav1.Condition{
			{Type: updPodRunning, Status: metav1.ConditionFalse, Reason: updPodStarting, LastTransitionTime: metav1.Now()},
			{Type: conditionPodTemplateStale, Status: metav1.ConditionTrue, Reason: rcTemplate, LastTransitionTime: metav1.Now()},
		}
		Expect(fx.planes[1].Update(ctx, m)).To(Succeed())
		fx.etcd.serving[1] = false
	}

	// memberBack is the member operator recreating the pod from the template
	// it renders: a NEW pod under the same name, owned by the same Member,
	// Running and Ready; the Member reports it running and no longer stale;
	// voter 1 answers its local Status again.
	memberBack := func(fx *retireeFixture) {
		pod := memberPod(fx.quorum, 1, 1)
		Expect(fx.planes[1].Create(ctx, pod)).To(Succeed())
		pod.Status = corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{
			Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now(),
		}}}
		Expect(fx.planes[1].Status().Update(ctx, pod)).To(Succeed())
		m := memberOn(fx, 1)
		m.Status.Conditions = []metav1.Condition{
			{Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now()},
		}
		Expect(fx.planes[1].Update(ctx, m)).To(Succeed())
		fx.etcd.serving[1] = true
	}

	// scaleToOne is the user's scale-down request.
	scaleToOne := func(fx *retireeFixture, rr *EtcdClusterReconciler) {
		live := liveOn(fx)
		live.Spec.Members = 1
		Expect(rr.Update(ctx, live)).To(Succeed())
	}

	// heldPass runs one pass while member 1 is still away: the restart holds,
	// the membership engine is skipped, and the status write drops the
	// retirees from current while raft still lists them.
	heldPass := func(fx *retireeFixture, rr *EtcdClusterReconciler, tag string) {
		q := fx.quorum
		start, res, err := pass(fx, rr, tag)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(requeuePKI), "%s premise: the pending restart holds the pass", tag)
		evs := fx.log.all()
		Expect(retireeIndexOf(evs, "membership-probe", start)).To(Equal(-1),
			"%s premise: the membership engine is skipped behind the pending restart; log:\n%s", tag, fx.log.dump())
		live := liveOn(fx)
		Expect(currentMemberNames(live)).To(Equal([]string{member(q, 1)}),
			"%s premise: the held pass persisted current without the retirees", tag)
		Expect(targetNames(live)).To(Equal([]string{member(q, 1)}), "%s premise: the target keeps member 1 alone", tag)
		Expect(fx.etcd.rosterIDs()).To(Equal([]uint64{1, 2, 3}), "%s premise: raft still lists every voter", tag)
		Expect(fx.etcd.removed).To(BeEmpty())
		Expect(fx.log.namespaceDeletes()).To(BeEmpty(), "%s premise: no namespace delete", tag)
		Expect(intentPending(fx)).To(BeTrue(), "%s premise: the restart record stands", tag)
	}

	// raceReadyPremises checks the state the pass under test starts from:
	// every guard that pass crosses is at the value a real controller would
	// meet in this window, observed — not forced.
	raceReadyPremises := func(fx *retireeFixture, tag string) {
		q := fx.quorum
		live := liveOn(fx)
		Expect(live.Spec.Members).To(Equal(int32(1)), "%s premise: the scale-down is declared", tag)
		Expect(intentPending(fx)).To(BeTrue(), "%s premise: member 1's restart is still pending", tag)
		_, terr := effectiveTargetOf(live)
		Expect(terr).NotTo(HaveOccurred(), "%s premise: the desired configuration resolves", tag)
		Expect(live.Status.AppliedImage).To(Equal(live.Spec.Image), "%s premise: no version roll is due", tag)
		Expect(live.Status.AppliedVersion).To(Equal(live.Spec.DeliveredVersion), "%s premise: no version roll is due", tag)
		Expect(live.Status.Maintenance.Recovery.Held()).To(BeFalse(), "%s premise: no defrag recovery hold", tag)
		Expect(live.Status.Maintenance.Action.Configured()).To(BeFalse(), "%s premise: no defrag claim", tag)
		var pod corev1.Pod
		Expect(fx.planes[1].Get(ctx, client.ObjectKey{Namespace: nsName(q), Name: podName(q, 1)}, &pod)).To(Succeed())
		Expect(pod.UID).To(Equal(podUID(q, 1, 1)), "%s premise: the recreated pod is a new incarnation", tag)
		Expect(podReady(&pod)).To(BeTrue(), "%s premise: the recreated pod is Running and Ready", tag)
		Expect(podOwnedByMember(&pod, uid(q, 1))).To(BeTrue(), "%s premise: the recreated pod is the Member's own", tag)
		m := memberOn(fx, 1)
		Expect(memberReady(m)).To(Equal(metav1.ConditionTrue), "%s premise: the Member reports its pod running", tag)
		Expect(podTemplateStale(m)).To(BeFalse(), "%s premise: the Member no longer reports drift", tag)
		Expect(fx.etcd.rosterIDs()).To(Equal([]uint64{1, 2, 3}), "%s premise: raft lists all three voters", tag)
		for i := 1; i <= 3; i++ {
			st, err := fx.etcd.Status(ctx, clientEp(i))
			Expect(err).NotTo(HaveOccurred(), "%s premise: voter %d answers its local Status", tag, i)
			Expect(st.Leader).To(Equal(uint64(2)), "%s premise: voter %d names leader 2", tag, i)
		}
		for i := 2; i <= 3; i++ {
			expectOwnedNamespace(fx, i, tag+" premise (retired plane)")
		}
		Expect(fx.log.namespaceDeletes()).To(BeEmpty(), "%s premise: no namespace delete yet", tag)
	}

	// retireesGone reports the clean end state: both retirees out of raft
	// and both retired planes' namespaces gone.
	retireesGone := func(fx *retireeFixture) bool {
		if !slices.Contains(fx.etcd.removed, 2) || !slices.Contains(fx.etcd.removed, 3) {
			return false
		}
		for i := 2; i <= 3; i++ {
			if _, err := namespaceOn(fx, i); !apierrors.IsNotFound(err) {
				return false
			}
		}
		return true
	}

	// converge runs bounded further passes until the retirees are gone,
	// calling afterPass after each.
	converge := func(fx *retireeFixture, rr *EtcdClusterReconciler, tag string, afterPass func(string)) {
		for i := 1; i <= rcPassBound && !retireesGone(fx); i++ {
			ptag := fmt.Sprintf("%s converge %d", tag, i)
			_, res, err := pass(fx, rr, ptag)
			Expect(err).NotTo(HaveOccurred(), "%s: the pass is no error; log:\n%s", ptag, fx.log.dump())
			Expect(res.RequeueAfter).To(BeNumerically(">", 0), "%s: the pass requeues itself", ptag)
			if afterPass != nil {
				afterPass(ptag)
			}
		}
	}

	// expectClean is the positive end state: each retiree left raft after the
	// leadership moved off the retiring leader, both retired namespaces are
	// gone (no leak), and the retained voter — its Member, its recreated pod
	// and its namespace — is exactly as it returned.
	expectClean := func(fx *retireeFixture, tag string) {
		q := fx.quorum
		dump := fx.log.dump()
		Expect(fx.etcd.removed).To(ConsistOf(uint64(2), uint64(3)), "%s: both retirees left raft; log:\n%s", tag, dump)
		Expect(fx.etcd.rosterIDs()).To(Equal([]uint64{1}), "%s: the retained voter is the whole roster", tag)
		Expect(fx.etcd.members[0].Name).To(Equal(member(q, 1)), "%s: the retained voter is member 1", tag)
		evs := fx.log.all()
		mv := retireeIndexOf(evs, "move-leader:1|", 0)
		rm2 := retireeIndexOf(evs, "member-remove:2|", 0)
		Expect(mv).To(BeNumerically(">=", 0), "%s: the leadership moved to the retained voter; log:\n%s", tag, dump)
		Expect(rm2).To(BeNumerically(">", mv), "%s: leader safety — the retiring leader 2 lost the leadership before its removal", tag)
		Expect(evs[rm2]).To(ContainSubstring("|leader=1|"), "%s: voter 2 was no longer leading when removed", tag)
		for i := 2; i <= 3; i++ {
			_, err := namespaceOn(fx, i)
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%s: no leak — the retired plane %s's namespace is gone: %v",
				tag, plane(q, i), err)
			owned := 0
			for _, d := range fx.log.namespaceDeletes() {
				if d.plane == i && d.owned {
					owned++
				}
			}
			Expect(owned).To(BeNumerically(">=", 1), "%s: the owned namespace on %s was deleted by the controller", tag, plane(q, i))
		}
		expectOwnedNamespace(fx, 1, tag+": the retained voter's namespace stays")
		Expect(memberOn(fx, 1).UID).To(Equal(uid(q, 1)), "%s: the retained Member is the same object", tag)
		var pod corev1.Pod
		Expect(fx.planes[1].Get(ctx, client.ObjectKey{Namespace: nsName(q), Name: podName(q, 1)}, &pod)).To(Succeed())
		Expect(pod.UID).To(Equal(podUID(q, 1, 1)), "%s: the retained voter's recreated pod keeps serving", tag)
		Expect(fx.planes[1].podDeletes).To(Equal([]podDelete{{name: podName(q, 1), uid: string(podUID(q, 1, 0))}}),
			"%s: the retained voter lost only the pod its committed restart deleted", tag)
		Expect(fx.planes[2].podDeletes).To(BeEmpty(), "%s: the shrink removes voters, it never deletes pods", tag)
		Expect(fx.planes[3].podDeletes).To(BeEmpty(), "%s: the shrink removes voters, it never deletes pods", tag)
		Expect(retireeIndexOf(evs, "member-delete:dp1:", 0)).To(Equal(-1), "%s: the retained Member is never deleted", tag)
		Expect(intentPending(fx)).To(BeFalse(), "%s: the restart record is spent", tag)
	}

	// expectRetainedNamespaceUntouched: the retained voter's namespace is
	// never the subject of a delete.
	expectRetainedNamespaceUntouched := func(fx *retireeFixture, tag string) {
		for _, d := range fx.log.namespaceDeletes() {
			Expect(d.plane).NotTo(Equal(1), "%s: the retained voter's namespace on %s is never deleted; log:\n%s",
				tag, plane(fx.quorum, 1), fx.log.dump())
		}
	}

	// expectNoStillVotingRetireeNamespaceDelete is the property under test:
	// at the instant any owned retiree namespace delete reached a plane, raft
	// no longer listed that plane's voter.
	expectNoStillVotingRetireeNamespaceDelete := func(fx *retireeFixture, tag string) {
		q := fx.quorum
		for _, d := range fx.log.namespaceDeletes() {
			if d.plane == 1 || !d.owned {
				continue
			}
			Expect(d.voterListed).To(BeFalse(),
				"NAMESPACE_BEFORE_RETIREE_REMOVAL: %s: the owned namespace %s on retired plane %s was deleted (event #%d) while raft "+
					"still listed its voter %d — roster at that instant %v, MemberRemove calls so far %v, leader %d; the "+
					"retiree's Member, pod and data leave with the namespace while it still counts toward the quorum. "+
					"Ordered events:\n%s",
				tag, d.namespace, plane(q, d.plane), d.seq, d.plane, d.roster, d.removed, d.leader, fx.log.dump())
		}
	}

	type raceVariant struct {
		name          string
		quorum        string
		heldPassFirst bool
	}
	variants := []raceVariant{
		{
			name:   "a held pass dropped the retirees from current before the member returned",
			quorum: "rcn1", heldPassFirst: true,
		},
		{
			name:   "the scale-down lands in the very pass that proves the member's return",
			quorum: "rcn2", heldPassFirst: false,
		},
	}
	for _, v := range variants {
		It("NEGATIVE: "+v.name+": an early hold and a late proof in one pass never delete a still-voting retiree's namespace", func() {
			fx := newFixture(v.quorum)
			rr := reconcilerFor(fx)
			commitRestart(fx, rr)

			if v.heldPassFirst {
				By("member 1 is away and the user asks for one member: a held pass drops the retirees from current")
				memberAway(fx)
				scaleToOne(fx, rr)
				heldPass(fx, rr, "held")
				By("the member operator recreates member 1's pod; it is Ready and answers its local Status")
				memberBack(fx)
			} else {
				By("the member operator recreates member 1's pod and the user asks for one member at once")
				memberBack(fx)
				scaleToOne(fx, rr)
			}
			raceReadyPremises(fx, "race")

			By("the pass under test: the first pinned attempt is not caught up yet, every later attempt serves")
			fx.pinnedScript = []bool{true}
			firstAttempt := fx.pinnedAttempts + 1
			start, res, err := pass(fx, rr, "race")
			Expect(err).NotTo(HaveOccurred(), "the pass is no error; log:\n%s", fx.log.dump())
			Expect(res.RequeueAfter).To(BeNumerically(">", 0), "the pass requeues itself")
			Expect(res.RequeueAfter).To(BeNumerically("<=", requeueSteady), "the requeue is bounded")
			evs := fx.log.all()

			// The sequence the review names, observed at the boundaries: the
			// early resolution's own pinned attempt refused, the membership
			// engine skipped, the health probe after it, a DISTINCT later
			// pinned attempt serving the proof, the release written after it.
			early := retireeIndexOf(evs, fmt.Sprintf("pinned#%d:refused", firstAttempt), start)
			Expect(early).To(BeNumerically(">", start),
				"sequence premise: the early resolution dialed its own pinned attempt and was refused; log:\n%s", fx.log.dump())
			health := retireeIndexOf(evs, "health-probe|", early)
			Expect(health).To(BeNumerically(">", early), "sequence premise: the health phase probed after the early hold")
			late := retireeIndexOf(evs, fmt.Sprintf("pinned#%d:served", firstAttempt+1), health)
			Expect(late).To(BeNumerically(">", health),
				"sequence premise: a distinct second pinned attempt, after the health probe, served the return proof")
			released := retireeIndexOf(evs, "intent:released", late)
			Expect(released).To(BeNumerically(">", late), "sequence premise: the record was released on the late proof")
			Expect(retireeIndexOf(evs, "membership-probe", start)).To(Equal(-1),
				"sequence premise: the membership engine was skipped for the whole pass")
			Expect(intentPending(fx)).To(BeFalse(), "sequence premise: the restart is resolved")

			// The intermediate guards the pass crossed, each observed.
			healthy := condOn(fx, conditionQuorumHealthy)
			Expect(healthy).NotTo(BeNil())
			Expect(healthy.Status).To(Equal(metav1.ConditionTrue),
				"guard premise: the health gate's snapshot was Healthy: %s", condString(healthy))
			Expect(healthy.Message).To(ContainSubstring("Quorum of 3 members healthy"),
				"guard premise: the healthy snapshot counted all three voters, the retirees included")
			if c := condOn(fx, conditionUpdating); c != nil {
				Expect(c.Status).NotTo(Equal(metav1.ConditionTrue), "guard premise: the update phase rolled nothing: %s", condString(c))
			}
			drifting := condOn(fx, conditionDriftRolling)
			Expect(drifting).NotTo(BeNil())
			Expect(drifting.Status).To(Equal(metav1.ConditionFalse), "guard premise: the drift roll completed: %s", condString(drifting))
			Expect(drifting.Reason).To(Equal("Completed"))
			Expect(fx.etcd.removed).To(BeEmpty(), "guard premise: no MemberRemove ran in the pass")
			Expect(fx.driverBuilds).To(BeZero(), "guard premise: the maintenance phase built no driver")

			expectRetainedNamespaceUntouched(fx, "race")
			for _, d := range fx.log.namespaceDeletes() {
				Expect(d.seq).To(BeNumerically(">", released),
					"ordering premise: a namespace delete in the pass followed the release; log:\n%s", fx.log.dump())
			}
			expectNoStillVotingRetireeNamespaceDelete(fx, "race")

			By("later passes converge: each retiree leaves raft, then its namespace")
			converge(fx, rr, "race", func(tag string) {
				expectRetainedNamespaceUntouched(fx, tag)
				expectNoStillVotingRetireeNamespaceDelete(fx, tag)
			})
			expectClean(fx, "race")
		})
	}

	It("positive control: a late refusal keeps the hold through the pass, and an early proof removes each retiree before its namespace", func() {
		const q = "rcp1"
		fx := newFixture(q)
		rr := reconcilerFor(fx)
		commitRestart(fx, rr)
		memberAway(fx)
		scaleToOne(fx, rr)
		heldPass(fx, rr, "held")
		memberBack(fx)
		raceReadyPremises(fx, "control")

		By("both pinned attempts of the pass are refused: the hold stands through the drift phase")
		fx.pinnedScript = []bool{true, true}
		first := fx.pinnedAttempts + 1
		start, res, err := pass(fx, rr, "both refused")
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(requeuePKI), "the drift phase's hold ends the pass before the steady pass")
		evs := fx.log.all()
		early := retireeIndexOf(evs, fmt.Sprintf("pinned#%d:refused", first), start)
		Expect(early).To(BeNumerically(">", start), "control: the early pinned attempt was refused; log:\n%s", fx.log.dump())
		health := retireeIndexOf(evs, "health-probe|", early)
		Expect(health).To(BeNumerically(">", early), "control: the health phase probed after the early hold")
		late := retireeIndexOf(evs, fmt.Sprintf("pinned#%d:refused", first+1), health)
		Expect(late).To(BeNumerically(">", health), "control: the stimuli reached the drift phase's late attempt")
		Expect(retireeIndexOf(evs, "intent:released", start)).To(Equal(-1), "control: nothing released the record")
		Expect(retireeIndexOf(evs, "membership-probe", start)).To(Equal(-1), "control: the membership engine stayed skipped")
		Expect(fx.log.namespaceDeletes()).To(BeEmpty(), "control: the held pass never reached the retired-plane cleanup")
		Expect(fx.etcd.removed).To(BeEmpty())
		Expect(intentPending(fx)).To(BeTrue(), "control: the record stands")
		drifting := condOn(fx, conditionDriftRolling)
		Expect(drifting).NotTo(BeNil())
		Expect(drifting.Status).To(Equal(metav1.ConditionTrue), "control: the roll still waits: %s", condString(drifting))

		By("the next pass's early attempt serves: the release precedes the membership engine, which shrinks before any cleanup")
		proof := fx.pinnedAttempts + 1
		start, res, err = pass(fx, rr, "early proof")
		Expect(err).NotTo(HaveOccurred(), "log:\n%s", fx.log.dump())
		Expect(res.RequeueAfter).To(BeNumerically(">", 0))
		evs = fx.log.all()
		served := retireeIndexOf(evs, fmt.Sprintf("pinned#%d:served", proof), start)
		Expect(served).To(BeNumerically(">", start), "control: the early attempt served the proof; log:\n%s", fx.log.dump())
		released := retireeIndexOf(evs, "intent:released", served)
		Expect(released).To(BeNumerically(">", served), "control: the release followed the early proof")
		membership := retireeIndexOf(evs, "membership-probe", released)
		Expect(membership).To(BeNumerically(">", released), "control: the membership engine ran after the release")
		moved := retireeIndexOf(evs, "move-leader:1|", membership)
		Expect(moved).To(BeNumerically(">", membership), "control: the leadership moved off retiring leader 2 first")
		rm2 := retireeIndexOf(evs, "member-remove:2|", moved)
		Expect(rm2).To(BeNumerically(">", moved), "control: voter 2 was removed after the leadership move")
		ns2 := retireeIndexOf(evs, "ns-delete:dp2|", rm2)
		Expect(ns2).To(BeNumerically(">", rm2), "control: plane 2's namespace was deleted after voter 2 left raft")
		rm3 := retireeIndexOf(evs, "member-remove:3|", ns2)
		Expect(rm3).To(BeNumerically(">", ns2), "control: voter 3 was removed next")
		ns3 := retireeIndexOf(evs, "ns-delete:dp3|", rm3)
		Expect(ns3).To(BeNumerically(">", rm3), "control: plane 3's namespace was deleted after voter 3 left raft")
		Expect(retireeIndexOf(evs, "ns-delete:dp2|", start)).To(Equal(ns2), "control: no earlier delete on plane 2")
		Expect(retireeIndexOf(evs, "ns-delete:dp3|", start)).To(Equal(ns3), "control: no earlier delete on plane 3")
		for _, d := range fx.log.namespaceDeletes() {
			if d.plane == 1 || !d.owned {
				continue
			}
			Expect(d.voterListed).To(BeFalse(), "control: each owned retiree namespace is deleted only after its voter left raft: %+v", d)
		}
		expectRetainedNamespaceUntouched(fx, "early proof")

		By("the end state is clean within the bound")
		converge(fx, rr, "early proof", func(tag string) { expectRetainedNamespaceUntouched(fx, tag) })
		expectClean(fx, "early proof")
	})
})
