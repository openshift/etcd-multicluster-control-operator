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

// The withdrawn admission's Scaling hold (#15). A three-voter quorum on
// dp1, dp2 and dp4 lost dp4 for a while: the selector admitted the spare
// dp3 as its replacement and the membership phase persisted
// Scaling=True/AwaitingDestinationEnforcement while dp3 proved its
// scheduling constraint. dp4 healed before anything reached raft and the
// admission was withdrawn: status.placement.current and target name the
// same three incumbents (in another order), no successor exists on dp3,
// raft holds no learner, and the object carries no annotation. The
// membership phase's linearizable listing then finds nothing to change and
// returns — and the stale hold made notEvacuable refuse every later
// evacuation with "scaling in progress", so a deleted dp1 never selected
// dp3.
//
// The specs drive the production entrypoint (Reconcile): the management
// cluster and the four planes are controller-runtime fake clients behind
// their API boundaries, and ONE functional etcd membership answers every
// probe the pass builds (the held-observation fake). Every EtcdCluster
// status write is recorded with the Scaling condition it carried, in one
// ordered log alongside the membership-probe builds and every MemberRemove.
// Only the management-cluster identity is read from the envtest API server
// (managementClusterID).

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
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

// wsAwaitingEnforcementMessage is the exact message the membership phase
// persists with Scaling=True/AwaitingDestinationEnforcement.
const wsAwaitingEnforcementMessage = "Waiting for a destination Dataplane to prove the joiner's scheduling constraint enforceable: the successor's Member must carry the architectures its evidence pinned and its rendered pod must hard-constrain them; no voter is removed and no learner is admitted until then"

// wsCondition renders a condition for the ordered log and failure messages.
func wsCondition(c *metav1.Condition) string {
	if c == nil {
		return condAbsent
	}
	return fmt.Sprintf("%s/%s (%q)", c.Status, c.Reason, c.Message)
}

// wsMgmt is the management cluster's API boundary: every call goes to the
// backing fake, and every EtcdCluster status write is appended to the
// ordered log with the Scaling condition it carried.
type wsMgmt struct {
	client.Client
	log *retireeLog
}

func (m *wsMgmt) Status() client.SubResourceWriter {
	return &wsStatusWriter{SubResourceWriter: m.Client.Status(), log: m.log}
}

type wsStatusWriter struct {
	client.SubResourceWriter
	log *retireeLog
}

func (w *wsStatusWriter) note(obj client.Object) {
	if q, ok := obj.(*etcdclusterv1alpha1.EtcdCluster); ok {
		w.log.add("status-write|scaling=%s", wsCondition(meta.FindStatusCondition(q.Status.Conditions, conditionScaling)))
	}
}

func (w *wsStatusWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	w.note(obj)
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

func (w *wsStatusWriter) Patch(ctx context.Context, obj client.Object, patch client.Patch,
	opts ...client.SubResourcePatchOption) error {
	w.note(obj)
	return w.SubResourceWriter.Patch(ctx, obj, patch, opts...)
}

// wsMembershipView is the client the membership engine is handed: the one
// membership (MemberRemove and MoveLeader logged), with its linearizable
// listing failing under listErr, or answered with roster when a spec sets
// one — the listing the membership phase reads, while the health probe
// keeps reading the membership itself.
type wsMembershipView struct {
	*retireeEtcd
	listErr error
	roster  []*etcdserverpb.Member
}

func (v *wsMembershipView) MemberList(ctx context.Context, opts ...clientv3.OpOption) (*clientv3.MemberListResponse, error) {
	if v.listErr != nil {
		return nil, v.listErr
	}
	if v.roster != nil {
		return &clientv3.MemberListResponse{
			Header:  &etcdserverpb.ResponseHeader{ClusterId: fakeClusterID},
			Members: v.roster,
		}, nil
	}
	return v.retireeEtcd.MemberList(ctx, opts...)
}

var _ quorumProbe = (*wsMembershipView)(nil)

// wsFixture is one whole-Reconcile quorum: the recording management
// boundary over its backing fake, four planes (voters on 1, 2 and 4; 3 the
// spare), the one etcd membership and the membership engine's view of it.
type wsFixture struct {
	quorum string
	mgmt   client.Client
	raw    client.Client
	scheme *runtime.Scheme
	etcd   *retireeEtcd
	view   *wsMembershipView
	planes map[int]*planeClient
	log    *retireeLog
}

var _ = Describe("withdrawn scaling hold after a healed destination", func() {
	ctx := context.Background()

	const (
		wsClientPort = int32(30301)
		wsPeerPort   = int32(30302)
		wsReady      = "Ready"
		wsSpare      = 3
	)
	voters := []int{1, 2, 4}

	clock := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	// seeded is the whole-second transition time of every seeded condition,
	// so a round trip through the fake's serialization keeps it exact.
	seeded := metav1.NewTime(time.Date(2026, 12, 28, 11, 0, 0, 0, time.UTC))

	plane := func(quorum string, i int) string { return fmt.Sprintf("%s-dp%d", quorum, i) }
	stsName := func(quorum string, i int) string { return "eqo-" + plane(quorum, i) }
	node := func(i int) string { return fmt.Sprintf("wn%d", i) }
	ip := func(i int) string { return fmt.Sprintf("10.18.0.%d", i) }
	clientEp := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), wsClientPort) }
	peerURL := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), wsPeerPort) }
	member := func(quorum string, i int) string { return memberName(quorum, plane(quorum, i)) }
	uid := func(quorum string, i int) types.UID { return types.UID(fmt.Sprintf("ws-uid-%s-%d", quorum, i)) }
	podName := func(quorum string, i int) string { return fmt.Sprintf("pod-%s-%d", quorum, i) }
	podUID := func(quorum string, i int) types.UID { return types.UID(fmt.Sprintf("ws-pod-uid-%s-%d", quorum, i)) }
	quorumKey := func(quorum string) client.ObjectKey {
		return client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: quorum}
	}
	nsName := func(quorum string) string { return planeNS(fixtureNamespace, quorum) }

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

	// servingMember is a settled voter's Member: bootstrapped, its pod
	// observed running under a pod UID; away is a member whose pod a drift
	// restart deleted and that is not running.
	servingMember := func(quorum string, i int, away bool) *memberv1alpha1.Member {
		running := metav1.Condition{Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now()}
		pod := string(podUID(quorum, i))
		if away {
			running = metav1.Condition{Type: updPodRunning, Status: metav1.ConditionFalse, Reason: updPodStarting, LastTransitionTime: metav1.Now()}
			pod = ""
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
				NodeName: node(i), NodeIP: ip(i), PodName: podName(quorum, i), PodUID: pod,
				ClientNodePort: wsClientPort, PeerNodePort: wsPeerPort,
				Image: fixtureImage, EtcdVersion: fixtureVersion,
				Conditions: []metav1.Condition{running},
			},
		}
	}

	memberPod := func(quorum string, i int) *corev1.Pod {
		gvk, err := apiutil.GVKForObject(&memberv1alpha1.Member{}, remoteScheme())
		Expect(err).NotTo(HaveOccurred())
		isController := true
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Namespace: nsName(quorum), Name: podName(quorum, i), UID: podUID(quorum, i),
			Labels: map[string]string{quorumLabel: quorum},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: gvk.GroupVersion().String(), Kind: gvk.Kind,
				Name: member(quorum, i), UID: uid(quorum, i), Controller: &isController,
			}},
		}}
	}

	// awaitingEnforcement is the hold the withdrawn admission left behind.
	awaitingEnforcement := func() *metav1.Condition {
		return &metav1.Condition{
			Type: conditionScaling, Status: metav1.ConditionTrue, Reason: "AwaitingDestinationEnforcement",
			Message: wsAwaitingEnforcementMessage, ObservedGeneration: 1, LastTransitionTime: seeded,
		}
	}

	// newFixture is an already-bootstrapped three-voter quorum on dp1, dp2
	// and dp4 at its declared image, healthy, with dp3 a Ready spare hosting
	// nothing and current/target naming the same incumbents in another
	// order. scaling is the seeded Scaling condition (nil: absent).
	// restart seeds a genuine pending drift restart of member 1: its pod is
	// gone, its Member reports it not running, voter 1 is silent, and the
	// intent records the measured three-voter roster.
	newFixture := func(quorum string, scaling *metav1.Condition, restart bool) *wsFixture {
		mgmtScheme := runtime.NewScheme()
		Expect(corev1.AddToScheme(mgmtScheme)).To(Succeed())
		Expect(batchv1.AddToScheme(mgmtScheme)).To(Succeed())
		Expect(certmanagerv1.AddToScheme(mgmtScheme)).To(Succeed())
		Expect(etcdclusterv1alpha1.AddToScheme(mgmtScheme)).To(Succeed())

		ca := newTestCA()
		caKey, err := x509.MarshalPKCS8PrivateKey(ca.key)
		Expect(err).NotTo(HaveOccurred())

		q := &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{
				Name: quorum, Namespace: metav1.NamespaceDefault, UID: types.UID(quorum + "-uid"), Generation: 1,
				Finalizers: []string{finalizerName},
			},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members: 3, Image: fixtureImage, DeliveredVersion: fixtureDeliveredVersion,
				Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: quorum + "-vip.quorum.local"},
			},
		}
		fx := &wsFixture{quorum: quorum, planes: map[int]*planeClient{}, log: &retireeLog{}}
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
		for i := 1; i <= 4; i++ {
			dp := &etcdclusterv1alpha1.Dataplane{
				ObjectMeta: metav1.ObjectMeta{Name: plane(quorum, i)},
				Spec: etcdclusterv1alpha1.DataplaneSpec{
					STS: etcdclusterv1alpha1.STSAuth{ClusterName: stsName(quorum, i), RoleARN: testRoleARN},
				},
				Status: etcdclusterv1alpha1.DataplaneStatus{Conditions: []metav1.Condition{{
					Type: etcdclusterv1alpha1.ConditionDataplaneReady, Status: metav1.ConditionTrue,
					Reason: wsReady, LastTransitionTime: metav1.Now(),
				}}},
			}
			if i == 1 {
				// The Dataplane controller's finalizer: a later delete marks
				// the plane deleting instead of removing it.
				dp.Finalizers = []string{dataplaneFinalizer}
			}
			objects = append(objects, dp)
			var planeObjects []client.Object
			if slices.Contains(voters, i) {
				away := restart && i == 1
				m := servingMember(quorum, i, away)
				crt, key := signLeaf(ca, ip(i))
				objects = append(objects,
					readyCert(m.Name),
					&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: m.Name + "-tls", Namespace: metav1.NamespaceDefault},
						Data: map[string][]byte{testCertKey: crt, corev1.TLSPrivateKeyKey: key, testCACertKey: ca.certPEM}},
				)
				planeObjects = append(planeObjects, m)
				if !away {
					planeObjects = append(planeObjects, memberPod(quorum, i))
				}
			}
			pc := &planeClient{Client: fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(planeObjects...).Build()}
			fx.planes[i] = pc
			remote[stsName(quorum, i)] = pc
		}
		entry := func(i int) etcdclusterv1alpha1.PlacementMember {
			return etcdclusterv1alpha1.PlacementMember{Name: plane(quorum, i), Member: member(quorum, i)}
		}
		q.Status.Placement.Current = []etcdclusterv1alpha1.PlacementMember{entry(1), entry(2), entry(4)}
		q.Status.Placement.Target = []etcdclusterv1alpha1.PlacementMember{entry(4), entry(1), entry(2)}
		q.Status.AppliedImage = q.Spec.Image
		q.Status.AppliedVersion = q.Spec.DeliveredVersion
		q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: fixtureImage, EtcdVersion: fixtureVersion}
		q.Status.Conditions = []metav1.Condition{{
			Type: conditionQuorumHealthy, Status: metav1.ConditionTrue, Reason: testHealthHealthy,
			Message: "Quorum of 3 members healthy with leader", ObservedGeneration: 1, LastTransitionTime: seeded,
		}}
		if scaling != nil {
			q.Status.Conditions = append(q.Status.Conditions, *scaling)
		}

		fx.etcd = &retireeEtcd{
			heldObsEtcd: &heldObsEtcd{
				fakeCluster: &fakeCluster{}, leader: 2,
				serving:        map[uint64]bool{1: !restart, 2: true, 4: true},
				learnerAnswers: map[uint64]bool{}, terms: map[uint64]uint64{},
				answerCluster: map[uint64]uint64{}, answerAs: map[string]uint64{},
				epoch: 1,
			},
			log: fx.log,
		}
		recorded := make([]driftVoter, 0, len(voters))
		for _, i := range voters {
			v := voter(uint64(i), member(quorum, i), peerURL(i))
			v.ClientURLs = []string{clientEp(i)}
			fx.etcd.members = append(fx.etcd.members, v)
			recorded = append(recorded, driftVoter{ID: uint64(i), ClientURLs: []string{clientEp(i)}})
		}
		if restart {
			raw, err := json.Marshal(driftIntent{
				DataPlane: plane(quorum, 1), Namespace: nsName(quorum), Member: member(quorum, 1),
				MemberUID: string(uid(quorum, 1)), PodName: podName(quorum, 1), PodUID: string(podUID(quorum, 1)),
				ClusterID: fakeClusterID, RaftID: 1, Voters: recorded,
			})
			Expect(err).NotTo(HaveOccurred())
			q.Annotations = map[string]string{driftIntentAnnotation: string(raw)}
		}
		fx.view = &wsMembershipView{retireeEtcd: fx.etcd}

		fx.raw = fake.NewClientBuilder().WithScheme(mgmtScheme).
			WithStatusSubresource(&etcdclusterv1alpha1.EtcdCluster{}, &etcdclusterv1alpha1.Dataplane{}).
			WithObjects(append(objects, q)...).Build()
		fx.mgmt = &wsMgmt{Client: fx.raw, log: fx.log}
		fx.scheme = mgmtScheme
		return fx
	}

	// reconcilerFor is the controller over the fixture, every probe wired to
	// the one membership; it runs every pass of a spec, the way one operator
	// process would.
	reconcilerFor := func(fx *wsFixture) *EtcdClusterReconciler {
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
			return fx.view, nil
		}
		rr.buildPinnedProbe = func(_ context.Context, _ *etcdclusterv1alpha1.EtcdCluster, ep string) (quorumProbe, error) {
			fx.log.add("pinned|ep=%s", ep)
			return &heldObsPinned{heldObsEtcd: fx.etcd.heldObsEtcd, ep: ep}, nil
		}
		dial, _ := newHeldObsDialFactory(fx.etcd.heldObsEtcd)
		rr.healthProbeFor = func(c context.Context, qq *etcdclusterv1alpha1.EtcdCluster, endpoints []string) (quorumProbe, error) {
			fx.log.add("health-probe|endpoints=%v", endpoints)
			return dial(c, qq, endpoints)
		}
		rr.buildMaintenanceDriver = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
			[]memberPlacement) (maintenanceDriver, error) {
			fx.log.add("maintenance-driver")
			return nil, errRetireeNoDriver
		}
		return rr
	}

	pass := func(fx *wsFixture, rr *EtcdClusterReconciler, tag string) (int, ctrl.Result, error) {
		start := fx.log.mark(tag)
		res, err := rr.Reconcile(ctx, ctrl.Request{NamespacedName: quorumKey(fx.quorum)})
		return start, res, err
	}
	liveOn := func(fx *wsFixture) *etcdclusterv1alpha1.EtcdCluster {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(fx.raw.Get(ctx, quorumKey(fx.quorum), &live)).To(Succeed())
		return &live
	}
	condOn := func(fx *wsFixture, t string) *metav1.Condition {
		return meta.FindStatusCondition(liveOn(fx).Status.Conditions, t)
	}
	memberNames := func(entries []etcdclusterv1alpha1.PlacementMember) []string {
		names := make([]string, 0, len(entries))
		for _, pm := range entries {
			names = append(names, pm.Member)
		}
		return names
	}
	planeNames := func(entries []etcdclusterv1alpha1.PlacementMember) []string {
		names := make([]string, 0, len(entries))
		for _, pm := range entries {
			names = append(names, pm.Name)
		}
		return names
	}
	// statusWritesSince are the Scaling values every status write from the
	// log index on carried.
	statusWritesSince := func(fx *wsFixture, from int) []string {
		var writes []string
		for _, e := range fx.log.all()[from:] {
			if s, ok := strings.CutPrefix(e, "status-write|scaling="); ok {
				writes = append(writes, s)
			}
		}
		return writes
	}
	drainEvents := func() []string {
		var out []string
		for {
			select {
			case e := <-events.Events:
				out = append(out, e)
			default:
				return out
			}
		}
	}
	// selectionWith runs the pure selector over the live quorum against the
	// live Dataplanes, with dp1 marked deleting in memory when deleting1.
	selectionWith := func(fx *wsFixture, deleting1 bool) ([]etcdclusterv1alpha1.PlacementMember, string) {
		var dps etcdclusterv1alpha1.DataplaneList
		Expect(fx.raw.List(ctx, &dps)).To(Succeed())
		var clusters etcdclusterv1alpha1.EtcdClusterList
		Expect(fx.raw.List(ctx, &clusters)).To(Succeed())
		items := dps.DeepCopy().Items
		if deleting1 {
			for i := range items {
				if items[i].Name == plane(fx.quorum, 1) && items[i].DeletionTimestamp.IsZero() {
					now := metav1.Now()
					items[i].DeletionTimestamp = &now
				}
			}
		}
		target, note, err := selectTarget(liveOn(fx).DeepCopy(), items, clusters.Items)
		Expect(err).NotTo(HaveOccurred(), "the selector has an eligible spare")
		return target, note
	}
	expectSeededHold := func(fx *wsFixture, tag string) {
		c := condOn(fx, conditionScaling)
		Expect(c).NotTo(BeNil(), "%s: the Scaling hold stays; log:\n%s", tag, fx.log.dump())
		Expect(c.Status).To(Equal(metav1.ConditionTrue), "%s: the hold is not withdrawn: %s; log:\n%s",
			tag, wsCondition(c), fx.log.dump())
		Expect(c.Reason).To(Equal("AwaitingDestinationEnforcement"), "%s: %s", tag, wsCondition(c))
		Expect(c.Message).To(Equal(wsAwaitingEnforcementMessage), "%s: the hold is untouched", tag)
		Expect(c.LastTransitionTime.Equal(&seeded)).To(BeTrue(), "%s: no transition was written: %s", tag, c.LastTransitionTime)
		seed := wsCondition(awaitingEnforcement())
		for _, w := range statusWritesSince(fx, 0) {
			Expect(w).To(Equal(seed), "%s: no status write carried another Scaling value; log:\n%s", tag, fx.log.dump())
		}
		Expect(notEvacuable(liveOn(fx))).To(Equal("scaling in progress"), "%s: the evacuation hold stands", tag)
	}
	expectNoMembershipMutation := func(fx *wsFixture, tag string) {
		Expect(fx.etcd.removed).To(BeEmpty(), "%s: no voter was removed; log:\n%s", tag, fx.log.dump())
		Expect(fx.etcd.added).To(BeEmpty(), "%s: no learner was registered", tag)
		Expect(fx.etcd.rosterIDs()).To(Equal([]uint64{1, 2, 4}), "%s: raft still lists the three incumbents", tag)
		Expect(retireeIndexOf(fx.log.all(), "member-remove:", 0)).To(Equal(-1), "%s: no MemberRemove reached raft", tag)
	}

	It("withdraws the stale hold on verified settled voters, and the later evacuation of dp1 selects the spare dp3", func() {
		const q = "wsh1"
		fx := newFixture(q, awaitingEnforcement(), false)
		rr := reconcilerFor(fx)

		By("premises: the withdrawn admission left the hold on a settled quorum")
		live := liveOn(fx)
		Expect(live.Annotations).To(BeEmpty(), "premise: no annotation — no drift, in-place or replacement record")
		Expect(memberNames(live.Status.Placement.Current)).To(Equal([]string{member(q, 1), member(q, 2), member(q, 4)}))
		Expect(memberNames(live.Status.Placement.Target)).To(Equal([]string{member(q, 4), member(q, 1), member(q, 2)}),
			"premise: target names the same incumbents in another order")
		var spareMembers memberv1alpha1.MemberList
		Expect(fx.planes[wsSpare].List(ctx, &spareMembers)).To(Succeed())
		Expect(spareMembers.Items).To(BeEmpty(), "premise: no successor was projected onto dp3")
		for _, m := range fx.etcd.members {
			Expect(m.IsLearner).To(BeFalse(), "premise: raft holds no learner")
		}
		Expect(notEvacuable(live)).To(Equal("scaling in progress"), "premise: the stale hold refuses an evacuation")
		_, note := selectionWith(fx, true)
		Expect(note).To(Equal(fmt.Sprintf("holding the replacement of %s: scaling in progress", plane(q, 1))),
			"premise: with the hold standing, a deleting dp1 never selects a spare")

		By("one outer reconcile: the membership phase's listing proves the settled voters and withdraws the hold")
		start, res, err := pass(fx, rr, "settle")
		Expect(err).NotTo(HaveOccurred(), "the pass is no error; log:\n%s", fx.log.dump())
		Expect(res.RequeueAfter).To(BeNumerically(">", 0), "the pass requeues itself")
		evs := fx.log.all()
		probe := retireeIndexOf(evs, "membership-probe", start)
		Expect(probe).To(BeNumerically(">", start), "the membership phase listed the membership; log:\n%s", fx.log.dump())
		cleared := retireeIndexOf(evs, "status-write|scaling=False/Completed", probe)
		Expect(cleared).To(BeNumerically(">", probe),
			"STALE_SCALING_HOLD: the settled membership was listed, yet no status write withdrew Scaling=True/AwaitingDestinationEnforcement; log:\n%s",
			fx.log.dump())
		scaling := condOn(fx, conditionScaling)
		Expect(scaling).NotTo(BeNil())
		Expect(scaling.Status).To(Equal(metav1.ConditionFalse),
			"STALE_SCALING_HOLD: persisted Scaling is %s after a pass whose listing named exactly the settled target", wsCondition(scaling))
		Expect(scaling.Reason).To(Equal("Completed"))
		healthy := condOn(fx, conditionQuorumHealthy)
		Expect(healthy).NotTo(BeNil())
		Expect(healthy.Status).To(Equal(metav1.ConditionTrue), "the quorum stays healthy: %s", wsCondition(healthy))
		Expect(notEvacuable(liveOn(fx))).To(BeEmpty(), "the settled quorum may take an evacuation now")
		expectNoMembershipMutation(fx, "settle")
		spareTarget, note := selectionWith(fx, true)
		Expect(note).To(Equal(fmt.Sprintf("admitted %s to replace %s", plane(q, wsSpare), plane(q, 1))),
			"the selector would now admit the spare for a deleting dp1")
		Expect(planeNames(spareTarget)).To(ContainElement(plane(q, wsSpare)))

		By("dp1 is deleted: the next outer reconcile selects dp3 for its evacuation and persists it")
		var dp1 etcdclusterv1alpha1.Dataplane
		Expect(fx.raw.Get(ctx, client.ObjectKey{Name: plane(q, 1)}, &dp1)).To(Succeed())
		Expect(fx.raw.Delete(ctx, &dp1)).To(Succeed())
		Expect(fx.raw.Get(ctx, client.ObjectKey{Name: plane(q, 1)}, &dp1)).To(Succeed())
		Expect(dp1.DeletionTimestamp.IsZero()).To(BeFalse(), "premise: dp1 is deleting, held by its finalizer")
		drainEvents()
		_, _, err = pass(fx, rr, "evacuate")
		live = liveOn(fx)
		Expect(planeNames(live.Status.Placement.Target)).To(ContainElement(plane(q, wsSpare)),
			"EVACUATION_NEVER_SELECTED_SPARE: dp3 is not in the persisted target (pass error %v); target %v; log:\n%s",
			err, planeNames(live.Status.Placement.Target), fx.log.dump())
		Expect(planeNames(live.Status.Placement.Target)).NotTo(ContainElement(plane(q, 1)), "dp1 leaves the target")
		Expect(live.Status.Placement.Target).To(HaveLen(3), "the target keeps three members")
		Expect(memberNames(live.Status.Placement.Current)).To(ContainElement(member(q, 1)),
			"join-first: dp1's voter stays in current until its replacement has joined")
		Expect(reselectedTo(live, plane(q, 1))).To(Equal(plane(q, wsSpare)),
			"the Dataplane controller reads the replacement onto dp3 in progress")
		selected := false
		for _, e := range drainEvents() {
			if strings.Contains(e, "PlacementSelected") &&
				strings.Contains(e, fmt.Sprintf("admitted %s to replace %s", plane(q, wsSpare), plane(q, 1))) {
				selected = true
			}
		}
		Expect(selected).To(BeTrue(), "the pass recorded the selection of dp3 for dp1")
		Expect(fx.etcd.removed).To(BeEmpty(), "zero premature removals: dp1's voter stays until dp3's member joins; log:\n%s", fx.log.dump())
		Expect(fx.etcd.rosterIDs()).To(Equal([]uint64{1, 2, 4}), "raft still lists the three incumbents")
		Expect(retireeIndexOf(fx.log.all(), "member-remove:", 0)).To(Equal(-1), "no MemberRemove reached raft")
	})

	It("keeps the hold while the membership listing is unavailable, though the health probe answers", func() {
		const q = "wsf1"
		fx := newFixture(q, awaitingEnforcement(), false)
		rr := reconcilerFor(fx)
		fx.view.listErr = errHeldObsListUnavailable

		start, _, err := pass(fx, rr, "list unavailable")
		Expect(err).NotTo(HaveOccurred(), "log:\n%s", fx.log.dump())
		Expect(retireeIndexOf(fx.log.all(), "membership-probe", start)).To(BeNumerically(">", start),
			"premise: the membership phase dialed and its listing failed")
		healthy := condOn(fx, conditionQuorumHealthy)
		Expect(healthy).NotTo(BeNil())
		Expect(healthy.Status).To(Equal(metav1.ConditionTrue),
			"premise: the health phase found the quorum healthy — only the missing listing may keep the hold: %s", wsCondition(healthy))
		expectSeededHold(fx, "list unavailable")
		expectNoMembershipMutation(fx, "list unavailable")
	})

	type rosterVariant struct {
		name   string
		quorum string
		roster func(fx *wsFixture) []*etcdserverpb.Member
	}
	rosterVariants := []rosterVariant{
		{
			name: "a duplicate voter under an incumbent's name", quorum: "wsf2",
			roster: func(fx *wsFixture) []*etcdserverpb.Member {
				dup := voter(5, member(fx.quorum, 2), fmt.Sprintf("https://10.18.0.5:%d", wsPeerPort))
				return append(slices.Clone(fx.etcd.members), dup)
			},
		},
		{
			name: "an incumbent known only by its peer URL (not started under its name)", quorum: "wsf3",
			roster: func(fx *wsFixture) []*etcdserverpb.Member {
				out := make([]*etcdserverpb.Member, 0, len(fx.etcd.members))
				for _, m := range fx.etcd.members {
					if m.ID == 4 {
						m = &etcdserverpb.Member{ID: 4, PeerURLs: []string{peerURL(4)}}
					}
					out = append(out, m)
				}
				return out
			},
		},
	}
	for _, v := range rosterVariants {
		It("keeps the hold on an ambiguous listing: "+v.name, func() {
			fx := newFixture(v.quorum, awaitingEnforcement(), false)
			rr := reconcilerFor(fx)
			fx.view.roster = v.roster(fx)

			start, _, err := pass(fx, rr, "ambiguous")
			Expect(err).NotTo(HaveOccurred(), "log:\n%s", fx.log.dump())
			Expect(retireeIndexOf(fx.log.all(), "membership-probe", start)).To(BeNumerically(">", start),
				"premise: the membership phase listed the ambiguous roster")
			ps, perr := rr.resolvePlacements(ctx, liveOn(fx))
			Expect(perr).NotTo(HaveOccurred())
			Expect(classifyMembership(fx.view.roster, activePlacements(ps)).needsChange()).To(BeFalse(),
				"premise: the ambiguous listing leaves nothing to add, promote or remove — only the settled-roster check refuses it")
			expectSeededHold(fx, v.name)
			expectNoMembershipMutation(fx, v.name)
		})
	}

	It("keeps the hold behind a genuine pending drift restart", func() {
		const q = "wsf4"
		fx := newFixture(q, awaitingEnforcement(), true)
		rr := reconcilerFor(fx)
		_, pending, perr := parseDriftIntent(liveOn(fx))
		Expect(perr).NotTo(HaveOccurred(), "premise: the restart record is readable")
		Expect(pending).To(BeTrue(), "premise: member 1's restart is pending")

		start, res, err := pass(fx, rr, "restart pending")
		Expect(err).NotTo(HaveOccurred(), "log:\n%s", fx.log.dump())
		Expect(res.RequeueAfter).To(BeNumerically(">", 0), "the pending restart requeues the pass")
		Expect(retireeIndexOf(fx.log.all(), "membership-probe", start)).To(Equal(-1),
			"the membership phase is skipped behind the pending restart; log:\n%s", fx.log.dump())
		_, pending, perr = parseDriftIntent(liveOn(fx))
		Expect(perr).NotTo(HaveOccurred())
		Expect(pending).To(BeTrue(), "the restart record stands: member 1's return is unproven")
		drifting := condOn(fx, conditionDriftRolling)
		Expect(drifting).NotTo(BeNil())
		Expect(drifting.Status).To(Equal(metav1.ConditionTrue), "premise: the restart holds the roll: %s", wsCondition(drifting))
		c := condOn(fx, conditionScaling)
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(metav1.ConditionTrue), "the hold is not withdrawn behind a pending restart: %s", wsCondition(c))
		Expect(c.Reason).To(Equal("AwaitingDestinationEnforcement"))
		Expect(c.LastTransitionTime.Equal(&seeded)).To(BeTrue(), "no Scaling transition was written")
		for _, w := range statusWritesSince(fx, 0) {
			Expect(w).To(Equal(wsCondition(awaitingEnforcement())), "no status write carried another Scaling value; log:\n%s", fx.log.dump())
		}
		expectNoMembershipMutation(fx, "restart pending")
	})

	It("never writes Scaling on a settled quorum that carries none", func() {
		const q = "wsn1"
		fx := newFixture(q, nil, false)
		rr := reconcilerFor(fx)

		start, _, err := pass(fx, rr, "absent")
		Expect(err).NotTo(HaveOccurred(), "log:\n%s", fx.log.dump())
		Expect(retireeIndexOf(fx.log.all(), "membership-probe", start)).To(BeNumerically(">", start),
			"premise: the membership phase listed the settled membership")
		Expect(condOn(fx, conditionScaling)).To(BeNil(), "no Scaling condition is invented")
		for _, w := range statusWritesSince(fx, start) {
			Expect(w).To(Equal(condAbsent), "no status write carried a Scaling condition; log:\n%s", fx.log.dump())
		}
		healthy := condOn(fx, conditionQuorumHealthy)
		Expect(healthy).NotTo(BeNil())
		Expect(healthy.Status).To(Equal(metav1.ConditionTrue), "premise: the pass reached the steady state: %s", wsCondition(healthy))
		expectNoMembershipMutation(fx, "absent")
	})

	It("leaves an already-completed Scaling condition untouched", func() {
		const q = "wsn2"
		completed := &metav1.Condition{
			Type: conditionScaling, Status: metav1.ConditionFalse, Reason: "Completed",
			Message: "membership matches the target placement", ObservedGeneration: 1, LastTransitionTime: seeded,
		}
		fx := newFixture(q, completed, false)
		rr := reconcilerFor(fx)

		start, _, err := pass(fx, rr, "completed")
		Expect(err).NotTo(HaveOccurred(), "log:\n%s", fx.log.dump())
		Expect(retireeIndexOf(fx.log.all(), "membership-probe", start)).To(BeNumerically(">", start),
			"premise: the membership phase listed the settled membership")
		c := condOn(fx, conditionScaling)
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(completed.Status))
		Expect(c.Reason).To(Equal(completed.Reason))
		Expect(c.Message).To(Equal(completed.Message), "the message is not rewritten")
		Expect(c.ObservedGeneration).To(Equal(completed.ObservedGeneration))
		Expect(c.LastTransitionTime.Equal(&seeded)).To(BeTrue(), "no transition was written: %s", c.LastTransitionTime)
		for _, w := range statusWritesSince(fx, start) {
			Expect(w).To(Equal(wsCondition(completed)), "every status write carried the same Scaling value; log:\n%s", fx.log.dump())
		}
		expectNoMembershipMutation(fx, "completed")
	})

	It("keeps one standing outcome across a repeated identical membership error: Scaling never oscillates", func() {
		// The membership listing names a stray voter no placement expects, so
		// every pass has a removal to make; the engine's own client fails the
		// same way on every attempt. The membership phase used to write
		// Scaling=True/Scaling ahead of each attempt and
		// Scaling=False/MembershipError after it — two resourceVersion bumps
		// per pass, each a watch event that re-enqueued the quorum ahead of
		// the error's rate-limited retry.
		const q = "wse1"
		const passes = 5
		fx := newFixture(q, nil, false)
		rr := reconcilerFor(fx)
		stray := voter(7, q+"-stray", fmt.Sprintf("https://10.18.0.7:%d", wsPeerPort))
		fx.view.roster = append(slices.Clone(fx.etcd.members), stray)
		errDial := errors.New("dialing the membership engine's client: connection refused")
		builds := 0
		rr.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster, []memberPlacement) (quorumProbe, error) {
			builds++
			fx.log.add("membership-probe|build=%d", builds)
			if builds%2 == 0 {
				return nil, errDial // the engine's client: every attempt fails identically
			}
			return fx.view, nil // the phase's listing: the stray voter is still there
		}

		starts := make([]int, 0, passes)
		for i := 1; i <= passes; i++ {
			start, _, err := pass(fx, rr, fmt.Sprintf("attempt %d", i))
			starts = append(starts, start)
			Expect(err).To(HaveOccurred(), "attempt %d: the error is returned for the rate-limited retry; log:\n%s", i, fx.log.dump())
			Expect(err.Error()).To(ContainSubstring(errDial.Error()), "attempt %d", i)
		}
		Expect(builds).To(Equal(2*passes), "premise: every pass listed the membership and attempted the change")

		standing := condOn(fx, conditionScaling)
		Expect(standing).NotTo(BeNil())
		Expect(standing.Status).To(Equal(metav1.ConditionFalse))
		Expect(standing.Reason).To(Equal(reasonMembershipError))
		Expect(standing.Message).To(ContainSubstring(errDial.Error()))

		writes := statusWritesSince(fx, 0)
		var transitions []string
		prev := condAbsent
		for _, w := range writes {
			if w != prev {
				transitions = append(transitions, w)
				prev = w
			}
		}
		Expect(len(transitions)).To(BeNumerically("<=", 2),
			"SCALING_OSCILLATION: %d Scaling transitions across %d identical failures (want at most absent -> True/Scaling -> False/MembershipError): %v; log:\n%s",
			len(transitions), passes, transitions, fx.log.dump())
		for _, w := range statusWritesSince(fx, starts[1]) {
			Expect(w).To(Equal(wsCondition(standing)),
				"SCALING_OSCILLATION: a status write after the first failure carried another Scaling value; log:\n%s", fx.log.dump())
		}

		By("MembershipError is False: it holds neither an evacuation nor the automatic replacement, as before")
		live := liveOn(fx)
		Expect(notEvacuable(live)).To(BeEmpty(), "a failed change is not in flight")
		Expect(fx.etcd.removed).To(BeEmpty(), "nothing reached raft through the failing client")
		Expect(fx.etcd.added).To(BeEmpty())
	})
})
