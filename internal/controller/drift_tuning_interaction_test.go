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
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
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

// errDriftHoldProbe is the answer of the maintenance driver the drift-hold
// specs inject: every read is refused, so a maintenance check that runs
// reports a probe error and never acts on a partial answer.
var errDriftHoldProbe = errors.New("etcdserver: the fixture refuses the maintenance probe")

// driftHoldMaintenanceDriver is the maintenance driver of the drift-hold
// specs: it counts every Defragment it is asked for (none may be) and
// refuses every read, so the spec observes whether the maintenance check
// ran at all without the check ever reaching a voter.
type driftHoldMaintenanceDriver struct {
	defrags *int
}

func (d *driftHoldMaintenanceDriver) MemberList(context.Context, ...clientv3.OpOption) (*clientv3.MemberListResponse, error) {
	return nil, errDriftHoldProbe
}

func (d *driftHoldMaintenanceDriver) Status(context.Context, string) (*clientv3.StatusResponse, error) {
	return nil, errDriftHoldProbe
}

func (d *driftHoldMaintenanceDriver) Defragment(context.Context, string) (*clientv3.DefragmentResponse, error) {
	*d.defrags++
	return nil, errDriftHoldProbe
}

func (d *driftHoldMaintenanceDriver) Close() error { return nil }

// A pending drift restart beside a requested tuning change or defrag
// maintenance (#68 with #15). The restart's record holds every competing
// disruption until its member's return is proven — a tuning roll's canary
// preflight, a member replacement and a defrag check all wait — while the
// health phase keeps observing the surviving voters, so the quorum's
// verdict stays fresh evidence and never a stale implication. Two windows
// are crossed: the member's pod away (the health phase ends the pass), and
// the pod back, Ready and serving but its return not yet proven (the
// update phase's drift hold and the maintenance phase's own hold carry
// it). The first pass whose proof releases the record makes positive
// progress on the requested change. Nothing in either window deletes a pod
// beyond the restart's own, patches a Member's configuration or removes a
// raft member.
var _ = Describe("pending drift restart beside requested tuning and maintenance (#68, #15)", func() {
	ctx := context.Background()

	const (
		dhClientPort = int32(30011)
		dhPeerPort   = int32(30012)
		dhReady      = "Ready"
		dhTemplate   = "TemplateChanged"
	)

	plane := func(quorum string, i int) string { return fmt.Sprintf("%s-dp%d", quorum, i) }
	stsName := func(quorum string, i int) string { return "eqo-" + plane(quorum, i) }
	node := func(i int) string { return fmt.Sprintf("hn%d", i) }
	ip := func(i int) string { return fmt.Sprintf("10.15.0.%d", i) }
	clientEp := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), dhClientPort) }
	peerURL := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), dhPeerPort) }
	member := func(quorum string, i int) string { return memberName(quorum, plane(quorum, i)) }
	uid := func(quorum string, i int) types.UID { return types.UID(fmt.Sprintf("dh-uid-%s-%d", quorum, i)) }
	podName := func(quorum string, i int) string { return fmt.Sprintf("pod-%s-%d", quorum, i) }
	podUID := func(quorum string, i, gen int) types.UID {
		return types.UID(fmt.Sprintf("dh-pod-uid-%s-%d-v%d", quorum, i, gen))
	}
	quorumKey := func(quorum string) client.ObjectKey {
		return client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: quorum}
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

	// settledMember is a settled, serving Member; stale reports template
	// drift on it, the way the member operator does (#48).
	settledMember := func(quorum string, i int, stale bool) *memberv1alpha1.Member {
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
				ClientNodePort: dhClientPort, PeerNodePort: dhPeerPort,
				Image: fixtureImage, EtcdVersion: fixtureVersion,
				Conditions: []metav1.Condition{
					{Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now()},
				},
			},
		}
		if stale {
			m.Status.Conditions = append(m.Status.Conditions, metav1.Condition{
				Type: conditionPodTemplateStale, Status: metav1.ConditionTrue, Reason: dhTemplate, LastTransitionTime: metav1.Now(),
			})
		}
		return m
	}

	// memberPod is the member's pod in its gen'th incarnation, owned by it
	// under the Member kind the plane scheme registers.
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

	planeOf := func(quorum string, i int) *planeClient { return remote[stsName(quorum, i)].(*planeClient) }

	memberAt := func(quorum string, i int) *memberv1alpha1.Member {
		var m memberv1alpha1.Member
		Expect(planeOf(quorum, i).Get(ctx, client.ObjectKey{
			Namespace: planeNS(fixtureNamespace, quorum), Name: member(quorum, i),
		}, &m)).To(Succeed())
		return &m
	}

	// memberAway is the member operator's view while the pod is missing.
	memberAway := func(quorum string, i int) {
		m := memberAt(quorum, i)
		m.Status.Conditions = []metav1.Condition{
			{Type: updPodRunning, Status: metav1.ConditionFalse, Reason: updPodStarting, LastTransitionTime: metav1.Now()},
			{Type: conditionPodTemplateStale, Status: metav1.ConditionTrue, Reason: dhTemplate, LastTransitionTime: metav1.Now()},
		}
		Expect(planeOf(quorum, i).Update(ctx, m)).To(Succeed())
	}

	// memberBack lands the member's recreated pod — a new UID, Ready — and
	// the member operator's report of it, the template current again.
	memberBack := func(quorum string, i int) {
		pc := planeOf(quorum, i)
		pod := memberPod(quorum, i, 2)
		Expect(pc.Create(ctx, pod)).To(Succeed())
		pod.Status = corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{
			Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now(),
		}}}
		Expect(pc.Status().Update(ctx, pod)).To(Succeed())
		m := memberAt(quorum, i)
		m.Status.Conditions = []metav1.Condition{{
			Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
		}}
		Expect(pc.Update(ctx, m)).To(Succeed())
	}

	// driftHoldQuorum is the whole-Reconcile fixture's handles: the
	// controller, the one etcd membership every probe reads, the health
	// probe's recorded dials, the switch that keeps the return proof's
	// pinned probe from being built, and the maintenance driver counters.
	type driftHoldQuorum struct {
		rr         *EtcdClusterReconciler
		etcd       *driftQuorumFake
		dials      func() [][]string
		pinnedDown *bool
		builds     *int
		defrags    *int
	}

	// newDriftHoldQuorum builds the fixture: the management cluster as a
	// fake running the production gate order — the batch scheme included,
	// for the backup Jobs the maintenance phase reads — three planes
	// carrying members of which only member 1 reports drift, and ONE
	// functional etcd membership led by member 2. The health probe is
	// endpoint-aware (newDialProbeFactory), so a listing answers only
	// through an endpoint the pass actually configured.
	newDriftHoldQuorum := func(quorum string) driftHoldQuorum {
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
			// No tls.key: nothing builds a live client; every probe is a fake.
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: quorum + "-client-tls", Namespace: metav1.NamespaceDefault},
				Data: map[string][]byte{testCertKey: ca.sign(), testCACertKey: ca.certPEM}},
		}
		for i := 1; i <= 3; i++ {
			m := settledMember(quorum, i, i == 1)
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
						Reason: dhReady, LastTransitionTime: metav1.Now(),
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

		fx := driftHoldQuorum{pinnedDown: new(bool), builds: new(int), defrags: new(int)}
		fx.rr = &EtcdClusterReconciler{
			Client: mgmt, Scheme: mgmtScheme, Recorder: events, ClusterID: managementClusterID(),
			APIReader: mgmt, dataplane: newCache(), drift: newDriftTracker(),
		}
		fx.etcd = &driftQuorumFake{
			fakeCluster: &fakeCluster{}, leader: 2,
			serving: map[uint64]bool{1: true, 2: true, 3: true}, statusLearners: map[uint64]bool{},
		}
		for i := 1; i <= 3; i++ {
			v := voter(uint64(i), member(quorum, i), peerURL(i))
			v.ClientURLs = []string{clientEp(i)}
			fx.etcd.members = append(fx.etcd.members, v)
		}
		fx.rr.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
			return fx.etcd, nil
		}
		fx.rr.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster, []memberPlacement) (quorumProbe, error) {
			return fx.etcd, nil
		}
		// The return proof's pinned probe: while pinnedDown holds, the
		// member's own endpoint cannot be dialed alone, so the proof holds
		// even though the member serves and every other observation reads
		// it back — exactly the window in which only the record itself
		// stands between the quorum and a second disruption.
		fx.rr.buildPinnedProbe = func(_ context.Context, _ *etcdclusterv1alpha1.EtcdCluster, ep string) (quorumProbe, error) {
			if *fx.pinnedDown {
				return nil, fmt.Errorf("dialing %s alone: connection refused", ep)
			}
			return fx.etcd.pinnedAt(ep), nil
		}
		factory, dials := newDialProbeFactory(fx.etcd)
		fx.rr.healthProbeFor = factory
		fx.dials = dials
		fx.rr.buildMaintenanceDriver = func(context.Context, *etcdclusterv1alpha1.EtcdCluster, []memberPlacement) (maintenanceDriver, error) {
			*fx.builds++
			return &driftHoldMaintenanceDriver{defrags: fx.defrags}, nil
		}
		return fx
	}

	reconcileOn := func(fx driftHoldQuorum, quorum string) {
		_, err := fx.rr.Reconcile(ctx, ctrl.Request{NamespacedName: quorumKey(quorum)})
		Expect(err).NotTo(HaveOccurred())
	}
	liveOn := func(fx driftHoldQuorum, quorum string) *etcdclusterv1alpha1.EtcdCluster {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(fx.rr.Get(ctx, quorumKey(quorum), &live)).To(Succeed())
		return &live
	}
	condOn := func(fx driftHoldQuorum, quorum, t string) *metav1.Condition {
		return meta.FindStatusCondition(liveOn(fx, quorum).Status.Conditions, t)
	}
	pendingOn := func(fx driftHoldQuorum, quorum string) bool {
		_, pending, err := parseDriftIntent(liveOn(fx, quorum))
		Expect(err).NotTo(HaveOccurred())
		return pending
	}
	// memberPodDeletes counts the deletions of member i's own pod, so a
	// canary pod's sweep can never be mistaken for a member disruption.
	memberPodDeletes := func(quorum string, i int) []podDelete {
		var out []podDelete
		for _, d := range planeOf(quorum, i).podDeletes {
			if d.name == podName(quorum, i) {
				out = append(out, d)
			}
		}
		return out
	}
	tuningCanaries := func(quorum string) int {
		n := 0
		for i := 1; i <= 3; i++ {
			var pods corev1.PodList
			Expect(planeOf(quorum, i).List(ctx, &pods, client.MatchingLabels{canaryLabel: canaryTuningFlags})).To(Succeed())
			n += len(pods.Items)
		}
		return n
	}

	// commitRestart drives the first pass: member 1's drift restart is
	// committed with its measured three-voter roster and its pod deleted
	// once, under the pod's UID precondition. The member operator's view
	// of the missing pod and the member's silence follow.
	commitRestart := func(fx driftHoldQuorum, quorum string) {
		reconcileOn(fx, quorum)
		intent, pending, err := parseDriftIntent(liveOn(fx, quorum))
		Expect(err).NotTo(HaveOccurred())
		Expect(pending).To(BeTrue(), "the first pass commits member 1's drift restart")
		Expect(intent.Member).To(Equal(member(quorum, 1)))
		Expect(intent.Voters).To(HaveLen(3), "the committed record carries the measured voting roster")
		Expect(memberPodDeletes(quorum, 1)).To(Equal([]podDelete{{name: podName(quorum, 1), uid: string(podUID(quorum, 1, 0))}}),
			"the restart deleted exactly the recorded pod, preconditioned on its UID")
		memberAway(quorum, 1)
		fx.etcd.serving[1] = false
	}

	// expectSurvivorsObserved asserts the health phase observed the
	// surviving voters this pass: every voter's endpoint was dialed, and
	// the two serving members with their leader read as an intact quorum —
	// fresh evidence, not a stale verdict carried over.
	expectSurvivorsObserved := func(fx driftHoldQuorum, quorum string) {
		all := fx.dials()
		Expect(all).NotTo(BeEmpty(), "the health phase built a probe")
		Expect(all[len(all)-1]).To(ContainElements(clientEp(1), clientEp(2), clientEp(3)),
			"the pending restart's roster configures the health probe")
		lost := condOn(fx, quorum, etcdclusterv1alpha1.ConditionQuorumLost)
		Expect(lost).NotTo(BeNil())
		Expect(lost.Status).To(Equal(metav1.ConditionFalse), "a serving majority of the measured roster with its leader is intact")
		Expect(lost.Reason).To(Equal("QuorumIntact"))
	}

	// expectNoCompetingDisruption asserts nothing but the restart's own
	// delete touched the fleet: no other member pod is deleted, no raft
	// member removed, no Member re-created or reconfigured, no defragment.
	expectNoCompetingDisruption := func(fx driftHoldQuorum, quorum string) {
		Expect(memberPodDeletes(quorum, 1)).To(HaveLen(1), "member 1's pod is deleted only by its own restart")
		Expect(memberPodDeletes(quorum, 2)).To(BeEmpty())
		Expect(memberPodDeletes(quorum, 3)).To(BeEmpty())
		Expect(fx.etcd.removed).To(BeEmpty(), "no MemberRemove while the restart is pending")
		for i := 1; i <= 3; i++ {
			m := memberAt(quorum, i)
			Expect(m.UID).To(Equal(uid(quorum, i)), "member %d is never replaced", i)
			Expect(m.Spec.Image).To(Equal(fixtureImage))
			Expect(m.Spec.EffectiveConfig).To(BeNil(), "member %d's configuration is frozen; tuning rolls through replacement only", i)
		}
		Expect(*fx.defrags).To(BeZero(), "no defragment is dispatched")
	}

	It("holds a requested tuning roll's canary behind the pending restart, observes the survivors, and starts it once released", func() {
		const q = "dht"
		fx := newDriftHoldQuorum(q)
		commitRestart(fx, q)

		By("the user requests a tuning change while member 1 is away")
		live := liveOn(fx, q)
		live.Spec.Tuning.LogLevel = testLogLevelDebug
		Expect(fx.rr.Update(ctx, live)).To(Succeed())

		By("the pod is away: the survivors are observed, the restart waits, nothing else moves")
		reconcileOn(fx, q)
		Expect(pendingOn(fx, q)).To(BeTrue())
		expectSurvivorsObserved(fx, q)
		drift := condOn(fx, q, conditionDriftRolling)
		Expect(drift).NotTo(BeNil())
		Expect(drift.Status).To(Equal(metav1.ConditionTrue))
		Expect(drift.Message).To(ContainSubstring(member(q, 1)), "the wait names the restart's member")
		Expect(tuningCanaries(q)).To(BeZero(), "no tuning canary starts beside the pending restart")
		expectNoCompetingDisruption(fx, q)
		Expect(*fx.builds).To(BeZero(), "no maintenance check runs while the restart is pending")

		By("the pod is back, Ready and serving, its return not yet proven: the update phase's drift hold carries the pass")
		memberBack(q, 1)
		fx.etcd.serving[1] = true
		*fx.pinnedDown = true
		reconcileOn(fx, q)
		Expect(pendingOn(fx, q)).To(BeTrue(), "an unproven return never releases the record")
		expectSurvivorsObserved(fx, q)
		Expect(tuningCanaries(q)).To(BeZero(), "the due tuning roll holds before its preflight while the record stands")
		if verified := condOn(fx, q, conditionImageVerified); verified != nil {
			Expect(verified.Reason).NotTo(Equal(reasonMeasuring), "no preflight measurement started")
		}
		expectNoCompetingDisruption(fx, q)
		Expect(*fx.builds).To(BeZero())

		By("the return is proven: the record releases and the tuning roll's preflight starts in the same pass")
		*fx.pinnedDown = false
		reconcileOn(fx, q)
		Expect(pendingOn(fx, q)).To(BeFalse(), "the proven return releases the record")
		Expect(tuningCanaries(q)).To(BeNumerically(">", 0), "the requested tuning change makes progress: its canary is probing")
		verified := condOn(fx, q, conditionImageVerified)
		Expect(verified).NotTo(BeNil())
		Expect(verified.Status).To(Equal(metav1.ConditionUnknown))
		Expect(verified.Reason).To(Equal(reasonMeasuring))
		Expect(verified.Message).To(ContainSubstring("tuning flags"))
		expectNoCompetingDisruption(fx, q)
		Expect(*fx.builds).To(BeZero(), "the roll's preflight ends the pass before the maintenance phase")
	})

	It("holds the defrag maintenance behind the pending restart, observes the survivors, and runs the check once released", func() {
		const q = "dhm"
		fx := newDriftHoldQuorum(q)
		commitRestart(fx, q)

		By("the user enables the automatic defrag maintenance while member 1 is away")
		live := liveOn(fx, q)
		live.Spec.Tuning.Maintenance = etcdclusterv1alpha1.MaintenanceAutomatic
		Expect(fx.rr.Update(ctx, live)).To(Succeed())

		By("the pod is away: the survivors are observed and no maintenance check runs")
		reconcileOn(fx, q)
		Expect(pendingOn(fx, q)).To(BeTrue())
		expectSurvivorsObserved(fx, q)
		expectNoCompetingDisruption(fx, q)
		Expect(*fx.builds).To(BeZero(), "no maintenance driver is built while the restart is pending")

		By("the pod is back, Ready and serving, its return not yet proven: the drift phase ends the pass before maintenance")
		memberBack(q, 1)
		fx.etcd.serving[1] = true
		*fx.pinnedDown = true
		reconcileOn(fx, q)
		Expect(pendingOn(fx, q)).To(BeTrue(), "an unproven return never releases the record")
		expectSurvivorsObserved(fx, q)
		expectNoCompetingDisruption(fx, q)
		Expect(*fx.builds).To(BeZero())

		By("a direct maintenance pass in the same window holds on the record itself and probes no voter")
		res, err := fx.rr.reconcileMaintenance(ctx, liveOn(fx, q), nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(maintenanceStepRequeue), "the hold is re-judged at the step cadence")
		defrag := condOn(fx, q, etcdclusterv1alpha1.ConditionMaintenanceDefrag)
		Expect(defrag).NotTo(BeNil())
		Expect(defrag.Status).To(Equal(metav1.ConditionFalse))
		Expect(defrag.Reason).To(Equal(reasonMaintenanceDriftRestart))
		Expect(*fx.builds).To(BeZero(), "the hold precedes the driver: no voter is probed")
		Expect(*fx.defrags).To(BeZero())

		By("the return is proven: the record releases and the maintenance check runs on the healthy steady quorum")
		*fx.pinnedDown = false
		reconcileOn(fx, q)
		Expect(pendingOn(fx, q)).To(BeFalse(), "the proven return releases the record")
		Expect(*fx.builds).To(BeNumerically(">=", 1), "the maintenance check makes progress: its driver is built")
		defrag = condOn(fx, q, etcdclusterv1alpha1.ConditionMaintenanceDefrag)
		Expect(defrag).NotTo(BeNil())
		Expect(defrag.Reason).To(Equal(reasonMaintenanceProbe),
			"the check ran afresh and reported the refused probe, never acting on a partial answer")
		expectNoCompetingDisruption(fx, q)
	})
})
