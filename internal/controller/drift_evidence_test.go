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
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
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

// legacyDriftRecord is the drift-restart record's wire shape from before
// the voting roster was recorded: a test-only mirror of the old encoding,
// kept apart from driftIntent so the fixture never follows a production
// schema change. Fields are declared in key order so the encoding is
// byte-identical to the sorted-key map it replaces.
type legacyDriftRecord struct {
	ClusterID uint64 `json:"clusterID"`
	DataPlane string `json:"dataPlane"`
	Member    string `json:"member"`
	MemberUID string `json:"memberUID"`
	Namespace string `json:"namespace"`
	PodName   string `json:"podName"`
	PodUID    string `json:"podUID"`
	RaftID    uint64 `json:"raftID"`
}

// The quorum-loss evidence of a pending drift restart (#68). A record
// that never measured its voting roster — written before the roster was
// recorded, or adopted while the membership did not answer — gives the
// floor nothing to count a majority over once a queued 3→1 scale-down and
// a controller restart have dropped the retirees from the placement: the
// placements left behind can be the silent target alone. Such a pass
// reports QuorumLost=Unknown (never a stale True, never an implied
// health), keeps probing the retirees it rediscovers from the remembered
// placement history, and clears affirmatively once a listing names the
// cluster and a serving majority with a leader. A record that DID measure
// its roster keeps reporting a genuine loss as True. Nothing in any of it
// deletes a pod or removes a raft member.
var _ = Describe("drift restart quorum evidence (#68)", func() {
	ctx := context.Background()

	const (
		evClientPort = int32(30001)
		evPeerPort   = int32(30002)
		evReady      = "Ready"
		evTemplate   = "TemplateChanged"
	)

	plane := func(quorum string, i int) string { return fmt.Sprintf("%s-dp%d", quorum, i) }
	stsName := func(quorum string, i int) string { return "eqo-" + plane(quorum, i) }
	node := func(i int) string { return fmt.Sprintf("en%d", i) }
	ip := func(i int) string { return fmt.Sprintf("10.14.0.%d", i) }
	clientEp := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), evClientPort) }
	peerURL := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), evPeerPort) }
	member := func(quorum string, i int) string { return memberName(quorum, plane(quorum, i)) }
	uid := func(quorum string, i int) types.UID { return types.UID(fmt.Sprintf("ev-uid-%s-%d", quorum, i)) }
	podName := func(quorum string, i int) string { return fmt.Sprintf("pod-%s-%d", quorum, i) }
	podUID := func(quorum string, i, gen int) types.UID {
		return types.UID(fmt.Sprintf("ev-pod-uid-%s-%d-v%d", quorum, i, gen))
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

	// newCache is a dataplane cache over the spec's plane clients: every
	// controller — the first and each restarted one — builds its own.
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

	// staleMember is a settled, serving Member reporting template drift.
	staleMember := func(quorum string, i int) *memberv1alpha1.Member {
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
				ClientNodePort: evClientPort, PeerNodePort: evPeerPort,
				Image: fixtureImage, EtcdVersion: fixtureVersion,
				Conditions: []metav1.Condition{
					{Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now()},
					{Type: conditionPodTemplateStale, Status: metav1.ConditionTrue, Reason: evTemplate, LastTransitionTime: metav1.Now()},
				},
			},
		}
	}

	// memberPod is the member's pod in its gen'th incarnation, owned by it:
	// the owner reference names the Member kind the plane scheme registers
	// for the API type, never a hand-written kind string.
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

	// podGone removes the member's pod through the bare embedded client:
	// the disruption is under way, and it is not one of control's deletes.
	podGone := func(quorum string, i int) {
		pc := planeOf(quorum, i)
		var pod corev1.Pod
		Expect(pc.Get(ctx, client.ObjectKey{Namespace: planeNS(fixtureNamespace, quorum), Name: podName(quorum, i)}, &pod)).To(Succeed())
		Expect(pc.Client.Delete(ctx, &pod)).To(Succeed())
	}

	// memberAway is the member operator's view while the pod is missing.
	memberAway := func(quorum string, i int) {
		m := memberAt(quorum, i)
		m.Status.Conditions = []metav1.Condition{
			{Type: updPodRunning, Status: metav1.ConditionFalse, Reason: updPodStarting, LastTransitionTime: metav1.Now()},
			{Type: conditionPodTemplateStale, Status: metav1.ConditionTrue, Reason: evTemplate, LastTransitionTime: metav1.Now()},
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

	// newEvidenceQuorum builds the whole-Reconcile fixture: the management
	// cluster as a fake running the production gate order, three planes
	// carrying all-stale members, and ONE functional etcd membership every
	// probe reads. The health probe is endpoint-aware (newDialProbeFactory):
	// its linearizable list answers only through an endpoint the client was
	// actually configured with while a majority serves, so no endpoint the
	// pass failed to compute can answer through a global fake.
	newEvidenceQuorum := func(quorum string, leader int) (*EtcdClusterReconciler, *driftQuorumFake, func() [][]string) {
		mgmtScheme := runtime.NewScheme()
		Expect(corev1.AddToScheme(mgmtScheme)).To(Succeed())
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
			// No tls.key: nothing builds a live client; every probe is the fake.
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: quorum + "-client-tls", Namespace: metav1.NamespaceDefault},
				Data: map[string][]byte{testCertKey: ca.sign(), testCACertKey: ca.certPEM}},
		}
		for i := 1; i <= 3; i++ {
			m := staleMember(quorum, i)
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
						Reason: evReady, LastTransitionTime: metav1.Now(),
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

		rr := &EtcdClusterReconciler{
			Client: mgmt, Scheme: mgmtScheme, Recorder: events, ClusterID: managementClusterID(),
			APIReader: mgmt, dataplane: newCache(), drift: newDriftTracker(),
		}
		etcd := &driftQuorumFake{
			fakeCluster: &fakeCluster{}, leader: uint64(leader),
			serving: map[uint64]bool{1: true, 2: true, 3: true}, statusLearners: map[uint64]bool{},
		}
		for i := 1; i <= 3; i++ {
			v := voter(uint64(i), member(quorum, i), peerURL(i))
			v.ClientURLs = []string{clientEp(i)}
			etcd.members = append(etcd.members, v)
		}
		rr.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
			return etcd, nil
		}
		rr.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster, []memberPlacement) (quorumProbe, error) {
			return etcd, nil
		}
		rr.buildPinnedProbe = func(_ context.Context, _ *etcdclusterv1alpha1.EtcdCluster, ep string) (quorumProbe, error) {
			return etcd.pinnedAt(ep), nil
		}
		factory, dials := newDialProbeFactory(etcd)
		rr.healthProbeFor = factory
		return rr, etcd, dials
	}

	// restarted rebuilds the controller the way an operator restart does:
	// the same management cluster, planes and probe wiring, a fresh
	// dataplane cache and drift tracker — every in-memory tracker lost.
	restarted := func(rr *EtcdClusterReconciler) *EtcdClusterReconciler {
		fresh := &EtcdClusterReconciler{
			Client: rr.Client, Scheme: rr.Scheme, Recorder: events, ClusterID: rr.ClusterID,
			APIReader: rr.APIReader, dataplane: newCache(), drift: newDriftTracker(),
		}
		fresh.buildQuorumProbe = rr.buildQuorumProbe
		fresh.buildMembershipProbe = rr.buildMembershipProbe
		fresh.buildPinnedProbe = rr.buildPinnedProbe
		fresh.healthProbeFor = rr.healthProbeFor
		return fresh
	}

	reconcileOn := func(rr *EtcdClusterReconciler, quorum string) {
		_, err := rr.Reconcile(ctx, ctrl.Request{NamespacedName: quorumKey(quorum)})
		Expect(err).NotTo(HaveOccurred())
	}
	liveOn := func(rr *EtcdClusterReconciler, quorum string) *etcdclusterv1alpha1.EtcdCluster {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(rr.Get(ctx, quorumKey(quorum), &live)).To(Succeed())
		return &live
	}
	condOn := func(rr *EtcdClusterReconciler, quorum, t string) *metav1.Condition {
		return meta.FindStatusCondition(liveOn(rr, quorum).Status.Conditions, t)
	}
	lastDial := func(dials func() [][]string) []string {
		all := dials()
		Expect(all).NotTo(BeEmpty(), "the health phase built a probe")
		return all[len(all)-1]
	}

	// writeRecord stands a drift-restart record on the quorum exactly as
	// the given fields encode it — the old shape, with no voters key.
	writeRecord := func(rr *EtcdClusterReconciler, quorum string, fields legacyDriftRecord) string {
		raw, err := json.Marshal(fields)
		Expect(err).NotTo(HaveOccurred())
		live := liveOn(rr, quorum)
		live.Annotations = map[string]string{driftIntentAnnotation: string(raw)}
		Expect(rr.Update(ctx, live)).To(Succeed())
		intent, ok, perr := parseDriftIntent(liveOn(rr, quorum))
		Expect(perr).NotTo(HaveOccurred(), "an old record without voters decodes")
		Expect(ok).To(BeTrue())
		Expect(intent.Voters).To(BeEmpty())
		return string(raw)
	}

	// queueShrink asks for one member while the restart is pending.
	queueShrink := func(rr *EtcdClusterReconciler, quorum string) {
		live := liveOn(rr, quorum)
		live.Spec.Members = 1
		Expect(rr.Update(ctx, live)).To(Succeed())
	}

	// seedStaleLoss leaves the verdicts an earlier controller wrote from
	// the same missing roster: QuorumLost=True, QuorumHealthy=False.
	seedStaleLoss := func(rr *EtcdClusterReconciler, quorum string) {
		live := liveOn(rr, quorum)
		meta.SetStatusCondition(&live.Status.Conditions, metav1.Condition{
			Type: etcdclusterv1alpha1.ConditionQuorumLost, Status: metav1.ConditionTrue, Reason: "QuorumLost",
			Message: "quorum lost (stale)", LastTransitionTime: metav1.Now(),
		})
		meta.SetStatusCondition(&live.Status.Conditions, metav1.Condition{
			Type: conditionQuorumHealthy, Status: metav1.ConditionFalse, Reason: "QuorumLost",
			Message: "quorum lost (stale)", LastTransitionTime: metav1.Now(),
		})
		Expect(rr.Status().Update(ctx, live)).To(Succeed())
	}

	expectNoDisruption := func(quorum string, etcd *driftQuorumFake, priorDeletes map[int]int) {
		for i := 1; i <= 3; i++ {
			Expect(planeOf(quorum, i).podDeletes).To(HaveLen(priorDeletes[i]),
				"no pod of plane %d is deleted beyond the ones before this window", i)
		}
		Expect(etcd.removed).To(BeEmpty(), "no MemberRemove while the restart is pending")
	}

	expectUnknown := func(rr *EtcdClusterReconciler, quorum string) {
		lost := condOn(rr, quorum, etcdclusterv1alpha1.ConditionQuorumLost)
		Expect(lost).NotTo(BeNil())
		Expect(lost.Status).To(Equal(metav1.ConditionUnknown),
			"a pending restart without a measured roster and without a listing is neither lost nor intact")
		Expect(lost.Reason).To(Equal(reasonQuorumEvidenceIncomplete))
		healthy := condOn(rr, quorum, conditionQuorumHealthy)
		Expect(healthy).NotTo(BeNil())
		Expect(healthy.Status).To(Equal(metav1.ConditionUnknown), "health is not implied either")
		Expect(healthy.Reason).To(Equal(reasonQuorumEvidenceIncomplete))
	}

	expectIntact := func(rr *EtcdClusterReconciler, quorum string) {
		lost := condOn(rr, quorum, etcdclusterv1alpha1.ConditionQuorumLost)
		Expect(lost).NotTo(BeNil())
		Expect(lost.Status).To(Equal(metav1.ConditionFalse),
			"a listing that names the cluster with a serving majority and a leader clears the verdict")
		Expect(lost.Reason).To(Equal("QuorumIntact"))
		healthy := condOn(rr, quorum, conditionQuorumHealthy)
		Expect(healthy).NotTo(BeNil())
		Expect(healthy.Status).NotTo(Equal(metav1.ConditionTrue),
			"the target is still away: the cleared loss is not a healthy quorum")
	}

	// unmeasuredWindow drives the shared tail of the legacy and adopted
	// specs: the record stands with no roster, member 1's pod is gone, the
	// user has asked for one member and every voter is silent.
	unmeasuredWindow := func(quorum string, fields func() legacyDriftRecord) {
		rr, etcd, dials := newEvidenceQuorum(quorum, 2)
		podGone(quorum, 1)
		memberAway(quorum, 1)
		raw := writeRecord(rr, quorum, fields())
		queueShrink(rr, quorum)
		seedStaleLoss(rr, quorum)
		etcd.serving = map[uint64]bool{}

		By("every voter is silent; the first pass still places all three: the stale True becomes Unknown")
		reconcileOn(rr, quorum)
		Expect(lastDial(dials)).To(ContainElements(clientEp(1), clientEp(2), clientEp(3)))
		expectUnknown(rr, quorum)
		expectNoDisruption(quorum, etcd, nil)
		Expect(liveOn(rr, quorum).Annotations[driftIntentAnnotation]).To(Equal(raw), "the record is never rewritten")
		Expect(liveOn(rr, quorum).Status.Placement.Current).To(HaveLen(1),
			"fixture premise: the queued shrink left only the retained target in the observed placement")

		By("a restarted controller: the placement carries only the silent target, the remembered retirees are still dialed")
		rr = restarted(rr)
		reconcileOn(rr, quorum)
		Expect(lastDial(dials)).To(ContainElements(clientEp(2), clientEp(3)),
			"the retirees' endpoints are rediscovered from the remembered placement history")
		expectUnknown(rr, quorum)
		expectNoDisruption(quorum, etcd, nil)

		By("the retirees serve again while the target stays away: fresh evidence clears the verdict")
		etcd.serving[2] = true
		etcd.serving[3] = true
		reconcileOn(rr, quorum)
		expectIntact(rr, quorum)
		expectNoDisruption(quorum, etcd, nil)
		Expect(liveOn(rr, quorum).Annotations[driftIntentAnnotation]).To(Equal(raw), "the restart still waits for its proof")

		By("the target returns proven: the record clears and the queued shrink proceeds, once")
		memberBack(quorum, 1)
		etcd.serving[1] = true
		reconcileOn(rr, quorum)
		_, pending, perr := parseDriftIntent(liveOn(rr, quorum))
		Expect(perr).NotTo(HaveOccurred())
		Expect(pending).To(BeFalse(), "the proven return releases the record")
		for i := 1; i <= 3; i++ {
			Expect(planeOf(quorum, i).podDeletes).To(BeEmpty(), "control never deleted a pod in this flow")
		}
		Expect(etcd.removed).NotTo(ContainElement(uint64(1)), "the retained voter is never removed")
		seen := map[uint64]bool{}
		for _, id := range etcd.removed {
			Expect(seen[id]).To(BeFalse(), "no voter is removed twice")
			seen[id] = true
		}
	}

	It("judges a legacy record without a roster as Unknown, rediscovers the retirees and clears on fresh evidence", func() {
		const q = "evl"
		unmeasuredWindow(q, func() legacyDriftRecord {
			return legacyDriftRecord{
				DataPlane: plane(q, 1), Namespace: planeNS(fixtureNamespace, q), Member: member(q, 1),
				MemberUID: string(uid(q, 1)), PodName: podName(q, 1), PodUID: string(podUID(q, 1, 0)),
				ClusterID: fakeClusterID, RaftID: 1,
			}
		})
	})

	It("judges a record adopted while the membership did not answer as Unknown, and clears on fresh evidence", func() {
		const q = "eva"
		unmeasuredWindow(q, func() legacyDriftRecord {
			// What the adoption path persists when no listing answers: the
			// pod was already gone, and no cluster or seat was measured.
			return legacyDriftRecord{
				DataPlane: plane(q, 1), Namespace: planeNS(fixtureNamespace, q), Member: member(q, 1),
				MemberUID: string(uid(q, 1)), PodName: podName(q, 1), PodUID: "",
				ClusterID: 0, RaftID: 0,
			}
		})
	})

	It("keeps a measured roster's genuine loss True across a restart, then clears on fresh evidence", func() {
		const q = "evm"
		rr, etcd, dials := newEvidenceQuorum(q, 2)

		By("the first pass commits member 1's restart with its measured roster and deletes its pod once")
		reconcileOn(rr, q)
		intent, pending, perr := parseDriftIntent(liveOn(rr, q))
		Expect(perr).NotTo(HaveOccurred())
		Expect(pending).To(BeTrue())
		Expect(intent.Voters).To(HaveLen(3), "the committed record carries the measured voting roster")
		Expect(planeOf(q, 1).podDeletes).To(HaveLen(1))
		prior := map[int]int{1: 1}

		By("the user asks for one member and every voter is out of service: a measured loss is True")
		memberAway(q, 1)
		queueShrink(rr, q)
		etcd.serving = map[uint64]bool{}
		reconcileOn(rr, q)
		lost := condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
		Expect(lost).NotTo(BeNil())
		Expect(lost.Status).To(Equal(metav1.ConditionTrue), "no majority of the measured roster answers")
		expectNoDisruption(q, etcd, prior)

		By("a restarted controller still counts the measured roster, dials it, and keeps the loss True")
		rr = restarted(rr)
		reconcileOn(rr, q)
		Expect(lastDial(dials)).To(ContainElements(clientEp(2), clientEp(3)))
		lost = condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
		Expect(lost).NotTo(BeNil())
		Expect(lost.Status).To(Equal(metav1.ConditionTrue), "a measured roster's silence is a loss, not missing evidence")
		Expect(lost.Reason).To(Equal("QuorumLost"))
		expectNoDisruption(q, etcd, prior)

		By("the retirees serve again: the loss clears without a second delete or a MemberRemove")
		etcd.serving[2] = true
		etcd.serving[3] = true
		reconcileOn(rr, q)
		expectIntact(rr, q)
		expectNoDisruption(q, etcd, prior)
	})
})

// evidenceStrangerEndpoint is an endpoint outside the quorum whose
// Status answers for another raft cluster: the wrong-cluster answer the
// clearance spec must record as an error and never count.
const evidenceStrangerEndpoint = "https://10.81.0.7:2379"

// evidenceProbe answers a membership of the given voters (IDs 1..n on
// healthEps, listed under fakeClusterID — the cluster fakeCluster's
// listing names) and per-endpoint Status answers naming each endpoint's
// own member under that same cluster; listErr fails the listing. An
// answer from another cluster is added by the spec that exercises it.
func evidenceProbe(voters int, listErr error, leader uint64, answering ...int) *gateProbe {
	g := &gateProbe{fakeCluster: &fakeCluster{listErr: listErr}, statuses: map[string]*clientv3.StatusResponse{}}
	for i := 1; i <= voters; i++ {
		g.members = append(g.members, &etcdserverpb.Member{
			ID: uint64(i), Name: fmt.Sprintf("ev%d", i), ClientURLs: []string{healthEps[i-1]},
		})
	}
	for _, i := range answering {
		g.statuses[healthEps[i-1]] = &clientv3.StatusResponse{
			Version: fixtureVersion, Leader: leader,
			Header: &etcdserverpb.ResponseHeader{ClusterId: fakeClusterID, MemberId: uint64(i)},
		}
	}
	return g
}

// unmeasuredBaseline is a pending restart's baseline without a recorded
// roster: a legacy record (cluster known) or an adopted one (cluster 0).
// Its count is the placeholder a shrunk placement leaves: one.
func unmeasuredBaseline(cluster uint64) *driftBaseline {
	return &driftBaseline{clusterID: cluster, voters: map[uint64]bool{}, count: 1, optional: map[string]bool{}}
}

// TestSnapshotWithUnmeasuredRosterIsUnknown pins the #68 evidence rule:
// with no recorded roster and no listing, the one-member placeholder a
// queued shrink leaves never turns one silent target into a loss, and a
// lone answering peer never into recovery — the verdict is unknown.
func TestSnapshotWithUnmeasuredRosterIsUnknown(t *testing.T) {
	for name, cluster := range map[string]uint64{"legacy": fakeClusterID, "adopted": 0} {
		t.Run(name, func(t *testing.T) {
			probe := evidenceProbe(3, errors.New("etcdserver: no quorum"), 2, 2)
			snap := snapshotWith(context.Background(), probe, 1, healthEps, unmeasuredBaseline(cluster))
			if !snap.QuorumUnknown {
				t.Error("no roster and no listing must be reported as unknown")
			}
			if snap.QuorumLost {
				t.Error("missing history is not proof of loss")
			}
			if snap.Healthy {
				t.Error("missing history is not proof of health")
			}
		})
	}
}

// TestSnapshotWithMeasuredRosterKeepsLoss pins the other side: a recorded
// roster whose majority does not answer is a genuine loss.
func TestSnapshotWithMeasuredRosterKeepsLoss(t *testing.T) {
	probe := evidenceProbe(3, errors.New("etcdserver: no quorum"), 2, 2)
	baseline := &driftBaseline{
		clusterID: fakeClusterID, voters: map[uint64]bool{1: true, 2: true, 3: true}, count: 3,
		measured: true, optional: map[string]bool{},
	}
	snap := snapshotWith(context.Background(), probe, 3, healthEps, baseline)
	if snap.QuorumUnknown {
		t.Error("a measured roster is never unknown")
	}
	if !snap.QuorumLost {
		t.Error("one answering voter of a measured three is a lost quorum")
	}
}

// TestSnapshotWithUnmeasuredRosterClearsOnFreshListing pins the
// affirmative clearance: a listing that names the cluster, with a serving
// majority reporting a known leader, ends the unknown — and an answer
// from another cluster is recorded as an error, never counted.
func TestSnapshotWithUnmeasuredRosterClearsOnFreshListing(t *testing.T) {
	for name, cluster := range map[string]uint64{"legacy": fakeClusterID, "adopted": 0} {
		t.Run(name, func(t *testing.T) {
			probe := evidenceProbe(3, nil, 2, 2, 3)
			stranger := evidenceStrangerEndpoint
			probe.statuses[stranger] = &clientv3.StatusResponse{
				Version: fixtureVersion, Leader: 7,
				Header: &etcdserverpb.ResponseHeader{ClusterId: 0xBAD, MemberId: 7},
			}
			snap := snapshotWith(context.Background(), probe, 1, append(append([]string{}, healthEps...), stranger),
				unmeasuredBaseline(cluster))
			if snap.QuorumUnknown || snap.QuorumLost {
				t.Errorf("a listed serving majority with a leader is intact, got unknown=%v lost=%v",
					snap.QuorumUnknown, snap.QuorumLost)
			}
			if snap.Answering != 2 {
				t.Errorf("Answering = %d, want the two attributed voters", snap.Answering)
			}
			if snap.Errors[stranger] == "" {
				t.Error("an answer from another cluster must be recorded as an error")
			}
		})
	}
}

// TestSnapshotWithHealthySingletonIgnoresSilentRememberedEndpoint pins
// that the evidence rule never blocks a healthy singleton: its listing
// answers, its own Status leads, and a remembered endpoint that stays
// silent is no evidence — not an error, not an unhealthy verdict.
func TestSnapshotWithHealthySingletonIgnoresSilentRememberedEndpoint(t *testing.T) {
	probe := evidenceProbe(1, nil, 1, 1)
	baseline := unmeasuredBaseline(fakeClusterID)
	baseline.optional[healthEps[2]] = true
	snap := snapshotWith(context.Background(), probe, 1, []string{healthEps[0], healthEps[2]}, baseline)
	if snap.QuorumUnknown || snap.QuorumLost {
		t.Errorf("a listed, leading singleton is intact, got unknown=%v lost=%v", snap.QuorumUnknown, snap.QuorumLost)
	}
	if len(snap.Errors) != 0 {
		t.Errorf("a silent remembered endpoint is not an error, got %v", snap.Errors)
	}
	if !snap.Healthy {
		t.Error("the singleton is healthy")
	}
}
