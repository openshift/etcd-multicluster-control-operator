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
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/awssts"
	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

// The coordinated drift roll (#48, ADR-0042 §6.7 part 2): the member
// operator reports template drift (PodTemplateStale) and keeps the pod
// serving; the sequencer here restarts the stale members one at a time,
// leader last, behind the health gate, by deleting the pod and letting
// the member operator's pod-missing recreate land the current template.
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
	quorumKey := func(quorum string) client.ObjectKey {
		return client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: quorum}
	}

	var (
		r      *EtcdClusterReconciler
		events *record.FakeRecorder
		remote map[string]client.Client
	)

	BeforeEach(func() {
		remote = map[string]client.Client{}
		cache := newDataplaneCache(testAWSRegion, "")
		cache.buildSTS = func(_ context.Context, cfg awssts.Config) (client.Client, string, error) {
			c, ok := remote[cfg.ClusterName]
			if !ok {
				return nil, "", fmt.Errorf("no such plane %s", cfg.ClusterName)
			}
			return c, "https://" + cfg.ClusterName, nil
		}
		events = record.NewFakeRecorder(200)
		r = &EtcdClusterReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache, Recorder: events,
			drift: newDriftTracker(),
		}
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

	memberPod := func(quorum string, i int) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Namespace: planeNS(fixtureNamespace, quorum), Name: podName(quorum, i),
			Labels: map[string]string{quorumLabel: quorum},
		}}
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

	// driftProbe answers a three-voter quorum led by `leader` (member
	// IDs 1..3 in plane order).
	driftProbe := func(quorum string, leader int) *gateProbe {
		g := &gateProbe{fakeCluster: &fakeCluster{}, statuses: map[string]*clientv3.StatusResponse{}}
		for i := 1; i <= 3; i++ {
			m := voter(uint64(i), member(quorum, i), peerURL(i))
			m.ClientURLs = []string{clientEp(i)}
			g.members = append(g.members, m)
			g.statuses[clientEp(i)] = &clientv3.StatusResponse{Version: fixtureVersion, Leader: uint64(leader)}
		}
		return g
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

	podsOn := func(quorum string, i int) []corev1.Pod {
		var pods corev1.PodList
		Expect(remote[stsName(quorum, i)].List(ctx, &pods, client.InNamespace(planeNS(fixtureNamespace, quorum)))).To(Succeed())
		return pods.Items
	}

	memberAt := func(quorum string, i int) *memberv1alpha1.Member {
		var m memberv1alpha1.Member
		Expect(remote[stsName(quorum, i)].Get(ctx, client.ObjectKey{Namespace: planeNS(fixtureNamespace, quorum), Name: member(quorum, i)}, &m)).To(Succeed())
		return &m
	}

	// memberBack simulates the member operator's side of the drift
	// restart (#48): the missing pod is recreated from the template the
	// plane currently renders — the rendered spec matches the live pod
	// again, so the member operator clears PodTemplateStale itself, and
	// the new pod's etcd-version stamp lands with it. stillStale keeps
	// the condition set: the plane's operator build changed between the
	// delete and the recreate.
	memberBack := func(quorum string, i int, stillStale bool) {
		pc := remote[stsName(quorum, i)].(*planeClient)
		Expect(pc.Create(ctx, memberPod(quorum, i))).To(Succeed())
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

	// memberAway simulates the member operator's view while the deleted
	// pod is missing: the member reports not ready, its recreation under
	// way — the drift report may still stand.
	memberAway := func(quorum string, i int) {
		pc := remote[stsName(quorum, i)].(*planeClient)
		m := memberAt(quorum, i)
		m.Status.Conditions = []metav1.Condition{
			{Type: updPodRunning, Status: metav1.ConditionFalse, Reason: "PodStarting", LastTransitionTime: metav1.Now()},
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

	threeStalePlanes := func(quorum string) *etcdclusterv1alpha1.EtcdCluster {
		q := newCluster(quorum, 3)
		for i := 1; i <= 3; i++ {
			newPlaneFor(q, i, staleMember(quorum, i, true), memberPod(quorum, i))
		}
		persistCluster(q)
		return q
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

		By("the first pass restarts one non-leader")
		st, res, err := runDrift(driftQuorum, probe)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(podsOn(driftQuorum, 1)).To(BeEmpty(), "member 1's pod is deleted")
		Expect(podsOn(driftQuorum, 2)).To(HaveLen(1), "the leader's pod stays")
		Expect(podsOn(driftQuorum, 3)).To(HaveLen(1), "one member per pass")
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

	It("lands the template through the member operator's pod recreation, never fighting it", func() {
		threeStalePlanes(driftQuorum)

		By("control's whole interaction is one pod deletion")
		_, _, err := runDrift(driftQuorum, driftProbe(driftQuorum, 3))
		Expect(err).NotTo(HaveOccurred())
		Expect(podsOn(driftQuorum, 1)).To(BeEmpty())
		pc := remote[stsName(driftQuorum, 1)].(*planeClient)
		Expect(pc.actions).To(Equal([]string{actDelete}), "no Member create, patch or delete: only the pod")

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

	It("restarts a single-member quorum directly", func() {
		q := newCluster(driftQuorumOne, 1)
		newPlaneFor(q, 1, staleMember(driftQuorumOne, 1, true), memberPod(driftQuorumOne, 1))
		persistCluster(q)
		g := &gateProbe{fakeCluster: &fakeCluster{}, statuses: map[string]*clientv3.StatusResponse{}}
		m := voter(1, member(driftQuorumOne, 1), peerURL(1))
		m.ClientURLs = []string{clientEp(1)}
		g.members = append(g.members, m)
		g.statuses[clientEp(1)] = &clientv3.StatusResponse{Version: fixtureVersion, Leader: 1}

		_, res, err := runDrift(driftQuorumOne, g)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(podsOn(driftQuorumOne, 1)).To(BeEmpty(), "nothing to sequence: the only member restarts directly")
		cond := driftCond(driftQuorumOne)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
		expectEvent("MemberDriftRestart")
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
})
