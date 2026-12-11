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
	"sync"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/awssts"
	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

// TestFailureTrackerNotes pins the #24 debounce measure: a member's
// failing streak is measured from its first observation on the injected
// clock, and a clear ends the streak so the next failure starts over.
func TestFailureTrackerNotes(t *testing.T) {
	now := time.Now()
	clock := &struct{ t time.Time }{t: now}
	tr := &failureTracker{firstSeen: map[string]time.Time{}, now: func() time.Time { return clock.t }}
	q := &etcdclusterv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{Name: "q", Namespace: fixtureNamespace}}

	first, elapsed := tr.note(q, "q-dp1-a")
	if elapsed != 0 {
		t.Fatalf("a fresh failure starts at zero elapsed, got %s", elapsed)
	}
	clock.t = clock.t.Add(30 * time.Second)
	first2, elapsed := tr.note(q, "q-dp1-a")
	if !first2.Equal(first) {
		t.Fatalf("the streak's start is stable: %v then %v", first, first2)
	}
	if elapsed != 30*time.Second {
		t.Fatalf("elapsed = %s, want 30s", elapsed)
	}

	// A clear ends the streak: one healthy observation in between resets it.
	clock.t = clock.t.Add(10 * time.Second)
	tr.clear(q, "q-dp1-a")
	_, elapsed = tr.note(q, "q-dp1-a")
	if elapsed != 0 {
		t.Fatalf("a cleared member starts a new streak, got %s elapsed", elapsed)
	}

	// Quorums are independent.
	clock.t = clock.t.Add(time.Minute)
	if _, elapsed := tr.note(q, "q-dp2-a"); elapsed != 0 {
		t.Fatalf("another member has its own streak, got %s", elapsed)
	}
	tr.clearQuorum(q)
	if len(tr.firstSeen) != 0 {
		t.Fatalf("clearQuorum must end every streak of the quorum, got %v", tr.firstSeen)
	}

	// A nil tracker fails closed: a failing member is never eligible.
	var nilTracker *failureTracker
	if _, elapsed := nilTracker.note(q, "q-dp1-a"); elapsed != 0 {
		t.Fatal("a nil tracker must hold every response inside its debounce")
	}
}

// TestFailureTrackerConcurrent hammer-strokes the tracker from many
// goroutines the way --max-concurrent-reconciles shares it across quorums:
// the mutex must hold under -race (make test-race).
func TestFailureTrackerConcurrent(t *testing.T) {
	now := time.Now()
	var mu sync.Mutex
	tr := newFailureTracker()
	tr.now = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			q := &etcdclusterv1alpha1.EtcdCluster{
				ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("q-%d", w%3), Namespace: fixtureNamespace},
			}
			for range 200 {
				tr.note(q, fmt.Sprintf("member-%d", w%3))
				tr.clear(q, "member-0")
			}
		})
	}
	wg.Wait()
}

// failProbe is a mutable etcd quorum the #24 specs drive: the member list
// and per-endpoint status answers the spec rewrites between passes, and
// the mutation methods maintain the list the way etcd's own learner flow
// would — a learner announces its name and client URL once the spec
// registers it (the pod started), and MemberPromote turns it into a voter.
type failProbe struct {
	members  []*etcdserverpb.Member
	statuses map[string]*clientv3.StatusResponse
	names    map[string]string // peer URL -> member name, once the pod started
	clientOf func(peer string) string
	nextID   uint64
}

func (f *failProbe) MemberList(context.Context, ...clientv3.OpOption) (*clientv3.MemberListResponse, error) {
	for _, m := range f.members {
		if m.Name != "" || len(m.PeerURLs) == 0 {
			continue
		}
		if name, ok := f.names[m.PeerURLs[0]]; ok {
			m.Name = name
			m.ClientURLs = []string{f.clientOf(m.PeerURLs[0])}
		}
	}
	return &clientv3.MemberListResponse{Members: f.members}, nil
}

func (f *failProbe) Status(_ context.Context, ep string) (*clientv3.StatusResponse, error) {
	if st, ok := f.statuses[ep]; ok {
		return st, nil
	}
	return nil, fmt.Errorf("endpoint %s unreachable", ep)
}

func (f *failProbe) Close() error { return nil }

func (f *failProbe) MemberAdd(context.Context, []string) (*clientv3.MemberAddResponse, error) {
	return nil, errors.New("voter adds never happen: growth is learner-first")
}

func (f *failProbe) MemberAddAsLearner(_ context.Context, urls []string) (*clientv3.MemberAddResponse, error) {
	f.nextID++
	m := &etcdserverpb.Member{ID: f.nextID, IsLearner: true, PeerURLs: urls}
	f.members = append(f.members, m)
	return &clientv3.MemberAddResponse{Member: m}, nil
}

func (f *failProbe) MemberRemove(_ context.Context, id uint64) (*clientv3.MemberRemoveResponse, error) {
	kept := make([]*etcdserverpb.Member, 0, len(f.members))
	for _, m := range f.members {
		if m.ID != id {
			kept = append(kept, m)
		}
	}
	f.members = kept
	return &clientv3.MemberRemoveResponse{}, nil
}

func (f *failProbe) MemberUpdate(context.Context, uint64, []string) (*clientv3.MemberUpdateResponse, error) {
	return &clientv3.MemberUpdateResponse{}, nil
}

func (f *failProbe) MemberPromote(_ context.Context, id uint64) (*clientv3.MemberPromoteResponse, error) {
	for _, m := range f.members {
		if m.ID == id {
			m.IsLearner = false
		}
	}
	return &clientv3.MemberPromoteResponse{}, nil
}

// The failure-classification and policy-mode specs (#24): direct
// reconcileAutoReplacement passes over hand-built observations, plus the
// quorum object the condition verdicts persist on.
var _ = Describe("failure classification and policy modes (#24)", func() {
	ctx := context.Background()

	const (
		modeQuorum = "mode-q"
		modeNS     = fixtureNamespace
	)

	clsQ := func(mode string) *etcdclusterv1alpha1.EtcdCluster {
		q := &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: modeQuorum, Namespace: modeNS},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members: 3, Image: fixtureImage, DeliveredVersion: fixtureDeliveredVersion,
				AutoReplace: mode,
				Endpoint:    etcdclusterv1alpha1.EndpointSpec{Host: fixtureVIPHost},
			},
		}
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
		return q
	}

	// modeSetup builds the reconciliation inputs of one classification:
	// settled placements, the member statuses their probe would produce,
	// and the probe snapshot itself. unhealthy names the members whose
	// endpoints stayed dead.
	modeSetup := func(pvc map[string]bool, unhealthy ...string) ([]memberPlacement,
		*etcdclusterv1alpha1.EtcdClusterStatus, *healthSnapshot) {

		placements := make([]memberPlacement, 0, 3)
		status := &etcdclusterv1alpha1.EtcdClusterStatus{}
		snap := &healthSnapshot{
			Versions: map[string]string{}, Errors: map[string]string{}, Details: map[string]*statusEpi{},
		}
		dead := map[string]bool{}
		for _, n := range unhealthy {
			dead[n] = true
		}
		for i, suffix := range []string{"a", "b", "c"} {
			member := "mode-m" + suffix
			plane := fixtureDP1
			p := memberPlacement{
				Quorum: modeQuorum, Member: member, DataPlane: plane,
				NodeName: "mn" + suffix, NodeIP: fmt.Sprintf("10.90.0.%d", i+1),
				ClientNodePort: 32001, PeerNodePort: 32002,
				Exists: true, Bootstrapped: true, PVCBacked: pvc[member],
			}
			placements = append(placements, p)
			ep := fmt.Sprintf("https://10.90.0.%d:2379", i+1)
			status.MemberStatuses = append(status.MemberStatuses, etcdclusterv1alpha1.MemberStatus{
				Name: member, DataPlane: plane, ClientEndpoint: ep,
				Health: boolToHealth(!dead[member]), // what applySnapshotTelemetry would write
			})
			if dead[member] {
				snap.Errors[ep] = testHealthUnreachable
				continue
			}
			snap.Versions[ep] = fixtureVersion
			snap.Details[ep] = &statusEpi{Version: fixtureVersion, Leader: 1}
			snap.Answering++
		}
		snap.HasLeader = len(snap.Details) > 0
		return placements, status, snap
	}

	newModeReconciler := func() (*EtcdClusterReconciler, *struct{ t time.Time }) {
		clock := &struct{ t time.Time }{t: time.Now()}
		r := &EtcdClusterReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(), Recorder: record.NewFakeRecorder(64),
			failures: &failureTracker{firstSeen: map[string]time.Time{}, now: func() time.Time { return clock.t }},
		}
		return r, clock
	}

	autoReplacement := func(q *etcdclusterv1alpha1.EtcdCluster) *metav1.Condition {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
		return metaFind(&live, etcdclusterv1alpha1.ConditionAutoReplacement)
	}

	It("disables the response entirely and clears the failure streaks", func() {
		q := clsQ(etcdclusterv1alpha1.AutoReplaceDisabled)
		r, _ := newModeReconciler()
		placements, status, snap := modeSetup(nil, "mode-mb")
		r.failures.note(q, "mode-mb")

		r.reconcileAutoReplacement(ctx, q, placements, status, snap)

		cond := autoReplacement(q)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal(reasonAutoReplaceDisabled))
		Expect(r.failures.firstSeen).To(BeEmpty(), "a disabled response keeps no failure state")
	})

	It("refuses to act under a lost quorum (the #21 floor)", func() {
		q := clsQ("")
		r := &EtcdClusterReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), Recorder: record.NewFakeRecorder(64)}
		placements, status, snap := modeSetup(nil, "mode-mb")
		snap.QuorumLost = true

		r.reconcileAutoReplacement(ctx, q, placements, status, snap)

		cond := autoReplacement(q)
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal(reasonPausedQuorumLost))
	})

	It("refuses to act without a serving majority, a nil snapshot included", func() {
		q := clsQ("")
		r, clock := newModeReconciler()
		placements, status, _ := modeSetup(nil, "mode-ma", "mode-mb") // two of three dead
		snap := &healthSnapshot{Answering: 1, HasLeader: true}        // a majority is still short

		r.reconcileAutoReplacement(ctx, q, placements, status, snap)
		Expect(autoReplacement(q).Reason).To(Equal(reasonPausedQuorumLost))

		r.reconcileAutoReplacement(ctx, q, placements, status, nil)
		Expect(autoReplacement(q).Reason).To(Equal(reasonPausedQuorumLost))
		clock.t = clock.t.Add(time.Hour) // unused; keeps the clock seam exercised
	})

	It("refuses to replace the only member of a 1-member quorum", func() {
		q := clsQ("")
		q.Spec.Members = 1
		r, _ := newModeReconciler()
		placements, status, snap := modeSetup(nil, "mode-mb")
		snap.Answering, snap.HasLeader = 1, true // the lone voter's own majority

		r.reconcileAutoReplacement(ctx, q, placements, status, snap)

		Expect(autoReplacement(q).Reason).To(Equal(reasonSingleMemberProtected))
	})

	It("refuses a correlated failure of two members at once", func() {
		q := clsQ("")
		r, _ := newModeReconciler()
		// A snapshot that still answers three: the pods' failure and the
		// endpoints' answers are observed states the classification reads
		// independently of each other.
		placements, status, snap := modeSetup(nil, "mode-ma", "mode-mb")
		snap.Answering = 2

		r.reconcileAutoReplacement(ctx, q, placements, status, snap)

		cond := autoReplacement(q)
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal(reasonCorrelatedFailure))
		Expect(cond.Message).To(ContainSubstring("mode-ma"))
		Expect(cond.Message).To(ContainSubstring("mode-mb"))
		Expect(countEventsFor(recordedEventsFor(r), "CorrelatedFailure", "")).To(Equal(1), "the refusal is announced once per incident")

		By("a repeated pass does not re-announce the incident")
		r.reconcileAutoReplacement(ctx, q, placements, status, snap)
		Expect(countEventsFor(recordedEventsFor(r), "CorrelatedFailure", "")).To(BeZero(), "the recorder holds no fresh refusal")
	})

	It("holds while another controlled change owns the members", func() {
		q := clsQ("")
		r, _ := newModeReconciler()
		placements, status, snap := modeSetup(nil, "mode-mb")

		By("a live replacement record holds the response without touching its verdict")
		held := append([]memberPlacement{}, placements...)
		held[1].SuccessorOf = placements[0].Member
		setCondition(ctx, r, q, etcdclusterv1alpha1.ConditionAutoReplacement,
			metav1.ConditionTrue, reasonAutoReplaceReplacing, "Replacing members to reach x: a replacement is in flight")
		r.reconcileAutoReplacement(ctx, q, held, status, snap)
		Expect(autoReplacement(q).Reason).To(Equal(reasonAutoReplaceReplacing),
			"the held pass keeps the live verdict")

		By("an admission still converging holds it the same way")
		held[1].SuccessorOf = ""
		q.Status.Placement.Current = []etcdclusterv1alpha1.PlacementMember{{Name: fixtureDP1, Member: "mode-ma"}}
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
		r.reconcileAutoReplacement(ctx, q, held, status, snap)
		Expect(autoReplacement(q).Reason).To(Equal(reasonAutoReplaceReplacing))
	})

	It("waits out the storage-appropriate debounce before any action", func() {
		q := clsQ("")
		r, clock := newModeReconciler()
		pvc := map[string]bool{"mode-mb": true}
		placements, status, snap := modeSetup(pvc, "mode-mb")

		By("a fresh PVC-backed failure is inside the PVC debounce")
		r.reconcileAutoReplacement(ctx, q, placements, status, snap)
		debouncing := autoReplacement(q)
		Expect(debouncing.Status).To(Equal(metav1.ConditionFalse))
		Expect(debouncing.Reason).To(Equal(reasonAutoReplaceDebouncing))
		Expect(debouncing.Message).To(ContainSubstring("PVC"), "the message names the storage class")

		By("a PVC-backed member is owed the LONG window: past the hostPath one, it still debounces")
		clock.t = clock.t.Add(DefaultAutoReplacePVCDebounce / 2)
		r.reconcileAutoReplacement(ctx, q, placements, status, snap)
		Expect(autoReplacement(q).Reason).To(Equal(reasonAutoReplaceDebouncing))

		By("the same elapsed time makes a hostPath failure eligible (and reported as a suggestion)")
		placements[1].PVCBacked = false
		q.Spec.AutoReplace = etcdclusterv1alpha1.AutoReplaceSuggestOnly
		r.reconcileAutoReplacement(ctx, q, placements, status, snap)
		suggested := autoReplacement(q)
		Expect(suggested.Status).To(Equal(metav1.ConditionTrue))
		Expect(suggested.Reason).To(Equal(reasonAutoReplaceSuggested))
		Expect(suggested.Message).To(ContainSubstring("mode-mb"))
		Expect(countEventsFor(recordedEventsFor(r), "ReplacementRecommended", "mode-mb")).To(Equal(1))

		By("the recommendation is announced once per incident, not once per pass")
		r.reconcileAutoReplacement(ctx, q, placements, status, snap)
		Expect(countEventsFor(recordedEventsFor(r), "ReplacementRecommended", "mode-mb")).To(BeZero())
	})

	It("reports Idle on a healthy quorum and clears its streaks", func() {
		q := clsQ("")
		r, _ := newModeReconciler()
		placements, status, snap := modeSetup(nil) // every member healthy
		r.failures.note(q, "mode-ma")

		r.reconcileAutoReplacement(ctx, q, placements, status, snap)

		cond := autoReplacement(q)
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal(reasonAutoReplaceIdle))
		Expect(r.failures.firstSeen).To(BeEmpty())
	})
})

// boolToHealth renders the health string applySnapshotTelemetry writes.
func boolToHealth(healthy bool) string {
	if healthy {
		return testHealthHealthy
	}
	return "Unhealthy"
}

// recordedEventsFor drains the reconciler's recorder so countEventsFor
// (update_test.go) can answer over it.
func recordedEventsFor(r *EtcdClusterReconciler) []string {
	rec, ok := r.Recorder.(*record.FakeRecorder)
	if !ok {
		return nil
	}
	out := []string{}
	for {
		select {
		case e := <-rec.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

func metaFind(q *etcdclusterv1alpha1.EtcdCluster, t string) *metav1.Condition {
	for i := range q.Status.Conditions {
		if q.Status.Conditions[i].Type == t {
			return &q.Status.Conditions[i]
		}
	}
	return nil
}

// The whole same-plane auto-replacement lifecycle of #24/OD-2, driven with
// spec.image == appliedImage — no version update in progress anywhere:
// the successor must still drive to completion (dead-predecessor
// remove-first, learner join, promote, flip, predecessor Member deleted)
// through the engine's own phases, one pass at a time, the way Reconcile
// sequences them.
var _ = Describe("same-plane automatic replacement lifecycle (#24, OD-2)", func() {
	ctx := context.Background()

	const (
		failQuorum     = "failq"
		failClientPort = int32(32001)
		failPeerPort   = int32(32002)
		// succNodeIP is the fresh node the successor's pod lands on: a
		// different node than its dead predecessor's, the shape a hostPath
		// node loss has.
		succNodeIP = "10.70.0.9"
	)

	plane := func(i int) string { return fmt.Sprintf("fdp%d", i) }
	node := func(i int) string { return fmt.Sprintf("fn%d", i) }
	ip := func(i int) string { return fmt.Sprintf("10.70.0.%d", i) }
	clientEp := func(addr string) string { return fmt.Sprintf("https://%s:%d", addr, failClientPort) }
	peerURL := func(addr string) string { return fmt.Sprintf("https://%s:%d", addr, failPeerPort) }
	pred := func(i int) string { return memberName(failQuorum, plane(i)) + memberSuffixA }
	succ := func(i int) string { return memberName(failQuorum, plane(i)) + memberSuffixB }

	var (
		r      *EtcdClusterReconciler
		events *record.FakeRecorder
		remote map[string]client.Client
		q      *etcdclusterv1alpha1.EtcdCluster
		probe  *failProbe
		clock  struct{ t time.Time }
	)

	// failSettle simulates the member operator bringing a created Member up
	// on a FRESH node (the successor's pod lands on a new node — its
	// predecessor's is gone).
	failSettle := func(m *memberv1alpha1.Member) {
		m.Status.NodeName = "fn9"
		m.Status.NodeIP = succNodeIP
		m.Status.PodIP = "10.244.0.9"
		m.Status.ClientNodePort, m.Status.PeerNodePort = failClientPort, failPeerPort
		m.Status.Image = m.Spec.Image
		m.Status.EtcdVersion = fixtureVersion
		m.Status.Conditions = []metav1.Condition{{
			Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
		}}
	}

	newFailPlane := func(i int, members ...*memberv1alpha1.Member) *planeClient {
		dp := &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: plane(i)},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + plane(i), RoleARN: testRoleARN},
			},
		}
		Expect(k8sClient.Create(ctx, dp)).To(Succeed())
		dp.Status.Conditions = []metav1.Condition{{
			Type: etcdclusterv1alpha1.ConditionDataplaneReady, Status: metav1.ConditionTrue,
			Reason: testDataplaneReadyReason, LastTransitionTime: metav1.Now(),
		}}
		Expect(k8sClient.Status().Update(ctx, dp)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, dp) })
		builder := fake.NewClientBuilder().WithScheme(remoteScheme())
		for _, m := range members {
			builder = builder.WithObjects(m)
		}
		pc := &planeClient{Client: builder.Build(), settle: failSettle}
		remote["eqo-"+plane(i)] = pc
		return pc
	}

	// bootstrapOf is the founders' bootstrap member list.
	bootstrapOf := func() []memberv1alpha1.MemberPeer {
		return []memberv1alpha1.MemberPeer{
			{Name: pred(1), PeerURL: peerURL(ip(1))},
			{Name: pred(2), PeerURL: peerURL(ip(2))},
			{Name: pred(3), PeerURL: peerURL(ip(3))},
		}
	}

	// failMemberCR is one settled member of the quorum: adopted, joined
	// (the founders' bootstrap list), hostPath-backed unless pvc is set.
	failMemberCR := func(name string, i int, ready bool, pvc bool) *memberv1alpha1.Member {
		m := &memberv1alpha1.Member{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: planeNS(fixtureNamespace, failQuorum), Name: name,
				UID: types.UID("uid-" + name), Annotations: map[string]string{},
			},
			Spec: memberv1alpha1.MemberSpec{
				QuorumName: failQuorum, MemberName: name, Image: fixtureImage,
				Advertisement:  memberv1alpha1.MemberAdvertisement{NodeName: node(i), Address: ip(i)},
				InitialCluster: bootstrapOf(),
				ClientPort:     2379, PeerPort: 2380,
				DataDir: memberv1alpha1.DefaultDataDir(planeNS(fixtureNamespace, failQuorum), name),
				TLS:     memberv1alpha1.MemberTLS{CASecretName: failQuorum + "-ca", CertSecretName: name + "-tls"},
			},
			Status: memberv1alpha1.MemberStatus{
				NodeName: node(i), NodeIP: ip(i), PodIP: fmt.Sprintf("10.244.0.%d", i),
				ClientNodePort: failClientPort, PeerNodePort: failPeerPort, Image: fixtureImage,
				EtcdVersion: fixtureVersion,
			},
		}
		m.Spec.InitialClusterState = clusterStateNew
		if ready {
			m.Status.Conditions = []metav1.Condition{{
				Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
			}}
		}
		if pvc {
			m.Spec.VolumeClaimTemplates = []memberv1alpha1.MemberVolumeClaimTemplate{{
				Name: "data", Spec: &corev1.PersistentVolumeClaimSpec{},
			}}
		}
		return m
	}

	// hubSecrets pre-creates the local PKI secrets the projection copies.
	hubSecrets := func(memberNames ...string) {
		ca := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: failQuorum + "-ca-tls", Namespace: fixtureNamespace},
			Data:       map[string][]byte{testCACertKey: []byte("ca")},
		}
		Expect(k8sClient.Create(ctx, ca)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, ca) })
		for _, n := range memberNames {
			secret := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: n + "-tls", Namespace: fixtureNamespace},
				Data:       map[string][]byte{testCertKey: []byte("crt"), testPrivateKeyFile: []byte("key")},
			}
			Expect(k8sClient.Create(ctx, secret)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, secret) })
		}
	}

	raftVoter := func(i, id int) *etcdserverpb.Member {
		m := voter(uint64(id), pred(i), peerURL(ip(i)))
		m.ClientURLs = []string{clientEp(ip(i))}
		return m
	}

	liveQuorum := func() *etcdclusterv1alpha1.EtcdCluster {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: failQuorum, Namespace: fixtureNamespace}, &live)).To(Succeed())
		return &live
	}

	memberNamesOnPlane := func(i int) []string {
		var list memberv1alpha1.MemberList
		Expect(remote["eqo-"+plane(i)].List(ctx, &list, client.InNamespace(planeNS(fixtureNamespace, failQuorum)))).To(Succeed())
		names := make([]string, 0, len(list.Items))
		for j := range list.Items {
			names = append(names, list.Items[j].Name)
		}
		return names
	}

	autoReplacement := func() *metav1.Condition {
		cond := metaFind(liveQuorum(), etcdclusterv1alpha1.ConditionAutoReplacement)
		Expect(cond).NotTo(BeNil())
		return cond
	}

	// runPass is Reconcile's tail from placement selection onward, over the
	// injected probe and plane clients: the pass order production keeps
	// (selection, resolution, membership, projection, observation, the
	// health gate with the #21 floor and the #24 response, and the update
	// engine only past the healthy gate).
	runPass := func() (*etcdclusterv1alpha1.EtcdClusterStatus, ctrl.Result, error) {
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: failQuorum, Namespace: fixtureNamespace}, q)).To(Succeed())
		if _, _, err := r.selectPlacement(ctx, q); err != nil {
			return nil, ctrl.Result{}, err
		}
		ps, err := r.resolvePlacements(ctx, q)
		if err != nil {
			return nil, ctrl.Result{}, err
		}
		if err := r.rememberMembers(ctx, q, ps); err != nil {
			return nil, ctrl.Result{}, err
		}
		if handled, res, err := r.reconcileMembershipPhase(ctx, q, ps); handled {
			return nil, res, err
		}
		ready, err := r.projectMembers(ctx, q, ps, "")
		if err != nil {
			return nil, ctrl.Result{}, err
		}
		if !ready {
			return nil, ctrl.Result{RequeueAfter: requeuePKI}, nil
		}

		// The same extracted phase Reconcile runs: observation, the health
		// gate, the #21 floor, the #24 response, and the degraded-gate
		// successor drive.
		health := r.observeAndProbeHealth(ctx, q, ps)
		if health.handled {
			return &health.status, health.result, nil
		}
		status, snap := health.status, health.snap

		res, err := r.reconcileUpdate(ctx, q, ps, &status)
		if err != nil {
			return &status, res, err
		}
		if res.RequeueAfter > 0 {
			return &status, res, nil
		}
		q.Status = status
		setCondition(ctx, r, q, conditionQuorumHealthy, metav1.ConditionTrue, "Healthy",
			fmt.Sprintf("Quorum of %d members healthy with leader", snap.MemberCount))
		return &status, ctrl.Result{RequeueAfter: requeueSteady}, nil
	}

	BeforeEach(func() {
		remote = map[string]client.Client{}

		clock.t = time.Now()
		cache := newDataplaneCache(testAWSRegion, "")
		cache.buildSTS = func(_ context.Context, cfg awssts.Config) (client.Client, string, error) {
			c, ok := remote[cfg.ClusterName]
			if !ok {
				return nil, "", errors.New("no such plane " + cfg.ClusterName)
			}
			return c, "https://" + cfg.ClusterName, nil
		}
		events = record.NewFakeRecorder(256)
		r = &EtcdClusterReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(), APIReader: k8sClient,
			dataplane: cache, Recorder: events,
			updateGateTimeout: 300 * time.Millisecond, updateGateInterval: 20 * time.Millisecond,
			AutoReplaceHostPathDebounce: 150 * time.Millisecond,
			AutoReplacePVCDebounce:      400 * time.Millisecond,
			failures:                    &failureTracker{firstSeen: map[string]time.Time{}, now: func() time.Time { return clock.t }},
		}
		r.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
			return probe, nil
		}
		r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster, []memberPlacement) (quorumProbe, error) {
			return probe, nil
		}
		r.ensureSuccessorPKI = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
			[]memberPlacement, memberPlacement) (bool, error) {
			return true, nil
		}
		// The quorum the failed member belongs to: settled at spec.image —
		// appliedImage == spec.image, so NO version update is in flight —
		// with the image gate's measurement recorded as it was when the
		// image was applied.
		q = &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: failQuorum, Namespace: fixtureNamespace, UID: "failq-uid"},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members: 3, Image: fixtureImage, DeliveredVersion: fixtureDeliveredVersion,
				Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: "vip.failq.local"},
			},
		}
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
		q.Status.AppliedImage = fixtureImage
		q.Status.AppliedVersion = fixtureDeliveredVersion
		q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: fixtureImage, EtcdVersion: fixtureVersion}
		current := []etcdclusterv1alpha1.PlacementMember{
			{Name: plane(1), Member: pred(1)},
			{Name: plane(2), Member: pred(2)},
			{Name: plane(3), Member: pred(3)},
		}
		q.Status.Placement.Current = current
		q.Status.Placement.Target = append([]etcdclusterv1alpha1.PlacementMember{}, current...)
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
	})

	It("drives a hostPath node loss to a settled same-plane replacement with no version update", func() {
		// The failure: member pred(1)'s pinned node is GONE (no Node object
		// on its plane), its pod is not ready, and its etcd endpoint is
		// dead — but the quorum still holds: m2 and m3 answer, m2 leads.
		newFailPlane(1, failMemberCR(pred(1), 1, false, false))
		newFailPlane(2, failMemberCR(pred(2), 2, true, false))
		newFailPlane(3, failMemberCR(pred(3), 3, true, false))
		hubSecrets(pred(1), pred(2), pred(3), succ(1))
		probe = &failProbe{
			members: []*etcdserverpb.Member{raftVoter(1, 1), raftVoter(2, 2), raftVoter(3, 3)},
			statuses: map[string]*clientv3.StatusResponse{
				clientEp(ip(2)): survivorStatus(2),
				clientEp(ip(3)): survivorStatus(2),
				// The successor answers once its pod is up (pass 3 onward).
				clientEp(succNodeIP): survivorStatus(2),
			},
			names: map[string]string{peerURL(succNodeIP): succ(1)},
			clientOf: func(peer string) string {
				return clientEp(strings.TrimSuffix(strings.TrimPrefix(peer, "https://"), fmt.Sprintf(":%d", failPeerPort)))
			},
			nextID: 10,
		}

		By("pass 1 — the failure is observed and debounced, not yet acted on")
		st, _, err := runPass()
		Expect(err).NotTo(HaveOccurred())
		cond := autoReplacement()
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal(reasonAutoReplaceDebouncing))
		Expect(cond.Message).To(ContainSubstring(pred(1)))
		Expect(cond.Message).To(ContainSubstring("pinned node"), "the cause names the node loss")
		Expect(memberNamesOnPlane(1)).To(ConsistOf(pred(1)), "no replacement starts inside the debounce")
		Expect(countEventsFor(recordedEventsFor(r), "AutoReplacementStarted", "")).To(BeZero())
		Expect(probe.members).To(HaveLen(3), "the dead member is not removed from raft inside the debounce")

		// The #21 floor while the quorum holds: intact, with telemetry.
		ql := metaFind(liveQuorum(), etcdclusterv1alpha1.ConditionQuorumLost)
		Expect(ql).NotTo(BeNil())
		Expect(ql.Status).To(Equal(metav1.ConditionFalse))
		Expect(ql.Reason).To(Equal("QuorumIntact"))
		var survivor *etcdclusterv1alpha1.MemberStatus
		for i := range st.MemberStatuses {
			if st.MemberStatuses[i].Name == pred(2) {
				survivor = &st.MemberStatuses[i]
			}
		}
		Expect(survivor).NotTo(BeNil())
		Expect(survivor.RaftTerm).NotTo(BeNil())
		Expect(*survivor.RaftIndex).To(Equal(int64(777)))
		Expect(*survivor.Revision).To(Equal(int64(4242)))

		By("pass 2 — past the hostPath debounce the successor is created on the same plane")
		clock.t = clock.t.Add(r.hostPathDebounce())
		_, _, err = runPass()
		Expect(err).NotTo(HaveOccurred())
		Expect(memberNamesOnPlane(1)).To(ConsistOf(pred(1), succ(1)), "the successor coexists with its dead predecessor")
		var shell memberv1alpha1.Member
		Expect(remote["eqo-"+plane(1)].Get(ctx, client.ObjectKey{
			Namespace: planeNS(fixtureNamespace, failQuorum), Name: succ(1)}, &shell)).To(Succeed())
		Expect(shell.Annotations[successorOfAnnotation]).To(Equal(pred(1)))
		Expect(shell.Spec.Image).To(Equal(fixtureImage), "the successor runs the CURRENT image, not a new one")
		cond = autoReplacement()
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
		Expect(cond.Reason).To(Equal(reasonAutoReplaceReplacing))
		Expect(countEventsFor(recordedEventsFor(r), "AutoReplacementStarted", pred(1))).To(Equal(1))

		By("pass 3 — the dead predecessor leaves raft remove-first and the successor joins as a learner")
		_, _, err = runPass()
		Expect(err).NotTo(HaveOccurred())
		raftNames := make([]string, 0, len(probe.members))
		for _, m := range probe.members {
			raftNames = append(raftNames, m.Name)
		}
		Expect(raftNames).To(ConsistOf(pred(2), pred(3), succ(1)),
			"the dead predecessor is out of raft and the joined successor is a voter")
		Expect(countEventsFor(recordedEventsFor(r), "MemberRemoved", pred(1))).To(Equal(1))
		Expect(memberNamesOnPlane(1)).To(ConsistOf(pred(1), succ(1)),
			"the predecessor's Member stays until the flip retires it")

		By("pass 4 — the successor is gated against the overlap without its departed predecessor and the placement flips")
		_, _, err = runPass()
		Expect(err).NotTo(HaveOccurred())
		live := liveQuorum()
		Expect(live.Status.Placement.Current).To(Equal([]etcdclusterv1alpha1.PlacementMember{
			{Name: plane(1), Member: succ(1)}, {Name: plane(2), Member: pred(2)}, {Name: plane(3), Member: pred(3)},
		}), "only the member-name suffix flips: no plane moved")
		Expect(memberNamesOnPlane(1)).To(ConsistOf(pred(1), succ(1)), "the predecessor's Member is retired on the next pass")
		Expect(countEventsFor(recordedEventsFor(r), "MemberReplaced", pred(1))).To(Equal(1))

		By("pass 5 — the predecessor is out of raft: gated, deleted, and the record spent")
		_, _, err = runPass()
		Expect(err).NotTo(HaveOccurred())
		Expect(memberNamesOnPlane(1)).To(ConsistOf(succ(1)), "the predecessor's Member is deleted so its finalizer cleans the data")
		Expect(countEventsFor(recordedEventsFor(r), "MemberRetired", pred(1))).To(Equal(1))
		var settled memberv1alpha1.Member
		Expect(remote["eqo-"+plane(1)].Get(ctx, client.ObjectKey{
			Namespace: planeNS(fixtureNamespace, failQuorum), Name: succ(1)}, &settled)).To(Succeed())
		Expect(settled.Annotations).NotTo(HaveKey(successorOfAnnotation), "the in-flight record is spent")

		By("pass 6 — the quorum is healthy again, the placement settled, the response idle")
		st, res, err := runPass()
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(requeueSteady))
		Expect(liveQuorum().Status.AppliedImage).To(Equal(fixtureImage),
			"no version update happened anywhere: the applied image is the spec image all along")
		Expect(liveQuorum().Status.Placement.Current).To(Equal(liveQuorum().Status.Placement.Target))
		cond = autoReplacement()
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal(reasonAutoReplaceIdle))
		qh := metaFind(liveQuorum(), conditionQuorumHealthy)
		Expect(qh).NotTo(BeNil())
		Expect(qh.Status).To(Equal(metav1.ConditionTrue))
		ql = metaFind(liveQuorum(), etcdclusterv1alpha1.ConditionQuorumLost)
		Expect(ql.Status).To(Equal(metav1.ConditionFalse))
		for i := range st.MemberStatuses {
			Expect(st.MemberStatuses[i].Health).To(Equal(testHealthHealthy))
			Expect(st.MemberStatuses[i].RaftTerm).NotTo(BeNil(), "every survivor reports telemetry")
		}
	})

	It("holds the response while a PVC-backed member rides out the re-advertise window", func() {
		// The PVC shape: the member's plane and node are fine — its data
		// claim is detached and the pod is rescheduling — so the response
		// owes it the long PVC window, and a recovery inside it clears the
		// streak without a single mutation.
		newFailPlane(1, failMemberCR(pred(1), 1, false, true))
		newFailPlane(2, failMemberCR(pred(2), 2, true, false))
		newFailPlane(3, failMemberCR(pred(3), 3, true, false))
		hubSecrets(pred(1), pred(2), pred(3), succ(1))
		probe = &failProbe{
			members: []*etcdserverpb.Member{raftVoter(1, 1), raftVoter(2, 2), raftVoter(3, 3)},
			statuses: map[string]*clientv3.StatusResponse{
				clientEp(ip(2)): survivorStatus(2),
				clientEp(ip(3)): survivorStatus(2),
			},
			names: map[string]string{peerURL(succNodeIP): succ(1)},
			clientOf: func(peer string) string {
				return clientEp(strings.TrimSuffix(strings.TrimPrefix(peer, "https://"), fmt.Sprintf(":%d", failPeerPort)))
			},
			nextID: 10,
		}

		By("inside the PVC window nothing is replaced")
		_, _, err := runPass()
		Expect(err).NotTo(HaveOccurred())
		Expect(autoReplacement().Reason).To(Equal(reasonAutoReplaceDebouncing))
		Expect(autoReplacement().Message).To(ContainSubstring("PVC"))

		clock.t = clock.t.Add(r.hostPathDebounce()) // past the SHORT window
		_, _, err = runPass()
		Expect(err).NotTo(HaveOccurred())
		Expect(memberNamesOnPlane(1)).To(ConsistOf(pred(1)),
			"a PVC-backed member is owed the long debounce, not the hostPath one")

		By("the member returns inside the window: the streak clears, no mutation happened")
		probe.statuses[clientEp(ip(1))] = survivorStatus(2)
		// Its pod came back too: the member operator reports it ready again.
		var back memberv1alpha1.Member
		Expect(remote["eqo-"+plane(1)].Get(ctx, client.ObjectKey{
			Namespace: planeNS(fixtureNamespace, failQuorum), Name: pred(1)}, &back)).To(Succeed())
		back.Status.Conditions = []metav1.Condition{{
			Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
		}}
		Expect(remote["eqo-"+plane(1)].Update(ctx, &back)).To(Succeed())

		st, _, err := runPass()
		Expect(err).NotTo(HaveOccurred())
		Expect(autoReplacement().Reason).To(Equal(reasonAutoReplaceIdle))
		Expect(probe.members).To(HaveLen(3), "raft was never touched")
		Expect(memberNamesOnPlane(1)).To(ConsistOf(pred(1)))
		for i := range st.MemberStatuses {
			Expect(st.MemberStatuses[i].Health).To(Equal(testHealthHealthy))
		}
	})

	It("refuses to act at all when the quorum is lost (2 of 3 dead)", func() {
		// Two members' endpoints are dead and their pods are down: no
		// majority answers, the #21 floor fires, and the response refuses —
		// PausedQuorumLost, zero mutations — while the runbook takes over.
		newFailPlane(1, failMemberCR(pred(1), 1, false, false))
		newFailPlane(2, failMemberCR(pred(2), 2, false, false))
		newFailPlane(3, failMemberCR(pred(3), 3, true, false))
		hubSecrets(pred(1), pred(2), pred(3))
		probe = &failProbe{
			members: []*etcdserverpb.Member{raftVoter(1, 1), raftVoter(2, 2), raftVoter(3, 3)},
			statuses: map[string]*clientv3.StatusResponse{
				clientEp(ip(3)): survivorStatus(0), // the last survivor sees no leader
			},
			clientOf: func(peer string) string {
				return clientEp(strings.TrimSuffix(strings.TrimPrefix(peer, "https://"), fmt.Sprintf(":%d", failPeerPort)))
			},
			nextID: 10,
		}

		clock.t = clock.t.Add(time.Hour) // any debounce is long past: only the floor can hold this
		st, _, err := runPass()
		Expect(err).NotTo(HaveOccurred())

		ql := metaFind(liveQuorum(), etcdclusterv1alpha1.ConditionQuorumLost)
		Expect(ql).NotTo(BeNil())
		Expect(ql.Status).To(Equal(metav1.ConditionTrue))
		Expect(ql.Reason).To(Equal("QuorumLost"))
		Expect(ql.Message).To(ContainSubstring(pred(3)+"@"+plane(3)), "the answering survivor is named with its telemetry")
		Expect(ql.Message).To(ContainSubstring("term=12 index=777 rev=4242"))
		Expect(ql.Message).To(ContainSubstring(pred(1)), "each unreachable member is named")
		Expect(countEventsFor(recordedEventsFor(r), "QuorumLost", "")).To(Equal(1), "one Warning per incident")

		cond := autoReplacement()
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal(reasonPausedQuorumLost))
		Expect(probe.members).To(HaveLen(3), "the raft was never touched under a lost quorum")
		for i := 1; i <= 3; i++ {
			Expect(memberNamesOnPlane(i)).To(HaveLen(1), "no Member was created or deleted anywhere")
		}
		var survivor *etcdclusterv1alpha1.MemberStatus
		for i := range st.MemberStatuses {
			if st.MemberStatuses[i].Name == pred(3) {
				survivor = &st.MemberStatuses[i]
			}
		}
		Expect(survivor).NotTo(BeNil())
		Expect(survivor.RaftTerm).NotTo(BeNil(), "the survivor's telemetry surfaces for the runbook")
	})
})
