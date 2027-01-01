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
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awssts"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// Unit-test member names for the replacement helpers: a predecessor and
// its successor sharing plane dp1, plus settled members on dp2 and dp3.
const (
	unitPredName = "rq-dp1-a"
	unitSuccName = "rq-dp1-b"
	unitSecond   = "rq-dp2-a"
	unitThird    = "rq-dp3-a"
)

func TestRaftNamesMatch(t *testing.T) {
	raft := func(names ...string) []*etcdserverpb.Member {
		out := make([]*etcdserverpb.Member, 0, len(names))
		for i, n := range names {
			out = append(out, &etcdserverpb.Member{ID: uint64(i + 1), Name: n})
		}
		return out
	}
	tests := []struct {
		name   string
		member []*etcdserverpb.Member
		names  []string
		want   bool
	}{
		{name: "exactly the named members", member: raft("a", "b", "c"), names: []string{"a", "b", "c"}, want: true},
		{name: "an extra member does not match", member: raft("a", "b", "c", "e"), names: []string{"a", "b", "c"}, want: false},
		{name: "a missing member does not match", member: raft("a", "b"), names: []string{"a", "b", "c"}, want: false},
		{name: "an unstarted member never matches", member: raft("a", "b", ""), names: []string{"a", "b", "c"}, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := raftNamesMatch(tt.member, tt.names); got != tt.want {
				t.Errorf("raftNamesMatch() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestExpectedMemberCount(t *testing.T) {
	q := &etcdclusterv1alpha1.EtcdCluster{}
	q.Spec.Members = 3
	placements := make([]memberPlacement, 0, 3)
	placements = append(placements,
		memberPlacement{Member: unitPredName}, memberPlacement{Member: unitSecond}, memberPlacement{Member: unitThird})
	if got := expectedMemberCount(q, placements); got != 3 {
		t.Errorf("a settled quorum expects its own size, got %d", got)
	}
	placements = append(placements, memberPlacement{Member: unitSuccName, SuccessorOf: unitPredName})
	if got := expectedMemberCount(q, placements); got != 4 {
		t.Errorf("an in-flight successor's predecessor is still in raft, got %d", got)
	}
}

func TestReplacingMembers(t *testing.T) {
	placements := []memberPlacement{
		{Member: unitPredName},
		{Member: unitSuccName, SuccessorOf: unitPredName},
		{Member: unitSecond, Retiring: true},
	}
	exempt := replacingMembers(placements)
	if !exempt[unitPredName] || !exempt[unitSecond] {
		t.Errorf("the predecessor being replaced and the retiring member are both exempt, got %v", exempt)
	}
	if exempt[unitSuccName] {
		t.Error("the successor itself is a settled member of the overlap, not an exempt one")
	}
}

func TestFlipPlacementCurrent(t *testing.T) {
	q := &etcdclusterv1alpha1.EtcdCluster{}
	q.Status.Placement.Current = []etcdclusterv1alpha1.PlacementMember{
		{Name: fixtureDP1, Member: unitPredName, Zone: zoneAName},
		{Name: fixtureDP2, Member: unitSecond},
	}
	flipPlacementCurrent(q, fixtureDP1, fixtureDP1, unitSuccName)
	if q.Status.Placement.Current[0].Member != unitSuccName {
		t.Errorf("the plane's current member is the successor, got %q", q.Status.Placement.Current[0].Member)
	}
	if q.Status.Placement.Current[0].Zone != "us-east-2a" {
		t.Error("the flip moves no zone, only the member-name suffix")
	}
	if q.Status.Placement.Current[1].Member != unitSecond {
		t.Error("another plane's current member is untouched")
	}

	// A single-voter quorum's replacement lands on another plane: the
	// flip rewrites the predecessor's current entry to the successor's
	// plane and name (#42; a same-plane learner could never feed).
	flipPlacementCurrent(q, fixtureDP2, fixtureDP3, unitSuccName)
	if q.Status.Placement.Current[1].Name != fixtureDP3 || q.Status.Placement.Current[1].Member != unitSuccName {
		t.Errorf("the cross-plane flip names the successor's plane and member, got %v", q.Status.Placement.Current[1])
	}
}

// TestClassifyMembershipSamePlaneSuccessor pins the engine-side inclusion
// of an in-flight successor (#42, ND8): a plane legitimately holds the
// predecessor and the successor together, so the successor is grown and
// the predecessor is never re-added.
func TestClassifyMembershipSamePlaneSuccessor(t *testing.T) {
	pred := memberPlacement{Quorum: "q", Member: unitPredName, DataPlane: fixtureDP1}
	succ := memberPlacement{Quorum: "q", Member: unitSuccName, DataPlane: fixtureDP1, SuccessorOf: unitPredName}
	placements := []memberPlacement{pred, succ,
		{Quorum: "q", Member: unitSecond, DataPlane: fixtureDP2},
		{Quorum: "q", Member: unitThird, DataPlane: fixtureDP3},
	}
	voter := func(id uint64, name string) *etcdserverpb.Member {
		return &etcdserverpb.Member{ID: id, Name: name, PeerURLs: []string{fmt.Sprintf("https://10.0.0.%d:2380", id)}}
	}

	t.Run("a registered learner is promoted, never re-added", func(t *testing.T) {
		learner := &etcdserverpb.Member{ID: 9, IsLearner: true, Name: unitSuccName, PeerURLs: []string{"https://10.1.0.9:2380"}}
		drift := classifyMembership([]*etcdserverpb.Member{voter(1, unitPredName), learner, voter(2, unitSecond), voter(3, unitThird)}, placements)
		if id, ok := drift.toPromote[unitSuccName]; !ok || id != 9 {
			t.Errorf("the successor's learner is the promotion target, got %v", drift.toPromote)
		}
		if len(drift.toAdd) != 0 || len(drift.toRemove) != 0 {
			t.Errorf("nothing is added or removed mid-overlap, got add=%v remove=%v", drift.toAdd, drift.toRemove)
		}
	})

	t.Run("an unregistered successor is added, its predecessor is not", func(t *testing.T) {
		drift := classifyMembership([]*etcdserverpb.Member{voter(1, unitPredName), voter(2, unitSecond), voter(3, unitThird)}, placements)
		if !driftAdds(drift.toAdd, unitSuccName) {
			t.Errorf("the successor is the grow target, got %v", drift.toAdd)
		}
		if driftAdds(drift.toAdd, unitPredName) {
			t.Error("the grow loop must match the member, never the plane: the predecessor would be re-added")
		}
	})
}

// rollRaftMember is one member of the fake raft a replacement spec
// drives: an ID, a name and the client endpoint IP it answers on.
type rollRaftMember struct {
	id   uint64
	name string
	ip   string
}

var _ = Describe("replacement update engine (#42)", func() {
	ctx := context.Background()

	const (
		repQuorum     = "rep"
		repClientPort = int32(30001)
		repPeerPort   = int32(30002)

		repOldImage = "quay.io/openshift/origin-etcd@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		repNewImage = "quay.io/openshift/origin-etcd@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	)

	plane := func(i int) string { return fmt.Sprintf("rdp%d", i) }
	node := func(i int) string { return fmt.Sprintf("rn%d", i) }
	predIP := func(i int) string { return fmt.Sprintf("10.60.0.%d", i) }
	succIP := func(i int) string { return fmt.Sprintf("10.61.0.%d", i) }
	clientEp := func(addr string) string { return fmt.Sprintf("https://%s:%d", addr, repClientPort) }
	peerURL := func(addr string) string { return fmt.Sprintf("https://%s:%d", addr, repPeerPort) }
	pred := func(i int) string { return memberName(repQuorum, plane(i)) + memberSuffixA }
	succ := func(i int) string { return memberName(repQuorum, plane(i)) + memberSuffixB }

	var (
		r      *EtcdClusterReconciler
		events *record.FakeRecorder
		remote map[string]client.Client
		q      *etcdclusterv1alpha1.EtcdCluster
		// reported overrides the operand version a settled member reports
		// in the status a pass starts from (fixtureVersion when unset).
		reported map[string]string
	)

	BeforeEach(func() {
		remote = map[string]client.Client{}
		reported = map[string]string{}
		cache := newDataplaneCache(testAWSRegion, "")
		cache.buildSTS = func(_ context.Context, cfg awssts.Config) (client.Client, string, error) {
			c, ok := remote[cfg.ClusterName]
			if !ok {
				return nil, "", errors.New("no such plane " + cfg.ClusterName)
			}
			return c, "https://" + cfg.ClusterName, nil
		}
		events = record.NewFakeRecorder(200)
		r = &EtcdClusterReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache, Recorder: events,
			updateGateTimeout: 300 * time.Millisecond, updateGateInterval: 20 * time.Millisecond,
			flagChecks: newFlagCache(), measurements: newMeasurementCache(),
		}
		r.ensureSuccessorPKI = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
			[]memberPlacement, memberPlacement) (bool, error) {
			return true, nil
		}
		q = &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: repQuorum, Namespace: metav1.NamespaceDefault, UID: "rep-uid"},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members: 3, Image: repNewImage, DeliveredVersion: "5.1.0",
				Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: "vip.rep.local"},
			},
		}
	})

	// settleOn simulates the member operator bringing a created Member up —
	// reporting the given image, whatever its spec says.
	settleOn := func(image string) func(*memberv1alpha1.Member) {
		return func(m *memberv1alpha1.Member) {
			m.Status.Image = image
			m.Status.NodeName = m.Spec.Advertisement.NodeName
			m.Status.NodeIP = m.Spec.Advertisement.Address
			m.Status.ClientNodePort, m.Status.PeerNodePort = repClientPort, repPeerPort
			m.Status.EtcdVersion = fixtureVersion
			m.Status.Conditions = []metav1.Condition{{
				Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
			}}
		}
	}

	// newRollPlane registers a Dataplane and a fake plane client carrying
	// the given Members.
	newRollPlane := func(i int, ready bool, members ...*memberv1alpha1.Member) *planeClient {
		dp := &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: plane(i)},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + plane(i), RoleARN: testRoleARN},
			},
		}
		Expect(k8sClient.Create(ctx, dp)).To(Succeed())
		if ready {
			dp.Status.Conditions = []metav1.Condition{{
				Type: etcdclusterv1alpha1.ConditionDataplaneReady, Status: metav1.ConditionTrue,
				Reason: "Ready", LastTransitionTime: metav1.Now(),
			}}
			Expect(k8sClient.Status().Update(ctx, dp)).To(Succeed())
		}
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, dp) })
		builder := fake.NewClientBuilder().WithScheme(remoteScheme())
		for _, m := range members {
			builder = builder.WithObjects(m)
		}
		pc := &planeClient{Client: builder.Build(), settle: settleOn(repNewImage), canaryVersion: fixtureVersion}
		remote["eqo-"+plane(i)] = pc
		if len(members) > 0 {
			// The fixture hand-sets MeasuredImage — the fiction that the
			// roll gate's canaries already measured the image (#15). The
			// destination credit binds to the exact image, and the per-plane
			// evidence of that same measurement is what it now reads, so
			// the fixture records it for the planes hosting members —
			// exactly the settled planes the roll gate measures. A spare
			// with no member carries none: its proof must be a real probe.
			// The evidence carries the plane's resolved identity (#15),
			// resolved here first, the way the probe's own recording does.
			_, err := r.dataplaneClient(ctx, plane(i))
			Expect(err).NotTo(HaveOccurred())
			r.flagChecks.record(planeFlagKey(plane(i), q.Spec.Image, nil),
				flagEvidence{accepted: true, arch: canaryArchAMD64, planeID: r.planeIdentity(plane(i))})
		}
		return pc
	}

	// rollMemberCR builds the Member CR of one placed member. The stamp
	// follows the image (#44): the old line's members report the line
	// below the fixture one, so a roll onto the measured fixture line
	// crosses a minor — the shape that replaces.
	rollMemberCR := func(name string, i int, image string, ready bool) *memberv1alpha1.Member {
		stamp := fixtureVersion
		if image == repOldImage {
			stamp = updEtcdDrift
		}
		m := &memberv1alpha1.Member{
			// The annotations map is initialized so specs can mark a
			// Member with its in-flight record (successor-of).
			ObjectMeta: metav1.ObjectMeta{Namespace: planeNS(fixtureNamespace, repQuorum), Name: name, UID: types.UID("uid-" + name),
				Annotations: map[string]string{}},
			Spec: memberv1alpha1.MemberSpec{
				QuorumName: repQuorum, MemberName: name, Image: image,
				Advertisement:       memberv1alpha1.MemberAdvertisement{NodeName: node(i), Address: predIP(i)},
				InitialClusterState: clusterStateNew,
				InitialCluster:      []memberv1alpha1.MemberPeer{{Name: name, PeerURL: peerURL(predIP(i))}},
				ClientPort:          2379, PeerPort: 2380,
				DataDir: memberv1alpha1.DefaultDataDir(repQuorum, name),
				TLS:     memberv1alpha1.MemberTLS{CASecretName: repQuorum + "-ca", CertSecretName: name + "-tls"},
			},
			Status: memberv1alpha1.MemberStatus{
				NodeName: node(i), NodeIP: predIP(i),
				ClientNodePort: repClientPort, PeerNodePort: repPeerPort, Image: image,
				EtcdVersion: stamp,
			},
		}
		if ready {
			m.Status.Conditions = []metav1.Condition{{
				Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
			}}
		}
		return m
	}

	// persistQuorum creates the quorum with its placement and applied
	// state; the placement is restored after the create because the
	// apiserver returns a created object with an empty status. The spec
	// image is measured and verified (#44): the specs that assert a
	// replacement's own behavior start past the canary.
	persistQuorum := func(appliedImage, appliedVersion string, current, target []etcdclusterv1alpha1.PlacementMember) {
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		q.Status.Placement.Current = current
		q.Status.Placement.Target = target
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
		q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: q.Spec.Image, EtcdVersion: fixtureVersion}
		if appliedImage != "" {
			q.Status.AppliedImage = appliedImage
			q.Status.AppliedVersion = appliedVersion
		}
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
	}

	// localSecrets pre-creates the PKI Secrets the successor projection
	// copies: the quorum CA and every member name the roll can mint.
	localSecrets := func(memberNames ...string) {
		make := func(name string) *corev1.Secret {
			return &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: q.Namespace},
				Data: map[string][]byte{
					testCACertKey: []byte("ca"), testCertKey: []byte("crt"), testPrivateKeyFile: []byte("key"),
				},
			}
		}
		create := func(name string) {
			secret := make(name)
			Expect(k8sClient.Create(ctx, secret)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, secret) })
		}
		create(repQuorum + "-ca-tls")
		for _, n := range memberNames {
			create(n + "-tls")
		}
	}

	// probe answers a member list plus per-endpoint statuses: every member
	// reports the operand version and the given leader.
	probe := func(leader uint64, members ...rollRaftMember) *gateProbe {
		g := &gateProbe{fakeCluster: &fakeCluster{}, statuses: map[string]*clientv3.StatusResponse{}}
		for _, rm := range members {
			ep := clientEp(rm.ip)
			m := voter(rm.id, rm.name, peerURL(rm.ip))
			m.ClientURLs = []string{ep}
			g.members = append(g.members, m)
			g.statuses[ep] = voterStatus(rm.id, leader)
		}
		return g
	}
	predRaft := func(i, id int) rollRaftMember { return rollRaftMember{id: uint64(id), name: pred(i), ip: predIP(i)} }
	succRaft := func(i, id int) rollRaftMember { return rollRaftMember{id: uint64(id), name: succ(i), ip: succIP(i)} }

	runPass := func(pr *gateProbe) (*etcdclusterv1alpha1.EtcdClusterStatus, ctrl.Result, error) {
		r.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
			return pr, nil
		}
		// The reconcile's own order: the selector converges target to
		// current (a flip's consequence — no gap, no admission, no event)
		// before the placements are resolved and the update runs. A
		// refusal keeps the gap in target, exactly as the reconcile does.
		_, note, _ := r.selectPlacement(ctx, q)
		Expect(note).To(BeEmpty(), "the selector admits no plane during an update: placement is not moving")
		ps, err := r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		st := &etcdclusterv1alpha1.EtcdClusterStatus{}
		for _, pm := range q.Status.Placement.Current {
			// The member's stamp is its serverVersion (#44: the status the
			// pass starts from reports what the members run).
			v := ""
			var qm memberv1alpha1.Member
			if err := remote["eqo-"+pm.Name].Get(ctx, client.ObjectKey{Namespace: planeNS(fixtureNamespace, repQuorum), Name: pm.Member}, &qm); err == nil {
				v = qm.Status.EtcdVersion
			}
			if rv, ok := reported[pm.Member]; ok {
				v = rv
			}
			st.MemberStatuses = append(st.MemberStatuses, etcdclusterv1alpha1.MemberStatus{
				Name: pm.Member, DataPlane: pm.Name, ServerVersion: v,
			})
		}
		res, err := r.reconcileUpdate(ctx, q, ps, st)
		return st, res, err
	}

	liveQuorum := func() *etcdclusterv1alpha1.EtcdCluster {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
		return &live
	}

	updating := func() *metav1.Condition {
		return meta.FindStatusCondition(liveQuorum().Status.Conditions, conditionUpdating)
	}

	eventLog := func() string {
		out := ""
		for {
			select {
			case e := <-events.Events:
				out += e + "\n"
			default:
				return out
			}
		}
	}

	memberNamesOnPlane := func(i int) []string {
		var list memberv1alpha1.MemberList
		Expect(remote["eqo-"+plane(i)].List(ctx, &list, client.InNamespace(planeNS(fixtureNamespace, repQuorum)))).To(Succeed())
		names := make([]string, 0, len(list.Items))
		for j := range list.Items {
			names = append(names, list.Items[j].Name)
		}
		return names
	}

	settledCurrent := func() []etcdclusterv1alpha1.PlacementMember {
		return []etcdclusterv1alpha1.PlacementMember{
			{Name: plane(1), Member: pred(1)},
			{Name: plane(2), Member: pred(2)},
			{Name: plane(3), Member: pred(3)},
		}
	}

	It("rolls a three-member quorum through same-plane successors without moving placement", func() {
		for i := 1; i <= 3; i++ {
			newRollPlane(i, true, rollMemberCR(pred(i), i, repOldImage, true))
		}
		current := settledCurrent()
		persistQuorum(repOldImage, "5.0.0", current, current)
		localSecrets(succ(1), succ(2), succ(3))
		before := append([]etcdclusterv1alpha1.PlacementMember{}, current...)

		By("pass 1: the first non-leader's successor is created on its own plane")
		st, res, err := runPass(probe(3, predRaft(1, 1), predRaft(2, 2), predRaft(3, 3)))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(st.AppliedImage).To(BeEmpty())
		Expect(memberNamesOnPlane(1)).To(ConsistOf(pred(1), succ(1)), "the successor coexists with its predecessor")
		Expect(memberNamesOnPlane(2)).To(ConsistOf(pred(2)), "one member per pass")
		Expect(memberNamesOnPlane(3)).To(ConsistOf(pred(3)), "the leader's plane is touched last")

		var shell memberv1alpha1.Member
		Expect(remote["eqo-"+plane(1)].Get(ctx, client.ObjectKey{Namespace: planeNS(fixtureNamespace, repQuorum), Name: succ(1)}, &shell)).To(Succeed())
		Expect(shell.Spec.Image).To(Equal(repNewImage))
		Expect(shell.Spec.InitialClusterState).To(Equal(clusterStateExisting))
		Expect(shell.Spec.InitialCluster).To(BeEmpty())
		Expect(shell.Annotations[successorOfAnnotation]).To(Equal(pred(1)))
		Expect(shell.Spec.DataDir).To(Equal(memberv1alpha1.DefaultDataDir(planeNS(fixtureNamespace, repQuorum), succ(1))),
			"the data dir derives from the NEW member name")
		Expect(updating().Reason).To(Equal(reasonReplacing))

		By("pass 2: the promoted successor is gated and current flips to name it — placement does not move")
		st, _, err = runPass(probe(3, predRaft(1, 1), predRaft(2, 2), predRaft(3, 3), succRaft(1, 11)))
		Expect(err).NotTo(HaveOccurred())
		live := liveQuorum()
		Expect(live.Status.Placement.Current).To(Equal([]etcdclusterv1alpha1.PlacementMember{
			{Name: plane(1), Member: succ(1)}, {Name: plane(2), Member: pred(2)}, {Name: plane(3), Member: pred(3)},
		}), "only the member-name suffix flips")
		Expect(live.Status.Placement.Target).To(Equal(current), "target does not move: placement is not moving")
		Expect(st.Placement.Current).To(Equal(live.Status.Placement.Current), "the flip survives the caller's status write")
		Expect(live.Status.AppliedImage).To(Equal(repOldImage))
		Expect(memberNamesOnPlane(1)).To(ConsistOf(pred(1), succ(1)), "the predecessor stays until it leaves raft")
		Expect(memberNamesOnPlane(2)).To(ConsistOf(pred(2)), "a second replacement is refused while one is in flight")
		Expect(eventLog()).To(ContainSubstring("MemberReplaced"))

		By("pass 3: the predecessor is out of raft — gated against exactly spec.members IDs, then deleted")
		_, _, err = runPass(probe(3, succRaft(1, 11), predRaft(2, 2), predRaft(3, 3)))
		Expect(err).NotTo(HaveOccurred())
		Expect(memberNamesOnPlane(1)).To(ConsistOf(succ(1)), "the predecessor's Member is deleted so its finalizer cleans the data")
		Expect(eventLog()).To(ContainSubstring("MemberRetired"))
		var settled memberv1alpha1.Member
		Expect(remote["eqo-"+plane(1)].Get(ctx, client.ObjectKey{Namespace: planeNS(fixtureNamespace, repQuorum), Name: succ(1)}, &settled)).To(Succeed())
		Expect(settled.Annotations).NotTo(HaveKey(successorOfAnnotation),
			"the in-flight record is spent once the replacement completes: a later roll re-creates the name it pointed at")
		Expect(liveQuorum().Status.AppliedImage).To(Equal(repOldImage), "the roll is not done yet")

		By("passes 4-6: the second member, same shape")
		_, _, err = runPass(probe(3, succRaft(1, 11), predRaft(2, 2), predRaft(3, 3)))
		Expect(err).NotTo(HaveOccurred())
		Expect(memberNamesOnPlane(2)).To(ConsistOf(pred(2), succ(2)))
		_, _, err = runPass(probe(3, succRaft(1, 11), predRaft(2, 2), predRaft(3, 3), succRaft(2, 12)))
		Expect(err).NotTo(HaveOccurred())
		Expect(liveQuorum().Status.Placement.Current).To(Equal([]etcdclusterv1alpha1.PlacementMember{
			{Name: plane(1), Member: succ(1)}, {Name: plane(2), Member: succ(2)}, {Name: plane(3), Member: pred(3)},
		}))
		_, _, err = runPass(probe(3, succRaft(1, 11), succRaft(2, 12), predRaft(3, 3)))
		Expect(err).NotTo(HaveOccurred())
		Expect(memberNamesOnPlane(2)).To(ConsistOf(succ(2)))

		By("passes 7-9: the leader's member, last")
		_, _, err = runPass(probe(3, succRaft(1, 11), succRaft(2, 12), predRaft(3, 3)))
		Expect(err).NotTo(HaveOccurred())
		Expect(memberNamesOnPlane(3)).To(ConsistOf(pred(3), succ(3)))
		_, _, err = runPass(probe(3, succRaft(1, 11), succRaft(2, 12), predRaft(3, 3), succRaft(3, 13)))
		Expect(err).NotTo(HaveOccurred())
		_, _, err = runPass(probe(11, succRaft(1, 11), succRaft(2, 12), succRaft(3, 13)))
		Expect(err).NotTo(HaveOccurred())
		Expect(memberNamesOnPlane(3)).To(ConsistOf(succ(3)))

		By("pass 10: every member on the target image and gated — the applied state advances")
		st, _, err = runPass(probe(11, succRaft(1, 11), succRaft(2, 12), succRaft(3, 13)))
		Expect(err).NotTo(HaveOccurred())
		Expect(st.AppliedImage).To(Equal(repNewImage))
		Expect(st.AppliedVersion).To(Equal("5.1.0"))
		cond := updating()
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("Completed"))

		By("the placement-stability assertion: the plane set survives set-wise, only the suffix flipped")
		after := liveQuorum().Status.Placement.Current
		Expect(placementsEqualSetWise(before, after)).To(BeTrue(),
			"current before %v after %v: a version update must not move placement", before, after)
		for _, pm := range after {
			Expect(pm.Member).To(HaveSuffix(memberSuffixB))
		}
		Expect(eventLog()).NotTo(ContainSubstring("PlacementSelected"), "no rotation event — there is no rotation")
	})

	It("replaces a single-voter quorum's member on another plane (a same-plane learner could never feed)", func() {
		// A single voter is its successor's only source of entries, and two
		// peers of one quorum cannot reach each other through their
		// node-IP peer URLs when they share a node (ADR-0036's address
		// model): the successor must land on another plane, join-first.
		// The destination plane carries positive evidence before the learner
		// is projected onto it (#15 RC): a spare no canary of the settled
		// placement ever measured runs the image's own binary first.
		// The gate budget is stretched so the canary the first pass starts
		// is still within its deadline on the second.
		r.updateGateTimeout = time.Hour
		newRollPlane(1, true, rollMemberCR(pred(1), 1, repOldImage, true))
		newRollPlane(2, true).canaryVersion = fixtureVersion
		newRollPlane(3, true).canaryVersion = fixtureVersion
		q.Spec.Members = 1
		current := []etcdclusterv1alpha1.PlacementMember{{Name: plane(1), Member: pred(1)}}
		persistQuorum(repOldImage, "5.0.0", current, current)
		// The live reconcile records placement history (rememberMembers):
		// once the flip removes the predecessor from current, its plane —
		// where its Member must be deleted from — is attributed through it.
		q.Status.KnownMembers = []etcdclusterv1alpha1.KnownMember{
			{MemberName: pred(1), DataPlane: plane(1), PeerURL: peerURL(predIP(1))},
		}
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
		cross := pred(2) // the first member of plane(2): the -a suffix
		localSecrets(cross)

		By("pass 1: the destination plane is measured before anything is projected onto it")
		st, res, err := runPass(probe(1, predRaft(1, 1)))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(st.AppliedImage).To(BeEmpty())
		Expect(memberNamesOnPlane(1)).To(ConsistOf(pred(1)))
		Expect(memberNamesOnPlane(2)).To(BeEmpty(),
			"no learner lands on a destination plane whose image canary has not answered")
		var canaries corev1.PodList
		Expect(remote["eqo-"+plane(2)].List(ctx, &canaries, client.InNamespace(planeNS(fixtureNamespace, repQuorum)),
			client.MatchingLabels{canaryLabel: canaryEtcdVersion})).To(Succeed())
		Expect(canaries.Items).To(HaveLen(1), "the destination runs the image canary")

		By("pass 2: the successor is created on ANOTHER plane, annotated successor-of")
		st, res, err = runPass(probe(1, predRaft(1, 1)))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(st.AppliedImage).To(BeEmpty())
		Expect(memberNamesOnPlane(1)).To(ConsistOf(pred(1)), "the predecessor stays until the successor is promoted")
		Expect(memberNamesOnPlane(2)).To(ConsistOf(cross), "the successor lands on another plane")
		var shell memberv1alpha1.Member
		Expect(remote["eqo-"+plane(2)].Get(ctx, client.ObjectKey{Namespace: planeNS(fixtureNamespace, repQuorum), Name: cross}, &shell)).To(Succeed())
		Expect(shell.Annotations[successorOfAnnotation]).To(Equal(pred(1)))
		Expect(shell.Spec.Image).To(Equal(repNewImage))

		By("pass 3: the cross-plane successor is driven — current flips to its plane")
		_, _, err = runPass(probe(1, predRaft(1, 1), predRaft(2, 11)))
		Expect(err).NotTo(HaveOccurred())
		live := liveQuorum()
		Expect(live.Status.Placement.Current).To(Equal([]etcdclusterv1alpha1.PlacementMember{
			{Name: plane(2), Member: cross},
		}), "the flip names the successor's plane: placement moves for a single-voter replace")
		Expect(memberNamesOnPlane(1)).To(ConsistOf(pred(1)), "the predecessor's Member stays until it leaves raft")

		By("pass 4: the predecessor is out of raft — gated, then deleted from ITS plane")
		_, _, err = runPass(probe(11, predRaft(2, 11)))
		Expect(err).NotTo(HaveOccurred())
		Expect(memberNamesOnPlane(1)).To(BeEmpty(), "the predecessor's Member is deleted so its finalizer cleans the data")
		Expect(memberNamesOnPlane(2)).To(ConsistOf(cross))

		By("pass 5: the settled successor gates on the target image — the applied state advances")
		st, _, err = runPass(probe(11, predRaft(2, 11)))
		Expect(err).NotTo(HaveOccurred())
		Expect(st.AppliedImage).To(Equal(repNewImage))
		cond := updating()
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("Completed"))
	})

	It("stops the roll and holds the applied state back when the successor's gate can never pass", func() {
		r.updateGateTimeout = time.Hour
		for i := 1; i <= 3; i++ {
			pc := newRollPlane(i, true, rollMemberCR(pred(i), i, repOldImage, true))
			pc.settle = settleOn(repOldImage) // the successor never comes up on the target image
		}
		current := settledCurrent()
		persistQuorum(repOldImage, "5.0.0", current, current)
		localSecrets(succ(1))

		_, _, err := runPass(probe(3, predRaft(1, 1), predRaft(2, 2), predRaft(3, 3)))
		Expect(err).NotTo(HaveOccurred())
		Expect(memberNamesOnPlane(1)).To(ConsistOf(pred(1), succ(1)))

		overlap := probe(3, predRaft(1, 1), predRaft(2, 2), predRaft(3, 3), succRaft(1, 11))
		_, res, err := runPass(overlap)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(r.updateGateInterval))
		Expect(updating().Reason).To(Equal(reasonReplacing))
		Expect(updating().Message).To(ContainSubstring("waiting for member " + succ(1)))
		Expect(liveQuorum().Status.Placement.Current).To(Equal(current))
		Expect(memberNamesOnPlane(1)).To(ConsistOf(pred(1), succ(1)))

		pc := remote["eqo-"+plane(1)]
		var successor memberv1alpha1.Member
		key := client.ObjectKey{Namespace: planeNS(fixtureNamespace, repQuorum), Name: succ(1)}
		Expect(pc.Get(ctx, key, &successor)).To(Succeed())
		successor.CreationTimestamp = metav1.NewTime(time.Now().Add(-2 * time.Hour))
		Expect(pc.Update(ctx, &successor)).To(Succeed())

		_, _, err = runPass(overlap)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("health gate failed for " + succ(1)))

		live := liveQuorum()
		Expect(live.Status.AppliedImage).To(Equal(repOldImage), "the applied state never advances past a failed gate")
		Expect(live.Status.AppliedVersion).To(Equal("5.0.0"))
		cond := updating()
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("HealthGateFailed"))
		Expect(cond.Message).To(ContainSubstring(succ(1)))

		By("the roll stops: the predecessor stays, no other member is touched")
		Expect(memberNamesOnPlane(1)).To(ConsistOf(pred(1), succ(1)))
		Expect(memberNamesOnPlane(2)).To(ConsistOf(pred(2)))
		Expect(memberNamesOnPlane(3)).To(ConsistOf(pred(3)))
	})

	It("refuses a third member name on one plane", func() {
		leftover := rollMemberCR(succ(1), 1, repNewImage, true)
		leftover.Annotations[successorOfAnnotation] = pred(1) + "-z" // its predecessor is long gone
		newRollPlane(1, true, rollMemberCR(pred(1), 1, repOldImage, true), leftover)
		for i := 2; i <= 3; i++ {
			newRollPlane(i, true, rollMemberCR(pred(i), i, repOldImage, true))
		}
		current := settledCurrent()
		persistQuorum(repOldImage, "5.0.0", current, current)

		_, _, err := runPass(probe(3, predRaft(1, 1), predRaft(2, 2), predRaft(3, 3)))
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("a third is refused"))
	})

	It("refuses cleanly when a member's plane is a gap no plane can take", func() {
		newRollPlane(1, false, rollMemberCR(pred(1), 1, repOldImage, true)) // not Ready: a gap
		for i := 2; i <= 3; i++ {
			newRollPlane(i, true, rollMemberCR(pred(i), i, repOldImage, true))
		}
		current := settledCurrent()
		persistQuorum(repOldImage, "5.0.0", current, current)

		st, _, err := runPass(probe(3, predRaft(1, 1), predRaft(2, 2), predRaft(3, 3)))
		Expect(err).NotTo(HaveOccurred(), "the refusal requeues, never errors")
		Expect(st.AppliedImage).To(BeEmpty())

		cond := updating()
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal(reasonSpareDataplaneRequired))
		Expect(cond.Message).To(ContainSubstring(plane(1)))
		Expect(cond.Message).To(ContainSubstring("create a ready Dataplane"), "the remedy is named")

		By("nothing is created anywhere")
		for i := 1; i <= 3; i++ {
			Expect(memberNamesOnPlane(i)).To(HaveLen(1))
		}
	})

	It("runs the same flow on a gap's admitted plane and waits for the retiree first", func() {
		// The post-selection state of a gap: rdp1 not Ready, the selector
		// admitted rdp4 into target, the retiree still serving on rdp1.
		newRollPlane(1, false, rollMemberCR(pred(1), 1, repOldImage, true))
		for i := 2; i <= 3; i++ {
			newRollPlane(i, true, rollMemberCR(pred(i), i, repOldImage, true))
		}
		gapName := memberName(repQuorum, plane(4)) + memberSuffixA
		newRollPlane(4, true, rollMemberCR(gapName, 4, repNewImage, true))
		current := settledCurrent()
		target := []etcdclusterv1alpha1.PlacementMember{
			{Name: plane(4), Member: gapName}, {Name: plane(2), Member: pred(2)}, {Name: plane(3), Member: pred(3)},
		}
		persistQuorum(repOldImage, "5.0.0", current, target)
		localSecrets(succ(2), succ(3))
		gapRaft := rollRaftMember{id: 14, name: gapName, ip: predIP(4)}

		By("the retiree holds the roll: nothing is replaced while it still exists")
		_, _, err := runPass(probe(3, predRaft(1, 1), predRaft(2, 2), predRaft(3, 3), gapRaft))
		Expect(err).NotTo(HaveOccurred())
		Expect(updating().Reason).To(Equal(reasonReplacing))
		for i := 2; i <= 3; i++ {
			Expect(memberNamesOnPlane(i)).To(HaveLen(1), "one replacement at a time")
		}

		By("the retiree gone, the roll continues around the gap's replacement")
		Expect(remote["eqo-"+plane(1)].Delete(ctx, &memberv1alpha1.Member{
			ObjectMeta: metav1.ObjectMeta{Namespace: planeNS(fixtureNamespace, repQuorum), Name: pred(1)}})).To(Succeed())
		_, _, err = runPass(probe(3, predRaft(2, 2), predRaft(3, 3), gapRaft))
		Expect(err).NotTo(HaveOccurred())
		Expect(memberNamesOnPlane(2)).To(ConsistOf(pred(2), succ(2)), "the same flow runs on the next member")
	})

	It("derives a placement for an in-flight successor and keeps current at spec.members", func() {
		successor := rollMemberCR(succ(1), 1, repNewImage, true)
		successor.Annotations[successorOfAnnotation] = pred(1)
		newRollPlane(1, true, rollMemberCR(pred(1), 1, repOldImage, true), successor)
		for i := 2; i <= 3; i++ {
			newRollPlane(i, true, rollMemberCR(pred(i), i, repOldImage, true))
		}
		current := settledCurrent()
		persistQuorum("", "", current, current)

		ps, err := r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		Expect(ps).To(HaveLen(4), "the successor joins the placements the engine converges on")
		var succPlacement *memberPlacement
		for i := range ps {
			if ps[i].Member == succ(1) {
				succPlacement = &ps[i]
			}
		}
		Expect(succPlacement).NotTo(BeNil())
		Expect(succPlacement.SuccessorOf).To(Equal(pred(1)))
		Expect(succPlacement.Retiring).To(BeFalse(), "the successor is grown, never removed")
		Expect(expectedMemberCount(q, ps)).To(Equal(4), "the health gate expects the overlap")

		By("observeMembers keeps current at spec.members and still observes the successor")
		status := &etcdclusterv1alpha1.EtcdClusterStatus{}
		observed, allReady := r.observeMembers(ctx, q, ps, "", status, map[string]string{})
		Expect(allReady).To(BeTrue(), "the successor's readiness is the gate's business, not the quorum's")
		Expect(status.Placement.Current).To(Equal(current), "current lists settled members and stays at spec.members")
		Expect(status.MemberStatuses).To(HaveLen(3))
		Expect(observed).To(HaveLen(4), "verifyPlacement still sees the successor")

		By("the overlap reports as Replacing, never as a collision")
		r.verifyPlacement(q, status, "", map[string]string{}, observed, ps)
		cond := meta.FindStatusCondition(status.Conditions, etcdclusterv1alpha1.ConditionPlacementVerified)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
		Expect(cond.Reason).To(Equal(reasonReplacing))
		Expect(cond.Message).To(ContainSubstring(pred(1) + " is being replaced by " + succ(1)))
	})

	// A replacement whose target moved while its successor was already a
	// promoted voter (#15 RC): the successor is never deleted from
	// Kubernetes before its Raft membership is safely removed while it
	// still serves — its pinned step completes instead.
	const repRetargetImage = "quay.io/openshift/origin-etcd@sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"

	retargetedFixture := func(successorReady bool) {
		successor := rollMemberCR(succ(1), 1, repNewImage, successorReady)
		successor.Annotations[successorOfAnnotation] = pred(1)
		newRollPlane(1, true, rollMemberCR(pred(1), 1, repOldImage, true), successor)
		for i := 2; i <= 3; i++ {
			newRollPlane(i, true, rollMemberCR(pred(i), i, repOldImage, true))
		}
		current := settledCurrent()
		persistQuorum(repOldImage, "5.0.0", current, current)
		// The target moved again under the roll: the spec image is neither
		// the applied one nor the successor's.
		q.Spec.Image = repRetargetImage
		Expect(k8sClient.Update(ctx, q)).To(Succeed())
		q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: repRetargetImage, EtcdVersion: fixtureVersion}
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
		// The hand-set measurement carries its per-plane evidence (#15):
		// the fixture claims the roll gate measured the retargeted image on
		// every settled plane, which is what the destination credit reads —
		// bound to each plane's resolved identity.
		for i := 1; i <= 3; i++ {
			r.flagChecks.record(planeFlagKey(plane(i), repRetargetImage, nil),
				flagEvidence{accepted: true, arch: canaryArchAMD64, planeID: r.planeIdentity(plane(i))})
		}
	}

	It("completes a retargeted promoted successor instead of deleting it from Kubernetes", func() {
		retargetedFixture(true)
		localSecrets(pred(1)) // the roll toward the new target reuses the freed -a name

		// The overlap membership: the predecessors still voting and the
		// successor promoted to voter.
		_, res, err := runPass(probe(1, predRaft(1, 1), predRaft(2, 2), predRaft(3, 3), succRaft(1, 11)))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}), "the pinned step is one pass; the roll continues on the next")

		By("the promoted successor is not deleted: it still serves")
		Expect(memberNamesOnPlane(1)).To(ConsistOf(pred(1), succ(1)))
		By("current flips to name the successor; the predecessor's retirement follows through the engine")
		live := liveQuorum()
		Expect(live.Status.Placement.Current).To(Equal([]etcdclusterv1alpha1.PlacementMember{
			{Name: plane(1), Member: succ(1)}, {Name: plane(2), Member: pred(2)}, {Name: plane(3), Member: pred(3)},
		}))
		Expect(updating().Reason).To(Equal(reasonReplacing))
		Expect(eventLog()).To(ContainSubstring("MemberReplaced"))

		By("the predecessor out of raft: the retirement completes against the pinned step, never a successor delete")
		_, _, err = runPass(probe(2, succRaft(1, 11), predRaft(2, 2), predRaft(3, 3)))
		Expect(err).NotTo(HaveOccurred())
		Expect(memberNamesOnPlane(1)).To(ConsistOf(succ(1)), "the predecessor is retired through raft, never by a Kubernetes-side delete of the successor")
		var settled memberv1alpha1.Member
		Expect(remote["eqo-"+plane(1)].Get(ctx, client.ObjectKey{
			Namespace: planeNS(fixtureNamespace, repQuorum), Name: succ(1)}, &settled)).To(Succeed())
		Expect(settled.Annotations).NotTo(HaveKey(successorOfAnnotation), "the record is spent once the retirement completes")

		By("the roll continues toward the new target through the ordinary replacement")
		_, _, err = runPass(probe(2, succRaft(1, 11), predRaft(2, 2), predRaft(3, 3)))
		Expect(err).NotTo(HaveOccurred())
		Expect(memberNamesOnPlane(1)).To(ConsistOf(pred(1), succ(1)),
			"the freed -a name hosts the successor of the continued roll")
		var shell memberv1alpha1.Member
		Expect(remote["eqo-"+plane(1)].Get(ctx, client.ObjectKey{
			Namespace: planeNS(fixtureNamespace, repQuorum), Name: pred(1)}, &shell)).To(Succeed())
		Expect(shell.Spec.Image).To(Equal(repRetargetImage), "the continued roll carries the new target")
		Expect(shell.Annotations[successorOfAnnotation]).To(Equal(succ(1)))
	})

	It("blocks and reports a retargeted promoted successor whose pinned step cannot complete", func() {
		retargetedFixture(false) // the successor's pod never turned ready

		_, res, err := runPass(probe(1, predRaft(1, 1), predRaft(2, 2), predRaft(3, 3), succRaft(1, 11)))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))

		By("no speculative cleanup: the successor and the predecessor both stand, current does not flip")
		Expect(memberNamesOnPlane(1)).To(ConsistOf(pred(1), succ(1)))
		Expect(liveQuorum().Status.Placement.Current).To(Equal(settledCurrent()))
		Expect(eventLog()).To(ContainSubstring("SuccessorRetargeted"))
		Expect(updating().Message).To(ContainSubstring("completing the superseded successor"))
	})

	It("derives the post-flip state of a live record, and nothing from a spent or finished one", func() {
		// rdp1: post-flip — current names the successor, its record is
		// live and the predecessor's Member still exists.
		flipped := rollMemberCR(succ(1), 1, repNewImage, true)
		flipped.Annotations[successorOfAnnotation] = pred(1)
		newRollPlane(1, true, rollMemberCR(pred(1), 1, repOldImage, true), flipped)
		// rdp2: a settled member on the OLD image carries a spent record
		// naming the next roll's in-flight successor (the act A6 shape).
		spent := rollMemberCR(pred(2), 2, repOldImage, true)
		spent.Annotations[successorOfAnnotation] = succ(2)
		next := rollMemberCR(succ(2), 2, repNewImage, true)
		next.Annotations[successorOfAnnotation] = pred(2)
		newRollPlane(2, true, spent, next)
		// rdp3: a finished replacement whose record clear was interrupted:
		// the predecessor is gone.
		finished := rollMemberCR(succ(3), 3, repNewImage, true)
		finished.Annotations[successorOfAnnotation] = pred(3)
		newRollPlane(3, true, finished)
		current := []etcdclusterv1alpha1.PlacementMember{
			{Name: plane(1), Member: succ(1)}, {Name: plane(2), Member: pred(2)}, {Name: plane(3), Member: succ(3)},
		}
		persistQuorum(repOldImage, "5.0.0", current, current)

		ps, err := r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		byName := map[string]memberPlacement{}
		for _, p := range ps {
			byName[p.Member] = p
		}
		Expect(byName[succ(1)].Replaced).To(Equal(pred(1)), "post-flip: the predecessor must still leave")
		Expect(byName[succ(1)].SuccessorOf).To(BeEmpty(), "a flipped successor is settled")
		Expect(byName[pred(2)].Replaced).To(BeEmpty(), "a spent record on an older image is not a live replacement")
		Expect(byName[succ(2)].SuccessorOf).To(Equal(pred(2)), "the real in-flight successor is pre-flip")
		Expect(byName[succ(3)].Replaced).To(BeEmpty(), "a record whose predecessor is gone is spent")
		Expect(successorInFlight(ps)).To(BeTrue())
		Expect(successorInFlight([]memberPlacement{byName[pred(2)], byName[succ(3)]})).To(BeFalse(),
			"spent and finished records hold nothing")
	})

	It("finishes the last member's replacement on the post-flip pass whose leftover distance classifies in place (F5.2)", func() {
		// The last flip has happened: current names three successors, the
		// third's predecessor has left raft but its Member still exists.
		// Every settled member runs the target image and the leftover
		// distance is a pure image respin, so the classifier alone says in
		// place — and an in-place pass skips the post-flip work, orphaning
		// the predecessor's Member on a plane that stays in target.
		for i := 1; i <= 2; i++ {
			newRollPlane(i, true, rollMemberCR(succ(i), i, repNewImage, true))
		}
		last := rollMemberCR(succ(3), 3, repNewImage, true)
		last.Annotations[successorOfAnnotation] = pred(3)
		newRollPlane(3, true, rollMemberCR(pred(3), 3, repOldImage, true), last)
		q.Spec.DeliveredVersion = "5.0.0" // pure respin leftover: classifies in place
		current := []etcdclusterv1alpha1.PlacementMember{
			{Name: plane(1), Member: succ(1)}, {Name: plane(2), Member: succ(2)}, {Name: plane(3), Member: succ(3)},
		}
		persistQuorum(repOldImage, "5.0.0", current, current)
		leftover, _ := classifyUpdate(observedOf(q, &etcdclusterv1alpha1.EtcdClusterStatus{
			MemberStatuses: []etcdclusterv1alpha1.MemberStatus{{ServerVersion: fixtureVersion}},
		}), declaredOf(q, mustTarget(q)), q.Status.MeasuredImage.EtcdVersion)
		Expect(leftover).To(Equal(inPlace), "the precondition: the leftover distance alone classifies in place")

		_, res, err := runPass(probe(11, succRaft(1, 11), succRaft(2, 12), succRaft(3, 13)))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(memberNamesOnPlane(3)).To(ConsistOf(succ(3)), "the predecessor's Member is deleted, never orphaned")
		var settled memberv1alpha1.Member
		Expect(remote["eqo-"+plane(3)].Get(ctx, client.ObjectKey{Namespace: planeNS(fixtureNamespace, repQuorum), Name: succ(3)}, &settled)).To(Succeed())
		Expect(settled.Annotations).NotTo(HaveKey(successorOfAnnotation), "the record is cleared on completion")
		Expect(updating().Reason).To(Equal(reasonReplacing), "the post-flip pass is driven as a replacement")
		Expect(eventLog()).To(ContainSubstring("MemberRetired"))

		By("the next pass has nothing in flight and records the applied state")
		// The leftover respin rolls in place, which re-projects each
		// member's bootstrap list (the PKI copies come with it) and
		// restarts nothing: every member already runs the target image.
		localSecrets(succ(1), succ(2), succ(3))
		st, _, err := runPass(probe(11, succRaft(1, 11), succRaft(2, 12), succRaft(3, 13)))
		Expect(err).NotTo(HaveOccurred())
		Expect(st.AppliedImage).To(Equal(repNewImage))
		Expect(updating().Reason).To(Equal("Completed"))
	})

	It("keeps replacing between the replacements of a line-crossing 3-member roll (F5.1)", func() {
		// R1's shape at three members (#44): delivered 5.0.0 -> 5.0.19
		// (patch-only) with the image crossing an etcd minor — the
		// unmoved members stamp 3.5.26, the canary measured 3.6.16. The
		// first member is replaced and its record cleared; nothing is in
		// flight. The measured line keeps the roll replacing — never a
		// patch restart across the WAL line.
		newRollPlane(1, true, rollMemberCR(succ(1), 1, repNewImage, true))
		for i := 2; i <= 3; i++ {
			newRollPlane(i, true, rollMemberCR(pred(i), i, repOldImage, true))
		}
		q.Spec.DeliveredVersion = "5.0.19"
		current := []etcdclusterv1alpha1.PlacementMember{
			{Name: plane(1), Member: succ(1)}, {Name: plane(2), Member: pred(2)}, {Name: plane(3), Member: pred(3)},
		}
		persistQuorum(repOldImage, "5.0.0", current, current)
		localSecrets(succ(2))

		_, res, err := runPass(probe(3, succRaft(1, 11), predRaft(2, 2), predRaft(3, 3)))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(updating().Reason).To(Equal(reasonReplacing), "the measured etcd line still crosses a minor mid-roll")
		Expect(memberNamesOnPlane(2)).To(ConsistOf(pred(2), succ(2)), "the next member is replaced join-first")
		var unmoved memberv1alpha1.Member
		Expect(remote["eqo-"+plane(2)].Get(ctx, client.ObjectKey{Namespace: planeNS(fixtureNamespace, repQuorum), Name: pred(2)}, &unmoved)).To(Succeed())
		Expect(unmoved.UID).To(Equal(types.UID("uid-"+pred(2))), "never patch-restarted in place across the line")
		Expect(unmoved.Spec.Image).To(Equal(repOldImage))
	})

	It("reuses the freed suffix on the next update", func() {
		for i := 1; i <= 3; i++ {
			newRollPlane(i, true, rollMemberCR(pred(i), i, repOldImage, true))
		}
		current := settledCurrent()
		persistQuorum(repOldImage, "5.0.0", current, current)
		localSecrets(succ(1), pred(1))

		By("the first update replaces the first member with its -b successor")
		_, _, err := runPass(probe(3, predRaft(1, 1), predRaft(2, 2), predRaft(3, 3)))
		Expect(err).NotTo(HaveOccurred())
		_, _, err = runPass(probe(3, predRaft(1, 1), predRaft(2, 2), predRaft(3, 3), succRaft(1, 11)))
		Expect(err).NotTo(HaveOccurred())
		_, _, err = runPass(probe(3, succRaft(1, 11), predRaft(2, 2), predRaft(3, 3)))
		Expect(err).NotTo(HaveOccurred())
		Expect(memberNamesOnPlane(1)).To(ConsistOf(succ(1)))

		By("a second update mints -a again: the alternation flips back once -a is gone")
		q.Spec.Image = "quay.io/openshift/origin-etcd@sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
		q.Spec.DeliveredVersion = "5.2.0"
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
		live.Spec = q.Spec
		Expect(k8sClient.Update(ctx, &live)).To(Succeed())
		// The new image is measured and verified too (#44): the spec
		// asserts the alternation, not the canary. The hand-set measurement
		// carries its per-plane evidence with it (#15): the fixture claims
		// the roll gate measured the new image on every settled plane —
		// bound to each plane's resolved identity.
		live.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: q.Spec.Image, EtcdVersion: fixtureVersion}
		Expect(k8sClient.Status().Update(ctx, &live)).To(Succeed())
		*q = live
		for i := 1; i <= 3; i++ {
			r.flagChecks.record(planeFlagKey(plane(i), q.Spec.Image, nil),
				flagEvidence{accepted: true, arch: canaryArchAMD64, planeID: r.planeIdentity(plane(i))})
		}

		_, _, err = runPass(probe(3, succRaft(1, 11), predRaft(2, 2), predRaft(3, 3)))
		Expect(err).NotTo(HaveOccurred())
		Expect(memberNamesOnPlane(1)).To(ConsistOf(succ(1), pred(1)), "the successor reuses the freed -a name")
		var next memberv1alpha1.Member
		Expect(remote["eqo-"+plane(1)].Get(ctx, client.ObjectKey{Namespace: planeNS(fixtureNamespace, repQuorum), Name: pred(1)}, &next)).To(Succeed())
		Expect(next.Annotations[successorOfAnnotation]).To(Equal(succ(1)))
	})

	It("drives the real successor when settled members carry spent successor-of records (act A6)", func() {
		// The shape a SECOND replacement roll of a ladder finds when the
		// first roll's records were never cleared (an interrupted
		// completion): every settled member still claims to have replaced
		// the very name the NEXT successor takes — the -a/-b alternation
		// guarantees the collision. Observed live: update act A6 stalled
		// forever on "waiting for predecessor cluster1-dp1-b to leave the
		// raft member list" — the spent record's claim, not the roll's.
		for i := 1; i <= 3; i++ {
			spent := rollMemberCR(pred(i), i, repOldImage, true)
			spent.Annotations[successorOfAnnotation] = succ(i)
			newRollPlane(i, true, spent)
		}
		current := settledCurrent()
		persistQuorum(repOldImage, "5.0.0", current, current)
		localSecrets(succ(1), succ(2), succ(3))

		By("pass 1: the first successor is created — the spent records name members that do not exist yet")
		_, res, err := runPass(probe(3, predRaft(1, 1), predRaft(2, 2), predRaft(3, 3)))
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
		Expect(memberNamesOnPlane(1)).To(ConsistOf(pred(1), succ(1)))

		By("pass 2: the roll drives the REAL successor, not the settled member's spent record")
		_, _, err = runPass(probe(3, predRaft(1, 1), predRaft(2, 2), predRaft(3, 3), succRaft(1, 11)))
		Expect(err).NotTo(HaveOccurred())
		Expect(liveQuorum().Status.Placement.Current).To(Equal([]etcdclusterv1alpha1.PlacementMember{
			{Name: plane(1), Member: succ(1)}, {Name: plane(2), Member: pred(2)}, {Name: plane(3), Member: pred(3)},
		}), "the flip happens: pred(1)'s spent claim (it 'replaced' succ(1)) must not capture the roll")
	})
})

// placementsEqualSetWise compares two placement lists as plane sets: the
// placement-stability assertion of a replacement roll (#42, ND8) — the
// planes (and their zones, in order) survive, only the member-name
// suffix flips.
func placementsEqualSetWise(a, b []etcdclusterv1alpha1.PlacementMember) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name || a[i].Zone != b[i].Zone {
			return false
		}
	}
	return true
}

// degradedPlaneSet stands up the Defect A fixture: an envtest quorum with
// fake planes, any of which can go silent by leaving the remote map.
var _ = Describe("placement resolution tolerates an unreachable plane (Defect A)", func() {
	ctx := context.Background()

	const (
		dqQuorum   = "dq"
		dqImage    = fixtureImage
		dqPeerPort = int32(31000)
	)

	// dplane is the i-th data plane name.
	dplane := func(i int) string { return fmt.Sprintf("ddp%d", i) }
	dmember := func(i int) string { return memberName(dqQuorum, dplane(i)) + memberSuffixA }
	dpeerURL := func(i int) string { return fmt.Sprintf("https://10.40.0.%d:%d", i+1, dqPeerPort) }

	var (
		r      *EtcdClusterReconciler
		remote map[string]client.Client
		q      *etcdclusterv1alpha1.EtcdCluster
	)

	registeredPlane := func(i int, reachable, withMember bool) {
		dp := &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: dplane(i)},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + dplane(i), RoleARN: testRoleARN},
			},
		}
		Expect(k8sClient.Create(ctx, dp)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, dp) })
		if !reachable || !withMember {
			// A plane in the map's blind spot: the builder errors. A
			// reachable plane may still carry no member (a fresh spare).
			if reachable {
				remote["eqo-"+dplane(i)] = fake.NewClientBuilder().WithScheme(remoteScheme()).Build()
			}
			return
		}
		m := &memberv1alpha1.Member{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: planeNS(fixtureNamespace, dqQuorum), Name: dmember(i),
			},
			Spec: memberv1alpha1.MemberSpec{
				QuorumName: dqQuorum, MemberName: dmember(i), Image: dqImage,
				Zone:           "",
				Advertisement:  memberv1alpha1.MemberAdvertisement{Address: fmt.Sprintf("10.40.0.%d", i+1), NodeName: fmt.Sprintf("dn%d", i)},
				InitialCluster: []memberv1alpha1.MemberPeer{{Name: dmember(i), PeerURL: dpeerURL(i)}},
			},
			Status: memberv1alpha1.MemberStatus{
				NodeName: fmt.Sprintf("dn%d", i), NodeIP: fmt.Sprintf("10.40.0.%d", i+1),
				PodIP: fmt.Sprintf("10.244.0.%d", i+1), ClientNodePort: 30001, PeerNodePort: dqPeerPort,
			},
		}
		remote["eqo-"+dplane(i)] = fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(m).Build()
	}

	BeforeEach(func() {
		remote = map[string]client.Client{}
		cache := newDataplaneCache(testAWSRegion, "")
		cache.buildSTS = func(_ context.Context, cfg awssts.Config) (client.Client, string, error) {
			c, ok := remote[cfg.ClusterName]
			if !ok {
				return nil, "", errors.New("plane went silent")
			}
			return c, "https://" + cfg.ClusterName, nil
		}
		r = &EtcdClusterReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache,
		}
		q = &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: dqQuorum, Namespace: fixtureNamespace, UID: "dq-uid"},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members: 3, Image: dqImage, DeliveredVersion: fixtureDeliveredVersion,
				Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: "vip.dq.local"},
			},
		}
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
		q.Status.Placement.Current = append(q.Status.Placement.Current,
			etcdclusterv1alpha1.PlacementMember{Name: dplane(1), Member: dmember(1)},
			etcdclusterv1alpha1.PlacementMember{Name: dplane(2), Member: dmember(2)},
			etcdclusterv1alpha1.PlacementMember{Name: dplane(3), Member: dmember(3)},
		)
		q.Status.KnownMembers = []etcdclusterv1alpha1.KnownMember{
			{MemberName: dmember(1), DataPlane: dplane(1), PeerURL: dpeerURL(1)},
			{MemberName: dmember(2), DataPlane: dplane(2), PeerURL: dpeerURL(2)},
			{MemberName: dmember(3), DataPlane: dplane(3), PeerURL: dpeerURL(3)},
		}
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
	})

	// projectionSecrets stands up the local Secret copies projection reads.
	projectionSecrets := func(names ...string) {
		ca := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: dqQuorum + "-ca-tls", Namespace: fixtureNamespace},
			Data:       map[string][]byte{testCACertKey: []byte("ca")},
		}
		Expect(k8sClient.Create(ctx, ca)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, ca) })
		for _, n := range names {
			secret := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: n + "-tls", Namespace: fixtureNamespace},
				Data:       map[string][]byte{testCertKey: []byte("crt"), testPrivateKeyFile: []byte("key")},
			}
			Expect(k8sClient.Create(ctx, secret)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, secret) })
		}
	}

	settledQuorum := func() {
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), q)).To(Succeed())
		q.Status.Placement.Target = append([]etcdclusterv1alpha1.PlacementMember{}, q.Status.Placement.Current...)
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
	}

	replacedDq2 := func() {
		// The selector's replacement of the silent dp2: it left target and
		// the spare joined, the gap-only move selectTarget makes.
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), q)).To(Succeed())
		q.Status.Placement.Target = []etcdclusterv1alpha1.PlacementMember{
			{Name: dplane(1), Member: dmember(1)},
			{Name: dplane(3), Member: dmember(3)},
			{Name: dplane(4), Member: memberName(dqQuorum, dplane(4)) + memberSuffixA},
		}
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
	}

	It("degrades an unreachable retiring plane instead of failing the pass, and the membership engine still sees the dead voter for removal", func() {
		registeredPlane(1, true, true)
		registeredPlane(2, false, true) // the dead plane
		registeredPlane(3, true, true)
		registeredPlane(4, true, false) // the spare: reachable, no member yet
		replacedDq2()

		ps, err := r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred(), "one unreachable retiring plane never aborts the pass")

		byMember := map[string]memberPlacement{}
		for _, p := range ps {
			byMember[p.Member] = p
		}
		dead := byMember[dmember(2)]
		Expect(dead.Unreachable).To(BeTrue(), "the dead placement is marked Unreachable")
		Expect(dead.Retiring).To(BeTrue(), "target moved on: the dead member is a removal target")
		deadIP, deadPort, ok := splitPeerURL(dpeerURL(2))
		Expect(ok).To(BeTrue())
		Expect(dead.NodeIP).To(Equal(deadIP), "its remembered address re-hydrated from KnownMembers")
		Expect(dead.PeerNodePort).To(Equal(deadPort))
		Expect(memberPeerURL(dead)).To(Equal(dpeerURL(2)), "the remembered peer URL survives for raft matching")
		Expect(byMember[dmember(1)].Unreachable).To(BeFalse())
		Expect(byMember[memberName(dqQuorum, dplane(4))+memberSuffixA].DataPlane).To(Equal(dplane(4)))

		By("the live raft still lists the dead voter, and the drift classifies it for remove-first")
		raft := []*etcdserverpb.Member{
			{ID: 1, Name: dmember(1), PeerURLs: []string{dpeerURL(1)}},
			{ID: 2, Name: dmember(2), PeerURLs: []string{dpeerURL(2)}},
			{ID: 3, Name: dmember(3), PeerURLs: []string{dpeerURL(3)}},
		}
		drift := classifyMembership(raft, activePlacements(ps))
		Expect(drift.toRemove).To(HaveLen(1), "the retiring member is the one removal target")
		Expect(drift.toRemove[0].Name).To(Equal(dmember(2)), "the dead voter leaves through remove-first, not after the join")
		Expect(driftAdds(drift.toAdd, memberName(dqQuorum, dplane(4))+memberSuffixA)).To(BeTrue(),
			"the spare joins while the dead voter is still classifiable")

		By("projectMembers skips the unreachable member instead of failing")
		projectionSecrets(dmember(1), dmember(3), memberName(dqQuorum, dplane(4))+memberSuffixA)
		ready, err := r.projectMembers(ctx, q, ps, "")
		Expect(err).NotTo(HaveOccurred())
		Expect(ready).To(BeFalse(), "an unreachable non-retiring member would hold; the retiring one is merely skipped")
	})

	It("keeps a partially resolved pass going with a settled member on an unreachable plane", func() {
		registeredPlane(1, true, true)
		registeredPlane(2, false, true) // still at target: settled, not retiring
		registeredPlane(3, true, true)
		settledQuorum()

		ps, err := r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		byMember := map[string]memberPlacement{}
		for _, p := range ps {
			byMember[p.Member] = p
		}
		dead := byMember[dmember(2)]
		Expect(dead.Unreachable).To(BeTrue())
		Expect(dead.Retiring).To(BeFalse(), "the plane is not declared a gap yet: the member stays at target")
	})

	It("fails when every plane of the placement is unreachable", func() {
		registeredPlane(1, false, true)
		registeredPlane(2, false, true)
		registeredPlane(3, false, true)
		settledQuorum()

		_, err := r.resolvePlacements(ctx, q)
		Expect(err).To(HaveOccurred(), "a full outage of the placement is still DataPlaneUnreachable")
	})

	It("fails when a brand-new target plane is unreachable", func() {
		registeredPlane(1, true, true)
		registeredPlane(2, true, true)
		registeredPlane(3, true, true)
		replacedDq2()
		// dp4's Dataplane exists but its plane stays silent: nothing has
		// been projected onto it yet, so it must resolve before use.
		registeredPlane(4, false, true)

		_, err := r.resolvePlacements(ctx, q)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(dplane(4)))
	})
})
