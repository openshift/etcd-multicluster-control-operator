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
	"testing"
	"time"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awssts"
	"github.com/openshift/etcd-multicluster-control-operator/internal/fleet"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

const gateTestTimeout = time.Hour

type nonblockingProbe struct {
	fakeCluster
	leader                uint64
	addErr, promoteErr    error
	commitPromotion       bool
	loseLeaderOnRemove    bool
	promoting             func(context.Context)
	observingStatus       func(context.Context)
	lists, adds, promotes int
	removed               []uint64
}

func (p *nonblockingProbe) MemberList(ctx context.Context, opts ...clientv3.OpOption) (*clientv3.MemberListResponse, error) {
	p.lists++
	return p.fakeCluster.MemberList(ctx, opts...)
}

func (p *nonblockingProbe) MemberAddAsLearner(_ context.Context, urls []string) (*clientv3.MemberAddResponse, error) {
	p.adds++
	m := &etcdserverpb.Member{ID: uint64(len(p.members) + 1), PeerURLs: urls, IsLearner: true}
	p.members = append(p.members, m)
	return &clientv3.MemberAddResponse{Member: m, Members: p.members}, p.addErr
}

func (p *nonblockingProbe) MemberPromote(ctx context.Context, id uint64) (*clientv3.MemberPromoteResponse, error) {
	p.promotes++
	if p.promoting != nil {
		p.promoting(ctx)
	}
	if p.promoteErr == nil || p.commitPromotion {
		findMemberByID(p.members, id).IsLearner = false
	}
	return &clientv3.MemberPromoteResponse{}, p.promoteErr
}

func (p *nonblockingProbe) MemberRemove(_ context.Context, id uint64) (*clientv3.MemberRemoveResponse, error) {
	p.removed = append(p.removed, id)
	var keep []*etcdserverpb.Member
	for _, m := range p.members {
		if m.ID != id {
			keep = append(keep, m)
		}
	}
	p.members = keep
	if p.loseLeaderOnRemove {
		p.leader = 0
	}
	return &clientv3.MemberRemoveResponse{}, nil
}

func (p *nonblockingProbe) Status(ctx context.Context, endpoint string) (*clientv3.StatusResponse, error) {
	if p.observingStatus != nil {
		p.observingStatus(ctx)
	}
	for _, m := range p.members {
		if len(m.ClientURLs) > 0 && endpoint == m.ClientURLs[0] {
			st := survivorStatus(m.ID, p.leader)
			st.Header.ClusterId = fakeClusterID
			return st, nil
		}
	}
	return nil, fmt.Errorf("endpoint %s is unavailable", endpoint)
}

func gateTestQuorum(name string, members int32) *etcdclusterv1alpha1.EtcdCluster {
	q := &etcdclusterv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fixtureNamespace, UID: types.UID(name)},
		Spec: etcdclusterv1alpha1.EtcdClusterSpec{
			Members: members, Image: fixtureImage, DeliveredVersion: fixtureDeliveredVersion,
			Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: "gate-test.quorum.local"},
		},
	}
	q.Status.AppliedImage, q.Status.AppliedVersion = q.Spec.Image, q.Spec.DeliveredVersion
	q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: q.Spec.Image, EtcdVersion: fixtureVersion}
	return q
}

func gateTestMember(q *etcdclusterv1alpha1.EtcdCluster, i int) (memberPlacement, *memberv1alpha1.Member, *etcdserverpb.Member) {
	p := memberPlacement{
		DataPlane: fmt.Sprintf("gate-dp%d", i), Member: fmt.Sprintf("%s-m%d", q.Name, i),
		NodeName: fmt.Sprintf("gate-node%d", i), NodeIP: fmt.Sprintf("192.0.2.%d", i),
		ClientNodePort: 32379, PeerNodePort: 32380, Exists: true, Bootstrapped: true,
	}
	m := gatedMember(q.Spec.Image, metav1.ConditionTrue)
	m.Name = p.Member
	m.UID = types.UID(p.Member + "-uid")
	m.Namespace = fleet.Identity(testClusterID, q.Namespace, q.Name)
	m.CreationTimestamp = metav1.Now()
	m.Spec.Image, m.Status.EtcdVersion = q.Spec.Image, fixtureVersion
	m.Spec.QuorumName, m.Spec.MemberName = q.Name, m.Name
	m.Spec.Advertisement = advertisementOf(p)
	m.Status.NodeName, m.Status.NodeIP = p.NodeName, p.NodeIP
	m.Status.ClientNodePort, m.Status.PeerNodePort = p.ClientNodePort, p.PeerNodePort
	raft := voter(uint64(i), p.Member, memberPeerURL(p))
	raft.ClientURLs = []string{memberEndpoint(p)}
	return p, m, raft
}

func newGateTestReconciler(t *testing.T, hubObjects, planeObjects []client.Object) (*EtcdClusterReconciler, client.Client) {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, etcdclusterv1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 3; i++ {
		name := fmt.Sprintf("gate-dp%d", i)
		hubObjects = append(hubObjects, &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				STS: etcdclusterv1alpha1.STSAuth{RoleARN: testRoleARN, ClusterName: name},
			},
		})
	}
	hub := fake.NewClientBuilder().WithScheme(scheme).WithObjects(hubObjects...).
		WithStatusSubresource(&etcdclusterv1alpha1.EtcdCluster{}).Build()
	remote := fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(planeObjects...).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if m, ok := obj.(*memberv1alpha1.Member); ok && m.UID == "" {
					m.UID = types.UID(m.Name + "-successor")
				}
				return c.Create(ctx, obj, opts...)
			},
		}).Build()
	cache := newDataplaneCache(testAWSRegion, "")
	cache.buildSTS = func(context.Context, awssts.Config) (client.Client, string, error) { return remote, "", nil }
	r := &EtcdClusterReconciler{
		Client: hub, APIReader: hub, Scheme: scheme, ClusterID: testClusterID, dataplane: cache,
		Recorder: record.NewFakeRecorder(100), scaleGateTimeout: gateTestTimeout,
		updateGateTimeout: gateTestTimeout, updateGateInterval: 10 * time.Second,
		patchDeleteTimeout: gateTestTimeout, measurements: newMeasurementCache(), flagChecks: newFlagCache(),
	}
	return r, remote
}

func gateTestSecrets(q *etcdclusterv1alpha1.EtcdCluster, member string) []client.Object {
	return []client.Object{
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: q.Namespace, Name: q.Name + "-ca-tls"},
			Data:       map[string][]byte{testCACertKey: []byte("test CA")},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: q.Namespace, Name: member + "-tls"},
			Data:       map[string][]byte{corev1.TLSCertKey: []byte("test cert"), corev1.TLSPrivateKeyKey: []byte("test key")},
		},
	}
}

func TestNonblockingLearnerGate(t *testing.T) {
	lostReply := errors.New("lost RPC reply")
	for _, tc := range []struct {
		name       string
		registered bool
		lostAdd    bool
		oldMember  bool
	}{
		{name: "registers and waits"},
		{name: "resumes after add and restart", registered: true},
		{name: "adopts a committed add after a lost reply", lostAdd: true},
		{name: "re-adds an old Member and times out from wait entry", oldMember: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			q := gateTestQuorum("learner-gate", 3)
			_, _, voter := gateTestMember(q, 1)
			p, m, learner := gateTestMember(q, 2)
			learner.IsLearner, learner.Name = true, ""
			if tc.oldMember {
				m.CreationTimestamp = metav1.NewTime(time.Now().Add(-2 * time.Hour))
				q.Status.Conditions = []metav1.Condition{{Type: conditionScaling, Status: metav1.ConditionTrue,
					Reason: reasonAwaitingLearner, Message: fmt.Sprintf("waiting for learner %s-other: awaiting start and promotion", p.Member),
					LastTransitionTime: m.CreationTimestamp}}
			}
			r, remote := newGateTestReconciler(t, append(gateTestSecrets(q, m.Name), q), []client.Object{m})
			probe := &nonblockingProbe{fakeCluster: fakeCluster{members: []*etcdserverpb.Member{voter}}}
			var id uint64
			if tc.registered {
				probe.members = append(probe.members, learner)
				id = learner.ID
			}
			if tc.lostAdd {
				probe.addErr = lostReply
			}
			ml := &clientv3.MemberListResponse{Members: probe.members}
			beforeWait := time.Now().Truncate(time.Second)
			err := r.growMember(ctx, q, probe, &p, id, ml)
			wantLists := 1
			if tc.lostAdd {
				wantLists++
			}
			if probe.lists != wantLists || probe.promotes != 0 || len(probe.members) != 2 || (probe.adds == 0) != tc.registered {
				t.Fatalf("unexpected learner RPCs: lists=%d adds=%d promotes=%d members=%d err=%v",
					probe.lists, probe.adds, probe.promotes, len(probe.members), err)
			}
			if !errors.Is(err, errScaleWaiting) {
				t.Fatalf("unstarted learner: %v", err)
			}
			learnerPrefix := fmt.Sprintf("waiting for learner %s:", p.Member)
			c := requireGateCondition(t, r, q, conditionScaling, reasonAwaitingLearner, learnerPrefix)
			anchor := c.LastTransitionTime
			if anchor.Before(&metav1.Time{Time: beforeWait}) {
				t.Fatalf("learner wait inherited an earlier timestamp: %s", anchor)
			}
			if err := remote.Get(ctx, client.ObjectKeyFromObject(m), m); err != nil {
				t.Fatal(err)
			}
			if m.Spec.InitialClusterState != clusterStateExisting || len(m.Spec.InitialCluster) != 2 {
				t.Fatalf("learner bootstrap = %+v", m.Spec.InitialCluster)
			}
			joining := probe.members[1]
			joining.Name = p.Member
			probe.promoteErr = errors.New("learner is not caught up")
			ml.Members = probe.members
			if err := r.growMember(ctx, q, probe, &p, joining.ID, ml); !errors.Is(err, errScaleWaiting) || probe.promotes != 1 {
				t.Fatalf("catch-up refusal: err=%v promotes=%d", err, probe.promotes)
			}
			c = requireGateCondition(t, r, q, conditionScaling, reasonAwaitingLearner, learnerPrefix)
			if !c.LastTransitionTime.Equal(&anchor) {
				t.Fatalf("learner wait changed its timestamp from %s to %s", anchor, c.LastTransitionTime)
			}
			if tc.oldMember {
				c.LastTransitionTime = metav1.NewTime(time.Now().Add(-gateTestTimeout - time.Minute))
				if err := r.Status().Update(ctx, q); err != nil {
					t.Fatal(err)
				}
				err := r.growMember(ctx, q, probe, &p, joining.ID, ml)
				want := fmt.Sprintf("learner %s did not join and promote within %s", p.Member, gateTestTimeout)
				if err == nil || err.Error() != want {
					t.Fatalf("learner past deadline: got %v, want %q", err, want)
				}
				return
			}
			probe.promoteErr, probe.commitPromotion = lostReply, true
			before := probe.lists
			if err := r.growMember(ctx, q, probe, &p, joining.ID, ml); err != nil {
				t.Fatalf("committed promotion after a lost reply: %v", err)
			}
			if joining.IsLearner || probe.promotes != 2 || probe.lists-before != 2 {
				t.Fatalf("promotion was not confirmed by one re-list: %+v", probe)
			}
		})
	}
}

// Read back the persisted wait, as the next reconcile would after a restart.
func requireGateCondition(t *testing.T, r *EtcdClusterReconciler, q *etcdclusterv1alpha1.EtcdCluster,
	condition, reason, prefix string) *metav1.Condition {
	t.Helper()
	if err := r.Get(t.Context(), client.ObjectKeyFromObject(q), q); err != nil {
		t.Fatal(err)
	}
	c := meta.FindStatusCondition(q.Status.Conditions, condition)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != reason || !strings.HasPrefix(c.Message, prefix) {
		t.Fatalf("%s condition = %+v, want True/%s with prefix %q", condition, c, reason, prefix)
	}
	return c
}

func TestNonblockingMembershipHolds(t *testing.T) {
	for _, reason := range []string{"drift", "maintenance"} {
		t.Run(reason, func(t *testing.T) {
			q := gateTestQuorum("held-gate", 3)
			if reason == "drift" {
				q.Annotations = map[string]string{driftIntentAnnotation: "{}"}
			} else {
				q.Status.Maintenance.Recovery.Name = "recovering"
			}
			p, _, _ := gateTestMember(q, 1)
			r, _ := newGateTestReconciler(t, []client.Object{q}, nil)
			r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster, []memberPlacement) (quorumProbe, error) {
				t.Fatal("membership reached its probe during a disruption hold")
				return nil, nil
			}
			handled, res, changed, err := r.reconcileMembershipPhase(t.Context(), q, []memberPlacement{p})
			if handled || changed || err != nil || res.RequeueAfter != 0 {
				t.Fatalf("unexpected hold result: handled=%v changed=%v result=%+v err=%v", handled, changed, res, err)
			}
		})
	}
}

func TestNonblockingShrinkGate(t *testing.T) {
	for _, unstable := range []bool{false, true} {
		t.Run(fmt.Sprintf("unstable=%t", unstable), func(t *testing.T) {
			ctx := t.Context()
			q := gateTestQuorum("shrink-gate", 2)
			q.Status.Conditions = []metav1.Condition{{Type: conditionScaling, Status: metav1.ConditionTrue,
				Reason: reasonAwaitingLearner, Message: "waiting for learner previous: awaiting start and promotion",
				LastTransitionTime: metav1.NewTime(time.Now().Add(-5 * time.Minute))}}
			var placements []memberPlacement
			probe := &nonblockingProbe{leader: 1, loseLeaderOnRemove: unstable}
			for i := 1; i <= 3; i++ {
				p, _, raft := gateTestMember(q, i)
				p.Retiring = i == 3
				placements = append(placements, p)
				probe.members = append(probe.members, raft)
				pm := etcdclusterv1alpha1.PlacementMember{Name: p.DataPlane, Member: p.Member}
				q.Status.Placement.Current = append(q.Status.Placement.Current, pm)
				if !p.Retiring {
					q.Status.Placement.Target = append(q.Status.Placement.Target, pm)
				}
			}
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: fleet.Identity(testClusterID, q.Namespace, q.Name)}}
			r, remote := newGateTestReconciler(t, []client.Object{q}, []client.Object{ns})
			r.scaleGateTimeout = scaleGateTimeout
			r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster, []memberPlacement) (quorumProbe, error) {
				return probe, nil
			}
			run := func() (bool, time.Duration, bool, error) {
				t.Helper()
				handled, res, changed, err := r.reconcileMembershipPhase(ctx, q, placements)
				return handled, res.RequeueAfter, changed, err
			}
			beforeRemoval := time.Now().Truncate(time.Second)
			handled, delay, changed, err := run()
			if err != nil || len(probe.removed) != 1 || probe.removed[0] != 3 {
				t.Fatalf("shrink result: removed=%v err=%v", probe.removed, err)
			}
			if err := remote.Get(ctx, client.ObjectKeyFromObject(ns), ns); !apierrors.IsNotFound(err) {
				t.Fatalf("retired projection namespace: %v", err)
			}
			if !unstable {
				if handled || !changed || delay != 0 {
					t.Fatalf("stable removal failed to take the fast path: handled=%v delay=%s changed=%v", handled, delay, changed)
				}
				return
			}
			if !handled || changed || delay != scaleGateInterval {
				t.Fatalf("unstable removal did not requeue with a checkpoint: %+v", q.Status.Conditions)
			}
			anchor := requireGateCondition(t, r, q, conditionScaling, reasonScaleStabilizing, "").LastTransitionTime
			if anchor.Before(&metav1.Time{Time: beforeRemoval}) {
				t.Fatalf("stabilization inherited an earlier timestamp: %s", anchor)
			}
			handled, delay, _, err = run()
			if !handled || delay != scaleGateInterval || err != nil || len(probe.removed) != 1 {
				t.Fatalf("second pass did not hold the removal gate: handled=%v delay=%s err=%v", handled, delay, err)
			}
			c := requireGateCondition(t, r, q, conditionScaling, reasonScaleStabilizing, "")
			if !c.LastTransitionTime.Equal(&anchor) {
				t.Fatalf("stabilization changed its timestamp from %s to %s", anchor, c.LastTransitionTime)
			}
			c.LastTransitionTime = metav1.NewTime(time.Now().Add(-scaleGateTimeout - time.Minute))
			if err := r.Status().Update(ctx, q); err != nil {
				t.Fatal(err)
			}
			handled, delay, _, err = run()
			if !handled || delay != 0 || err == nil || !strings.Contains(err.Error(), "quorum did not stabilize after member removal") {
				t.Fatalf("expired removal gate: handled=%v delay=%s err=%v", handled, delay, err)
			}
			probe.leader = 1
			handled, _, _, err = run()
			if !handled || err != nil || scalingStabilization(q) != nil || len(probe.removed) != 1 {
				t.Fatalf("quorum recovery did not clear the checkpoint: removed=%v err=%v", probe.removed, err)
			}
		})
	}
}

func TestNonblockingReplacementPhaseOne(t *testing.T) {
	for _, successor := range []bool{false, true} {
		t.Run(fmt.Sprintf("successor=%t", successor), func(t *testing.T) {
			ctx := t.Context()
			q := gateTestQuorum("replace-gate", 3)
			p, m, raft := gateTestMember(q, 1)
			m.CreationTimestamp = metav1.NewTime(time.Now().Add(-2 * time.Hour))
			m.Status.Conditions = nil
			q.Status.Conditions = []metav1.Condition{{Type: conditionUpdating, Status: metav1.ConditionTrue,
				Reason: reasonReplacing, Message: fmt.Sprintf("waiting for member %s-other: pod is starting", p.Member),
				LastTransitionTime: m.CreationTimestamp}}
			placements := []memberPlacement{p}
			if successor {
				placements = append(placements, memberPlacement{Member: "replacement", DataPlane: "unavailable", SuccessorOf: p.Member})
			} else {
				placements = append(placements, memberPlacement{Member: "next", DataPlane: "unavailable"})
			}
			r, _ := newGateTestReconciler(t, []client.Object{q}, []client.Object{m})
			r.updateGateTimeout = updateGateTimeout
			probe := &nonblockingProbe{fakeCluster: fakeCluster{members: []*etcdserverpb.Member{raft}}, leader: 1}
			status := q.Status.DeepCopy()
			beforeWait := time.Now().Truncate(time.Second)
			done, err := r.rollReplaceOn(ctx, q, probe, placements, status)
			var wait *errGateWaiting
			if done || !errors.As(err, &wait) || wait.member != p.Member || wait.requeue != r.updateGateInterval || probe.lists != 3 {
				t.Fatalf("phase 1 did not return after one observation: done=%v lists=%d err=%v", done, probe.lists, err)
			}
			if delay := r.reportReplacementWait(ctx, q, err); delay != r.updateGateInterval {
				t.Fatalf("replacement wait requeue = %s", delay)
			}
			c := requireGateCondition(t, r, q, conditionUpdating, reasonReplacing, replacementWaitPrefix(p.Member))
			if c.Message != wait.Error() || c.LastTransitionTime.Before(&metav1.Time{Time: beforeWait}) {
				t.Fatalf("phase 1 did not start a fresh wait: %+v", c)
			}
			done, err = r.rollReplaceOn(ctx, q, probe, placements, status)
			if done || !errors.As(err, &wait) {
				t.Fatalf("phase 1 within deadline: done=%v err=%v", done, err)
			}
			c.LastTransitionTime = metav1.NewTime(time.Now().Add(-updateGateTimeout - time.Minute))
			if err := r.Status().Update(ctx, q); err != nil {
				t.Fatal(err)
			}
			done, err = r.rollReplaceOn(ctx, q, probe, placements, status)
			if done || err == nil || errors.As(err, &wait) ||
				!strings.Contains(err.Error(), fmt.Sprintf("member %s did not become healthy on %s within %s:", p.Member, q.Spec.Image, updateGateTimeout)) {
				t.Fatalf("phase 1 past deadline: done=%v err=%v", done, err)
			}
		})
	}
}

func TestNonblockingReplacementPostFlip(t *testing.T) {
	ctx := t.Context()
	q := gateTestQuorum("post-flip-gate", 1)
	_, pred, _ := gateTestMember(q, 1)
	p, successor, raft := gateTestMember(q, 2)
	p.Replaced = pred.Name
	p.DataPlane = "gate-dp1"
	q.Status.Placement.Current = []etcdclusterv1alpha1.PlacementMember{{Name: p.DataPlane, Member: p.Member}}
	successor.CreationTimestamp = metav1.NewTime(time.Now().Add(-2 * updateGateTimeout))
	ready := successor.Status.Conditions
	successor.Status.Conditions = nil
	q.Status.Conditions = []metav1.Condition{{Type: conditionUpdating, Status: metav1.ConditionTrue,
		Reason: reasonReplacing, Message: fmt.Sprintf("member %s replaced by %s on %s", pred.Name, p.Member, p.DataPlane),
		LastTransitionTime: successor.CreationTimestamp}}
	r, remote := newGateTestReconciler(t, []client.Object{q}, []client.Object{pred, successor})
	r.updateGateTimeout = updateGateTimeout
	probe := &nonblockingProbe{fakeCluster: fakeCluster{members: []*etcdserverpb.Member{raft}}, leader: raft.ID}
	status := q.Status.DeepCopy()
	observe := func() error {
		return r.driveSuccessor(ctx, q, probe, remote, remote, &clientv3.MemberListResponse{Members: probe.members}, p, pred, status)
	}
	beforeWait := time.Now().Truncate(time.Second)
	err := observe()
	var wait *errGateWaiting
	if !errors.As(err, &wait) || wait.member != p.Member || wait.why != "the member's pod is not ready" {
		t.Fatalf("first post-flip observation: %v", err)
	}
	r.reportReplacementWait(ctx, q, err)
	prefix := replacementWaitPrefix(p.Member)
	c := requireGateCondition(t, r, q, conditionUpdating, reasonReplacing, prefix)
	anchor := c.LastTransitionTime
	if anchor.Before(&metav1.Time{Time: beforeWait}) {
		t.Fatalf("post-flip wait inherited an earlier timestamp: %s", anchor)
	}
	firstWhy := wait.why
	if err := remote.Get(ctx, client.ObjectKeyFromObject(successor), successor); err != nil {
		t.Fatal(err)
	}
	successor.Status.Conditions = ready
	if err := remote.Update(ctx, successor); err != nil {
		t.Fatal(err)
	}
	probe.leader = 0
	err = observe()
	if !errors.As(err, &wait) || wait.why == firstWhy {
		t.Fatalf("post-flip observation with a different unmet reason: %v", err)
	}
	r.reportReplacementWait(ctx, q, err)
	c = requireGateCondition(t, r, q, conditionUpdating, reasonReplacing, prefix)
	if c.Message != wait.Error() || !c.LastTransitionTime.Equal(&anchor) {
		t.Fatalf("changed reason did not preserve the wait timestamp %s: %+v", anchor, c)
	}
	c.LastTransitionTime = metav1.NewTime(time.Now().Add(-updateGateTimeout - time.Minute))
	if err := r.Status().Update(ctx, q); err != nil {
		t.Fatal(err)
	}
	err = observe()
	want := fmt.Sprintf("member %s did not become healthy on %s within %s: %s", p.Member, q.Spec.Image, updateGateTimeout, wait.why)
	if err == nil || errors.As(err, &wait) || !strings.Contains(err.Error(), want) {
		t.Fatalf("post-flip observation past deadline: got %v, want %q", err, want)
	}
	if err := remote.Get(ctx, client.ObjectKeyFromObject(pred), pred); err != nil {
		t.Fatalf("predecessor projection must remain until the successor passes its gate: %v", err)
	}
}

func TestNonblockingInPlaceDelete(t *testing.T) {
	for _, finalizer := range []bool{false, true} {
		t.Run(fmt.Sprintf("finalizer=%t", finalizer), func(t *testing.T) {
			ctx := t.Context()
			q := gateTestQuorum("delete-gate", 1)
			p, pred, _ := gateTestMember(q, 1)
			if finalizer {
				pred.Finalizers = []string{"test.example.com/retention"}
			}
			r, remote := newGateTestReconciler(t, []client.Object{q}, []client.Object{pred})
			hookCalls := 0
			r.afterInPlaceDelete = func(context.Context, string) error {
				hookCalls++
				return nil
			}
			const target = "quay.io/example/etcd:respinned"
			err := r.replaceMemberForPatch(ctx, q, remote, p.DataPlane, p.Member, target, nil)
			key := client.ObjectKeyFromObject(pred)
			var live memberv1alpha1.Member
			if finalizer {
				if !errors.Is(err, errInPlaceDeleteWaiting) || hookCalls != 0 {
					t.Fatalf("terminating predecessor: err=%v hookCalls=%d", err, hookCalls)
				}
				_, pending, err := parseInPlaceIntent(q)
				if err != nil || !pending {
					t.Fatalf("pending in-place intent: pending=%v err=%v", pending, err)
				}
				if err := remote.Get(ctx, key, &live); err != nil || live.UID != pred.UID || live.DeletionTimestamp.IsZero() {
					t.Fatalf("expected predecessor to be terminating: %+v, %v", live.ObjectMeta, err)
				}
				r.patchDeleteTimeout = time.Nanosecond
				stuck := func(err error) bool {
					return err != nil && strings.Contains(err.Error(), "its data-retention finalizer may be stuck")
				}
				if err := r.awaitMemberGone(ctx, remote, key); !stuck(err) {
					t.Fatalf("past delete deadline: %v", err)
				}
				if _, _, err := r.beforeResolution(ctx, q); !stuck(err) {
					t.Fatalf("past recovery deadline: %v", err)
				}
				live.Finalizers = nil
				if err := remote.Update(ctx, &live); err != nil {
					t.Fatal(err)
				}
				if proceed, _, err := r.beforeResolution(ctx, q); !proceed || err != nil {
					t.Fatalf("recovering after finalization: proceed=%v err=%v", proceed, err)
				}
				if hookCalls != 1 {
					t.Fatalf("recovery should call the post-delete hook once, got %d", hookCalls)
				}
			} else if err != nil || hookCalls != 1 {
				t.Fatalf("immediate delete: err=%v hookCalls=%d", err, hookCalls)
			}
			if err := remote.Get(ctx, key, &live); err != nil {
				t.Fatal(err)
			}
			if live.Spec.Image != target || live.Annotations[memberv1alpha1.AnnotationReplacedFrom] != string(pred.UID) || live.Spec.RetainData {
				t.Fatalf("successor did not inherit the predecessor's retained data: %+v", live)
			}
			if _, pending, err := parseInPlaceIntent(q); pending || err != nil {
				t.Fatalf("spent in-place intent: pending=%v err=%v", pending, err)
			}
		})
	}
}
