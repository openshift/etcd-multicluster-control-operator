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
	"sync"
	"testing"
	"time"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
)

// TestIsRetryableMembershipError pins the #31 classifier: only a
// cluster-health refusal is paced by the backoff; every other failure is
// reported at once.
func TestIsRetryableMembershipError(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "the etcd unhealthy sentinel", err: rpctypes.ErrGRPCUnhealthy, want: true},
		{name: "a wrapped rpc unhealthy", err: fmt.Errorf("adding learner q-a: %w",
			fmt.Errorf("rpc error: %w", rpctypes.ErrGRPCUnhealthy)), want: true},
		{name: "no leader", err: errors.New("etcdserver: no leader"), want: true},
		{name: "leader changed", err: errors.New("etcdserver: leader changed"), want: true},
		{name: "a stray unhealthy cluster", err: errors.New(
			"rpc error: code = Unavailable desc = etcdserver: unhealthy cluster"), want: true},
		{name: "call deadline", err: context.DeadlineExceeded, want: true},
		{name: "a bad peer URL is not paced", err: errors.New("peerURL exists"), want: false},
		{name: "connection refused is not a refusal to pace", err: errors.New(
			"connection refused"), want: false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := isRetryableMembershipError(c.err); got != c.want {
				t.Errorf("isRetryableMembershipError(%v) = %v, want %v", c.err, got, c.want)
			}
		})
	}
}

// TestMembershipBackoffLadder pins the #31 tracker: one step up the
// exponential ladder per consecutive failure, capped at the last rung, a
// success resets it, and the wait suppresses every attempt inside the
// window — the bounded retry rate the whole change is about.
func TestMembershipBackoffLadder(t *testing.T) {
	now := time.Now()
	ladder := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}
	b := membershipBackoff{now: func() time.Time { return now }, ladder: ladder}
	const key = "default/q"

	if wait := b.remaining(key); wait != 0 {
		t.Fatalf("a quorum with no failure owes no wait, got %s", wait)
	}
	for i, want := range ladder {
		if delay := b.recordFailure(key); delay != want {
			t.Fatalf("failure %d scheduled %s, want %s", i+1, delay, want)
		}
		if wait := b.remaining(key); wait != want {
			t.Fatalf("within the window after failure %d, remaining = %s, want %s", i+1, wait, want)
		}
	}
	// The cap: further failures hold the last rung.
	if delay := b.recordFailure(key); delay != ladder[len(ladder)-1] {
		t.Fatalf("beyond the ladder the delay is %s, want the %s cap", delay, ladder[len(ladder)-1])
	}

	// The wait elapses: completion is prompt, the next pass owes nothing.
	now = now.Add(ladder[len(ladder)-1])
	if wait := b.remaining(key); wait != 0 {
		t.Fatalf("after the window elapsed the quorum must be retryable at once, got %s", wait)
	}

	// A success resets the ladder: the next outage starts from rung one.
	now = now.Add(time.Hour)
	b.reset(key)
	if wait := b.remaining(key); wait != 0 {
		t.Fatalf("a reset quorum owes no wait, got %s", wait)
	}
	if delay := b.recordFailure(key); delay != ladder[0] {
		t.Fatalf("after a reset the first failure schedules %s, want %s", delay, ladder[0])
	}

	// Quorums are independent.
	if wait := b.remaining("other/q"); wait != 0 {
		t.Fatalf("an untouched quorum owes no wait, got %s", wait)
	}
}

// TestMembershipBackoffConcurrent hammer-strokes the tracker from many
// goroutines the way --max-concurrent-reconciles shares it across quorums:
// the mutex must hold under -race (make test-race).
func TestMembershipBackoffConcurrent(t *testing.T) {
	now := time.Now()
	var mu sync.Mutex
	b := membershipBackoff{now: func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}}
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			key := fmt.Sprintf("ns/q-%d", w%3)
			for range 200 {
				b.recordFailure(key)
				if r := b.remaining(key); r < 0 || r > 30*time.Second {
					t.Errorf("remaining = %s, want within [0, 30s]", r)
				}
				if w%2 == 0 {
					b.reset(key)
				}
			}
		})
	}
	wg.Wait()
}

// unhealthyProbe answers MemberList from the bare fake but refuses
// MemberAddAsLearner with etcd's own unhealthy sentinel.
type unhealthyProbe struct {
	fakeCluster
	addErr error
}

func (f *unhealthyProbe) MemberAddAsLearner(context.Context, []string) (*clientv3.MemberAddResponse, error) {
	return nil, f.addErr
}

// growMember's learner registration refuses to surface an unhealthy-cluster
// refusal as a plain error: it carries errMembershipBackoff so the drift
// section paces the retry instead of erroring out (#31).
func TestGrowMemberWrapsUnhealthyRefusal(t *testing.T) {
	probe := &unhealthyProbe{fakeCluster: fakeCluster{members: []*etcdserverpb.Member{
		{ID: 1, Name: memberName("bo", fixtureDP1) + memberSuffixA, PeerURLs: []string{"https://10.0.0.1:2380"}},
	}}, addErr: rpctypes.ErrGRPCUnhealthy}

	r := &EtcdClusterReconciler{}
	p := memberPlacement{
		Quorum: "bo", Member: memberName("bo", fixtureDP4) + memberSuffixA, DataPlane: fixtureDP4,
		NodeName: "n1", NodeIP: "10.0.0.4", ObservedPodIP: "10.244.0.4",
		ClientNodePort: 30001, PeerNodePort: 30002,
	}
	// A legacy quorum with an applied state: the destination-enforcement
	// gate (#15) passes a legacy joiner untouched, so the spec observes the
	// learner registration's own refusal — the wrapping this test is about.
	quorum := &etcdclusterv1alpha1.EtcdCluster{}
	quorum.Status.AppliedImage = "img"
	quorum.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionLegacy
	ml := &clientv3.MemberListResponse{Members: probe.members}
	err := r.growMember(context.Background(), quorum, probe, &p, 0, ml)
	if !errors.Is(err, errMembershipBackoff) {
		t.Fatalf("growMember error = %v, want it marked errMembershipBackoff", err)
	}
	if !isRetryableMembershipError(err) {
		t.Fatalf("growMember error = %v, want the unhealthy refusal underneath", err)
	}
}

// TestHoldMembershipBackoffWritesOnce pins the no-oscillation half of #31
// (Defect C): while the backoff waits, the Scaling condition holds
// True/AwaitingHealthyQuorum and the hold does not write status again —
// each redundant write would bump the resourceVersion and re-enqueue the
// watch, exactly the storm the backoff stops. Writes are observed as
// resourceVersion bumps on the server's copy.
func TestHoldMembershipBackoffWritesOnce(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := etcdclusterv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	k8s := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&etcdclusterv1alpha1.EtcdCluster{}).Build()
	q := &etcdclusterv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{Name: "q", Namespace: fixtureNamespace}}
	if err := k8s.Create(context.Background(), q); err != nil {
		t.Fatal(err)
	}
	r := &EtcdClusterReconciler{Client: k8s, APIReader: k8s}
	serverRV := func() string {
		var live etcdclusterv1alpha1.EtcdCluster
		if err := k8s.Get(context.Background(), client.ObjectKeyFromObject(q), &live); err != nil {
			t.Fatal(err)
		}
		return live.ResourceVersion
	}

	// First hold: one status write carrying the hold reason.
	before := serverRV()
	holdMembershipBackoff(context.Background(), r, q, 10*time.Second)
	afterFirst := serverRV()
	if afterFirst == before {
		t.Fatal("the first hold must write status once")
	}
	cond := findCondition(q, conditionScaling)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != reasonAwaitingHealthyQuorum {
		t.Fatalf("Scaling = %+v, want True/AwaitingHealthyQuorum", cond)
	}

	// Every further hold inside the same wait: no write at all — the
	// server's resourceVersion does not move.
	for range 3 {
		holdMembershipBackoff(context.Background(), r, q, 5*time.Second)
	}
	if got := serverRV(); got != afterFirst {
		t.Fatalf("repeated holds bumped the resourceVersion %s -> %s; the hold must write exactly once",
			afterFirst, got)
	}

	// A hold reached from a DIFFERENT Scaling state (a fresh mutation
	// attempt that was just refused) writes once to move to the hold.
	for i := range q.Status.Conditions {
		q.Status.Conditions[i].Reason = "Scaling"
	}
	holdMembershipBackoff(context.Background(), r, q, 4*time.Second)
	if got := serverRV(); got == afterFirst {
		t.Fatal("a hold entered from another Scaling state must write exactly once more")
	}
	if cond := findCondition(q, conditionScaling); cond.Reason != reasonAwaitingHealthyQuorum {
		t.Fatalf("Scaling reason = %q, want AwaitingHealthyQuorum", cond.Reason)
	}
}

func findCondition(q *etcdclusterv1alpha1.EtcdCluster, t string) *metav1.Condition {
	for i := range q.Status.Conditions {
		if q.Status.Conditions[i].Type == t {
			return &q.Status.Conditions[i]
		}
	}
	return nil
}

// TestAutoReplaceModeResolution pins OD-1's precedence for #24: the
// per-quorum spec.autoReplace wins over the operator's
// --auto-replace-mode, and an empty everything resolves Enabled.
func TestAutoReplaceModeResolution(t *testing.T) {
	q := &etcdclusterv1alpha1.EtcdCluster{Spec: etcdclusterv1alpha1.EtcdClusterSpec{AutoReplace: etcdclusterv1alpha1.AutoReplaceSuggestOnly}}
	r := &EtcdClusterReconciler{AutoReplaceMode: etcdclusterv1alpha1.AutoReplaceDisabled}
	if got := r.autoReplaceMode(q); got != etcdclusterv1alpha1.AutoReplaceSuggestOnly {
		t.Errorf("spec.autoReplace = %q, want the spec to win", got)
	}
	q.Spec.AutoReplace = ""
	if got := r.autoReplaceMode(q); got != etcdclusterv1alpha1.AutoReplaceDisabled {
		t.Errorf("no spec override = %q, want the operator flag", got)
	}
	r.AutoReplaceMode = ""
	if got := r.autoReplaceMode(q); got != etcdclusterv1alpha1.AutoReplaceEnabled {
		t.Errorf("no spec and no flag = %q, want the Enabled default", got)
	}
	if got := (&EtcdClusterReconciler{}).hostPathDebounce(); got != DefaultAutoReplaceHostPathDebounce {
		t.Errorf("hostPathDebounce() = %s, want the default", got)
	}
	if got := (&EtcdClusterReconciler{}).pvcDebounce(); got != DefaultAutoReplacePVCDebounce {
		t.Errorf("pvcDebounce() = %s, want the default", got)
	}
}
