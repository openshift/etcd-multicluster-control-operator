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
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	crcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awsnlb"
	"github.com/openshift/etcd-multicluster-control-operator/internal/endpointalloc"
	"github.com/openshift/etcd-multicluster-control-operator/internal/fleet"
)

// TestConcurrencyOptions pins how --max-concurrent-reconciles reaches the
// controller: the worker count is passed through, and an unset value keeps
// controller-runtime's own default of one worker.
func TestConcurrencyOptions(t *testing.T) {
	if got := (&EtcdClusterReconciler{}).controllerOptions().MaxConcurrentReconciles; got != 0 {
		t.Errorf("unset MaxConcurrentReconciles = %d, want 0 (controller-runtime defaults it to 1)", got)
	}
	r := &EtcdClusterReconciler{MaxConcurrentReconciles: DefaultMaxConcurrentReconciles}
	if got := r.controllerOptions().MaxConcurrentReconciles; got != 8 {
		t.Errorf("MaxConcurrentReconciles = %d, want 8", got)
	}
}

// slowNLB widens the window in which workers overlap: every AWS call that
// changes or reads the pool takes a moment, as it does against the real API.
// Without it the fake answers so fast that unsynchronised workers rarely
// interleave, and a missing lock would go unnoticed.
type slowNLB struct{ awsnlb.Client }

const slowNLBDelay = 2 * time.Millisecond

func (s slowNLB) DescribePool(ctx context.Context, cfg awsnlb.Config) (awsnlb.Pool, error) {
	time.Sleep(slowNLBDelay)
	return s.Client.DescribePool(ctx, cfg)
}

func (s slowNLB) EnsureLoadBalancerAt(ctx context.Context, cfg awsnlb.Config, index int) (awsnlb.LoadBalancer, error) {
	time.Sleep(slowNLBDelay)
	return s.Client.EnsureLoadBalancerAt(ctx, cfg, index)
}

func (s slowNLB) EnsureTargetGroup(ctx context.Context, cfg awsnlb.Config, quorum string, port int32) (string, error) {
	time.Sleep(slowNLBDelay)
	return s.Client.EnsureTargetGroup(ctx, cfg, quorum, port)
}

func (s slowNLB) EnsureListener(ctx context.Context, cfg awsnlb.Config, lbARN, quorum string, port int32, tgARN string) (string, error) {
	time.Sleep(slowNLBDelay)
	return s.Client.EnsureListener(ctx, cfg, lbARN, quorum, port, tgARN)
}

// TestConcurrencyPlacement selects the founding slot of twelve fresh
// 1-member quorums from eight goroutines against ONE reconciler and four
// zoned planes, the way the manager's workers hand EtcdClusters out with
// --max-concurrent-reconciles. The placement mutex serialises every
// selection against freshly re-read fleet state (#53, ADR-0048), so the
// twelve admissions spread 3/3/3/3 across the planes and 4/4/4 across
// the zones instead of every worker reading the same empty load and
// stacking onto dp1. A second concurrent pass is the steady state: it
// must move nothing. Run under the race detector (make test-race) for
// the unsynchronised reads and writes themselves.
func TestConcurrencyPlacement(t *testing.T) {
	const (
		quorums = 12
		workers = 8
		planes  = 4
	)
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := etcdclusterv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	zones := []string{zoneAName, zoneBName, zoneCName}
	objects := make([]client.Object, 0, planes+quorums)
	for p := range planes {
		dpZones := make([]etcdclusterv1alpha1.DataplaneZone, 0, len(zones))
		for i, z := range zones {
			zero := int32(0)
			dpZones = append(dpZones, etcdclusterv1alpha1.DataplaneZone{
				ID: fmt.Sprintf("use2-az%d", i+1), Name: z, Members: &zero,
			})
		}
		zero := int32(0)
		objects = append(objects, &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("dp%d", p+1)},
			Status: etcdclusterv1alpha1.DataplaneStatus{
				Conditions: []metav1.Condition{{
					Type: etcdclusterv1alpha1.ConditionDataplaneReady, Status: metav1.ConditionTrue, Reason: "ConcReady",
				}},
				Members: &zero,
				Zones:   dpZones,
			},
		})
	}
	names := make([]string, quorums)
	for i := range names {
		names[i] = fmt.Sprintf("conc-pl-%02d", i)
		objects = append(objects, &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: names[i], Namespace: fixtureNamespace},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members:          1,
				Image:            fixtureImage,
				DeliveredVersion: fixtureDeliveredVersion,
				Endpoint:         etcdclusterv1alpha1.EndpointSpec{Host: "placement-vip.quorum.local"},
			},
		})
	}
	k8s := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).
		WithStatusSubresource(&etcdclusterv1alpha1.EtcdCluster{}, &etcdclusterv1alpha1.Dataplane{}).Build()
	r := &EtcdClusterReconciler{
		Client:    k8s,
		APIReader: k8s,
		Scheme:    scheme,
		Recorder:  record.NewFakeRecorder(10 * quorums),
	}

	// selectAll drives every quorum's placement selection from the
	// workers, the way the workqueue would hand them out.
	selectAll := func() {
		queue := make(chan string, quorums)
		for _, n := range names {
			queue <- n
		}
		close(queue)
		var wg sync.WaitGroup
		for range workers {
			wg.Go(func() {
				for name := range queue {
					var q etcdclusterv1alpha1.EtcdCluster
					key := client.ObjectKey{Namespace: fixtureNamespace, Name: name}
					if err := k8s.Get(context.Background(), key, &q); err != nil {
						t.Errorf("%s: %v", name, err)
						continue
					}
					if _, _, err := r.selectPlacement(context.Background(), &q); err != nil {
						t.Errorf("%s: %v", name, err)
					}
				}
			})
		}
		wg.Wait()
	}

	// slots reads every quorum's persisted target and asserts the spread:
	// 3 members per plane, 4 per zone, one per (plane, zone) cell.
	slots := func(when string) map[string]string {
		t.Helper()
		perPlane, perZone, cells := map[string]int{}, map[string]int{}, map[string]bool{}
		byQuorum := map[string]string{}
		for _, n := range names {
			var live etcdclusterv1alpha1.EtcdCluster
			key := client.ObjectKey{Namespace: fixtureNamespace, Name: n}
			if err := k8s.Get(context.Background(), key, &live); err != nil {
				t.Fatal(err)
			}
			if len(live.Status.Placement.Target) != 1 {
				t.Fatalf("%s: %s has %d target entries, want exactly 1", when, n, len(live.Status.Placement.Target))
			}
			pm := live.Status.Placement.Target[0]
			if !strings.HasPrefix(pm.Member, n+"-"+pm.Name+"-") {
				t.Fatalf("%s: %s minted member %q", when, n, pm.Member)
			}
			perPlane[pm.Name]++
			perZone[pm.Zone]++
			cells[pm.Name+"/"+pm.Zone] = true
			byQuorum[n] = pm.Name + "/" + pm.Zone
		}
		for p := range planes {
			if got := perPlane[fmt.Sprintf("dp%d", p+1)]; got != quorums/planes {
				t.Fatalf("%s: plane dp%d holds %d members, want %d", when, p+1, got, quorums/planes)
			}
		}
		for _, z := range zones {
			if got := perZone[z]; got != quorums/len(zones) {
				t.Fatalf("%s: zone %s holds %d members, want %d", when, z, got, quorums/len(zones))
			}
		}
		if len(cells) != quorums {
			t.Fatalf("%s: %d distinct (plane, zone) cells, want %d", when, len(cells), quorums)
		}
		return byQuorum
	}

	selectAll()
	first := slots("first pass")

	// A second concurrent pass is the steady state: it must move nothing.
	selectAll()
	second := slots("second pass")
	for n, slot := range first {
		if second[n] != slot {
			t.Errorf("%s moved from %s to %s on a steady pass", n, slot, second[n])
		}
	}
}

// TestConcurrencyAWSNLBPool reconciles twelve aws-nlb quorums from six
// goroutines against ONE reconciler, so the workers share one pool cache and
// one multi-NLB FakeClient, as the manager's workers do with
// --max-concurrent-reconciles. Five ports per NLB: twelve quorums need exactly
// three NLBs, and every (NLB, port) must belong to one quorum only.
//
// The FIRST pass must already be clean. A worker that picked a slot another
// worker was creating gets ListenerConflict, which the endpoint step reports
// as a condition and a retry heals; asserting only the end state would let
// that retry hide a missing pool lock. Run under the race detector
// (make test-race) for the unsynchronised reads and writes themselves.
func TestConcurrencyAWSNLBPool(t *testing.T) {
	const (
		quorums = 12
		workers = 6
		perNLB  = 5
	)
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := etcdclusterv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	names := make([]string, quorums)
	objects := make([]client.Object, quorums)
	for i := range names {
		names[i] = fmt.Sprintf("conc-%02d", i)
		objects[i] = &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: names[i], Namespace: fixtureNamespace},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members:          1,
				Image:            fixtureImage,
				DeliveredVersion: fixtureDeliveredVersion,
				Endpoint:         etcdclusterv1alpha1.EndpointSpec{Provider: etcdclusterv1alpha1.EndpointProviderAWSNLB},
			},
		}
	}
	k8s := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).
		WithStatusSubresource(&etcdclusterv1alpha1.EtcdCluster{}).Build()

	nlb := awsnlb.NewFakeClient()
	nlb.MaxListeners = perNLB
	r := &EtcdClusterReconciler{
		Client:     k8s,
		Scheme:     scheme,
		AWSNLB:     testAWSNLBConfig(),
		NLBClient:  slowNLB{nlb},
		PortRange:  endpointalloc.PortRange{First: 2379, Last: 2379 + perNLB - 1},
		MaxNLBPool: 10,
		Recorder:   record.NewFakeRecorder(10 * quorums),
		// A plain test has no envtest cluster to read a UID from; every
		// fleet-global name is derived from this identity, so the fake pool
		// below looks the same string up (#54, ADR-0049).
		ClusterID: testClusterID,
	}

	// fleetID is the identity the operator derives for a quorum in this test.
	fleetID := func(name string) string { return fleet.Identity(testClusterID, fixtureNamespace, name) }

	// reconcileAll drives every quorum through the endpoint step from the
	// workers, the way the workqueue would hand them out.
	reconcileAll := func() {
		queue := make(chan string, quorums)
		for _, n := range names {
			queue <- n
		}
		close(queue)
		var wg sync.WaitGroup
		for range workers {
			wg.Go(func() {
				for name := range queue {
					key := client.ObjectKey{Namespace: fixtureNamespace, Name: name}
					// Whatever the pass does past the endpoint step needs planes
					// the fixture does not have; the pool assertions below are
					// the test, so only a failure to reach them matters here.
					_, _ = r.Reconcile(context.Background(), reconcile.Request{NamespacedName: key})
				}
			})
		}
		wg.Wait()
	}

	assertPool := func(when string) map[string]string {
		t.Helper()
		if got := nlb.LBIndexes(); len(got) != 3 || got[0] != 0 || got[1] != 1 || got[2] != 2 {
			t.Fatalf("%s: NLBs = %v, want exactly [0 1 2]", when, got)
		}
		slots := map[string]string{} // "index:port" -> quorum
		byQuorum := map[string]string{}
		for _, n := range names {
			index, l, ok := nlb.ListenerOf(fleetID(n))
			if !ok {
				t.Fatalf("%s: %s has no listener", when, n)
			}
			slot := fmt.Sprintf("%d:%d", index, l.Port)
			if other, dup := slots[slot]; dup {
				t.Fatalf("%s: %s and %s were both given slot %s", when, other, n, slot)
			}
			slots[slot] = n
			byQuorum[n] = slot

			var live etcdclusterv1alpha1.EtcdCluster
			if err := k8s.Get(context.Background(), client.ObjectKey{Namespace: fixtureNamespace, Name: n}, &live); err != nil {
				t.Fatal(err)
			}
			if want := fmt.Sprintf("https://%s:%d", nlb.DNSName(index), l.Port); live.Status.Endpoint != want {
				t.Fatalf("%s: %s publishes %q, want %q (its own listener)", when, n, live.Status.Endpoint, want)
			}
		}
		for i, want := range []int{perNLB, perNLB, quorums - 2*perNLB} {
			if got := len(nlb.ListenerPorts(i)); got != want {
				t.Fatalf("%s: NLB %d holds %d listeners, want %d", when, i, got, want)
			}
		}
		return byQuorum
	}

	// pass is the endpoint step's verdict on every quorum after one pass.
	assertClean := func(when string) {
		t.Helper()
		for _, n := range names {
			var live etcdclusterv1alpha1.EtcdCluster
			if err := k8s.Get(context.Background(), client.ObjectKey{Namespace: fixtureNamespace, Name: n}, &live); err != nil {
				t.Fatal(err)
			}
			cond := meta.FindStatusCondition(live.Status.Conditions, etcdclusterv1alpha1.ConditionEndpointReady)
			if cond == nil || live.Status.Endpoint == "" || cond.Reason == reasonProviderError || cond.Reason == reasonPoolExhausted {
				t.Fatalf("%s: %s endpoint %q, EndpointReady %+v; want a published endpoint and no provider error",
					when, n, live.Status.Endpoint, cond)
			}
		}
	}

	reconcileAll()
	assertClean("first pass")
	first := assertPool("first pass")

	// A second concurrent pass is the steady state: it must move nothing.
	reconcileAll()
	second := assertPool("second pass")
	for n, slot := range first {
		if second[n] != slot {
			t.Errorf("%s moved from %s to %s on a steady pass", n, slot, second[n])
		}
	}
}

// TestConcurrencyDataplaneCacheBuildOutsideLock proves that one plane's
// kubeconfig client construction does not hold dataplaneCache.mu: while the
// first build is blocked, a second plane must still reach its own build and
// return. Before #58 the second call waited on the cache mutex.
func TestConcurrencyDataplaneCacheBuildOutsideLock(t *testing.T) {
	firstSecret, firstDP := kubeconfigPlane("plane-a")
	secondSecret, secondDP := kubeconfigPlane("plane-b")
	local := fake.NewClientBuilder().WithObjects(firstSecret, secondSecret).Build()
	cache := newDataplaneCache("", "")

	firstBuildStarted := make(chan struct{})
	releaseBuild := make(chan struct{})
	var releaseOnce sync.Once
	unblockBuild := func() { releaseOnce.Do(func() { close(releaseBuild) }) }
	defer unblockBuild()

	var builds atomic.Int32
	cache.buildKubeconfig = func(*rest.Config) (client.Client, error) {
		if builds.Add(1) == 1 {
			close(firstBuildStarted)
			<-releaseBuild
		}
		return fake.NewClientBuilder().Build(), nil
	}

	firstDone := make(chan error, 1)
	go func() {
		_, err := cache.dpClient(context.Background(), local, firstDP)
		firstDone <- err
	}()
	select {
	case <-firstBuildStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("first kubeconfig build did not start")
	}

	secondDone := make(chan error, 1)
	go func() {
		_, err := cache.dpClient(context.Background(), local, secondDP)
		secondDone <- err
	}()
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("second dpClient() error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second plane's client build blocked behind the first plane's build")
	}

	unblockBuild()
	if err := <-firstDone; err != nil {
		t.Fatalf("first dpClient() error: %v", err)
	}
	if got := builds.Load(); got != 2 {
		t.Fatalf("client builds = %d, want 2 (both planes must reach the builder)", got)
	}
}

// TestConcurrencyDataplaneCacheSamePlaneMiss proves the compare-and-insert
// half of #58: two reconciles of the SAME Dataplane and Secret version can
// both miss the unlocked fast path and build concurrently, but both callers
// must return the one client that lands in the cache. Removing the second
// locked compare makes this test return two different clients.
func TestConcurrencyDataplaneCacheSamePlaneMiss(t *testing.T) {
	secret, dp := kubeconfigPlane("plane-a")
	local := fake.NewClientBuilder().WithObjects(secret).Build()
	cache := newDataplaneCache("", "")

	bothBuildsStarted := make(chan struct{})
	releaseBuilds := make(chan struct{})
	var releaseOnce sync.Once
	unblockBuilds := func() { releaseOnce.Do(func() { close(releaseBuilds) }) }
	defer unblockBuilds()

	var builds atomic.Int32
	cache.buildKubeconfig = func(*rest.Config) (client.Client, error) {
		if builds.Add(1) == 2 {
			close(bothBuildsStarted)
		}
		<-releaseBuilds
		return fake.NewClientBuilder().Build(), nil
	}

	type result struct {
		client client.Client
		err    error
	}
	results := make(chan result, 2)
	for range 2 {
		go func() {
			got, err := cache.dpClient(context.Background(), local, dp)
			results <- result{client: got, err: err}
		}()
	}

	select {
	case <-bothBuildsStarted:
	case <-time.After(5 * time.Second):
		unblockBuilds()
		t.Fatal("same-plane concurrent misses did not both reach the builder")
	}
	unblockBuilds()

	first, second := <-results, <-results
	if first.err != nil {
		t.Fatalf("first dpClient() error: %v", first.err)
	}
	if second.err != nil {
		t.Fatalf("second dpClient() error: %v", second.err)
	}
	if first.client != second.client {
		t.Fatal("same-plane concurrent misses returned different clients; the compare-and-insert did not share one")
	}
	if got := builds.Load(); got != 2 {
		t.Fatalf("client builds = %d, want 2 (both misses must reach the builder)", got)
	}

	cache.mu.Lock()
	cached := cache.clients[dp.Name]
	cache.mu.Unlock()
	if cached.client != first.client {
		t.Fatal("cache does not hold the client returned to both callers")
	}
}

// TestConcurrencyLearnerGates fills controller-runtime's eight workers with
// stalled promotions before queuing a healthy quorum. The fake RPC barrier
// makes the overlap deterministic. All eight learners remain unpromoted.
func TestConcurrencyLearnerGates(t *testing.T) {
	entered := make(chan string, gateWorkers)
	release := make(chan struct{})
	var hubObjects, planeObjects []client.Object
	placements := map[string][]memberPlacement{}
	probes := map[string]*nonblockingProbe{}
	quorums := make([]*etcdclusterv1alpha1.EtcdCluster, 0, gateWorkers+1)
	for i := range gateWorkers + 1 {
		name, size := healthyGateQuorum, int32(1)
		waiting := i < gateWorkers
		if waiting {
			name, size = fmt.Sprintf("gate-wait-%d", i), 3
		}
		q := gateTestQuorum(name, size)
		quorums = append(quorums, q)
		hubObjects = append(hubObjects, q)
		probe := &nonblockingProbe{leader: 1}
		probes[name] = probe
		for j := 1; j <= int(size); j++ {
			p, m, raft := gateTestMember(q, j)
			placements[name] = append(placements[name], p)
			planeObjects = append(planeObjects, m)
			if j < 3 {
				probe.members = append(probe.members, raft)
			}
			if j == 2 {
				raft.IsLearner = true
				hubObjects = append(hubObjects, gateTestSecrets(q, m.Name)...)
			}
		}
		if waiting {
			probe.promoteErr = errors.New("learner is still catching up")
			probe.promoting = gateRPCBarrier(name, entered, release)
		}
	}
	r, _ := newGateTestReconciler(t, hubObjects, planeObjects)
	r.scaleGateInterval = time.Minute
	r.buildMembershipProbe = func(_ context.Context, q *etcdclusterv1alpha1.EtcdCluster, _ []memberPlacement) (quorumProbe, error) {
		return probes[q.Name], nil
	}
	r.buildQuorumProbe = func(_ context.Context, q *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
		return probes[q.Name], nil
	}
	runConcurrencyGates(t, r, "learner", quorums, entered, release, r.scaleGateInterval,
		func(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) (reconcile.Result, error) {
			ps := placements[q.Name]
			handled, res, changed, err := r.reconcileMembershipPhase(ctx, q, ps)
			if err != nil || handled {
				return res, err
			}
			health := r.observeHealth(ctx, q, ps)
			return r.reconcilePostHealth(ctx, q, ps, &health, false, false, changed)
		})
	for _, q := range quorums[:gateWorkers] {
		var live etcdclusterv1alpha1.EtcdCluster
		if err := r.Get(t.Context(), client.ObjectKeyFromObject(q), &live); err != nil {
			t.Fatal(err)
		}
		probe := probes[q.Name]
		if !meta.IsStatusConditionTrue(live.Status.Conditions, conditionScaling) ||
			probe.promotes != 1 || probe.adds != 0 || !probe.members[1].IsLearner {
			t.Fatalf("%s did not stay at its learner gate: conditions=%+v probe=%+v", q.Name, live.Status.Conditions, probe)
		}
	}
}

// TestConcurrencyReplacementGates queues a healthy quorum while every worker
// is observing an unmet replacement health gate.
func TestConcurrencyReplacementGates(t *testing.T) {
	entered := make(chan string, gateWorkers)
	release := make(chan struct{})
	hubObjects := make([]client.Object, 0, gateWorkers+1)
	planeObjects := make([]client.Object, 0, gateWorkers+1)
	placements := map[string][]memberPlacement{}
	probes := map[string]*nonblockingProbe{}
	quorums := make([]*etcdclusterv1alpha1.EtcdCluster, 0, gateWorkers+1)
	for i := range gateWorkers + 1 {
		name := healthyGateQuorum
		if i < gateWorkers {
			name = fmt.Sprintf("replace-wait-%d", i)
		}
		q := gateTestQuorum(name, 1)
		p, m, raft := gateTestMember(q, 1)
		quorums = append(quorums, q)
		hubObjects = append(hubObjects, q)
		planeObjects = append(planeObjects, m)
		placements[name] = []memberPlacement{p}
		probe := &nonblockingProbe{fakeCluster: fakeCluster{members: []*etcdserverpb.Member{raft}}, leader: raft.ID}
		if i < gateWorkers {
			probe.leader = 0
			probe.observingStatus = gateRPCBarrier(name, entered, release)
		}
		probes[name] = probe
	}
	r, _ := newGateTestReconciler(t, hubObjects, planeObjects)
	r.updateGateInterval = time.Minute
	r.buildQuorumProbe = func(_ context.Context, q *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
		return probes[q.Name], nil
	}
	runConcurrencyGates(t, r, "replacement", quorums, entered, release, r.updateGateInterval,
		func(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) (reconcile.Result, error) {
			ps := placements[q.Name]
			if q.Name == healthyGateQuorum {
				health := r.observeHealth(ctx, q, ps)
				return r.reconcilePostHealth(ctx, q, ps, &health, false, false, false)
			}
			done, err := r.rollReplaceOn(ctx, q, probes[q.Name], ps, q.Status.DeepCopy())
			if done || err == nil {
				return reconcile.Result{}, fmt.Errorf("replacement gate passed without a leader: done=%t, err=%v", done, err)
			}
			if delay := r.reportReplacementWait(ctx, q, err); delay > 0 {
				return reconcile.Result{RequeueAfter: delay}, nil
			}
			return reconcile.Result{}, err
		})
	for _, q := range quorums[:gateWorkers] {
		requireGateCondition(t, r, q, conditionUpdating, reasonReplacing, replacementWaitPrefix(placements[q.Name][0].Member))
		if got := probes[q.Name].lists; got != 3 {
			t.Errorf("%s made %d member listings, want 3 for one replacement gate observation", q.Name, got)
		}
	}
}

const (
	gateWorkers       = 8
	healthyGateQuorum = "gate-healthy"
)

func gateRPCBarrier(name string, entered chan<- string, release <-chan struct{}) func(context.Context) {
	return func(ctx context.Context) {
		select {
		case entered <- name:
		case <-ctx.Done():
			return
		}
		select {
		case <-release:
		case <-ctx.Done():
		}
	}
}

func runConcurrencyGates(t *testing.T, r *EtcdClusterReconciler, gate string, quorums []*etcdclusterv1alpha1.EtcdCluster,
	entered <-chan string, release chan struct{}, interval time.Duration,
	step func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (reconcile.Result, error)) {

	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	r.MaxConcurrentReconciles = gateWorkers

	type completion struct {
		name string
		res  reconcile.Result
		err  error
	}
	completed := make(chan completion, len(quorums))
	options := r.controllerOptions()
	options.SkipNameValidation = new(true)
	options.RecoverPanic = new(false)
	options.Reconciler = reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
		var q etcdclusterv1alpha1.EtcdCluster
		err := r.Get(ctx, req.NamespacedName, &q)
		var res reconcile.Result
		if err == nil {
			res, err = step(ctx, &q)
		}
		completed <- completion{name: req.Name, res: res, err: err}
		return res, err
	})
	ctrl, err := crcontroller.NewUnmanaged("concurrency-"+gate+"-gates", options)
	if err != nil {
		t.Fatal(err)
	}
	events := make(chan event.GenericEvent, len(quorums))
	if err := ctrl.Watch(source.Channel(events, &handler.EnqueueRequestForObject{})); err != nil {
		t.Fatal(err)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- ctrl.Start(ctx) }()
	defer func() {
		cancel()
		select {
		case err := <-stopped:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(time.Second):
			t.Error("controller did not shut down")
		}
	}()

	for _, q := range quorums[:gateWorkers] {
		events <- event.GenericEvent{Object: q}
	}
	started := map[string]bool{}
	for range gateWorkers {
		select {
		case name := <-entered:
			if started[name] {
				t.Fatalf("%s reached its %s gate twice before all workers entered", name, gate)
			}
			started[name] = true
		case got := <-completed:
			t.Fatalf("pass returned before all workers reached the %s gate: %+v", gate, got)
		case <-ctx.Done():
			t.Fatalf("only %d workers reached their %s gate", len(started), gate)
		}
	}
	healthy := quorums[gateWorkers]
	events <- event.GenericEvent{Object: healthy}
	close(release)

	finished := map[string]bool{}
	for range quorums {
		select {
		case got := <-completed:
			finished[got.name] = true
			want := interval
			if got.name == healthy.Name {
				want = requeueSteady
			}
			if got.err != nil || got.res.RequeueAfter != want {
				t.Fatalf("%s: got %+v (err=%v), want requeue after %s", got.name, got.res, got.err, want)
			}
		case <-ctx.Done():
			t.Fatalf("passes finished before the %s requeue: %v", gate, finished)
		}
	}
	var live etcdclusterv1alpha1.EtcdCluster
	if err := r.Get(ctx, client.ObjectKeyFromObject(healthy), &live); err != nil {
		t.Fatal(err)
	}
	if !meta.IsStatusConditionTrue(live.Status.Conditions, conditionQuorumHealthy) {
		t.Fatalf("healthy quorum failed to converge: %+v", live.Status.Conditions)
	}
}
