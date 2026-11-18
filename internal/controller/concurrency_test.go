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
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/awsnlb"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/endpointalloc"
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
	}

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
			index, l, ok := nlb.ListenerOf(n)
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
