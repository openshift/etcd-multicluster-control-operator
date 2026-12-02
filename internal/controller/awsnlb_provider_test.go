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
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/awsnlb"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/endpointalloc"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/fleet"
)

func testAWSNLBConfig() *awsnlb.Config {
	return &awsnlb.Config{
		Region:           "us-east-1",
		LoadBalancerName: "eqo-vip",
		VPCID:            "vpc-123",
		SubnetIDs:        []string{"subnet-a", "subnet-b"},
	}
}

// poolRange is three slots per NLB: seven quorums need three pool members.
var poolRange = endpointalloc.PortRange{First: 2379, Last: 2381}

var _ = Describe("EtcdCluster aws-nlb pool", func() {
	ctx := context.Background()
	const namespace = "default"

	createAWSQuorum := func(name string) *etcdclusterv1alpha1.EtcdCluster {
		q := &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members:          1,
				Image:            fixtureImage,
				DeliveredVersion: fixtureDeliveredVersion,
				Endpoint:         etcdclusterv1alpha1.EndpointSpec{Provider: etcdclusterv1alpha1.EndpointProviderAWSNLB},
			},
		}
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		DeferCleanup(func() {
			var live etcdclusterv1alpha1.EtcdCluster
			if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live); err == nil {
				live.Finalizers = nil
				_ = k8sClient.Update(ctx, &live)
				_ = k8sClient.Delete(ctx, &live)
			}
		})
		return q
	}

	newReconciler := func(fake *awsnlb.FakeClient) *EtcdClusterReconciler {
		return &EtcdClusterReconciler{
			Client:     k8sClient,
			Scheme:     k8sClient.Scheme(),
			AWSNLB:     testAWSNLBConfig(),
			NLBClient:  fake,
			PortRange:  poolRange,
			MaxNLBPool: 10,
			Recorder:   record.NewFakeRecorder(100),
		}
	}

	reconcileQuorum := func(r *EtcdClusterReconciler, q *etcdclusterv1alpha1.EtcdCluster) {
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(q)})
		Expect(err).NotTo(HaveOccurred())
	}

	live := func(name string) etcdclusterv1alpha1.EtcdCluster {
		var l etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &l)).To(Succeed())
		return l
	}

	endpointReady := func(name string) *metav1.Condition {
		l := live(name)
		return meta.FindStatusCondition(l.Status.Conditions, etcdclusterv1alpha1.ConditionEndpointReady)
	}

	// createAll creates and reconciles the named quorums in order.
	createAll := func(r *EtcdClusterReconciler, names ...string) []*etcdclusterv1alpha1.EtcdCluster {
		qs := make([]*etcdclusterv1alpha1.EtcdCluster, 0, len(names))
		for _, n := range names {
			q := createAWSQuorum(n)
			reconcileQuorum(r, q)
			qs = append(qs, q)
		}
		return qs
	}

	// quorumNS is the fleet namespace of a quorum this suite created: the
	// identity of (management cluster, this suite's namespace, quorum) (#54).
	quorumNS := func(name string) string {
		return fleet.Identity(managementClusterID(), namespace, name)
	}

	slotOf := func(fake *awsnlb.FakeClient, name string) string {
		index, l, ok := fake.ListenerOf(quorumNS(name))
		Expect(ok).To(BeTrue(), "%s has no listener", name)
		return fmt.Sprintf("%d:%d", index, l.Port)
	}

	events := func(r *EtcdClusterReconciler) []string {
		rec := r.Recorder.(*record.FakeRecorder)
		var out []string
		for {
			select {
			case e := <-rec.Events:
				out = append(out, e)
			default:
				return out
			}
		}
	}

	It("ensures the NLB, target group and listener and publishes status.endpoint", func() {
		fake := awsnlb.NewFakeClient()
		q := createAWSQuorum("nlb-create")

		reconcileQuorum(newReconciler(fake), q)

		Expect(fake.LBIndexes()).To(Equal([]int{0}))
		Expect(fake.TargetGroups).To(HaveKey(awsnlb.TargetGroupName(quorumNS("nlb-create"))))
		Expect(fake.ListenerPorts(0)).To(Equal([]int32{poolRange.First}))

		l := live("nlb-create")
		Expect(l.Status.Endpoint).To(Equal(fmt.Sprintf("https://%s:%d", fake.DNSName(0), poolRange.First)))
		Expect(l.Finalizers).To(ContainElement(awsnlbFinalizerName))

		cond := endpointReady("nlb-create")
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("NoTargets"))
	})

	It("reports EndpointReady only when every registered target is healthy, naming the slot", func() {
		fake := awsnlb.NewFakeClient()
		q := createAWSQuorum("nlb-health")
		r := newReconciler(fake)
		reconcileQuorum(r, q)

		fake.SetHealth(quorumNS("nlb-health"), awsnlb.Health{Total: 1, Healthy: 0})
		reconcileQuorum(r, q)
		cond := endpointReady("nlb-health")
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("TargetsUnhealthy"))

		fake.SetHealth(quorumNS("nlb-health"), awsnlb.Health{Total: 3, Healthy: 3})
		reconcileQuorum(r, q)
		cond = endpointReady("nlb-health")
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
		Expect(cond.Reason).To(Equal("TargetsHealthy"))
		Expect(cond.Message).To(ContainSubstring("(eqo-vip-0, listener 1/3)"))
	})

	It("packs seven quorums onto three NLBs, repeating ports across NLBs", func() {
		fake := awsnlb.NewFakeClient()
		r := newReconciler(fake)
		createAll(r, "pool-a", "pool-b", "pool-c", "pool-d", "pool-e", "pool-f", "pool-g")

		Expect(fake.LBIndexes()).To(Equal([]int{0, 1, 2}))
		all := []int32{2379, 2380, 2381}
		Expect(fake.ListenerPorts(0)).To(Equal(all))
		Expect(fake.ListenerPorts(1)).To(Equal(all))
		Expect(fake.ListenerPorts(2)).To(Equal([]int32{2379}))
		Expect(slotOf(fake, "pool-a")).To(Equal("0:2379"))
		Expect(slotOf(fake, "pool-d")).To(Equal("1:2379"))
		Expect(slotOf(fake, "pool-g")).To(Equal("2:2379"))

		// The published URL carries the NLB the quorum landed on.
		Expect(live("pool-e").Status.Endpoint).To(Equal(fmt.Sprintf("https://%s:2380", fake.DNSName(1))))

		got := strings.Join(events(r), "\n")
		Expect(strings.Count(got, "NLBPoolGrew")).To(Equal(3), "one event per NLB created: %s", got)
	})

	It("reuses freed slots, shrinks the pool from the end and leaves zero NLBs at zero quorums", func() {
		fake := awsnlb.NewFakeClient()
		r := newReconciler(fake)
		qs := createAll(r, "reuse-a", "reuse-b", "reuse-c", "reuse-d", "reuse-e", "reuse-f", "reuse-g")

		// Free 2379 and 2380 on #0: the next two quorums take exactly those ports.
		Expect(r.deleteAWSNLB(ctx, qs[0])).To(Succeed())
		Expect(r.deleteAWSNLB(ctx, qs[1])).To(Succeed())
		Expect(fake.ListenerPorts(0)).To(Equal([]int32{2381}))
		createAll(r, "reuse-h", "reuse-i")
		Expect(slotOf(fake, "reuse-h")).To(Equal("0:2379"))
		Expect(slotOf(fake, "reuse-i")).To(Equal("0:2380"))
		Expect(fake.ListenerPorts(2)).To(Equal([]int32{2379}), "NLB #2 is unchanged")

		// The only quorum on #2 leaves: #2 goes, #0 and #1 stay.
		Expect(r.deleteAWSNLB(ctx, qs[6])).To(Succeed())
		Expect(fake.LBIndexes()).To(Equal([]int{0, 1}))
		Expect(strings.Join(events(r), "\n")).To(ContainSubstring("NLBPoolShrank"))

		for _, q := range []*etcdclusterv1alpha1.EtcdCluster{qs[2], qs[3], qs[4], qs[5]} {
			Expect(r.deleteAWSNLB(ctx, q)).To(Succeed())
		}
		for _, n := range []string{"reuse-h", "reuse-i"} {
			l := live(n)
			Expect(r.deleteAWSNLB(ctx, &l)).To(Succeed())
		}
		Expect(fake.LBIndexes()).To(BeEmpty(), "zero quorums, zero NLBs")
		Expect(fake.TargetGroups).To(BeEmpty())
	})

	It("keeps the NLB while another quorum is attached", func() {
		fake := awsnlb.NewFakeClient()
		r := newReconciler(fake)
		qs := createAll(r, "nlb-teardown-a", "nlb-teardown-b")

		Expect(r.deleteAWSNLB(ctx, qs[0])).To(Succeed())
		Expect(fake.ListenerPorts(0)).To(Equal([]int32{2380}))
		Expect(fake.TargetGroups).NotTo(HaveKey(awsnlb.TargetGroupName(quorumNS("nlb-teardown-a"))))
		Expect(fake.LBIndexes()).To(Equal([]int{0}), "the NLB still fronts the second quorum")

		Expect(r.deleteAWSNLB(ctx, qs[1])).To(Succeed())
		Expect(fake.LBIndexes()).To(BeEmpty(), "the NLB goes only with its last listener")
	})

	It("issues only DescribeTargetHealth for a settled quorum (#37)", func() {
		fake := awsnlb.NewFakeClient()
		r := newReconciler(fake)
		q := createAll(r, "steady")[0]
		reconcileQuorum(r, q) // second pass publishes the settled state
		fake.ResetCalls()

		reconcileQuorum(r, q)

		Expect(fake.CallLog()).To(Equal([]string{"TargetHealth"}))
	})

	It("keeps every assignment across an operator restart", func() {
		fake := awsnlb.NewFakeClient()
		qs := createAll(newReconciler(fake), "restart-a", "restart-b", "restart-c", "restart-d")
		before := []string{slotOf(fake, "restart-a"), slotOf(fake, "restart-b"), slotOf(fake, "restart-c"), slotOf(fake, "restart-d")}
		endpoint := live("restart-d").Status.Endpoint

		fresh := newReconciler(fake) // an empty cache, as after a restart
		for _, q := range qs {
			reconcileQuorum(fresh, q)
		}

		after := []string{slotOf(fake, "restart-a"), slotOf(fake, "restart-b"), slotOf(fake, "restart-c"), slotOf(fake, "restart-d")}
		Expect(after).To(Equal(before), "the listener tags are the store: an existing slot always wins")
		Expect(live("restart-d").Status.Endpoint).To(Equal(endpoint))
		Expect(fake.LBIndexes()).To(Equal([]int{0, 1}))
		Expect(fake.CallsWithPrefix("EnsureListener")).To(Equal(4), "no listener is created twice")
	})

	It("re-verifies a quorum against AWS after the cache TTL without moving it", func() {
		fake := awsnlb.NewFakeClient()
		r := newReconciler(fake)
		q := createAll(r, "ttl-a")[0]
		clock := r.nlbPool().now()
		r.nlbPool().nowFunc = func() time.Time { return clock }
		reconcileQuorum(r, q)

		clock = clock.Add(poolCacheTTL + time.Second)
		fake.ResetCalls()
		reconcileQuorum(r, q)

		Expect(slotOf(fake, "ttl-a")).To(Equal("0:2379"))
		Expect(fake.CallLog()).To(Equal([]string{"DescribePool", "TargetHealth"}),
			"a snapshot sweep verifies the slot; nothing is converged again")
	})

	It("reports PoolExhausted when every port of every allowed NLB is taken", func() {
		fake := awsnlb.NewFakeClient()
		r := newReconciler(fake)
		r.MaxNLBPool = 1
		createAll(r, "full-a", "full-b", "full-c")
		extra := createAWSQuorum("full-d")

		reconcileQuorum(r, extra)

		cond := endpointReady("full-d")
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("PoolExhausted"))
		Expect(fake.LBIndexes()).To(Equal([]int{0}), "the pool does not grow past --aws-nlb-max-pool")
		Expect(live("full-d").Status.Endpoint).To(BeEmpty())
	})

	It("reports a listener a stale snapshot walked into as ProviderError, then recovers", func() {
		fake := awsnlb.NewFakeClient()
		r := newReconciler(fake)
		createAll(r, "stale-a")

		// Something else takes 2380 on #0 behind the snapshot's back.
		lb, err := fake.EnsureLoadBalancerAt(ctx, *testAWSNLBConfig(), 0)
		Expect(err).NotTo(HaveOccurred())
		foreign, err := fake.EnsureTargetGroup(ctx, *testAWSNLBConfig(), "foreign", 2380)
		Expect(err).NotTo(HaveOccurred())
		_, err = fake.EnsureListener(ctx, *testAWSNLBConfig(), lb.ARN, "foreign", 2380, foreign)
		Expect(err).NotTo(HaveOccurred())

		b := createAWSQuorum("stale-b")
		reconcileQuorum(r, b)
		cond := endpointReady("stale-b")
		Expect(cond).NotTo(BeNil())
		Expect(cond.Reason).To(Equal("ProviderError"))
		Expect(cond.Message).To(ContainSubstring("forwards to another target group"))

		reconcileQuorum(r, b) // the snapshot was dropped: AWS's truth wins
		Expect(slotOf(fake, "stale-b")).To(Equal("0:2381"))
		Expect(slices.Contains([]string{"NoTargets", "TargetsUnhealthy"}, endpointReady("stale-b").Reason)).To(BeTrue())
	})

	It("never calls AWS for an external quorum", func() {
		fake := awsnlb.NewFakeClient()
		q := &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "nlb-external-regression", Namespace: namespace},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members:          1,
				Image:            fixtureImage,
				DeliveredVersion: fixtureDeliveredVersion,
				Endpoint: etcdclusterv1alpha1.EndpointSpec{
					Provider: etcdclusterv1alpha1.EndpointProviderExternal,
					Host:     "external-vip.example.test",
				},
			},
		}
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		DeferCleanup(func() {
			var l etcdclusterv1alpha1.EtcdCluster
			if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &l); err == nil {
				l.Finalizers = nil
				_ = k8sClient.Update(ctx, &l)
				_ = k8sClient.Delete(ctx, &l)
			}
		})

		reconcileQuorum(newReconciler(fake), q)

		Expect(fake.CallLog()).To(BeEmpty())
		l := live("nlb-external-regression")
		Expect(l.Finalizers).NotTo(ContainElement(awsnlbFinalizerName))
		Expect(l.Status.Endpoint).To(Equal(fmt.Sprintf("https://external-vip.example.test:%d", poolRange.First)))
	})
})
