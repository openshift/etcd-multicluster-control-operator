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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/awsnlb"
)

func testAWSNLBConfig() *awsnlb.Config {
	return &awsnlb.Config{
		Region:           "us-east-1",
		LoadBalancerName: "eqo-vip",
		VPCID:            "vpc-123",
		SubnetIDs:        []string{"subnet-a", "subnet-b"},
	}
}

var _ = Describe("EtcdCluster aws-nlb lifecycle", func() {
	ctx := context.Background()
	const namespace = "default"

	newAWSNLBQuorum := func(name string, port int32) *etcdclusterv1alpha1.EtcdCluster {
		return &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members:     1,
				Image:       "quay.io/openshift/origin-etcd@sha256:b525b63b604620a2b6c851917f220c12d3dfe46f35fe8d98ed86e89d2abbf8e5",
				EtcdVersion: "3.6.16",
				Endpoint: etcdclusterv1alpha1.EndpointSpec{
					Provider: etcdclusterv1alpha1.EndpointProviderAWSNLB,
					Port:     port,
				},
				Dataplanes: []etcdclusterv1alpha1.DataplaneReference{{Name: "dp1"}},
			},
		}
	}

	createAWSQuorum := func(name string, port int32) *etcdclusterv1alpha1.EtcdCluster {
		q := newAWSNLBQuorum(name, port)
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
			Client:    k8sClient,
			Scheme:    k8sClient.Scheme(),
			AWSNLB:    testAWSNLBConfig(),
			NLBClient: fake,
		}
	}

	reconcileQuorum := func(r *EtcdClusterReconciler, q *etcdclusterv1alpha1.EtcdCluster) {
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(q)})
		Expect(err).NotTo(HaveOccurred())
	}

	endpointReady := func(name string) *metav1.Condition {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &live)).To(Succeed())
		return meta.FindStatusCondition(live.Status.Conditions, etcdclusterv1alpha1.ConditionEndpointReady)
	}

	It("ensures the NLB, target group and listener and publishes status.endpoint", func() {
		fake := awsnlb.NewFakeClient()
		q := createAWSQuorum("nlb-create", 22379)

		reconcileQuorum(newReconciler(fake), q)

		Expect(fake.LB).NotTo(BeNil())
		Expect(fake.TargetGroups).To(HaveKey(awsnlb.TargetGroupName("nlb-create")))
		Expect(fake.Listeners).To(HaveKey(int32(22379)))

		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
		Expect(live.Status.Endpoint).To(Equal(fmt.Sprintf("https://%s:22379", fake.LB.DNSName)))
		Expect(live.Finalizers).To(ContainElement(awsnlbFinalizerName))

		cond := endpointReady("nlb-create")
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("NoTargets"))
	})

	It("reports EndpointReady only when every registered target is healthy", func() {
		fake := awsnlb.NewFakeClient()
		q := createAWSQuorum("nlb-health", 22380)
		r := newReconciler(fake)
		reconcileQuorum(r, q)

		tgARN, ok := fake.TargetGroups[awsnlb.TargetGroupName("nlb-health")]
		Expect(ok).To(BeTrue())
		fake.HealthByTG[tgARN] = awsnlb.Health{Total: 1, Healthy: 0}
		reconcileQuorum(r, q)
		cond := endpointReady("nlb-health")
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("TargetsUnhealthy"))

		fake.HealthByTG[tgARN] = awsnlb.Health{Total: 3, Healthy: 3}
		reconcileQuorum(r, q)
		cond = endpointReady("nlb-health")
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
		Expect(cond.Reason).To(Equal("TargetsHealthy"))
	})

	It("deletes the quorum's listener and target group, keeping the NLB while another quorum is attached", func() {
		fake := awsnlb.NewFakeClient()
		q1 := createAWSQuorum("nlb-teardown-a", 22381)
		q2 := createAWSQuorum("nlb-teardown-b", 22382)
		r := newReconciler(fake)
		reconcileQuorum(r, q1)
		reconcileQuorum(r, q2)

		Expect(r.deleteAWSNLB(ctx, q1)).To(Succeed())
		Expect(fake.Listeners).NotTo(HaveKey(int32(22381)))
		Expect(fake.TargetGroups).NotTo(HaveKey(awsnlb.TargetGroupName("nlb-teardown-a")))
		Expect(fake.LB).NotTo(BeNil(), "the NLB still fronts the second quorum")

		Expect(r.deleteAWSNLB(ctx, q2)).To(Succeed())
		Expect(fake.Listeners).To(BeEmpty())
		Expect(fake.TargetGroups).To(BeEmpty())
		Expect(fake.LB).To(BeNil(), "the NLB goes only with its last listener")
	})

	It("reports PortConflict for a second aws-nlb quorum on the same listener port", func() {
		fake := awsnlb.NewFakeClient()
		older := createAWSQuorum("nlb-conflict-a", 22383)
		newer := createAWSQuorum("nlb-conflict-b", 22383)
		r := newReconciler(fake)
		reconcileQuorum(r, older)

		reconcileQuorum(r, newer)

		cond := endpointReady("nlb-conflict-b")
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("PortConflict"))
		Expect(cond.Message).To(ContainSubstring("default/nlb-conflict-a"))
		Expect(fake.Listeners).To(HaveLen(1))
	})

	It("never calls AWS for an external quorum", func() {
		fake := awsnlb.NewFakeClient()
		q := &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "nlb-external-regression", Namespace: namespace},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members:     1,
				Image:       "quay.io/openshift/origin-etcd@sha256:b525b63b604620a2b6c851917f220c12d3dfe46f35fe8d98ed86e89d2abbf8e5",
				EtcdVersion: "3.6.16",
				Endpoint: etcdclusterv1alpha1.EndpointSpec{
					Provider: etcdclusterv1alpha1.EndpointProviderExternal,
					Host:     "external-vip.example.test",
					Port:     22384,
				},
				Dataplanes: []etcdclusterv1alpha1.DataplaneReference{{Name: "dp1"}},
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

		reconcileQuorum(newReconciler(fake), q)

		Expect(fake.Calls).To(BeEmpty())
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
		Expect(live.Finalizers).NotTo(ContainElement(awsnlbFinalizerName))
	})
})
