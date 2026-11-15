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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
)

var _ = Describe("EtcdCluster aws-nlb endpoint provider", func() {
	const (
		resourceName      = "aws-nlb-unconfigured"
		resourceNamespace = "default"
	)

	ctx := context.Background()
	typeNamespacedName := types.NamespacedName{Name: resourceName, Namespace: resourceNamespace}

	BeforeEach(func() {
		var existing etcdclusterv1alpha1.EtcdCluster
		err := k8sClient.Get(ctx, typeNamespacedName, &existing)
		if errors.IsNotFound(err) {
			resource := &etcdclusterv1alpha1.EtcdCluster{
				ObjectMeta: metav1.ObjectMeta{Name: resourceName, Namespace: resourceNamespace},
				Spec: etcdclusterv1alpha1.EtcdClusterSpec{
					Members:          1,
					Image:            fixtureImage,
					EtcdVersion:      fixtureVersion,
					DeliveredVersion: fixtureDeliveredVersion,
					Endpoint: etcdclusterv1alpha1.EndpointSpec{
						Provider: etcdclusterv1alpha1.EndpointProviderAWSNLB,
						Port:     2379,
					},
				},
			}
			Expect(k8sClient.Create(ctx, resource)).To(Succeed())
		}
	})

	AfterEach(func() {
		var resource etcdclusterv1alpha1.EtcdCluster
		if err := k8sClient.Get(ctx, typeNamespacedName, &resource); err != nil {
			return
		}
		resource.Finalizers = nil
		_ = k8sClient.Update(ctx, &resource)
		_ = k8sClient.Delete(ctx, &resource)
	})

	It("reports ProviderNotConfigured when the operator has no AWS flags", func() {
		reconciler := &EtcdClusterReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
		Expect(err).NotTo(HaveOccurred())

		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, typeNamespacedName, &live)).To(Succeed())
		cond := meta.FindStatusCondition(live.Status.Conditions, etcdclusterv1alpha1.ConditionEndpointReady)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("ProviderNotConfigured"))
		Expect(live.Status.Endpoint).To(BeEmpty())
	})
})

var _ = Describe("EtcdCluster Controller", func() {
	Context("When reconciling a resource", func() {
		const (
			resourceName      = "test-resource"
			resourceNamespace = "default"
		)

		ctx := context.Background()

		typeNamespacedName := types.NamespacedName{
			Name:      resourceName,
			Namespace: resourceNamespace,
		}
		etcdcluster := &etcdclusterv1alpha1.EtcdCluster{}

		BeforeEach(func() {
			By("creating the custom resource for the Kind EtcdCluster")
			err := k8sClient.Get(ctx, typeNamespacedName, etcdcluster)
			if err != nil && errors.IsNotFound(err) {
				resource := &etcdclusterv1alpha1.EtcdCluster{
					ObjectMeta: metav1.ObjectMeta{
						Name:      resourceName,
						Namespace: resourceNamespace,
					},
					Spec: etcdclusterv1alpha1.EtcdClusterSpec{
						Members:          3,
						Image:            fixtureImage,
						EtcdVersion:      fixtureVersion,
						DeliveredVersion: fixtureDeliveredVersion,
						Endpoint: etcdclusterv1alpha1.EndpointSpec{
							Host: fixtureVIPHost,
							Port: 22379,
						},
					},
				}
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}
		})

		AfterEach(func() {
			resource := &etcdclusterv1alpha1.EtcdCluster{}
			err := k8sClient.Get(ctx, typeNamespacedName, resource)
			Expect(err).NotTo(HaveOccurred())

			By("Cleanup the specific resource instance EtcdCluster")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())
		})
		It("should successfully reconcile the resource", func() {
			By("Reconciling the created resource")
			controllerReconciler := &EtcdClusterReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}

			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())
			// This scaffold test asserts only that Reconcile returns without error.
			// Behaviour is covered by the webhook envtest matrix and by the
			// superproject end-to-end harness.
		})
	})
})

var _ = Describe("control-owned placement (#42)", func() {
	const (
		resourceName      = "placement-selected"
		resourceNamespace = "default"
	)
	ctx := context.Background()
	typeNamespacedName := types.NamespacedName{Name: resourceName, Namespace: resourceNamespace}

	BeforeEach(func() {
		// A fleet of live Dataplanes the selector can choose from. No
		// kubeconfig Secrets exist, so the reconcile stops at placement
		// resolution - after the target is published.
		for _, name := range []string{fixtureDP1, fixtureDP2, fixtureDP3, fixtureDP4} {
			dp := &etcdclusterv1alpha1.Dataplane{
				ObjectMeta: metav1.ObjectMeta{Name: name},
				Spec: etcdclusterv1alpha1.DataplaneSpec{
					KubeconfigSecret: etcdclusterv1alpha1.KubeconfigSecretReference{Name: name + "-kubeconfig"},
				},
			}
			Expect(k8sClient.Create(ctx, dp)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, dp) })
			dp.Status.Conditions = []metav1.Condition{{
				Type: etcdclusterv1alpha1.ConditionDataplaneReady, Status: metav1.ConditionTrue,
				Reason: "Test", ObservedGeneration: 1, LastTransitionTime: metav1.Now(),
			}}
			Expect(k8sClient.Status().Update(ctx, dp)).To(Succeed())
		}
		Expect(k8sClient.Create(ctx, &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: resourceName, Namespace: resourceNamespace},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members:          3,
				Image:            fixtureImage,
				EtcdVersion:      fixtureVersion,
				DeliveredVersion: fixtureDeliveredVersion,
				Endpoint:         etcdclusterv1alpha1.EndpointSpec{Host: fixtureVIPHost, Port: 22379},
			},
		})).To(Succeed())
		DeferCleanup(func() {
			var live etcdclusterv1alpha1.EtcdCluster
			if err := k8sClient.Get(ctx, typeNamespacedName, &live); err == nil {
				live.Finalizers = nil
				_ = k8sClient.Update(ctx, &live)
				_ = k8sClient.Delete(ctx, &live)
			}
		})
	})

	It("selects the founding planes and publishes status.placement.target", func() {
		reconciler := &EtcdClusterReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
		Expect(err).NotTo(HaveOccurred())

		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, typeNamespacedName, &live)).To(Succeed())
		names := make([]string, 0, len(live.Status.Placement.Target))
		members := make([]string, 0, len(live.Status.Placement.Target))
		for _, t := range live.Status.Placement.Target {
			names = append(names, t.Name)
			members = append(members, t.Member)
		}
		Expect(names).To(Equal([]string{fixtureDP1, fixtureDP2, fixtureDP3}))
		Expect(members).To(Equal([]string{
			resourceName + "-" + fixtureDP1 + "-a",
			resourceName + "-" + fixtureDP2 + "-a",
			resourceName + "-" + fixtureDP3 + "-a",
		}), "new member names carry the ND11 suffix")

		By("a second pass changes nothing: the placement is stable")
		_, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: typeNamespacedName})
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, typeNamespacedName, &live)).To(Succeed())
		Expect(live.Status.Placement.Target).To(HaveLen(3))
		Expect(live.Status.Placement.Current).To(BeEmpty(),
			"current appears only once members are observed on the planes")
	})
})
