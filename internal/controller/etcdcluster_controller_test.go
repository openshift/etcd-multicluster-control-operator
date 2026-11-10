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
					Members:     1,
					Image:       "quay.io/openshift/origin-etcd@sha256:b525b63b604620a2b6c851917f220c12d3dfe46f35fe8d98ed86e89d2abbf8e5",
					EtcdVersion: "3.6.16",
					Endpoint: etcdclusterv1alpha1.EndpointSpec{
						Provider: etcdclusterv1alpha1.EndpointProviderAWSNLB,
						Port:     2379,
					},
					Dataplanes: []etcdclusterv1alpha1.DataplaneReference{{Name: "dp1"}},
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
						Members:     3,
						Image:       "quay.io/openshift/origin-etcd@sha256:b525b63b604620a2b6c851917f220c12d3dfe46f35fe8d98ed86e89d2abbf8e5",
						EtcdVersion: "3.6.16",
						Endpoint: etcdclusterv1alpha1.EndpointSpec{
							Host: "cluster1-vip.quorum.local",
							Port: 22379,
						},
						Dataplanes: []etcdclusterv1alpha1.DataplaneReference{
							{Name: "dp1"}, {Name: "dp2"}, {Name: "dp3"},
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
