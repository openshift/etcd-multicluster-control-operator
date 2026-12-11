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

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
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
					DeliveredVersion: fixtureDeliveredVersion,
					Endpoint: etcdclusterv1alpha1.EndpointSpec{
						Provider: etcdclusterv1alpha1.EndpointProviderAWSNLB,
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
						DeliveredVersion: fixtureDeliveredVersion,
						Endpoint: etcdclusterv1alpha1.EndpointSpec{
							Host: fixtureVIPHost,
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
				DeliveredVersion: fixtureDeliveredVersion,
				Endpoint:         etcdclusterv1alpha1.EndpointSpec{Host: fixtureVIPHost},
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

// The #21 recovery pause: the per-object annotation halts the control
// operator's whole pass behind the deletion check, so a runbook's
// --force-new-cluster recovery can act on the survivor's data while
// nothing undoes its work — and only this object is paused, never the
// shared plane's operator.
var _ = Describe("EtcdCluster recovery pause (#21)", func() {
	ctx := context.Background()

	const (
		pauseName = "paused-quorum"
		pauseNS   = "default"
	)

	pauseKey := types.NamespacedName{Name: pauseName, Namespace: pauseNS}

	createPaused := func(paused, withFinalizer bool) {
		obj := &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: pauseName, Namespace: pauseNS},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members:          1,
				Image:            fixtureImage,
				DeliveredVersion: fixtureDeliveredVersion,
				Endpoint:         etcdclusterv1alpha1.EndpointSpec{Host: fixtureVIPHost},
			},
		}
		if paused {
			obj.Annotations = map[string]string{memberv1alpha1.AnnotationPaused: "true"}
		}
		if withFinalizer {
			obj.Finalizers = []string{finalizerName}
		}
		Expect(k8sClient.Create(ctx, obj)).To(Succeed())
		DeferCleanup(func() {
			var live etcdclusterv1alpha1.EtcdCluster
			if err := k8sClient.Get(ctx, pauseKey, &live); err != nil {
				return
			}
			live.Finalizers = nil
			_ = k8sClient.Update(ctx, &live)
			_ = k8sClient.Delete(ctx, &live)
		})
	}

	pausedReconciler := func() *EtcdClusterReconciler {
		return &EtcdClusterReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), Recorder: record.NewFakeRecorder(32)}
	}

	livePause := func() *etcdclusterv1alpha1.EtcdCluster {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, pauseKey, &live)).To(Succeed())
		return &live
	}

	It("halts the whole pass while paused and reports Paused=True", func() {
		createPaused(true, false)
		r := pausedReconciler()

		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: pauseKey})
		Expect(err).NotTo(HaveOccurred())

		live := livePause()
		cond := meta.FindStatusCondition(live.Status.Conditions, etcdclusterv1alpha1.ConditionPaused)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
		Expect(cond.Reason).To(Equal("Paused"))
		Expect(live.Finalizers).To(BeEmpty(), "a paused pass adds nothing: not even the finalizer")
		Expect(live.Status.Placement.Target).To(BeEmpty(), "placement selection never runs while paused")
		Expect(countEventsFor(recordedEventsFor(r), "ReconcilePaused", "")).To(Equal(1),
			"the pause is announced once")

		By("a second paused pass announces nothing further")
		_, err = r.Reconcile(ctx, reconcile.Request{NamespacedName: pauseKey})
		Expect(err).NotTo(HaveOccurred())
		Expect(countEventsFor(recordedEventsFor(r), "ReconcilePaused", "")).To(BeZero())
	})

	It("resumes the pass when the annotation is removed", func() {
		createPaused(true, false)
		r := pausedReconciler()
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: pauseKey})
		Expect(err).NotTo(HaveOccurred())
		Expect(meta.FindStatusCondition(livePause().Status.Conditions, etcdclusterv1alpha1.ConditionPaused).
			Status).To(Equal(metav1.ConditionTrue))

		By("removing the annotation resumes reconciliation")
		live := livePause()
		delete(live.Annotations, memberv1alpha1.AnnotationPaused)
		Expect(k8sClient.Update(ctx, live)).To(Succeed())

		_, err = r.Reconcile(ctx, reconcile.Request{NamespacedName: pauseKey})
		Expect(err).NotTo(HaveOccurred())

		live = livePause()
		cond := meta.FindStatusCondition(live.Status.Conditions, etcdclusterv1alpha1.ConditionPaused)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("Active"))
		Expect(live.Finalizers).To(ContainElement(finalizerName), "the resumed pass gates as usual, finalizer first")
	})

	It("still finalizes a deletion while paused", func() {
		createPaused(true, true)
		// The finalizer path deletes cert-manager objects by kind, so the
		// reconciler needs a client whose scheme carries them.
		r := &EtcdClusterReconciler{Client: certSchemeClient(), Scheme: k8sClient.Scheme()}

		Expect(k8sClient.Delete(ctx, &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: pauseName, Namespace: pauseNS},
		})).To(Succeed())
		live := livePause()
		Expect(live.DeletionTimestamp).NotTo(BeNil(), "the finalizer holds the deletion while cleanup runs")

		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: pauseKey})
		Expect(err).NotTo(HaveOccurred())

		var gone etcdclusterv1alpha1.EtcdCluster
		err = k8sClient.Get(ctx, pauseKey, &gone)
		Expect(errors.IsNotFound(err)).To(BeTrue(), "the paused deletion finalized cleanly, got %v", err)
	})
})

// certSchemeClient builds a client over the test apiserver whose scheme
// also carries the cert-manager kinds the finalizer's PKI cleanup deletes
// by kind.
func certSchemeClient() client.Client {
	s := runtime.NewScheme()
	Expect(clientgoscheme.AddToScheme(s)).To(Succeed())
	Expect(etcdclusterv1alpha1.AddToScheme(s)).To(Succeed())
	Expect(certmanagerv1.AddToScheme(s)).To(Succeed())
	c, err := client.New(cfg, client.Options{Scheme: s})
	Expect(err).NotTo(HaveOccurred())
	return c
}
