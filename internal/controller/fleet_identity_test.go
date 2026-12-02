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
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/fleet"
)

// The suite pins fleetIdentityFor to a readable namespace so fixtures can name
// plane objects after the quorum (suite_test.go). These specs restore the
// production derivation and prove what the pin hides: status.fleet.id is the
// identity of (management cluster, namespace, name), it names the plane
// namespace, it carries the ownership labels, and a quorum never adopts a
// namespace that belongs to another one (#54, ADR-0049).
var _ = Describe("fleet identity (#54, ADR-0049)", func() {
	var (
		r *EtcdClusterReconciler
		q *etcdclusterv1alpha1.EtcdCluster
	)

	// Each spec uses its own quorum name: envtest runs no namespace
	// controller, so a namespace created by one spec never finishes
	// terminating and the next spec must not want the same name.
	var n int
	BeforeEach(func() {
		n++

		r = &EtcdClusterReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), Recorder: record.NewFakeRecorder(10)}
		q = &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("orders-%d", n), Namespace: fixtureNamespace},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members: 1, Image: fixtureImage, DeliveredVersion: fixtureDeliveredVersion,
				Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: "orders-vip.quorum.local"},
			},
		}
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
	})

	It("derives status.fleet.id from the management cluster, namespace and name", func() {
		want := fleet.Identity(managementClusterID(), fixtureNamespace, q.Name)
		r.recordFleetIdentity(ctx, q)

		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
		Expect(live.Status.Fleet.ID).To(Equal(want))
		Expect(len(want)).To(BeNumerically("<=", fleet.MaxIDLength))
		Expect(fleet.TargetGroupName(want)).To(Equal(want + "-tg"))
		Expect(len(fleet.TargetGroupName(want))).To(BeNumerically("<=", 32))
	})

	It("names the plane namespace after the identity and labels it with its owner", func() {
		id := r.fleetNamespace(ctx, q)
		plane := k8sClient
		Expect(ensureNamespace(ctx, plane, q, id, "dp1")).To(Succeed())

		var ns corev1.Namespace
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: id}, &ns)).To(Succeed())
		Expect(ns.Labels[fleet.LabelQuorumNamespace]).To(Equal(fixtureNamespace))
		Expect(ns.Labels[fleet.LabelQuorumName]).To(Equal(q.Name))
		Expect(ns.Annotations[fleet.AnnotationQuorumUID]).To(Equal(string(q.UID)))
		Expect(fleet.Owns(ns.Labels, fixtureNamespace, q.Name)).To(BeTrue())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, &ns) })
	})

	It("refuses to adopt a namespace another quorum owns", func() {
		id := r.fleetNamespace(ctx, q)
		foreign := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
			Name:   id,
			Labels: fleet.Labels("hub2", q.Name),
		}}
		Expect(k8sClient.Create(ctx, foreign)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, foreign) })

		err := ensureNamespace(ctx, k8sClient, q, id, "dp1")
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("refusing to adopt"))
	})

	It("refuses to adopt an unlabelled namespace of the same name", func() {
		id := r.fleetNamespace(ctx, q)
		bare := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: id}}
		Expect(k8sClient.Create(ctx, bare)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, bare) })

		Expect(ensureNamespace(ctx, k8sClient, q, id, "dp1")).NotTo(Succeed())
	})

	It("deletes the recorded identity, not a re-derived one, when a quorum is retired", func() {
		q.Status.Fleet.ID = "recorded-identity"
		Expect(r.cleanupNamespace(ctx, q)).To(Equal("recorded-identity"))
		q.Status.Fleet = etcdclusterv1alpha1.FleetStatus{}
		Expect(r.cleanupNamespace(ctx, q)).To(Equal(r.fleetNamespace(ctx, q)))
	})
})
