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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

// tgbPlaneClient builds a fake data-plane client that knows the
// TargetGroupBinding GVK and the Member type. It stands in for a data
// plane without running envtest against the elbv2 CRDs.
func tgbPlaneClient() client.Client {
	s := runtime.NewScheme()
	Expect(corev1.AddToScheme(s)).To(Succeed())
	Expect(memberv1alpha1.AddToScheme(s)).To(Succeed())
	gvk := schema.GroupVersionKind{Group: "elbv2.k8s.aws", Version: "v1beta1", Kind: "TargetGroupBinding"}
	s.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(gvk.GroupVersion().WithKind("TargetGroupBindingList"), &unstructured.UnstructuredList{})
	return fake.NewClientBuilder().WithScheme(s).Build()
}

func getTGB(ctx context.Context, c client.Client, namespace, name string) (*unstructured.Unstructured, error) {
	tgb := &unstructured.Unstructured{}
	tgb.SetGroupVersionKind(schema.GroupVersionKind{Group: "elbv2.k8s.aws", Version: "v1beta1", Kind: "TargetGroupBinding"})
	err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, tgb)
	return tgb, err
}

var _ = Describe("TargetGroupBinding rendering", func() {
	ctx := context.Background()

	It("renders the multi-cluster IP target contract", func() {
		tgb := targetGroupBinding("quorum-a", "quorum-a-dp1", "tg-arn", "vpc-123")

		Expect(tgb.GetAPIVersion()).To(Equal("elbv2.k8s.aws/v1beta1"))
		Expect(tgb.GetKind()).To(Equal("TargetGroupBinding"))
		Expect(tgb.GetName()).To(Equal("quorum-a-dp1"))
		Expect(tgb.GetNamespace()).To(Equal("quorum-a"))
		Expect(tgb.Object["spec"]).To(Equal(map[string]any{
			"targetGroupARN":          "tg-arn",
			"targetType":              "ip",
			"ipAddressType":           "ipv4",
			"vpcID":                   "vpc-123",
			"multiClusterTargetGroup": true,
			"serviceRef": map[string]any{
				"name": "quorum-a-dp1",
				"port": int64(2379),
			},
		}))
	})

	It("creates the binding once and converges it on change", func() {
		remote := tgbPlaneClient()
		Expect(ensureTargetGroupBinding(ctx, remote, planeNS(fixtureNamespace, "quorum-a"), "quorum-a-dp1", "tg-arn", "vpc-123")).To(Succeed())

		tgb, err := getTGB(ctx, remote, planeNS(fixtureNamespace, "quorum-a"), "quorum-a-dp1")
		Expect(err).NotTo(HaveOccurred())
		Expect(tgb.Object["spec"]).To(HaveKeyWithValue("targetGroupARN", "tg-arn"))

		// Re-applying the same desired state is a no-op.
		Expect(ensureTargetGroupBinding(ctx, remote, planeNS(fixtureNamespace, "quorum-a"), "quorum-a-dp1", "tg-arn", "vpc-123")).To(Succeed())
		// A changed ARN (target group recreation) is written through.
		Expect(ensureTargetGroupBinding(ctx, remote, planeNS(fixtureNamespace, "quorum-a"), "quorum-a-dp1", "tg-new", "vpc-123")).To(Succeed())
		tgb, err = getTGB(ctx, remote, planeNS(fixtureNamespace, "quorum-a"), "quorum-a-dp1")
		Expect(err).NotTo(HaveOccurred())
		Expect(tgb.Object["spec"]).To(HaveKeyWithValue("targetGroupARN", "tg-new"))
	})

	It("deletes the binding on unproject, ignoring its absence", func() {
		remote := tgbPlaneClient()
		Expect(ensureTargetGroupBinding(ctx, remote, planeNS(fixtureNamespace, "quorum-a"), "quorum-a-dp1", "tg-arn", "vpc-123")).To(Succeed())

		Expect(deleteTargetGroupBinding(ctx, remote, planeNS(fixtureNamespace, "quorum-a"), "quorum-a-dp1")).To(Succeed())
		_, err := getTGB(ctx, remote, planeNS(fixtureNamespace, "quorum-a"), "quorum-a-dp1")
		Expect(apierrors.IsNotFound(err)).To(BeTrue())
		Expect(deleteTargetGroupBinding(ctx, remote, planeNS(fixtureNamespace, "quorum-a"), "quorum-a-dp1")).To(Succeed())
	})

	It("projects a binding with the Member and skips it for external quorums", func() {
		q := &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "quorum-a", Namespace: fixtureNamespace},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members:          1,
				Image:            fixtureImage,
				DeliveredVersion: fixtureDeliveredVersion,
				Endpoint: etcdclusterv1alpha1.EndpointSpec{
					Provider: etcdclusterv1alpha1.EndpointProviderAWSNLB,
				},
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
		for _, name := range []string{"quorum-a-ca-tls", "quorum-a-dp1-tls"} {
			Expect(k8sClient.Create(ctx, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fixtureNamespace},
				Data:       map[string][]byte{"ca.crt": []byte("ca"), "tls.crt": []byte("crt"), "tls.key": []byte("key")},
			})).To(Succeed())
		}

		r := &EtcdClusterReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(),
			AWSNLB: testAWSNLBConfig(),
		}
		remote := tgbPlaneClient()
		placement := memberPlacement{Quorum: "quorum-a", Member: "quorum-a-dp1", DataPlane: fixtureDP1, NodeName: "dp1-node", NodeIP: "10.0.0.1"}
		dp := etcdclusterv1alpha1.DataplaneReference{Name: fixtureDP1}

		By("projecting with a known target-group ARN")
		Expect(r.projectMemberOn(ctx, q, remote, dp, placement, nil, clusterStateNew, false, "tg-arn", nil)).To(Succeed())
		tgb, err := getTGB(ctx, remote, planeNS(fixtureNamespace, "quorum-a"), "quorum-a-dp1")
		Expect(err).NotTo(HaveOccurred())
		Expect(tgb.Object["spec"]).To(HaveKeyWithValue("targetGroupARN", "tg-arn"))
		Expect(tgb.Object["spec"]).To(HaveKeyWithValue("vpcID", "vpc-123"))

		By("projecting without a target-group ARN (external quorum) renders nothing")
		external := &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "quorum-external", Namespace: fixtureNamespace},
		}
		external.Spec = *q.Spec.DeepCopy()
		external.Spec.Endpoint = etcdclusterv1alpha1.EndpointSpec{
			Provider: etcdclusterv1alpha1.EndpointProviderExternal,
			Host:     "vip.example.test",
		}
		Expect(k8sClient.Create(ctx, external)).To(Succeed())
		DeferCleanup(func() {
			var live etcdclusterv1alpha1.EtcdCluster
			if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(external), &live); err == nil {
				live.Finalizers = nil
				_ = k8sClient.Update(ctx, &live)
				_ = k8sClient.Delete(ctx, &live)
			}
		})
		for _, name := range []string{"quorum-external-ca-tls", "quorum-external-dp1-tls"} {
			Expect(k8sClient.Create(ctx, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fixtureNamespace},
				Data:       map[string][]byte{"ca.crt": []byte("ca"), "tls.crt": []byte("crt"), "tls.key": []byte("key")},
			})).To(Succeed())
		}
		Expect(r.projectMemberOn(ctx, external, remote, dp, memberPlacement{Quorum: "quorum-external", Member: "quorum-external-dp1", DataPlane: fixtureDP1, NodeName: "dp1-node", NodeIP: "10.0.0.2"},
			nil, clusterStateNew, false, "", nil)).To(Succeed())
		_, err = getTGB(ctx, remote, planeNS(fixtureNamespace, "quorum-external"), "quorum-external-dp1")
		Expect(apierrors.IsNotFound(err)).To(BeTrue())
	})
})
