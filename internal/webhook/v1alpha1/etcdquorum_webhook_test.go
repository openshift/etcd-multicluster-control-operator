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

package v1alpha1

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	quorumv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-quorum-operator-control/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const validImage = "kind-registry:5000/etcd-member:v3.5.35"

func quorumWithImage(name, image string) *quorumv1alpha1.EtcdQuorum {
	q := quorumWithShape(name, 3, "dp1", "dp2", "dp3")
	q.Spec.Image = image
	return q
}

// quorumWithShape builds a quorum with members count and the given data
// planes (dpN gets kubeconfig secret dpN-kubeconfig), fronted by the
// standard test VIP.
func quorumWithShape(name string, members int32, dps ...string) *quorumv1alpha1.EtcdQuorum {
	refs := make([]quorumv1alpha1.DataPlaneRef, 0, len(dps))
	for _, dp := range dps {
		refs = append(refs, quorumv1alpha1.DataPlaneRef{
			Name: dp, KubeconfigSecret: quorumv1alpha1.KubeconfigSecretRef{Name: dp + "-kubeconfig"},
		})
	}
	return &quorumv1alpha1.EtcdQuorum{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: quorumv1alpha1.EtcdQuorumSpec{
			Members:    members,
			Image:      validImage,
			DataPlanes: refs,
			Endpoint:   quorumv1alpha1.EndpointSpec{Host: "quorum1-vip.quorum.local", Port: 22379},
		},
	}
}

// rawQuorumWithEndpoint builds an unstructured quorum carrying the
// endpoint verbatim: values the typed API cannot express (an explicit
// port 0 is dropped by omitempty before the schema ever sees it) must
// reach the CRD schema as written.
func rawQuorumWithEndpoint(name string, endpoint map[string]interface{}) *unstructured.Unstructured {
	dps := make([]interface{}, 0, 3)
	for _, dp := range []string{"dp1", "dp2", "dp3"} {
		dps = append(dps, map[string]interface{}{
			"name":             dp,
			"kubeconfigSecret": map[string]interface{}{"name": dp + "-kubeconfig"},
		})
	}
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "quorum.io/v1alpha1",
		"kind":       "EtcdQuorum",
		"metadata":   map[string]interface{}{"name": name, "namespace": "default"},
		"spec": map[string]interface{}{
			"members":    int64(3),
			"image":      validImage,
			"dataPlanes": dps,
			"endpoint":   endpoint,
		},
	}}
}

var _ = Describe("EtcdQuorum Webhook", func() {
	var (
		obj       *quorumv1alpha1.EtcdQuorum
		oldObj    *quorumv1alpha1.EtcdQuorum
		validator EtcdQuorumValidator
	)

	BeforeEach(func() {
		obj = quorumWithImage("quorum-unit", validImage)
		oldObj = quorumWithImage("quorum-unit", validImage)
		validator = EtcdQuorumValidator{}
	})

	Context("validating individual functions", func() {
		DescribeTable("ValidateCreate",
			func(image string, admitted bool) {
				obj.Spec.Image = image
				_, err := validator.ValidateCreate(ctx, obj)
				if admitted {
					Expect(err).NotTo(HaveOccurred())
				} else {
					Expect(err).To(HaveOccurred())
				}
			},
			Entry("admits a versioned image", validImage, true),
			Entry("admits a suffixed image", "etcd-member:v3.6.16-hotfix1", true),
			Entry("rejects :latest", "etcd-member:latest", false),
			Entry("rejects an empty image", "", false),
		)

		DescribeTable("ValidateUpdate",
			func(oldImage, newImage string, admitted bool) {
				oldObj.Spec.Image = oldImage
				obj.Spec.Image = newImage
				_, err := validator.ValidateUpdate(ctx, oldObj, obj)
				if admitted {
					Expect(err).NotTo(HaveOccurred())
				} else {
					Expect(err).To(HaveOccurred())
				}
			},
			Entry("admits an upgrade", "etcd-member:v3.5.35", "etcd-member:v3.6.16", true),
			Entry("admits the same image", "etcd-member:v3.5.35", "etcd-member:v3.5.35", true),
			Entry("admits an equal-core suffix swap", "etcd-member:v3.6.16", "etcd-member:v3.6.16-hotfix1", true),
			Entry("admits when the old image has no core", "etcd-member:latest", "etcd-member:v3.5.35", true),
			Entry("rejects a patch downgrade", "etcd-member:v3.5.35", "etcd-member:v3.5.34", false),
			Entry("rejects a minor downgrade with the same major", "etcd-member:v3.6.16", "etcd-member:v3.5.35", false),
			Entry("rejects a major downgrade", "etcd-member:v4.1.2", "etcd-member:v3.9.9", false),
			Entry("rejects a core downgrade under a suffix", "etcd-member:v3.6.16-hotfix1", "etcd-member:v3.6.15-hotfix2", false),
			Entry("rejects an unparseable new image", "etcd-member:v3.5.35", "etcd-member:latest", false),
		)

		It("names both versions in the downgrade message", func() {
			oldObj.Spec.Image = "etcd-member:v3.6.16"
			obj.Spec.Image = "etcd-member:v3.5.35"
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("downgrade from 3.6.16 to 3.5.35"))
			Expect(err.Error()).To(ContainSubstring("upgrades only"))
		})

		It("explains the tag requirement on an unparseable image", func() {
			obj.Spec.Image = "etcd-member:latest"
			_, err := validator.ValidateCreate(ctx, obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("vX.Y.Z"))
		})
	})

	Context("validating scale shape and transitions (ADR-0019)", func() {
		DescribeTable("ValidateCreate shape",
			func(members int32, dps []string, admitted bool) {
				obj := quorumWithShape("quorum-shape", members, dps...)
				_, err := validator.ValidateCreate(ctx, obj)
				if admitted {
					Expect(err).NotTo(HaveOccurred())
				} else {
					Expect(err).To(HaveOccurred())
				}
			},
			Entry("single member", int32(1), []string{"dp1"}, true),
			Entry("three members", int32(3), []string{"dp1", "dp2", "dp3"}, true),
			Entry("two members rejected", int32(2), []string{"dp1", "dp2"}, false),
			Entry("five members rejected", int32(5), []string{"dp1", "dp2", "dp3", "dp4", "dp5"}, false),
			Entry("count mismatch rejected", int32(3), []string{"dp1"}, false),
			Entry("duplicate data planes rejected", int32(3), []string{"dp1", "dp1", "dp2"}, false),
		)

		DescribeTable("ValidateUpdate transitions",
			func(oldMembers int32, oldDps []string, newMembers int32, newDps []string, admitted bool) {
				oldObj = quorumWithShape("quorum-scale", oldMembers, oldDps...)
				obj = quorumWithShape("quorum-scale", newMembers, newDps...)
				_, err := validator.ValidateUpdate(ctx, oldObj, obj)
				if admitted {
					Expect(err).NotTo(HaveOccurred())
				} else {
					Expect(err).To(HaveOccurred())
				}
			},
			Entry("grow 1->3 keeping the founder", int32(1), []string{"dp1"}, int32(3), []string{"dp1", "dp2", "dp3"}, true),
			Entry("grow losing the founder rejected", int32(1), []string{"dp1"}, int32(3), []string{"dp2", "dp3", "dp4"}, false),
			Entry("shrink 3->1 keeping a member", int32(3), []string{"dp1", "dp2", "dp3"}, int32(1), []string{"dp2"}, true),
			Entry("shrink keeping a foreign data plane rejected", int32(3), []string{"dp1", "dp2", "dp3"}, int32(1), []string{"dp4"}, false),
			Entry("one-for-one swap admitted", int32(3), []string{"dp1", "dp2", "dp3"}, int32(3), []string{"dp1", "dp2", "dp4"}, true),
			Entry("same size unchanged", int32(3), []string{"dp1", "dp2", "dp3"}, int32(3), []string{"dp1", "dp2", "dp3"}, true),
			Entry("double swap rejected", int32(3), []string{"dp1", "dp2", "dp3"}, int32(3), []string{"dp4", "dp5", "dp3"}, false),
			Entry("swap at size 1 admitted", int32(1), []string{"dp1"}, int32(1), []string{"dp2"}, true),
			Entry("two members rejected on update", int32(3), []string{"dp1", "dp2", "dp3"}, int32(2), []string{"dp1", "dp2"}, false),
		)

		It("explains the superset rule when growth drops a member", func() {
			oldObj = quorumWithShape("quorum-scale", 1, "dp1")
			obj = quorumWithShape("quorum-scale", 3, "dp2", "dp3", "dp4")
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("superset"))
		})
	})

	Context("admission through the API server", func() {
		It("admits a create with a versioned image", func() {
			By("creating an EtcdQuorum via the API server")
			q := quorumWithImage("quorum-admit-create", validImage)
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			Expect(k8sClient.Delete(ctx, q)).To(Succeed())
		})

		It("rejects a create without a version core", func() {
			q := quorumWithImage("quorum-reject-create", "etcd-member:latest")
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("vX.Y.Z"))
		})

		It("rejects a downgrade update", func() {
			By("creating on 3.6.16, then attempting to update to 3.5.35")
			q := quorumWithImage("quorum-reject-update", "etcd-member:v3.6.16")
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })

			q.Spec.Image = "etcd-member:v3.5.35"
			err := k8sClient.Update(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("downgrade from 3.6.16 to 3.5.35"))
		})

		It("admits an upgrade update", func() {
			q := quorumWithImage("quorum-admit-update", "etcd-member:v3.5.35")
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })

			q.Spec.Image = "etcd-member:v3.6.16"
			Expect(k8sClient.Update(ctx, q)).To(Succeed())
		})

		It("admits the scale lifecycle: create at 1, grow to 3, shrink to 1", func() {
			By("creating a single-member quorum")
			q := quorumWithShape("quorum-scale-lifecycle", 1, "dp1")
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })

			By("growing to three members, keeping the founder")
			grow := quorumWithShape("quorum-scale-lifecycle", 3, "dp1", "dp2", "dp3")
			grow.ResourceVersion = q.ResourceVersion
			Expect(k8sClient.Update(ctx, grow)).To(Succeed())
			q = grow

			By("shrinking back to one member, keeping a current member")
			shrink := quorumWithShape("quorum-scale-lifecycle", 1, "dp2")
			shrink.ResourceVersion = q.ResourceVersion
			Expect(k8sClient.Update(ctx, shrink)).To(Succeed())
			q = shrink

			By("replacing the sole member with a one-for-one swap")
			swap := quorumWithShape("quorum-scale-lifecycle", 1, "dp9")
			swap.ResourceVersion = q.ResourceVersion
			Expect(k8sClient.Update(ctx, swap)).To(Succeed())
		})

		It("rejects growing through the API server when the founder is dropped", func() {
			q := quorumWithShape("quorum-scale-reject", 1, "dp1")
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })

			q.Spec.Members = 3
			q.Spec.DataPlanes = quorumWithShape("x", 3, "dp2", "dp3", "dp4").Spec.DataPlanes
			err := k8sClient.Update(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("superset"))
		})
	})

	Context("endpoint validation (CRD schema)", func() {
		It("rejects a create with an empty endpoint host", func() {
			q := quorumWithImage("quorum-host-empty", validImage)
			q.Spec.Endpoint.Host = ""
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("spec.endpoint.host"))
		})

		It("rejects a create with endpoint port 0", func() {
			q := rawQuorumWithEndpoint("quorum-port-zero",
				map[string]interface{}{"host": "quorum1-vip.quorum.local", "port": int64(0)})
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("spec.endpoint.port"))
		})

		It("rejects a create with endpoint port 65536", func() {
			q := rawQuorumWithEndpoint("quorum-port-high",
				map[string]interface{}{"host": "quorum1-vip.quorum.local", "port": int64(65536)})
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("spec.endpoint.port"))
		})

		It("rejects a create with an unknown endpoint provider", func() {
			q := quorumWithImage("quorum-provider-unknown", validImage)
			q.Spec.Endpoint.Provider = "gcp-lb"
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("spec.endpoint.provider"))
		})

		It("admits changing the endpoint on an existing quorum", func() {
			q := quorumWithImage("quorum-endpoint-change", validImage)
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })

			q.Spec.Endpoint.Host = "quorum1-vip.example.com"
			q.Spec.Endpoint.Port = 2379
			Expect(k8sClient.Update(ctx, q)).To(Succeed())
		})
	})
})
