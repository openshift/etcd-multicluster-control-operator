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
)

const validImage = "kind-registry:5000/etcd-member:v3.5.35"

func quorumWithImage(name, image string) *quorumv1alpha1.EtcdQuorum {
	return &quorumv1alpha1.EtcdQuorum{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: quorumv1alpha1.EtcdQuorumSpec{
			Members: 3,
			Image:   image,
			DataPlanes: []quorumv1alpha1.DataPlaneRef{
				{Name: "dp1", KubeconfigSecret: quorumv1alpha1.KubeconfigSecretRef{Name: "dp1-kubeconfig"}},
				{Name: "dp2", KubeconfigSecret: quorumv1alpha1.KubeconfigSecretRef{Name: "dp2-kubeconfig"}},
				{Name: "dp3", KubeconfigSecret: quorumv1alpha1.KubeconfigSecretRef{Name: "dp3-kubeconfig"}},
			},
		},
	}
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
	})
})
