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
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
)

const validRoleARN = "arn:aws:iam::123456789012:role/eqo-dp-admin"

// claimTemplates is a minimal valid volume claim template list: a spec
// property other than the auth profiles, to prove the webhook (not the
// CRD's MinProperties rule) arbitrates the exactly-one-auth rule.
func claimTemplates() []etcdclusterv1alpha1.DataplaneVolumeClaimTemplate {
	return []etcdclusterv1alpha1.DataplaneVolumeClaimTemplate{{
		Name: "data", Spec: &corev1.PersistentVolumeClaimSpec{},
	}}
}

// dataplaneWithKubeconfig is the kind/dev auth profile: a kubeconfig
// Secret reference and nothing else.
func dataplaneWithKubeconfig(name string) *etcdclusterv1alpha1.Dataplane {
	return &etcdclusterv1alpha1.Dataplane{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: etcdclusterv1alpha1.DataplaneSpec{
			KubeconfigSecret: etcdclusterv1alpha1.KubeconfigSecretReference{Name: name + "-kubeconfig"},
		},
	}
}

// dataplaneWithSTS is the cloud auth profile: an EKS cluster name and a
// data-plane administration role (#18, ADR-0035).
func dataplaneWithSTS(name, clusterName string) *etcdclusterv1alpha1.Dataplane {
	return &etcdclusterv1alpha1.Dataplane{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: etcdclusterv1alpha1.DataplaneSpec{
			STS: etcdclusterv1alpha1.STSAuth{ClusterName: clusterName, RoleARN: validRoleARN},
		},
	}
}

var _ = Describe("Dataplane Webhook", func() {
	var validator DataplaneValidator

	BeforeEach(func() {
		validator = DataplaneValidator{}
	})

	Context("when creating through the API server", func() {
		It("rejects a Dataplane with neither kubeconfigSecret nor sts", func() {
			// A spec whose only field is a volume claim template passes
			// the CRD's MinProperties rule, so the webhook is the arbiter.
			dp := &etcdclusterv1alpha1.Dataplane{
				ObjectMeta: metav1.ObjectMeta{Name: "no-auth"},
				Spec:       etcdclusterv1alpha1.DataplaneSpec{VolumeClaimTemplates: claimTemplates()},
			}
			err := k8sClient.Create(ctx, dp)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exactly one of spec.kubeconfigSecret or spec.sts must be set"))
		})

		It("rejects a Dataplane with both kubeconfigSecret and sts", func() {
			dp := dataplaneWithSTS("both-auth", "eqo-dp1")
			dp.Spec.KubeconfigSecret = etcdclusterv1alpha1.KubeconfigSecretReference{Name: "both-auth-kubeconfig"}
			err := k8sClient.Create(ctx, dp)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exactly one of spec.kubeconfigSecret or spec.sts must be set"))
		})

		It("rejects sts without clusterName", func() {
			dp := dataplaneWithSTS("sts-no-cluster", "")
			err := k8sClient.Create(ctx, dp)
			Expect(err).To(HaveOccurred())
		})

		It("admits sts without roleARN", func() {
			// The operator's --aws-sts-role-arn flag supplies the role when
			// the per-plane override is absent (#18).
			dp := dataplaneWithSTS("sts-no-role", "eqo-dp1")
			dp.Spec.STS.RoleARN = ""
			Expect(k8sClient.Create(ctx, dp)).To(Succeed())
		})

		It("rejects a roleARN that is not an IAM role ARN", func() {
			dp := dataplaneWithSTS("sts-bad-arn", "eqo-dp1")
			dp.Spec.STS.RoleARN = "not-an-iam-role-arn-at-all"
			err := k8sClient.Create(ctx, dp)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("roleARN must be an IAM role ARN"))
		})

		It("admits sts alone with valid fields", func() {
			Expect(k8sClient.Create(ctx, dataplaneWithSTS("sts-valid", "eqo-dp1"))).To(Succeed())
		})

		It("admits kubeconfigSecret alone", func() {
			Expect(k8sClient.Create(ctx, dataplaneWithKubeconfig("kubeconfig-valid"))).To(Succeed())
		})
	})

	Context("when updating through the API server", func() {
		It("admits flipping kubeconfigSecret to sts and rejects emptying both", func() {
			dp := dataplaneWithKubeconfig("flip-auth")
			Expect(k8sClient.Create(ctx, dp)).To(Succeed())

			By("flipping auth to sts")
			var current etcdclusterv1alpha1.Dataplane
			Expect(k8sClient.Get(ctx, client.ObjectKey{Name: dp.Name}, &current)).To(Succeed())
			current.Spec.KubeconfigSecret = etcdclusterv1alpha1.KubeconfigSecretReference{}
			current.Spec.STS = etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-dp1", RoleARN: validRoleARN}
			Expect(k8sClient.Update(ctx, &current)).To(Succeed())

			By("emptying both auth profiles")
			Expect(k8sClient.Get(ctx, client.ObjectKey{Name: dp.Name}, &current)).To(Succeed())
			current.Spec.STS = etcdclusterv1alpha1.STSAuth{}
			current.Spec.VolumeClaimTemplates = claimTemplates()
			err := k8sClient.Update(ctx, &current)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exactly one of spec.kubeconfigSecret or spec.sts must be set"))
		})
	})

	Context("validating directly", func() {
		It("rejects an empty spec with the exactly-one-of rule", func() {
			dp := &etcdclusterv1alpha1.Dataplane{ObjectMeta: metav1.ObjectMeta{Name: "empty-spec"}}
			_, err := validator.ValidateCreate(ctx, dp)
			Expect(err).To(HaveOccurred())
			Expect(strings.ToLower(err.Error())).To(ContainSubstring("exactly one of spec.kubeconfigsecret or spec.sts must be set"))
		})

		It("rejects sts without clusterName but admits it without roleARN", func() {
			_, err := validator.ValidateCreate(ctx, dataplaneWithSTS("direct-no-cluster", ""))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("spec.sts.clusterName"))

			// roleARN is an optional per-plane override of the operator flag.
			dp := dataplaneWithSTS("direct-no-role", "eqo-dp1")
			dp.Spec.STS.RoleARN = ""
			_, err = validator.ValidateCreate(ctx, dp)
			Expect(err).NotTo(HaveOccurred())
		})

		It("admits both auth profiles on update after a flip", func() {
			oldObj := dataplaneWithKubeconfig("direct-flip")
			newObj := dataplaneWithSTS("direct-flip", "eqo-dp1")
			_, err := validator.ValidateUpdate(ctx, oldObj, newObj)
			Expect(err).NotTo(HaveOccurred())
		})
	})
})
