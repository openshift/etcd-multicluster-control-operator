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
	"os"
	"path/filepath"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"sigs.k8s.io/yaml"
)

// nameBudgetRule renders the root-level CEL rule the CRD markers must carry
// for a metadata.name bound. The markers hold literals (a marker cannot
// reference a Go constant), so this is the one place the expected text is
// derived — from the Go constants, never from literals.
func nameBudgetRule(limit int) string {
	return fmt.Sprintf("size(self.metadata.name) <= %d", limit)
}

// rootRules loads a generated CRD and returns the x-kubernetes-validations
// of the ROOT schema node of its served version.
func rootRules(file string) []apiextensionsv1.ValidationRule {
	raw, err := os.ReadFile(filepath.Join("..", "..", "config", "crd", "bases", file))
	Expect(err).NotTo(HaveOccurred())
	var crd apiextensionsv1.CustomResourceDefinition
	Expect(yaml.Unmarshal(raw, &crd)).To(Succeed())
	Expect(crd.Spec.Versions).To(HaveLen(1))
	schema := crd.Spec.Versions[0].Schema
	Expect(schema).NotTo(BeNil())
	return schema.OpenAPIV3Schema.XValidations
}

var _ = Describe("member-name admission budget (#60)", func() {
	const group = "etcd-multicluster.managed.openshift.io"

	Describe("the generated CRDs agree with the Go budget constants", func() {
		It("carries the quorum-name bound as a root rule on EtcdCluster", func() {
			rules := rootRules(group + "_etcdclusters.yaml")
			Expect(rules).To(ContainElement(HaveField("Rule", nameBudgetRule(MaxQuorumNameLength()))))
			for _, r := range rules {
				if r.Rule == nameBudgetRule(MaxQuorumNameLength()) {
					Expect(r.Message).To(ContainSubstring(fmt.Sprintf("at most %d characters", MaxQuorumNameLength())))
					Expect(r.Message).To(ContainSubstring(fmt.Sprintf("%d-character DNS-label budget", MaxMemberNameLength)))
					Expect(r.Message).To(ContainSubstring(fmt.Sprintf("%d characters reserved", MaxPlaneNameLength)))
				}
			}
		})

		It("carries the plane-name bound as a root rule on Dataplane", func() {
			rules := rootRules(group + "_dataplanes.yaml")
			Expect(rules).To(ContainElement(HaveField("Rule", nameBudgetRule(MaxPlaneNameLength))))
			for _, r := range rules {
				if r.Rule == nameBudgetRule(MaxPlaneNameLength) {
					Expect(r.Message).To(ContainSubstring(fmt.Sprintf("at most %d characters", MaxPlaneNameLength)))
					Expect(r.Message).To(ContainSubstring(fmt.Sprintf("%d-character DNS-label budget", MaxMemberNameLength)))
				}
			}
		})
	})
})
