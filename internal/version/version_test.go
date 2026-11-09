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

package version_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/version"
)

var _ = Describe("Parse", func() {
	DescribeTable("parsing a core version string",
		func(s string, expected version.Version) {
			v, ok := version.Parse(s)
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal(expected))
		},
		Entry("bare", "3.6.16", version.Version{3, 6, 16}),
		Entry("leading v", "v3.6.16", version.Version{3, 6, 16}),
		Entry("zero components", "0.0.0", version.Version{0, 0, 0}),
		Entry("large components", "12.34.56", version.Version{12, 34, 56}),
	)

	DescribeTable("rejecting non-core strings",
		func(s string) {
			_, ok := version.Parse(s)
			Expect(ok).To(BeFalse(), "expected %q to be unparseable", s)
		},
		Entry("empty", ""),
		Entry("latest", "latest"),
		Entry("two components", "3.6"),
		Entry("four components", "3.6.16.1"),
		Entry("non-numeric component", "3.x.16"),
		Entry("negative component", "3.6.-1"),
		Entry("leading zero", "3.06.16"),
		Entry("build suffix", "3.6.16-hotfix1"),
		Entry("an image reference", "quay.io/openshift/origin-etcd@sha256:b525b63b"),
		Entry("an OCP-style tag", "5.1"),
	)
})

var _ = Describe("Before", func() {
	DescribeTable("ordering by core version",
		func(a, b version.Version, expected bool) {
			Expect(a.Before(b)).To(Equal(expected))
		},
		Entry("major decrease", version.Version{4, 1, 2}, version.Version{3, 9, 9}, false),
		Entry("major increase", version.Version{3, 9, 9}, version.Version{4, 0, 0}, true),
		Entry("minor decrease with same major", version.Version{3, 6, 16}, version.Version{3, 5, 35}, false),
		Entry("minor increase with same major", version.Version{3, 5, 35}, version.Version{3, 6, 0}, true),
		Entry("patch decrease with same major and minor", version.Version{3, 5, 35}, version.Version{3, 5, 34}, false),
		Entry("patch increase with same major and minor", version.Version{3, 5, 34}, version.Version{3, 5, 35}, true),
		Entry("equal versions", version.Version{3, 5, 35}, version.Version{3, 5, 35}, false),
	)
})

var _ = Describe("String", func() {
	It("renders the core without a v prefix", func() {
		Expect(version.Version{3, 6, 16}.String()).To(Equal("3.6.16"))
	})
})
