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

	"gitlab.cee.redhat.com/scuppett/etcd-quorum-operator-control/internal/version"
)

var _ = Describe("Parse", func() {
	DescribeTable("extracting the core version",
		func(image string, expected version.Version) {
			v, ok := version.Parse(image)
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal(expected))
		},
		Entry("bare v-prefixed tag", "etcd-member:v3.5.35", version.Version{3, 5, 35}),
		Entry("tag without the v", "etcd-member:3.6.16", version.Version{3, 6, 16}),
		Entry("registry with port", "kind-registry:5000/etcd-member:v3.6.16", version.Version{3, 6, 16}),
		Entry("registry without port", "quay.io/org/etcd-member:v4.0.0", version.Version{4, 0, 0}),
		Entry("zero components", "etcd-member:v0.0.0", version.Version{0, 0, 0}),
		Entry("dev suffix", "etcd-member:v3.6.16-dev", version.Version{3, 6, 16}),
		Entry("hotfix suffix", "etcd-member:v3.6.16-hotfix1", version.Version{3, 6, 16}),
		Entry("sha suffix", "etcd-member:v3.5.35-sha8675abc", version.Version{3, 5, 35}),
		Entry("suffix without v prefix", "etcd-member:3.5.35-customer7", version.Version{3, 5, 35}),
	)

	DescribeTable("rejecting references without a numeric core",
		func(image string) {
			_, ok := version.Parse(image)
			Expect(ok).To(BeFalse(), "expected %q to be unparseable", image)
		},
		Entry("latest", "etcd-member:latest"),
		Entry("bare dev", "etcd-member:dev"),
		Entry("empty tag", "etcd-member:"),
		Entry("no tag separator", "etcd-member"),
		Entry("two components", "etcd-member:v3.5"),
		Entry("four components", "etcd-member:v3.5.35.1"),
		Entry("non-numeric component", "etcd-member:v3.x.35"),
		Entry("only a suffix", "etcd-member:-hotfix1"),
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
	It("renders the core without a suffix or v prefix", func() {
		Expect(version.Version{3, 6, 16}.String()).To(Equal("3.6.16"))
	})
})
