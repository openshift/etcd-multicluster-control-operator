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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The D4/D10 classification table (#42): two dimensions, the most
// conservative verdict wins, unparseable sides fail closed to
// replacement, and an image-only move is a respin handled in place.
var _ = Describe("classifyUpdate", func() {
	DescribeTable("classifying (observed, declared) pairs",
		func(obs observed, dec declared, want mechanic, wantReason ...string) {
			got, reason := classifyUpdate(obs, dec)
			Expect(got).To(Equal(want), reason)
			for _, fragment := range wantReason {
				Expect(reason).To(ContainSubstring(fragment))
			}
		},
		Entry("nothing moved",
			observed{Delivered: "4.22.0", Etcd: "3.6.5", Image: "img@1"},
			declared{Delivered: "4.22.0", Etcd: "3.6.5", Image: "img@1"},
			noUpdate),
		Entry("delivered patch rolls in place",
			observed{Delivered: "4.22.8", Etcd: "3.6.5", Image: "img@1"},
			declared{Delivered: "4.22.13", Etcd: "3.6.5", Image: "img@2"},
			inPlace),
		Entry("delivered patch with no image change rolls in place",
			observed{Delivered: "4.22.8", Etcd: "3.6.5", Image: "img@1"},
			declared{Delivered: "4.22.13", Etcd: "3.6.5", Image: "img@1"},
			inPlace),
		Entry("etcd patch rolls in place",
			observed{Delivered: "4.22.0", Etcd: "3.6.13", Image: "img@1"},
			declared{Delivered: "4.22.0", Etcd: "3.6.16", Image: "img@1"},
			inPlace),
		Entry("image-only respin with the etcd line declared rolls in place",
			observed{Delivered: "4.22.0", Etcd: "3.6.5", Image: "img@1"},
			declared{Delivered: "4.22.0", Etcd: "3.6.5", Image: "img@2"},
			inPlace),
		Entry("image-only respin with the etcd line undeclared rolls in place (D10)",
			observed{Delivered: "4.20.0", Image: "img@1"},
			declared{Delivered: "4.20.0", Image: "img@2"},
			inPlace),
		Entry("delivered minor replaces",
			observed{Delivered: "4.20.20", Etcd: "3.6.16", Image: "img@1"},
			declared{Delivered: "4.22.0", Etcd: "3.6.16", Image: "img@2"},
			replace),
		Entry("delivered major replaces",
			observed{Delivered: "4.22.19", Etcd: "3.6.16", Image: "img@1"},
			declared{Delivered: "5.0.0", Etcd: "3.6.16", Image: "img@2"},
			replace),
		Entry("etcd minor with a delivered patch still replaces (conservative wins)",
			observed{Delivered: "4.23.7", Etcd: "3.6.16", Image: "img@1"},
			declared{Delivered: "4.23.14", Etcd: "3.7.0", Image: "img@2"},
			replace),
		Entry("delivered minor with an etcd patch still replaces",
			observed{Delivered: "4.22.19", Etcd: "3.6.13", Image: "img@1"},
			declared{Delivered: "5.0.0", Etcd: "3.6.16", Image: "img@2"},
			replace),
		Entry("etcd minor alone replaces",
			observed{Delivered: "4.20.0", Etcd: "3.6.16", Image: "img@1"},
			declared{Delivered: "4.20.0", Etcd: "3.7.0", Image: "img@1"},
			replace),
		Entry("delivered patch with the etcd line undeclared replaces (cannot verify the line)",
			observed{Delivered: "4.20.0", Image: "img@1"},
			declared{Delivered: "4.20.19", Image: "img@2"},
			replace, "etcdVersion is not declared"),
		Entry("clearing the etcd line while anything else moves replaces",
			observed{Delivered: "4.20.0", Etcd: "3.6.16", Image: "img@1"},
			declared{Delivered: "4.20.19", Image: "img@2"},
			replace),
		Entry("an unparseable observed delivered version fails closed",
			observed{Delivered: "4.20", Etcd: "3.6.16", Image: "img@1"},
			declared{Delivered: "4.20.19", Etcd: "3.6.16", Image: "img@2"},
			replace, `deliveredVersion "4.20" on the observed side`),
		Entry("an unparseable declared delivered version fails closed",
			observed{Delivered: "4.20.0", Etcd: "3.6.16", Image: "img@1"},
			declared{Delivered: "4.20.0-rc.1", Etcd: "3.6.16", Image: "img@2"},
			replace, `deliveredVersion "4.20.0-rc.1" on the declared side`),
		Entry("an unparseable observed etcd version fails closed",
			observed{Delivered: "4.20.0", Etcd: "latest", Image: "img@1"},
			declared{Delivered: "4.20.19", Etcd: "3.6.16", Image: "img@2"},
			replace, `etcdVersion "latest" on the observed side`),
		Entry("an unparseable declared etcd version fails closed",
			observed{Delivered: "4.20.0", Etcd: "3.6.16", Image: "img@1"},
			declared{Delivered: "4.20.19", Etcd: "3.6", Image: "img@2"},
			replace, `etcdVersion "3.6" on the declared side`),
	)

	It("renders mechanics for conditions and events", func() {
		Expect(noUpdate.String()).To(Equal("none"))
		Expect(inPlace.String()).To(Equal("in-place"))
		Expect(replace.String()).To(Equal("replace"))
	})
})
