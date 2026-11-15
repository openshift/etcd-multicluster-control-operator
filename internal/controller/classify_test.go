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

// Table literals the classification rows repeat, named once so the
// repeated-string check stays meaningful; fixtureVersion already names
// the etcd line most rows sit on.
const (
	// imageOld and imageNew are the image references the table moves
	// between; respin rows change only them.
	imageOld = "img@1"
	imageNew = "img@2"
	// etcdOlder sits below the fixture line; deliveredOld and
	// deliveredOldPatch are the delivered rungs the undeclared-line rows
	// move within, and deliveredRung is the rung the declared-line rows
	// sit on.
	etcdOlder = "3.6.5"
	// etcdPatchBelow sits a patch below the fixture line, etcdNextMinor a
	// line above it, and etcdTruncated is an unparseable two-component
	// report.
	etcdPatchBelow    = "3.6.13"
	etcdNextMinor     = "3.7.0"
	etcdTruncated     = "3.6"
	deliveredOld      = "4.20.0"
	deliveredOldPatch = "4.20.19"
	deliveredRung     = "4.22.0"
)

// The D4/D5/D9/D10 classification table (#42): in flight iff the applied
// state differs from the declaration; two dimensions, the most
// conservative verdict wins, the etcd from-side is the members' trailing
// edge, unknown fails closed to replacement, and an image-only move is a
// respin handled in place.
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
			observed{Delivered: deliveredRung, EtcdApplied: etcdOlder, Etcd: etcdOlder, Image: imageOld},
			declared{Delivered: deliveredRung, Etcd: etcdOlder, Image: imageOld},
			noUpdate),
		Entry("a steady quorum whose members report another line than declared settles (D9: reported, never rolled)",
			observed{Delivered: deliveredRung, EtcdApplied: etcdOlder, Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredRung, Etcd: etcdOlder, Image: imageOld},
			noUpdate),
		Entry("a steady quorum with the etcd line undeclared settles",
			observed{Delivered: deliveredRung, Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredRung, Image: imageOld},
			noUpdate),
		Entry("clearing the etcd line alone rolls nothing",
			observed{Delivered: deliveredRung, EtcdApplied: fixtureVersion, Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredRung, Image: imageOld},
			noUpdate),
		Entry("delivered patch rolls in place",
			observed{Delivered: "4.22.8", Etcd: etcdOlder, Image: imageOld},
			declared{Delivered: "4.22.13", Etcd: etcdOlder, Image: imageNew},
			inPlace),
		Entry("delivered patch with no image change rolls in place",
			observed{Delivered: "4.22.8", Etcd: etcdOlder, Image: imageOld},
			declared{Delivered: "4.22.13", Etcd: etcdOlder, Image: imageOld},
			inPlace),
		Entry("an etcd-only patch edit rolls every member in place",
			observed{Delivered: deliveredRung, EtcdApplied: etcdPatchBelow, Etcd: etcdPatchBelow, Image: imageOld},
			declared{Delivered: deliveredRung, Etcd: fixtureVersion, Image: imageOld},
			inPlace),
		Entry("an etcd-only correction to what the members already run rolls every member in place",
			observed{Delivered: deliveredRung, EtcdApplied: etcdOlder, Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredRung, Etcd: fixtureVersion, Image: imageOld},
			inPlace),
		Entry("declaring a line for the first time rolls in place when the members already run it",
			observed{Delivered: deliveredRung, Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredRung, Etcd: fixtureVersion, Image: imageOld},
			inPlace),
		Entry("image-only respin with the etcd line declared rolls in place",
			observed{Delivered: deliveredRung, Etcd: etcdOlder, Image: imageOld},
			declared{Delivered: deliveredRung, Etcd: etcdOlder, Image: imageNew},
			inPlace),
		Entry("image-only respin with the etcd line undeclared rolls in place (D10)",
			observed{Delivered: deliveredOld, Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredOld, Image: imageNew},
			inPlace),
		Entry("delivered minor replaces",
			observed{Delivered: "4.20.20", Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredRung, Etcd: fixtureVersion, Image: imageNew},
			replace),
		Entry("delivered major replaces",
			observed{Delivered: "4.22.19", Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: "5.0.0", Etcd: fixtureVersion, Image: imageNew},
			replace),
		Entry("etcd minor with a delivered patch still replaces (conservative wins)",
			observed{Delivered: "4.23.7", Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: "4.23.14", Etcd: etcdNextMinor, Image: imageNew},
			replace),
		Entry("delivered minor with an etcd patch still replaces",
			observed{Delivered: "4.22.19", Etcd: etcdPatchBelow, Image: imageOld},
			declared{Delivered: "5.0.0", Etcd: fixtureVersion, Image: imageNew},
			replace),
		Entry("an etcd-only minor edit replaces every member",
			observed{Delivered: deliveredOld, EtcdApplied: fixtureVersion, Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredOld, Etcd: etcdNextMinor, Image: imageOld},
			replace),
		Entry("between the replacements of a 3-member roll the trailing member still crosses the line (F5.1)",
			observed{Delivered: deliveredOld, EtcdApplied: "3.5.26", Etcd: "3.5.26", Image: imageOld},
			declared{Delivered: deliveredOldPatch, Etcd: etcdOlder, Image: imageNew},
			replace, "etcdVersion crosses a line (3.5.26 -> 3.6.5)"),
		Entry("delivered patch with the etcd line undeclared replaces (cannot verify the line)",
			observed{Delivered: deliveredOld, Image: imageOld},
			declared{Delivered: deliveredOldPatch, Image: imageNew},
			replace, "etcdVersion is not declared"),
		Entry("clearing the etcd line while anything else moves replaces",
			observed{Delivered: deliveredOld, Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredOldPatch, Image: imageNew},
			replace),
		Entry("a declared etcd line some settled member reports nothing for fails closed (mid-replacement transient)",
			observed{Delivered: deliveredOld, Image: imageOld},
			declared{Delivered: deliveredOldPatch, Etcd: fixtureVersion, Image: imageNew},
			replace, "a settled member reports no operand version"),
		Entry("an unparseable observed delivered version fails closed",
			observed{Delivered: "4.20", Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredOldPatch, Etcd: fixtureVersion, Image: imageNew},
			replace, `deliveredVersion "4.20" on the observed side`),
		Entry("an unparseable declared delivered version fails closed",
			observed{Delivered: deliveredOld, Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: "4.20.0-rc.1", Etcd: fixtureVersion, Image: imageNew},
			replace, `deliveredVersion "4.20.0-rc.1" on the declared side`),
		Entry("an unparseable observed etcd version fails closed",
			observed{Delivered: deliveredOld, Etcd: "latest", Image: imageOld},
			declared{Delivered: deliveredOldPatch, Etcd: fixtureVersion, Image: imageNew},
			replace, `etcdVersion "latest" on the observed side`),
		Entry("an unparseable declared etcd version fails closed",
			observed{Delivered: deliveredOld, Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredOldPatch, Etcd: etcdTruncated, Image: imageNew},
			replace, `etcdVersion "3.6" on the declared side`),
	)

	It("renders mechanics for conditions and events", func() {
		Expect(noUpdate.String()).To(Equal("none"))
		Expect(inPlace.String()).To(Equal("in-place"))
		Expect(replace.String()).To(Equal("replace"))
	})
})
