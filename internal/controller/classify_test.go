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
	// etcdOlder is a patch below the fixture line; etcdPriorLine is the
	// line below it (the R1/R3 rows move off it); etcdTruncated does not
	// parse.
	etcdOlder     = "3.6.5"
	etcdPriorLine = "3.5.26"
	etcdTruncated = "3.6"
	// deliveredOld, deliveredOldPatch and deliveredRung are the delivered
	// rungs the rows move within; deliveredNextRung is a minor above the
	// rung (the A5/A6 rows' delivered move).
	deliveredOld      = "4.20.0"
	deliveredOldPatch = "4.20.19"
	deliveredRung     = "4.22.0"
	deliveredNextRung = "4.24.0"
)

// The classification table (#42 D4/D5/D9, re-keyed on the measured etcd
// line by #44, ADR-0042 M6): in flight iff the applied state differs from
// the declaration; ONE dimension classifies — the etcd line, from the
// observed trailing edge to the measured version of spec.image — and a
// Major or Minor crossing replaces while a Patch move or an unchanged
// line is in place; the delivered dimension never triggers replacement
// (admission-ordering only); unknown fails closed to replacement.
var _ = Describe("classifyUpdate", func() {
	DescribeTable("classifying (observed, declared, measured) triples",
		func(obs observed, dec declared, measured string, want mechanic, wantReason ...string) {
			got, reason := classifyUpdate(obs, dec, measured)
			Expect(got).To(Equal(want), reason)
			for _, fragment := range wantReason {
				Expect(reason).To(ContainSubstring(fragment))
			}
		},
		Entry("nothing moved",
			observed{Delivered: deliveredRung, Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredRung, Image: imageOld},
			fixtureVersion,
			noUpdate),
		Entry("a steady quorum whose members report any operand line settles (D9: reported, never rolled)",
			observed{Delivered: deliveredRung, Etcd: etcdOlder, Image: imageOld},
			declared{Delivered: deliveredRung, Image: imageOld},
			fixtureVersion,
			noUpdate),
		Entry("an etcd patch move rolls in place (A1/A4: respin within the line)",
			observed{Delivered: deliveredRung, Etcd: etcdOlder, Image: imageOld},
			declared{Delivered: deliveredRung, Image: imageNew},
			fixtureVersion,
			inPlace, "patch move"),
		Entry("a delivered minor over an etcd patch move rolls in place (A5)",
			observed{Delivered: deliveredRung, Etcd: etcdOlder, Image: imageOld},
			declared{Delivered: deliveredNextRung, Image: imageNew},
			fixtureVersion,
			inPlace, "patch move"),
		Entry("a delivered-only move with an unchanged etcd line rolls in place (A6)",
			observed{Delivered: deliveredRung, Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredNextRung, Image: imageOld},
			fixtureVersion,
			inPlace, "same move"),
		Entry("a delivered patch with no image change rolls in place",
			observed{Delivered: deliveredOld, Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredOldPatch, Image: imageOld},
			fixtureVersion,
			inPlace, "same move"),
		Entry("a delivered major over an unchanged etcd line rolls in place (the delivered dimension never replaces)",
			observed{Delivered: deliveredRung, Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: "5.0.0", Image: imageNew},
			fixtureVersion,
			inPlace, "same move"),
		Entry("an etcd minor crossing under a patch-only delivered move replaces (R1/R3)",
			observed{Delivered: deliveredOld, Etcd: etcdPriorLine, Image: imageOld},
			declared{Delivered: deliveredOldPatch, Image: imageNew},
			fixtureVersion,
			replace, "minor move"),
		Entry("a line-crossing respin with the delivered rung unchanged replaces (P3)",
			observed{Delivered: deliveredRung, Etcd: etcdPriorLine, Image: imageOld},
			declared{Delivered: deliveredRung, Image: imageNew},
			fixtureVersion,
			replace, "minor move"),
		Entry("an etcd major crossing replaces",
			observed{Delivered: deliveredRung, Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredRung, Image: imageNew},
			"4.0.0",
			replace, "major move"),
		Entry("an unparseable observed etcd version fails closed",
			observed{Delivered: deliveredRung, Etcd: etcdTruncated, Image: imageOld},
			declared{Delivered: deliveredRung, Image: imageNew},
			fixtureVersion,
			replace, `etcd version "3.6" on the observed side`),
		Entry("an unmeasured to-side fails closed",
			observed{Delivered: deliveredRung, Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredRung, Image: imageNew},
			"",
			replace, `etcd version "" on the measured side`),
	)

	It("renders mechanics for conditions and events", func() {
		Expect(noUpdate.String()).To(Equal("none"))
		Expect(inPlace.String()).To(Equal("in-place"))
		Expect(replace.String()).To(Equal("replace"))
	})
})
