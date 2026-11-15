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
	// deliveredOldPatch are the delivered rungs the rows move within, and
	// deliveredRung is the rung the steady rows sit on.
	etcdOlder         = "3.6.5"
	etcdTruncated     = "3.6"
	deliveredOld      = "4.20.0"
	deliveredOldPatch = "4.20.19"
	deliveredRung     = "4.22.0"
)

// The D4/D5/D9/D10 classification table (#42, amended by #44): in flight
// iff the applied state differs from the declaration; the delivered
// dimension classifies (a line crossing replaces), unknown fails closed
// to replacement, and — with no declared etcd line (#44) — an image-only
// move is a respin handled in place while any other move, whose etcd
// line cannot be verified, replaces.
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
			observed{Delivered: deliveredRung, Etcd: etcdOlder, Image: imageOld},
			declared{Delivered: deliveredRung, Image: imageOld},
			noUpdate),
		Entry("a steady quorum whose members report any operand line settles (D9: reported, never rolled)",
			observed{Delivered: deliveredRung, Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredRung, Image: imageOld},
			noUpdate),
		Entry("image-only respin rolls in place (D10)",
			observed{Delivered: deliveredOld, Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredOld, Image: imageNew},
			inPlace),
		Entry("delivered patch replaces (the etcd line of the move cannot be verified)",
			observed{Delivered: deliveredOld, Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredOldPatch, Image: imageNew},
			replace, "the etcd line of the move cannot be verified"),
		Entry("delivered patch with no image change replaces",
			observed{Delivered: deliveredOld, Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredOldPatch, Image: imageOld},
			replace),
		Entry("delivered minor replaces",
			observed{Delivered: "4.20.20", Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredRung, Image: imageNew},
			replace),
		Entry("delivered major replaces",
			observed{Delivered: "4.22.19", Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: "5.0.0", Image: imageNew},
			replace),
		Entry("an unparseable observed delivered version fails closed",
			observed{Delivered: "4.20", Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: deliveredOldPatch, Image: imageNew},
			replace, `deliveredVersion "4.20" on the observed side`),
		Entry("an unparseable declared delivered version fails closed",
			observed{Delivered: deliveredOld, Etcd: fixtureVersion, Image: imageOld},
			declared{Delivered: "4.20.0-rc.1", Image: imageNew},
			replace, `deliveredVersion "4.20.0-rc.1" on the declared side`),
	)

	It("renders mechanics for conditions and events", func() {
		Expect(noUpdate.String()).To(Equal("none"))
		Expect(inPlace.String()).To(Equal("in-place"))
		Expect(replace.String()).To(Equal("replace"))
	})
})
