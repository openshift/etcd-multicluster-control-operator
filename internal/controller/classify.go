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

	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/version"
)

// declared is the version-bearing intent of an EtcdCluster spec: the
// delivered version and the image reference. The etcd line is not
// declared anymore (#44, ADR-0042): it is measured, so no spec field
// carries it.
type declared struct {
	Delivered string
	Image     string
}

// observed is the version-bearing state the classification starts from:
// what the controller last rolled successfully (status.appliedVersion,
// status.appliedImage) and the etcd version the settled members actually
// run (Etcd: the trailing edge, see trailingEtcdVersion — never a spec
// field).
type observed struct {
	Delivered string
	Image     string
	Etcd      string
}

// mechanic is the update strategy a (observed, declared) pair selects.
type mechanic int

const (
	// noUpdate means the applied state already matches the declaration.
	noUpdate mechanic = iota
	// inPlace means a patch-level move: each member is replaced by a
	// successor of the same identity that restarts on the retained data.
	inPlace
	// replace means a line-crossing move: each member is replaced
	// join-first by a successor on its own Dataplane (a single voter's on
	// another one) through the learner-join engine.
	replace
)

// String renders the mechanic for conditions and events.
func (m mechanic) String() string {
	switch m {
	case inPlace:
		return "in-place"
	case replace:
		return "replace"
	default:
		return "none"
	}
}

// classifyUpdate turns the distance between what the controller applied
// and what the spec declares into the mechanic the update engine must
// run (D4, D5, D9 and D10, #42; amended by #44). One rule:
//
//   - An update is in flight iff the applied state differs from the
//     declaration: image or delivered version. What the members report
//     decides nothing here (D9): a finished roll settles even when they
//     never report the declared line.
//   - In flight, the delivered dimension is classified (applied to
//     declared): a Minor or Major move is a replacement, a Patch move is
//     in place.
//   - Unknown fails closed to a replacement: an unparseable side.
//   - The etcd line is not declared anymore (#44, ADR-0042): until
//     classification keys on the measured line, no to-side exists to
//     verify the etcd distance of a move against, so only a pure image
//     respin is safe in place — never a patch restart across an unknown
//     WAL line.
//
// The caller holds the replace mechanic while a replacement record is
// live (successorInFlight); the classifier is not consulted then.
func classifyUpdate(obs observed, dec declared) (mechanic, string) {
	if obs.Delivered == dec.Delivered && obs.Image == dec.Image {
		return noUpdate, "the applied state already matches the declaration"
	}

	dKind, reason := dimension("deliveredVersion", obs.Delivered, dec.Delivered)
	if reason != "" {
		return replace, reason
	}
	if dKind == version.Minor || dKind == version.Major {
		return replace, fmt.Sprintf("deliveredVersion crosses a line (%s -> %s): %s move", obs.Delivered, dec.Delivered, dKind)
	}

	// The etcd line of the move cannot be verified against a declaration
	// (#44): the conservative verdict wins for anything but a pure image
	// respin.
	if obs.Delivered == dec.Delivered {
		return inPlace, "image-only respin with the etcd line unverified"
	}
	return replace, "the etcd line of the move cannot be verified"
}

// dimension parses one version dimension and classifies its move. An
// unparseable side fails closed: the returned reason names the side.
func dimension(name, from, to string) (version.Kind, string) {
	fromV, ok := version.Parse(from)
	if !ok {
		return version.Unknown, fmt.Sprintf("%s %q on the observed side is not an X.Y.Z version", name, from)
	}
	toV, ok := version.Parse(to)
	if !ok {
		return version.Unknown, fmt.Sprintf("%s %q on the declared side is not an X.Y.Z version", name, to)
	}
	return version.Delta(fromV, toV), ""
}
