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

// updateInFlight reports whether the applied state differs from the
// declaration — the distance a roll must converge. The roll gate consults
// it before classification runs: the classifier's etcd to-side is the
// gate's output (#44).
func updateInFlight(obs observed, dec declared) bool {
	return obs.Delivered != dec.Delivered || obs.Image != dec.Image
}

// classifyUpdate turns the distance between what the controller applied
// and what the spec declares into the mechanic the update engine must
// run (D4, D5 and D9, #42; re-keyed on the measured etcd line by #44,
// ADR-0042 M6). One rule with two known inputs:
//
//   - An update is in flight iff the applied state differs from the
//     declaration: image or delivered version. What the members report
//     decides nothing here (D9): a finished roll settles even when they
//     never report the measured line.
//   - In flight, ONE dimension classifies: the etcd line, from the
//     observed trailing edge (the slowest settled member's report) to
//     the measured version of spec.image — the roll gate's output, so
//     the to-side is present whenever the classifier runs on a due roll.
//     A Major or Minor crossing replaces; a Patch move or an unchanged
//     line is in place.
//   - The delivered dimension never triggers replacement: it is
//     admission-ordering only. A delivered-only edit with an unchanged
//     image classifies in place and rolls nothing — every member already
//     runs the image — so appliedVersion converges without a member
//     restart.
//   - Unknown fails closed to a replacement: an unparseable side.
//
// The caller holds the replace mechanic while a replacement record is
// live (successorInFlight); the classifier is not consulted then.
func classifyUpdate(obs observed, dec declared, measured string) (mechanic, string) {
	if !updateInFlight(obs, dec) {
		return noUpdate, "the applied state already matches the declaration"
	}

	kind, reason := dimension("etcd version", obs.Etcd, measured)
	if reason != "" {
		return replace, reason
	}
	if kind == version.Minor || kind == version.Major {
		return replace, fmt.Sprintf("etcd crosses a line (%s -> %s): %s move", obs.Etcd, measured, kind)
	}
	return inPlace, fmt.Sprintf("etcd moves within the line (%s -> %s): %s move", obs.Etcd, measured, kind)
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
		return version.Unknown, fmt.Sprintf("%s %q on the measured side is not an X.Y.Z version", name, to)
	}
	return version.Delta(fromV, toV), ""
}
