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
// delivered version, the optional etcd line, and the image reference.
type declared struct {
	Delivered string
	Etcd      string
	Image     string
}

// observed is the version-bearing state the classification starts from:
// what the controller last rolled successfully (status.appliedVersion,
// status.appliedImage, status.appliedEtcdVersion) and the etcd version
// the settled members actually run (Etcd: the trailing edge, see
// trailingEtcdVersion — never a spec field).
type observed struct {
	Delivered   string
	Image       string
	EtcdApplied string
	Etcd        string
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
// run (D4, D5, D9 and D10, #42). One rule:
//
//   - An update is in flight iff the applied state differs from the
//     declaration: image, delivered version, and — when spec.etcdVersion
//     is declared — the etcd line last rolled. What the members report
//     decides nothing here (D9): a finished roll settles even when they
//     never report the declared line, and the disagreement is reported
//     through EtcdVersionMismatch. An undeclared etcd line is not part of
//     the applied state (clearing it rolls nothing).
//   - In flight, two dimensions are classified and the most conservative
//     verdict wins: deliveredVersion always (applied to declared), and
//     etcdVersion when declared, from the trailing edge of the settled
//     members' reports to the declaration. Any Minor or Major dimension
//     is a replacement, everything at or below Patch is in place.
//   - Unknown fails closed to a replacement: an unparseable side, or a
//     declared etcd line some settled member reports nothing for.
//   - With the etcd line undeclared only a pure image respin (D10) is
//     safe in place.
//
// The caller holds the replace mechanic while a replacement record is
// live (successorInFlight); the classifier is not consulted then.
func classifyUpdate(obs observed, dec declared) (mechanic, string) {
	if obs.Delivered == dec.Delivered && obs.Image == dec.Image &&
		(dec.Etcd == "" || obs.EtcdApplied == dec.Etcd) {
		return noUpdate, "the applied state already matches the declaration"
	}

	dKind, reason := dimension("deliveredVersion", obs.Delivered, dec.Delivered)
	if reason != "" {
		return replace, reason
	}

	if dec.Etcd != "" {
		if obs.Etcd == "" {
			// The etcd line is declared but a settled member reports no
			// operand version: the move's etcd distance cannot be
			// verified, so the conservative verdict wins — never a patch
			// restart across an unknown WAL line (observed live: one
			// mid-replacement pass with an unpopulated serverVersion
			// classified a line-crossing move as in-place).
			return replace, "spec.etcdVersion is declared but a settled member reports no operand version; the etcd line of the move cannot be verified"
		}
		eKind, reason := dimension("etcdVersion", obs.Etcd, dec.Etcd)
		if reason != "" {
			return replace, reason
		}
		if eKind == version.Minor || eKind == version.Major {
			return replace, fmt.Sprintf("etcdVersion crosses a line (%s -> %s): %s move", obs.Etcd, dec.Etcd, eKind)
		}
	}
	if dKind == version.Minor || dKind == version.Major {
		return replace, fmt.Sprintf("deliveredVersion crosses a line (%s -> %s): %s move", obs.Delivered, dec.Delivered, dKind)
	}

	if dec.Etcd == "" {
		// The etcd line is undeclared, so the second dimension cannot be
		// verified. Only a pure image respin (D10) stays in place.
		if obs.Delivered == dec.Delivered {
			return inPlace, "image-only respin with the etcd line undeclared"
		}
		return replace, "etcdVersion is not declared, so the etcd line of the move cannot be verified"
	}

	return inPlace, "every version dimension moved at most a patch"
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
