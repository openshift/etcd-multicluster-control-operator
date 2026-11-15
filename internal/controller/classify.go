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

// observed is the version-bearing state the controller last applied:
// status.appliedVersion, the etcd line observed or last declared, and
// status.appliedImage.
type observed struct {
	Delivered string
	Etcd      string
	Image     string
}

// mechanic is the update strategy a (observed, declared) pair selects.
type mechanic int

const (
	// noUpdate means the observed state already matches the declaration.
	noUpdate mechanic = iota
	// inPlace means a patch-level move: each member is replaced by a
	// successor of the same identity that restarts on the retained data.
	inPlace
	// replace means a line-crossing move: each member is replaced on a
	// spare dataplane through the learner-join engine.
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
// run (D4 and D10, #42). Two dimensions are classified independently —
// deliveredVersion always, etcdVersion when both sides declare a line —
// and the most conservative verdict wins: any Minor or Major dimension
// is a replacement, everything at or below Patch is in place. An
// unparseable side fails closed to a replacement, and with the etcd
// line undeclared only a pure image respin (D10) is safe in place.
func classifyUpdate(obs observed, dec declared) (mechanic, string) {
	if obs.Delivered == dec.Delivered && obs.Etcd == dec.Etcd && obs.Image == dec.Image {
		return noUpdate, "observed state already matches the declaration"
	}

	dKind, reason := dimension("deliveredVersion", obs.Delivered, dec.Delivered)
	if reason != "" {
		return replace, reason
	}

	if dec.Etcd != "" && obs.Etcd == "" {
		// The etcd line is declared but no member reports an operand
		// version: the move's etcd distance cannot be verified, so the
		// conservative verdict wins — never a patch restart across an
		// unknown WAL line (observed live: one mid-replacement pass with
		// an unpopulated serverVersion classified a line-crossing move
		// as in-place; harmless only because the roll had nothing left
		// to do).
		return replace, "spec.etcdVersion is declared but no member reports its operand version; the etcd line of the move cannot be verified"
	}

	if obs.Etcd != "" && dec.Etcd != "" {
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
		if obs.Delivered == dec.Delivered && obs.Etcd == dec.Etcd {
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
