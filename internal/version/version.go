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

// Package version parses and orders etcd versions (ADR-0018, amended by
// ADR-0025 and ADR-0042). OpenShift etcd images are tagged by OCP
// version and pinned by digest, so the image reference itself carries
// no parseable etcd version — the version is measured by executing the
// binary (#44).
package version

import (
	"fmt"
	"strconv"
	"strings"
)

// Version is the comparable core of an etcd version.
type Version struct {
	Major, Minor, Patch int
}

// Parse parses a core version string (X.Y.Z; a leading "v" is
// tolerated). ok is false for anything without exactly three numeric
// components — the form the CRD pattern on spec.deliveredVersion already
// restricts, so the webhook never sees a half-parsed field.
func Parse(s string) (Version, bool) {
	s = strings.TrimPrefix(s, "v")
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return Version{}, false
	}
	nums := make([]int, 3)
	for k, p := range parts {
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 || p != strconv.Itoa(n) {
			return Version{}, false
		}
		nums[k] = n
	}
	return Version{Major: nums[0], Minor: nums[1], Patch: nums[2]}, true
}

// Before reports whether v sorts strictly before o — any component
// decrease (major, minor, or patch) counts, matching etcd's upgrade-only
// constraint (ADR-0018).
func (v Version) Before(o Version) bool {
	if v.Major != o.Major {
		return v.Major < o.Major
	}
	if v.Minor != o.Minor {
		return v.Minor < o.Minor
	}
	return v.Patch < o.Patch
}

// String renders the core version — the form etcd reports as its
// server version.
func (v Version) String() string {
	return fmt.Sprintf("%d.%d.%d", v.Major, v.Minor, v.Patch)
}

// Line renders the major.minor line of v — the unit an etcd WAL format
// belongs to ("3.6" for 3.6.16).
func (v Version) Line() string {
	return fmt.Sprintf("%d.%d", v.Major, v.Minor)
}

// Kind classifies the distance between two versions by the most
// significant component that differs.
type Kind int

const (
	// Unknown means one side is unset or was never parsed; the caller
	// decides, and every caller in this operator fails closed.
	Unknown Kind = iota
	// Same means the versions are equal.
	Same
	// Patch means only the patch component differs.
	Patch
	// Minor means the minor component differs within one major line.
	Minor
	// Major means the major component differs.
	Major
)

// String renders the kind for update reasons and conditions.
func (k Kind) String() string {
	switch k {
	case Same:
		return "same"
	case Patch:
		return "patch"
	case Minor:
		return "minor"
	case Major:
		return "major"
	default:
		return "unknown"
	}
}

// Delta classifies the move from a to b; b is the target side. A zero
// (unset or never-parsed) side yields Unknown so the caller can fail
// closed rather than guess a distance.
func Delta(a, b Version) Kind {
	if a == (Version{}) || b == (Version{}) {
		return Unknown
	}
	switch {
	case a.Major != b.Major:
		return Major
	case a.Minor != b.Minor:
		return Minor
	case a.Patch != b.Patch:
		return Patch
	}
	return Same
}
