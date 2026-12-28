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

package v1alpha1

import (
	"slices"

	"k8s.io/apimachinery/pkg/util/validation/field"
)

// The linux GOARCH values a Member may name in
// spec.verifiedArchitectures (#15): the kubernetes.io/arch node label
// values of the architectures the member operand publishes linux
// binaries for. The CRD marker on the field states the same values as
// string literals (markers cannot reference constants), so a change must
// move both; the tests pin the two together.
const (
	// ArchAMD64 is the x86-64 linux GOARCH.
	ArchAMD64 = "amd64"
	// ArchARM64 is the 64-bit ARM linux GOARCH.
	ArchARM64 = "arm64"
	// ArchPPC64LE is the little-endian 64-bit PowerPC linux GOARCH.
	ArchPPC64LE = "ppc64le"
	// ArchS390X is the 64-bit IBM Z linux GOARCH.
	ArchS390X = "s390x"
)

// SupportedVerifiedArchitectures is the complete allowlist of
// spec.verifiedArchitectures values (#15), in API order.
var SupportedVerifiedArchitectures = []string{ArchAMD64, ArchARM64, ArchPPC64LE, ArchS390X}

// verifiedArchitecturesPath is the field path Validate reports under.
var verifiedArchitecturesPath = field.NewPath("spec", "verifiedArchitectures")

// ValidateVerifiedArchitectures checks archs against every rule the CRD
// schema also states (#15): each value must be one of the supported
// linux GOARCH values, and no value may repeat — the list is a set. The
// webhook calls it on create — the CRD schema rejects the same input
// first, this keeps direct calls on the validator honest — and the
// member controller calls it as its own fail-closed gate: a restriction
// the renderer cannot project must never shape a pod. An absent (nil or
// empty) list is the legacy no-restriction state and validates clean.
func ValidateVerifiedArchitectures(archs []string) field.ErrorList {
	if len(archs) == 0 {
		return nil
	}
	var errs field.ErrorList
	seen := make(map[string]bool, len(archs))
	for i, arch := range archs {
		if !slices.Contains(SupportedVerifiedArchitectures, arch) {
			errs = append(errs, field.NotSupported(verifiedArchitecturesPath.Index(i), arch,
				SupportedVerifiedArchitectures))
		}
		if seen[arch] {
			errs = append(errs, field.Duplicate(verifiedArchitecturesPath.Index(i), arch))
		}
		seen[arch] = true
	}
	return errs
}
