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

// Package version parses and orders etcd operand image versions
// (ADR-0018). Only the core vX.Y.Z participates in ordering; build
// suffixes after the first hyphen (-dev, -hotfix1, -sha1…) are tolerated
// and ignored, so customer-fix image swaps do not trip the downgrade
// guard.
package version

import (
	"fmt"
	"strconv"
	"strings"
)

// Version is the comparable core of an operand image tag.
type Version struct {
	Major, Minor, Patch int
}

// Parse extracts and parses the core version from an image reference
// (registry[:port]/name:vX.Y.Z[-suffix]). The leading "v" is optional.
// ok is false when the reference carries no parseable numeric core —
// for example :latest, :dev, or digest pinning.
func Parse(image string) (Version, bool) {
	i := strings.LastIndex(image, ":")
	if i < 0 || i == len(image)-1 {
		return Version{}, false
	}
	tag := image[i+1:]
	if j := strings.Index(tag, "-"); j >= 0 {
		tag = tag[:j]
	}
	tag = strings.TrimPrefix(tag, "v")

	parts := strings.Split(tag, ".")
	if len(parts) != 3 {
		return Version{}, false
	}
	nums := make([]int, 3)
	for k, p := range parts {
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 {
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

// String renders the core version (no suffix), the form etcd reports as
// its server version.
func (v Version) String() string {
	return fmt.Sprintf("%d.%d.%d", v.Major, v.Minor, v.Patch)
}
