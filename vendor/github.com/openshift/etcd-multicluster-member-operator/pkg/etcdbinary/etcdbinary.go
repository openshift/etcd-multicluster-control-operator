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

// Package etcdbinary is the shared contract for measuring an etcd version
// by executing the binary of an image (#44, ADR-0042): one command that
// runs `etcd --version` with its output captured as a termination message,
// and one parser for that output. Both operators import it — the member
// operator for the pod-start stamp, the control operator for the canary
// preflight — so the two can never disagree about how a version is
// measured. The package must stay dependency-free (standard library only):
// the control operator picks it up through vendoring.
package etcdbinary

import (
	"regexp"
	"strings"
)

// Binary and shell paths inside the OpenShift etcd image layout (#16:
// etcd, etcdctl and etcdutl at /usr/bin, sh and curl alongside them).
// Defined once here because the member pod's gate script — the bootstrap
// wait, the snapshot restore (#6) and the readiness probe — its join wipe
// and the version command all address the same binaries; the member
// operator references these constants instead of keeping its own.
const (
	EtcdBin    = "/usr/bin/etcd"
	EtcdctlBin = "/usr/bin/etcdctl"
	EtcdutlBin = "/usr/bin/etcdutl"
	CurlBin    = "/usr/bin/curl"
	ShBin      = "/usr/bin/sh"
)

// VersionCommand is the command the etcd-version init container and the
// control operator's canary run: execute the operand's own etcd binary
// and capture `etcd --version` as the container's termination message,
// where the controllers read it without needing pod logs.
var VersionCommand = []string{ShBin, "-ec", EtcdBin + " --version > /dev/termination-log"}

// versionLine matches one line of `etcd --version` output: the version
// line proper, a plain X.Y.Z with no pre-release suffix and no v prefix.
var versionLine = regexp.MustCompile(`^etcd Version: (\d+\.\d+\.\d+)$`)

// ParseVersionOutput extracts the etcd version from the output of
// VersionCommand. It requires exactly one version line; every other line
// (Git SHA, Go version, OS/Arch) is ignored. Anything else — empty
// output, garbage, a pre-release or v-prefixed version, two version
// lines, CRLF line endings — fails closed: a version that cannot be
// parsed is a version that was not measured.
func ParseVersionOutput(out string) (string, bool) {
	var version string
	lines := 0
	for line := range strings.SplitSeq(out, "\n") {
		if m := versionLine.FindStringSubmatch(line); m != nil {
			lines++
			version = m[1]
		}
	}
	if lines != 1 {
		return "", false
	}
	return version, true
}
