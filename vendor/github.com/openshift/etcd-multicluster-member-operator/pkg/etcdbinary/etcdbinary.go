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
// and the parsers for that output: the version line and the platform line
// (#15). Both operators import it — the member operator for the pod-start
// stamp, the control operator for the canary preflight and the destination
// probes — so the two can never disagree about how a version or a platform
// is read. The package must stay dependency-free (standard library only):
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

// platformLine matches the platform line of `etcd --version` output: the
// binary's own GOOS/GOARCH, printed by every operand build as
// `Go OS/Arch: <goos>/<goarch>` (see testdata/, captured from the released
// operand images). Both halves are lower-case Go identifiers; anything else
// is not a platform the binary reported.
var platformLine = regexp.MustCompile(`^Go OS/Arch: ([a-z0-9]+)/([a-z0-9_]+)$`)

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

// ParsePlatformOutput extracts the GOOS and GOARCH the binary reported in
// the output of VersionCommand (or of any `etcd ... --version` invocation):
// the `Go OS/Arch: ` line. It requires exactly one such line; every other
// line (the version, Git SHA, Go version, a warning a flag probe's stderr
// interleaves) is ignored. Anything else fails closed and reports no
// platform: no line, a malformed line (no slash, an empty half, CRLF line
// endings, upper case, a bare `OS/Arch: ` without the `Go ` prefix), or two
// lines — identical or conflicting — because a platform that cannot be
// attributed to one report was not observed. Whether the reported platform
// is one a caller may act on is the caller's policy, not the parser's.
func ParsePlatformOutput(out string) (goos, goarch string, ok bool) {
	lines := 0
	for line := range strings.SplitSeq(out, "\n") {
		if m := platformLine.FindStringSubmatch(line); m != nil {
			lines++
			goos, goarch = m[1], m[2]
		}
	}
	if lines != 1 {
		return "", "", false
	}
	return goos, goarch, true
}
