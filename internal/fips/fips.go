// Package fips reports and enforces the operator's FIPS 140-3 posture.
//
// The operators build on Red Hat Hardened Images with Go's certified FIPS
// 140-3 module (GOFIPS140=certified, ADR-0033) and declare
// //go:debug fips140=on in cmd/main.go, so the mode is active unless a
// GODEBUG in the container environment turns it off. This package reports
// the runtime truth and lets the process fail closed when the mode is
// required but missing.
package fips

import (
	"crypto/fips140"
	"fmt"
)

// Enabled reports whether Go's FIPS 140-3 mode is active in this process.
func Enabled() bool { return fips140.Enabled() }

// Module returns the version of the Go FIPS 140-3 module compiled into the
// binary.
func Module() string { return fips140.Version() }

// Enforce returns an error when required is set and FIPS 140-3 mode is not
// active, so the operator fails closed instead of serving traffic with
// non-compliant crypto.
func Enforce(required bool) error {
	if !required || Enabled() {
		return nil
	}
	return fmt.Errorf("FIPS 140-3 mode is required but not active (module %s): "+
		"the container environment overrode GODEBUG (ADR-0033)", Module())
}
