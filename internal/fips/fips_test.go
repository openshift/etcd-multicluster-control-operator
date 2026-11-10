package fips

import "testing"

// The mode is a property of the built binary and its environment (the
// //go:debug directive lives in cmd/main.go), so these tests assert the
// contract of Enforce against whatever mode the test process runs in
// rather than hard-coding a mode.
func TestEnforceWhenNotRequired(t *testing.T) {
	if err := Enforce(false); err != nil {
		t.Fatalf("Enforce(false) = %v, want nil regardless of FIPS mode", err)
	}
}

func TestEnforceMatchesActiveMode(t *testing.T) {
	err := Enforce(true)
	switch {
	case Enabled() && err != nil:
		t.Fatalf("Enforce(true) = %v while FIPS mode is active, want nil", err)
	case !Enabled() && err == nil:
		t.Fatal("Enforce(true) = nil while FIPS mode is inactive, want an error")
	}
}
