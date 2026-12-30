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

// Package tuning resolves a quorum's user-facing tuning policy (#15) into
// the Member contract's effective workload configuration, and back into
// the applied form the EtcdCluster status reports. It is the one
// resolution shared by the control operator's projection, its update
// engine and its admission webhook, so what the webhook admits is what the
// projection stamps and the roll converges on. The user-facing shape is
// idiomatic Kubernetes — resource.Quantity compute fields, bounded typed
// integers — and the member transport shape is the vendored
// MemberEffectiveConfig; nothing converts silently: a quantity that cannot
// be rendered exactly in the member's units is an error, never a rounding.
package tuning

import (
	"fmt"
	"math"
	"slices"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation/field"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-member-operator/pkg/effectiveconfig"
)

// The conversion ceilings of the two quantity dimensions, kept just large
// enough that a value inside them cannot overflow the member contract's
// int32/int64 transport fields during conversion: the member API's own
// bounds (effectiveconfig) are the authority a resolved configuration is
// validated against.
var (
	cpuCeiling    = resource.MustParse("32")   // 32000m, the member API's CPU maximum
	memoryCeiling = resource.MustParse("64Gi") // the member API's memory maximum
	quotaCeiling  = resource.MustParse("8Gi")  // the member API's quota maximum, the baseline
)

// cpuMillis converts a CPU quantity into whole millicores, exactly: a
// value the millicore scale cannot represent (sub-millicore precision), a
// negative value or a value above the supported ceiling is an error, never
// a rounding. A nil quantity is unset and converts to 0.
func cpuMillis(p *resource.Quantity, path *field.Path) (int32, error) {
	if p == nil {
		return 0, nil
	}
	if p.Sign() <= 0 {
		// An explicit zero is not an unset field: a zero request or limit
		// means nothing in this policy, so it fails closed instead of
		// silently resolving to the baseline.
		return 0, fmt.Errorf("%s must be positive", path)
	}
	if p.Cmp(cpuCeiling) > 0 {
		return 0, fmt.Errorf("%s must be at most %s", path, cpuCeiling.String())
	}
	m := p.MilliValue()
	back := resource.NewMilliQuantity(m, resource.DecimalSI)
	if !p.Equal(*back) {
		return 0, fmt.Errorf("%s must be expressible in whole millicores", path)
	}
	if m > math.MaxInt32 {
		return 0, fmt.Errorf("%s exceeds the supported maximum", path)
	}
	return int32(m), nil
}

// bytesOf converts a storage quantity into whole bytes, exactly: a
// sub-byte value, a negative value or a value above the given ceiling is
// an error, never a rounding. A nil quantity is unset and converts to 0.
func bytesOf(p *resource.Quantity, ceiling resource.Quantity, path *field.Path) (int64, error) {
	if p == nil {
		return 0, nil
	}
	if p.Sign() <= 0 {
		return 0, fmt.Errorf("%s must be positive", path)
	}
	if p.Cmp(ceiling) > 0 {
		return 0, fmt.Errorf("%s must be at most %s", path, ceiling.String())
	}
	v := p.Value()
	back := resource.NewQuantity(v, resource.BinarySI)
	if !p.Equal(*back) {
		return 0, fmt.Errorf("%s must be expressible in whole bytes", path)
	}
	return v, nil
}

// memberConfigOf converts the user-facing tuning spec into the member
// contract's partial effective configuration: only the fields the user set
// carry values, so the member contract's own resolution (effectiveconfig.
// Resolve) fills the production baseline for the rest. The conversion is
// exact or fails; it never rounds.
func memberConfigOf(spec etcdclusterv1alpha1.TuningSpec) (*memberv1alpha1.MemberEffectiveConfig, error) {
	p := field.NewPath("spec", "tuning")
	// Required curve preferences are explicitly represented at this policy
	// boundary and rejected here (#15 RC): every supported operand binary
	// rejects the curve flag and ignores its environment counterpart, so a
	// policy that requires specific groups cannot be represented — never
	// silently approximated. The check is in the conversion every resolver
	// and validator runs, so the CRD's CEL rule, the webhook and the
	// reconcile-time validation all fail closed, whatever field-validation
	// mode the client used.
	if len(spec.TLS.CurvePreferences) > 0 {
		return nil, fmt.Errorf("%s: curve preferences are not supported: every supported operand binary rejects them; remove tls.curvePreferences and keep the Go runtime's negotiated groups",
			p.Child("tls", "curvePreferences"))
	}
	cfg := &memberv1alpha1.MemberEffectiveConfig{}
	var err error
	if cfg.BackendQuotaBytes, err = bytesOf(spec.BackendQuota, quotaCeiling, p.Child("backendQuota")); err != nil {
		return nil, err
	}
	cfg.SnapshotCount = spec.SnapshotCount
	cfg.HeartbeatIntervalMillis = spec.RaftTiming.HeartbeatIntervalMillis
	cfg.ElectionTimeoutMillis = spec.RaftTiming.ElectionTimeoutMillis
	if cfg.CPURequestMillis, err = cpuMillis(spec.Resources.CPURequest, p.Child("resources", "cpuRequest")); err != nil {
		return nil, err
	}
	if cfg.MemoryRequestBytes, err = bytesOf(spec.Resources.MemoryRequest, memoryCeiling,
		p.Child("resources", "memoryRequest")); err != nil {
		return nil, err
	}
	if cfg.CPULimitMillis, err = cpuMillis(spec.Resources.CPULimit, p.Child("resources", "cpuLimit")); err != nil {
		return nil, err
	}
	if cfg.MemoryLimitBytes, err = bytesOf(spec.Resources.MemoryLimit, memoryCeiling,
		p.Child("resources", "memoryLimit")); err != nil {
		return nil, err
	}
	cfg.PriorityClassName = spec.PriorityClassName
	cfg.LogLevel = spec.LogLevel
	cfg.TLSMinVersion = spec.TLS.MinVersion
	cfg.TLSCipherSuites = spec.TLS.CipherSuites
	return cfg, nil
}

// Resolve converts the user-facing tuning spec into the member contract's
// FULLY RESOLVED effective configuration (#15): every field the user left
// unset carries the production baseline value, explicitly, so the stored
// Member needs no schema defaulting to mean the same thing — what the
// projection stamps is what the plane runs, and the member CRD's own
// +default markers never fire on a field that is already present. The
// PARTIAL conversion is validated before the baseline fills it — the
// creation-time Raft pair and the limits-vs-requests rule are statements
// about what the user set, and resolution would mask them — and the
// resolved result is validated again, so an out-of-range or unsupported
// policy fails closed here, before anything is projected or rolled.
func Resolve(spec etcdclusterv1alpha1.TuningSpec) (*memberv1alpha1.MemberEffectiveConfig, error) {
	partial, err := memberConfigOf(spec)
	if err != nil {
		return nil, err
	}
	if errs := effectiveconfig.Validate(partial); len(errs) > 0 {
		return nil, errs.ToAggregate()
	}
	cfg := memberOfResolved(effectiveconfig.Resolve(partial))
	if errs := effectiveconfig.Validate(cfg); len(errs) > 0 {
		return nil, errs.ToAggregate()
	}
	return cfg, nil
}

// memberOfResolved renders the member contract's resolved form back into
// its transport shape: the one conversion the resolved revalidation and
// Validate share, so both judge exactly the configuration a member runs.
func memberOfResolved(res effectiveconfig.Resolved) *memberv1alpha1.MemberEffectiveConfig {
	return &memberv1alpha1.MemberEffectiveConfig{
		BackendQuotaBytes:       res.BackendQuotaBytes,
		SnapshotCount:           res.SnapshotCount,
		HeartbeatIntervalMillis: res.HeartbeatIntervalMillis,
		ElectionTimeoutMillis:   res.ElectionTimeoutMillis,
		CPURequestMillis:        res.CPURequestMillis,
		MemoryRequestBytes:      res.MemoryRequestBytes,
		CPULimitMillis:          res.CPULimitMillis,
		MemoryLimitBytes:        res.MemoryLimitBytes,
		PriorityClassName:       res.PriorityClassName,
		LogLevel:                res.LogLevel,
		MetricsLevel:            res.MetricsLevel,
		TLSMinVersion:           res.TLSMinVersion,
		TLSCipherSuites:         res.TLSCipherSuites,
	}
}

// Validate checks the user-facing tuning spec against every rule the
// conversion and the member contract enforce (#15): the exactness of the
// quantity conversions, the numeric bounds, the creation-time Raft timing
// pair and its ten-times margin, limits at least the requests, the TLS
// policy (the secure TLS 1.2 suite allowlist, and no suite list under a
// TLS 1.3 minimum), and the storage floor. The CRD schema states the
// structural rules; this is the one check that needs real quantity
// arithmetic. The PARTIAL conversion and the RESOLVED configuration are
// both validated — a limit the user set without a request undercuts the
// resolved baseline request even though it clears the partial pair — so
// admission, not only reconciliation, rejects what a member cannot run
// (#15 RC). An empty list means the spec is valid.
func Validate(spec etcdclusterv1alpha1.TuningSpec) field.ErrorList {
	var errs field.ErrorList
	partial, err := memberConfigOf(spec)
	if err != nil {
		return append(errs, field.Invalid(field.NewPath("spec", "tuning"), spec, err.Error()))
	}
	errs = append(errs, effectiveconfig.Validate(partial)...)
	errs = append(errs, effectiveconfig.Validate(
		memberOfResolved(effectiveconfig.Resolve(partial)))...)
	errs = append(errs, validateFloor(spec.MinimumDataVolumeSize)...)
	return errs
}

// minFloorBytes is the smallest storage floor a quorum may set (#15): the
// documented 1Gi, the same floor the backend quota's own bound starts at.
var minFloorBytes = resource.MustParse("1Gi")

// validateFloor grammar-checks the per-quorum data-volume floor (#15): a
// set floor must be positive, expressible in whole bytes and at least 1Gi
// — the same exactness rule the other quantity fields enforce, checked at
// admission instead of only when a claim is sized.
func validateFloor(floor *resource.Quantity) field.ErrorList {
	var errs field.ErrorList
	if floor == nil {
		return nil
	}
	p := field.NewPath("spec", "tuning", "minimumDataVolumeSize")
	if floor.Sign() <= 0 {
		return append(errs, field.Invalid(p, floor.String(), "the value must be positive"))
	}
	v := floor.Value()
	back := resource.NewQuantity(v, resource.BinarySI)
	if !floor.Equal(*back) {
		return append(errs, field.Invalid(p, floor.String(), "the value must be expressible in whole bytes"))
	}
	if floor.Cmp(minFloorBytes) < 0 {
		return append(errs, field.Invalid(p, floor.String(),
			fmt.Sprintf("the value must be at least %s", minFloorBytes.String())))
	}
	return errs
}

// AppliedOf renders a resolved member configuration into the applied form
// the EtcdCluster status reports (#15). A nil configuration — a legacy
// quorum's — renders the zero form (not Configured). Quantities are rebuilt
// from the transport integers, so the round trip through the API server
// carries exactly the applied values.
func AppliedOf(cfg *memberv1alpha1.MemberEffectiveConfig) etcdclusterv1alpha1.AppliedTuningConfig {
	if cfg == nil {
		return etcdclusterv1alpha1.AppliedTuningConfig{}
	}
	out := etcdclusterv1alpha1.AppliedTuningConfig{
		BackendQuota:            resource.NewQuantity(cfg.BackendQuotaBytes, resource.BinarySI),
		SnapshotCount:           cfg.SnapshotCount,
		HeartbeatIntervalMillis: cfg.HeartbeatIntervalMillis,
		ElectionTimeoutMillis:   cfg.ElectionTimeoutMillis,
		CPURequest:              resource.NewMilliQuantity(int64(cfg.CPURequestMillis), resource.DecimalSI),
		MemoryRequest:           resource.NewQuantity(cfg.MemoryRequestBytes, resource.BinarySI),
		PriorityClassName:       cfg.PriorityClassName,
		LogLevel:                cfg.LogLevel,
		TLSMinVersion:           cfg.TLSMinVersion,
		TLSCipherSuites:         slices.Clone(cfg.TLSCipherSuites),
	}
	if cfg.CPULimitMillis > 0 {
		out.CPULimit = resource.NewMilliQuantity(int64(cfg.CPULimitMillis), resource.DecimalSI)
	}
	if cfg.MemoryLimitBytes > 0 {
		out.MemoryLimit = resource.NewQuantity(cfg.MemoryLimitBytes, resource.BinarySI)
	}
	return out
}

// MemberConfigOf renders the applied form back into the member contract's
// fully resolved configuration: the rollback target of a failed tuning
// roll, built from exactly what the status says the members ran. An unset
// applied configuration — a legacy quorum — renders nil. The metrics
// level is the one resolved field the applied form does not carry (it is
// fixed, not user-tunable), so it is restored from the member contract's
// resolved baseline.
func MemberConfigOf(applied etcdclusterv1alpha1.AppliedTuningConfig) *memberv1alpha1.MemberEffectiveConfig {
	if !applied.Configured() {
		return nil
	}
	cfg := &memberv1alpha1.MemberEffectiveConfig{
		SnapshotCount:           applied.SnapshotCount,
		HeartbeatIntervalMillis: applied.HeartbeatIntervalMillis,
		ElectionTimeoutMillis:   applied.ElectionTimeoutMillis,
		PriorityClassName:       applied.PriorityClassName,
		LogLevel:                applied.LogLevel,
		MetricsLevel:            effectiveconfig.MetricsLevelExtensive,
		TLSMinVersion:           applied.TLSMinVersion,
		TLSCipherSuites:         slices.Clone(applied.TLSCipherSuites),
	}
	if applied.BackendQuota != nil {
		cfg.BackendQuotaBytes = applied.BackendQuota.Value()
	}
	if applied.CPURequest != nil {
		cfg.CPURequestMillis = int32(applied.CPURequest.MilliValue())
	}
	if applied.MemoryRequest != nil {
		cfg.MemoryRequestBytes = applied.MemoryRequest.Value()
	}
	if applied.CPULimit != nil {
		cfg.CPULimitMillis = int32(applied.CPULimit.MilliValue())
	}
	if applied.MemoryLimit != nil {
		cfg.MemoryLimitBytes = applied.MemoryLimit.Value()
	}
	return cfg
}

// Equal reports whether two applied tuning configurations carry the same
// resolved values. Quantities are compared by value — the applied form
// may have round-tripped through the API server, whose parse rebuilds a
// struct a DeepEqual could not match — and an unset configuration equals
// only an unset one.
func Equal(a, b etcdclusterv1alpha1.AppliedTuningConfig) bool {
	if !a.Configured() || !b.Configured() {
		return a.Configured() == b.Configured()
	}
	switch {
	case a.SnapshotCount != b.SnapshotCount,
		a.HeartbeatIntervalMillis != b.HeartbeatIntervalMillis,
		a.ElectionTimeoutMillis != b.ElectionTimeoutMillis,
		a.PriorityClassName != b.PriorityClassName,
		a.LogLevel != b.LogLevel,
		a.TLSMinVersion != b.TLSMinVersion,
		len(a.TLSCipherSuites) != len(b.TLSCipherSuites):
		return false
	}
	for i := range a.TLSCipherSuites {
		if a.TLSCipherSuites[i] != b.TLSCipherSuites[i] {
			return false
		}
	}
	quantityEqual := func(x, y *resource.Quantity) bool {
		if x == nil || y == nil {
			return x == y // unset equals only unset
		}
		return x.Equal(*y)
	}
	return quantityEqual(a.BackendQuota, b.BackendQuota) &&
		quantityEqual(a.CPURequest, b.CPURequest) &&
		quantityEqual(a.MemoryRequest, b.MemoryRequest) &&
		quantityEqual(a.CPULimit, b.CPULimit) &&
		quantityEqual(a.MemoryLimit, b.MemoryLimit)
}

// LegacyQuotaBytes is the backend quota a member without an effective
// configuration runs: the etcd binary's 2 GiB default, measured on every
// supported payload (#15 evidence). It is the conservative floor a legacy
// quorum's quota reductions are checked against — the members carry no
// recorded quota, but the binary's default is known.
const LegacyQuotaBytes int64 = 2147483648

// QuotaBytesOf returns the backend quota an applied tuning configuration
// records: the recorded value, or the legacy binary default when none does
// (a legacy quorum's members run without --quota-backend-bytes).
func QuotaBytesOf(applied etcdclusterv1alpha1.AppliedTuningConfig) int64 {
	if !applied.Configured() {
		return LegacyQuotaBytes
	}
	return applied.BackendQuota.Value()
}

// MaintenanceOf resolves a quorum's effective maintenance mode (#15):
// spec.tuning.maintenance when set — on any quorum, adopted or legacy,
// because the election is separate from the workload policy — else the
// workload-adoption default: Automatic for a baseline quorum and for a
// legacy quorum whose workload settings were adopted or applied, Disabled
// for a legacy quorum that carries no effective configuration.
// Single-voter quorums never defragment under either mode; that gate
// belongs to the maintenance phase.
func MaintenanceOf(q *etcdclusterv1alpha1.EtcdCluster) string {
	if q.Spec.Tuning.Maintenance != "" {
		return q.Spec.Tuning.Maintenance
	}
	if maintenanceAdopted(q) {
		return etcdclusterv1alpha1.MaintenanceAutomatic
	}
	return etcdclusterv1alpha1.MaintenanceDisabled
}

// maintenanceAdopted reports whether the quorum's WORKLOAD is under the
// tuning contract (#15): a baseline stamp, an explicitly set workload
// field, or an applied configuration a completed enrollment recorded. A
// maintenance-only spec on a legacy quorum adopts nothing.
func maintenanceAdopted(q *etcdclusterv1alpha1.EtcdCluster) bool {
	if q.Spec.Tuning.WorkloadConfigured() || q.Status.Tuning.AppliedConfig.Configured() {
		return true
	}
	return q.Status.Tuning.Adoption == etcdclusterv1alpha1.TuningAdoptionBaseline
}
