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

// Package effectiveconfig holds the single resolution, validation and
// flag render of a Member's effective workload configuration (#15): the
// production baseline, the supported bounds and the canonical etcd args.
// It sits outside api/v1alpha1 on purpose — the resolved form is a Go
// helper, never a CRD schema — and is shared by the member operator's
// renderer, its admission webhook and the control operator, which vendors
// this module: both operators derive the same effective values from the
// same input, so what control projects is what the plane runs.
package effectiveconfig

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation/field"

	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// The production baseline and the supported bounds of a Member's effective
// workload configuration (#15). The CRD markers on
// memberv1alpha1.MemberEffectiveConfig state the same numbers as literals
// (markers cannot reference constants), so a change must move both; the
// tests pin the two together.
const (
	// DefaultBackendQuotaBytes is the baseline etcd backend quota: 8 GiB,
	// the HyperShift production value. Quotas below it are accepted (down
	// to MinBackendQuotaBytes); quotas above it are not supported.
	DefaultBackendQuotaBytes int64 = 8589934592
	// MinBackendQuotaBytes is the smallest supported backend quota: 1 GiB.
	MinBackendQuotaBytes int64 = 1073741824
	// MaxBackendQuotaBytes caps the backend quota at the baseline, 8 GiB.
	MaxBackendQuotaBytes int64 = DefaultBackendQuotaBytes

	// DefaultSnapshotCount is the baseline Raft snapshot interval: a
	// snapshot every 10,000 entries, the HyperShift production value.
	DefaultSnapshotCount int32 = 10000
	// MinSnapshotCount is the smallest supported snapshot interval.
	MinSnapshotCount int32 = 1000
	// MaxSnapshotCount is the largest supported snapshot interval (the
	// etcd 3.5 binary default).
	MaxSnapshotCount int32 = 100000

	// DefaultHeartbeatIntervalMillis and DefaultElectionTimeoutMillis are
	// the baseline Raft timing pair: the measured binary defaults
	// (100/1000 ms), one pair per quorum, creation-time only.
	DefaultHeartbeatIntervalMillis int32 = 100
	DefaultElectionTimeoutMillis   int32 = 1000
	// MinHeartbeatIntervalMillis and MaxHeartbeatIntervalMillis bound the
	// heartbeat interval around the measured profile.
	MinHeartbeatIntervalMillis int32 = 100
	MaxHeartbeatIntervalMillis int32 = 5000
	// MinElectionTimeoutMillis is the conservative floor of the election
	// timeout (the binary accepts 5x the heartbeat; the API keeps the 10x
	// operating margin).
	MinElectionTimeoutMillis int32 = 1000
	// MaxElectionTimeoutMillis is the etcd binary's 50,000 ms ceiling.
	MaxElectionTimeoutMillis int32 = 50000

	// DefaultCPURequestMillis and DefaultMemoryRequestBytes are the
	// baseline etcd container requests: 300m CPU and 600Mi memory, the
	// HyperShift production values.
	DefaultCPURequestMillis   int32 = 300
	DefaultMemoryRequestBytes int64 = 629145600
	MinCPURequestMillis       int32 = 10
	MaxCPURequestMillis       int32 = 32000
	MinMemoryRequestBytes     int64 = 33554432
	MaxMemoryRequestBytes     int64 = 68719476736
	// MinCPULimitMillis, MaxCPULimitMillis, MinMemoryLimitBytes and
	// MaxMemoryLimitBytes bound the optional limits (same bounds as the
	// requests; omitted limits mean no limit).
	MinCPULimitMillis   int32 = MinCPURequestMillis
	MaxCPULimitMillis   int32 = MaxCPURequestMillis
	MinMemoryLimitBytes int64 = MinMemoryRequestBytes
	MaxMemoryLimitBytes int64 = MaxMemoryRequestBytes

	// DefaultMemberPriorityClassName is the baseline pod priority class:
	// the non-global-default, non-preempting class the member manifests
	// install on every data plane (#15).
	DefaultMemberPriorityClassName = "etcd-multicluster-member"

	// Enum values of the effective configuration's level fields.
	LogLevelNormal    = "Normal"
	LogLevelDebug     = "Debug"
	MetricsLevelBasic = "Basic"
	// MetricsLevelExtensive is the baseline metrics exposure.
	MetricsLevelExtensive = "Extensive"
	// TLSMinVersion12 is the baseline TLS minimum; TLSMinVersion13 raises
	// it and forbids an explicit suite list.
	TLSMinVersion12 = "VersionTLS12"
	TLSMinVersion13 = "VersionTLS13"
)

// SupportedTLSCipherSuites is the complete allowlist of TLS 1.2 cipher
// suites an effective configuration may name, by IANA name (#15): AEAD
// suites with forward-secret ECDHE key exchange only. TLS 1.3 suites are
// not configurable and curve preferences are not configurable at all — no
// field exists for either, and none may be added without measured support
// across every supported operand binary.
var SupportedTLSCipherSuites = []string{
	"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
	"TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384",
	"TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256",
	"TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384",
	"TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256",
	"TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256",
}

// etcdLogLevel maps the API's log levels to etcd --log-level values.
var etcdLogLevel = map[string]string{
	LogLevelNormal: "info",
	LogLevelDebug:  "debug",
}

// etcdTLSMinVersion maps the API's TLS versions to etcd
// --tls-min-version values.
var etcdTLSMinVersion = map[string]string{
	TLSMinVersion12: "TLS1.2",
	TLSMinVersion13: "TLS1.3",
}

// Resolved is a MemberEffectiveConfig with every unset field resolved to
// the production baseline (#15): the one resolution of a member's tuning,
// shared by the member operator's renderer and the control operator's
// projection. Its json tags are the canonical serialization Identity
// fingerprints, so a renamed field changes the identity deliberately, not
// by accident.
type Resolved struct {
	// BackendQuotaBytes is the resolved backend quota, in bytes.
	BackendQuotaBytes int64 `json:"backendQuotaBytes"`
	// SnapshotCount is the resolved Raft snapshot interval, in entries.
	SnapshotCount int32 `json:"snapshotCount"`
	// HeartbeatIntervalMillis is the resolved Raft heartbeat, in ms.
	HeartbeatIntervalMillis int32 `json:"heartbeatIntervalMillis"`
	// ElectionTimeoutMillis is the resolved Raft election timeout, in ms.
	ElectionTimeoutMillis int32 `json:"electionTimeoutMillis"`
	// CPURequestMillis is the resolved CPU request, in millicores.
	CPURequestMillis int32 `json:"cpuRequestMillis"`
	// MemoryRequestBytes is the resolved memory request, in bytes.
	MemoryRequestBytes int64 `json:"memoryRequestBytes"`
	// CPULimitMillis is the resolved CPU limit, in millicores, or 0 for no
	// limit.
	CPULimitMillis int32 `json:"cpuLimitMillis"`
	// MemoryLimitBytes is the resolved memory limit, in bytes, or 0 for no
	// limit.
	MemoryLimitBytes int64 `json:"memoryLimitBytes"`
	// PriorityClassName is the resolved pod priority class.
	PriorityClassName string `json:"priorityClassName"`
	// LogLevel is the resolved log level (Normal or Debug).
	LogLevel string `json:"logLevel"`
	// MetricsLevel is the resolved metrics exposure (Basic or Extensive).
	MetricsLevel string `json:"metricsLevel"`
	// TLSMinVersion is the resolved TLS minimum (VersionTLS12 or
	// VersionTLS13).
	TLSMinVersion string `json:"tlsMinVersion"`
	// TLSCipherSuites is the resolved TLS 1.2 suite list, in order, or
	// empty for the Go runtime's defaults.
	TLSCipherSuites []string `json:"tlsCipherSuites,omitempty"`
}

// Identity is the canonical fingerprint of the resolved configuration
// (#15): 16 lowercase hex characters, the first 8 bytes of the SHA-256 of
// the canonical JSON encoding — the same convention as the member pod's
// template-hash annotation. Both operators derive it from the same
// resolved values through this one function, so the member operator can
// report the identity it OBSERVED running (only once the live pod matches
// the current render, never straight from spec) and the control operator
// can compute the identity of its target and require the two to match: a
// member rendered by an older operator, or carrying any other tuning,
// reports something else or nothing, and the gate fails closed. It is
// stable across calls and processes; the test suite pins the baseline's
// identity so an accidental change of the encoding is caught.
func (r Resolved) Identity() string {
	b, err := json.Marshal(r)
	if err != nil {
		// Marshal of Resolved cannot fail; a constant keeps a hypothetical
		// failure from ever matching a real identity.
		return "unhashable"
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}

// Resolve returns cfg with every unset field resolved to the production
// baseline (#15). It is nil-safe: a nil config resolves to the pure
// baseline, which is what a fresh quorum with no user opinion runs, but a
// Member with a nil spec.effectiveConfig never reaches it — its render
// stays legacy. Resolve normalizes only unset fields; values outside the
// supported bounds or enums pass through untouched and are Validate's to
// reject.
func Resolve(cfg *memberv1alpha1.MemberEffectiveConfig) Resolved {
	res := Resolved{
		BackendQuotaBytes:       DefaultBackendQuotaBytes,
		SnapshotCount:           DefaultSnapshotCount,
		HeartbeatIntervalMillis: DefaultHeartbeatIntervalMillis,
		ElectionTimeoutMillis:   DefaultElectionTimeoutMillis,
		CPURequestMillis:        DefaultCPURequestMillis,
		MemoryRequestBytes:      DefaultMemoryRequestBytes,
		PriorityClassName:       DefaultMemberPriorityClassName,
		LogLevel:                LogLevelNormal,
		MetricsLevel:            MetricsLevelExtensive,
		TLSMinVersion:           TLSMinVersion12,
	}
	if cfg == nil {
		return res
	}
	if cfg.BackendQuotaBytes != 0 {
		res.BackendQuotaBytes = cfg.BackendQuotaBytes
	}
	if cfg.SnapshotCount != 0 {
		res.SnapshotCount = cfg.SnapshotCount
	}
	if cfg.HeartbeatIntervalMillis != 0 {
		res.HeartbeatIntervalMillis = cfg.HeartbeatIntervalMillis
	}
	if cfg.ElectionTimeoutMillis != 0 {
		res.ElectionTimeoutMillis = cfg.ElectionTimeoutMillis
	}
	if cfg.CPURequestMillis != 0 {
		res.CPURequestMillis = cfg.CPURequestMillis
	}
	if cfg.MemoryRequestBytes != 0 {
		res.MemoryRequestBytes = cfg.MemoryRequestBytes
	}
	res.CPULimitMillis = cfg.CPULimitMillis
	res.MemoryLimitBytes = cfg.MemoryLimitBytes
	if cfg.PriorityClassName != "" {
		res.PriorityClassName = cfg.PriorityClassName
	}
	if cfg.LogLevel != "" {
		res.LogLevel = cfg.LogLevel
	}
	if cfg.MetricsLevel != "" {
		res.MetricsLevel = cfg.MetricsLevel
	}
	if cfg.TLSMinVersion != "" {
		res.TLSMinVersion = cfg.TLSMinVersion
	}
	if len(cfg.TLSCipherSuites) > 0 {
		res.TLSCipherSuites = slices.Clone(cfg.TLSCipherSuites)
	}
	return res
}

// EtcdArgs returns the canonical etcd flags the resolved configuration
// renders, in a fixed order. These are the only tuning flags a member
// with an effective configuration carries (#15): no flag exists for
// unsafe fsync, curve preferences, WAL settings, corruption checks or any
// free-form environment. The flags apply to every launch — bootstrap,
// restore, restart and replacement — because they travel as static
// container args.
func (r Resolved) EtcdArgs() []string {
	args := []string{
		fmt.Sprintf("--quota-backend-bytes=%d", r.BackendQuotaBytes),
		fmt.Sprintf("--snapshot-count=%d", r.SnapshotCount),
		fmt.Sprintf("--heartbeat-interval=%d", r.HeartbeatIntervalMillis),
		fmt.Sprintf("--election-timeout=%d", r.ElectionTimeoutMillis),
		fmt.Sprintf("--log-level=%s", etcdLogLevel[r.LogLevel]),
		fmt.Sprintf("--metrics=%s", strings.ToLower(r.MetricsLevel)),
		fmt.Sprintf("--tls-min-version=%s", etcdTLSMinVersion[r.TLSMinVersion]),
	}
	if len(r.TLSCipherSuites) > 0 {
		args = append(args, fmt.Sprintf("--cipher-suites=%s", strings.Join(r.TLSCipherSuites, ",")))
	}
	return args
}

// Resources returns the etcd container's requests and limits: the resolved
// requests always, and a limits entry for each limit the configuration
// sets (no limits by default, the production baseline).
func (r Resolved) Resources() corev1.ResourceRequirements {
	out := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    *resource.NewMilliQuantity(int64(r.CPURequestMillis), resource.DecimalSI),
			corev1.ResourceMemory: *resource.NewQuantity(r.MemoryRequestBytes, resource.BinarySI),
		},
	}
	if r.CPULimitMillis > 0 || r.MemoryLimitBytes > 0 {
		limits := corev1.ResourceList{}
		if r.CPULimitMillis > 0 {
			limits[corev1.ResourceCPU] = *resource.NewMilliQuantity(int64(r.CPULimitMillis), resource.DecimalSI)
		}
		if r.MemoryLimitBytes > 0 {
			limits[corev1.ResourceMemory] = *resource.NewQuantity(r.MemoryLimitBytes, resource.BinarySI)
		}
		out.Limits = limits
	}
	return out
}

// configPath is the field path Validate reports under: the projected
// Member's spec.effectiveConfig.
var configPath = field.NewPath("spec", "effectiveConfig")

// Validate checks cfg against every rule the CRD schema also states
// (#15): the numeric bounds, the creation-time Raft timing pair and its
// ten-times margin, limits at least the requests, the priority class name
// length, the level enums and the TLS policy (the secure TLS 1.2 suite
// allowlist, and no suite list under a TLS 1.3 minimum). The webhook
// calls it on create — the CRD schema rejects the same input first, this
// keeps direct calls honest — and the member controller calls it as its
// own fail-closed gate: a configuration the renderer cannot launch must
// never shape a pod. It returns an empty list when cfg is nil or valid.
func Validate(cfg *memberv1alpha1.MemberEffectiveConfig) field.ErrorList {
	if cfg == nil {
		return nil
	}
	var errs field.ErrorList
	p := configPath
	boundInt64 := func(name string, value, min, max int64) {
		if value != 0 && (value < min || value > max) {
			errs = append(errs, field.Invalid(p.Child(name), value,
				fmt.Sprintf("the value must be between %d and %d, inclusive", min, max)))
		}
	}
	boundInt64("backendQuotaBytes", cfg.BackendQuotaBytes, MinBackendQuotaBytes, MaxBackendQuotaBytes)
	boundInt64("memoryRequestBytes", cfg.MemoryRequestBytes, MinMemoryRequestBytes, MaxMemoryRequestBytes)
	boundInt64("memoryLimitBytes", cfg.MemoryLimitBytes, MinMemoryLimitBytes, MaxMemoryLimitBytes)

	boundInt32 := func(name string, value, min, max int32) {
		if value != 0 && (value < min || value > max) {
			errs = append(errs, field.Invalid(p.Child(name), value,
				fmt.Sprintf("the value must be between %d and %d, inclusive", min, max)))
		}
	}
	boundInt32("snapshotCount", cfg.SnapshotCount, MinSnapshotCount, MaxSnapshotCount)
	boundInt32("heartbeatIntervalMillis", cfg.HeartbeatIntervalMillis,
		MinHeartbeatIntervalMillis, MaxHeartbeatIntervalMillis)
	boundInt32("electionTimeoutMillis", cfg.ElectionTimeoutMillis,
		MinElectionTimeoutMillis, MaxElectionTimeoutMillis)
	boundInt32("cpuRequestMillis", cfg.CPURequestMillis, MinCPURequestMillis, MaxCPURequestMillis)
	boundInt32("cpuLimitMillis", cfg.CPULimitMillis, MinCPULimitMillis, MaxCPULimitMillis)

	// The Raft timing pair: both fields or neither (#15, creation-time
	// only until mixed-timing rolls are qualified).
	if (cfg.HeartbeatIntervalMillis != 0) != (cfg.ElectionTimeoutMillis != 0) {
		errs = append(errs, field.Invalid(p, cfg,
			"heartbeatIntervalMillis and electionTimeoutMillis are a creation-time pair: set both or neither"))
	}
	if cfg.HeartbeatIntervalMillis != 0 && cfg.ElectionTimeoutMillis != 0 &&
		cfg.ElectionTimeoutMillis < 10*cfg.HeartbeatIntervalMillis {
		errs = append(errs, field.Invalid(p.Child("electionTimeoutMillis"), cfg.ElectionTimeoutMillis,
			fmt.Sprintf("the value must be at least ten times heartbeatIntervalMillis (%d)", 10*cfg.HeartbeatIntervalMillis)))
	}
	// Limits never undercut the requests they cap.
	if cfg.CPULimitMillis != 0 && cfg.CPULimitMillis < cfg.CPURequestMillis {
		errs = append(errs, field.Invalid(p.Child("cpuLimitMillis"), cfg.CPULimitMillis,
			"the value must be greater than or equal to cpuRequestMillis"))
	}
	if cfg.MemoryLimitBytes != 0 && cfg.MemoryLimitBytes < cfg.MemoryRequestBytes {
		errs = append(errs, field.Invalid(p.Child("memoryLimitBytes"), cfg.MemoryLimitBytes,
			"the value must be greater than or equal to memoryRequestBytes"))
	}
	if len(cfg.PriorityClassName) > 253 {
		errs = append(errs, field.Invalid(p.Child("priorityClassName"), cfg.PriorityClassName,
			"the value must be at most 253 characters"))
	}
	enum := func(name, value string, allowed ...string) {
		if value == "" {
			return // unset means the frozen default, not an unsupported value
		}
		if slices.Contains(allowed, value) {
			return
		}
		errs = append(errs, field.NotSupported(p.Child(name), value, allowed))
	}
	enum("logLevel", cfg.LogLevel, LogLevelNormal, LogLevelDebug)
	enum("metricsLevel", cfg.MetricsLevel, MetricsLevelBasic, MetricsLevelExtensive)
	enum("tlsMinVersion", cfg.TLSMinVersion, TLSMinVersion12, TLSMinVersion13)
	// The TLS policy: no suite list under a TLS 1.3 minimum, and only the
	// secure TLS 1.2 AEAD suites (#15). Curve preferences are not
	// configurable at all.
	if cfg.TLSMinVersion == TLSMinVersion13 && len(cfg.TLSCipherSuites) > 0 {
		errs = append(errs, field.Invalid(p.Child("tlsCipherSuites"), cfg.TLSCipherSuites,
			"tlsCipherSuites requires a TLS 1.2 minimum; TLS 1.3 has no configurable cipher list"))
	}
	for _, suite := range cfg.TLSCipherSuites {
		if !slices.Contains(SupportedTLSCipherSuites, suite) {
			errs = append(errs, field.NotSupported(p.Child("tlsCipherSuites"), suite, SupportedTLSCipherSuites))
			break
		}
	}
	return errs
}
