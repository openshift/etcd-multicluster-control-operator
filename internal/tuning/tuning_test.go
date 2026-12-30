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

package tuning

import (
	"encoding/json"
	"testing"

	"github.com/google/go-cmp/cmp"
	"k8s.io/apimachinery/pkg/api/resource"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-member-operator/pkg/effectiveconfig"
)

// quantity is the test-side constructor for a set quantity.
func quantity(s string) *resource.Quantity {
	q := resource.MustParse(s)
	return &q
}

// suiteAES256GCM is one secure TLS 1.2 suite the resolving rows set.
const suiteAES256GCM = "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384"

// TestResolveBaseline pins the resolution of an empty tuning policy to the
// production baseline, explicitly: every field the Member CRD would default
// is already present in the resolved configuration, so API-server defaulting
// on a projected Member is a no-op — the stored object means exactly what
// control resolved (#15, fresh admission vs stored schema defaults).
func TestResolveBaseline(t *testing.T) {
	cfg, err := Resolve(etcdclusterv1alpha1.TuningSpec{})
	if err != nil {
		t.Fatalf("Resolve(empty) failed: %v", err)
	}
	want := &memberv1alpha1.MemberEffectiveConfig{
		BackendQuotaBytes:       effectiveconfig.DefaultBackendQuotaBytes,
		SnapshotCount:           effectiveconfig.DefaultSnapshotCount,
		HeartbeatIntervalMillis: effectiveconfig.DefaultHeartbeatIntervalMillis,
		ElectionTimeoutMillis:   effectiveconfig.DefaultElectionTimeoutMillis,
		CPURequestMillis:        effectiveconfig.DefaultCPURequestMillis,
		MemoryRequestBytes:      effectiveconfig.DefaultMemoryRequestBytes,
		CPULimitMillis:          0,
		MemoryLimitBytes:        0,
		PriorityClassName:       effectiveconfig.DefaultMemberPriorityClassName,
		LogLevel:                effectiveconfig.LogLevelNormal,
		MetricsLevel:            effectiveconfig.MetricsLevelExtensive,
		TLSMinVersion:           effectiveconfig.TLSMinVersion12,
		TLSCipherSuites:         nil,
	}
	if diff := cmp.Diff(want, cfg); diff != "" {
		t.Fatalf("resolved baseline diff (-want +got):\n%s", diff)
	}
	// The baseline must equal the member contract's own resolution of an
	// empty configuration: what control projects is what the plane runs.
	res := effectiveconfig.Resolve(&memberv1alpha1.MemberEffectiveConfig{})
	if cfg.BackendQuotaBytes != res.BackendQuotaBytes || cfg.SnapshotCount != res.SnapshotCount ||
		cfg.CPURequestMillis != res.CPURequestMillis || cfg.MemoryRequestBytes != res.MemoryRequestBytes ||
		cfg.PriorityClassName != res.PriorityClassName || cfg.LogLevel != res.LogLevel ||
		cfg.MetricsLevel != res.MetricsLevel || cfg.TLSMinVersion != res.TLSMinVersion {
		t.Fatalf("resolved baseline drifted from the member contract's: %+v vs %+v", cfg, res)
	}
}

// TestResolveUserSpec converts a fully populated user policy exactly.
func TestResolveUserSpec(t *testing.T) {
	cfg, err := Resolve(etcdclusterv1alpha1.TuningSpec{
		BackendQuota:  quantity("4Gi"),
		SnapshotCount: 5000,
		RaftTiming: etcdclusterv1alpha1.RaftTimingSpec{
			HeartbeatIntervalMillis: 200,
			ElectionTimeoutMillis:   2000,
		},
		Resources: etcdclusterv1alpha1.TuningResourcesSpec{
			CPURequest:    quantity("1500m"),
			CPULimit:      quantity("2"),
			MemoryRequest: quantity("2Gi"),
			MemoryLimit:   quantity("3Gi"),
		},
		PriorityClassName: "site-etcd-class",
		LogLevel:          effectiveconfig.LogLevelDebug,
		TLS: etcdclusterv1alpha1.TLSTuningSpec{
			MinVersion: effectiveconfig.TLSMinVersion12,
			CipherSuites: []string{
				suiteAES256GCM,
				"TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384",
			},
		},
	})
	if err != nil {
		t.Fatalf("Resolve(user spec) failed: %v", err)
	}
	checks := []struct {
		name string
		got  any
		want any
	}{
		{"quota", cfg.BackendQuotaBytes, int64(4294967296)},
		{"snapshot", cfg.SnapshotCount, int32(5000)},
		{"heartbeat", cfg.HeartbeatIntervalMillis, int32(200)},
		{"election", cfg.ElectionTimeoutMillis, int32(2000)},
		{"cpu request", cfg.CPURequestMillis, int32(1500)},
		{"cpu limit", cfg.CPULimitMillis, int32(2000)},
		{"memory request", cfg.MemoryRequestBytes, int64(2147483648)},
		{"memory limit", cfg.MemoryLimitBytes, int64(3221225472)},
		{"priority", cfg.PriorityClassName, "site-etcd-class"},
		{"log", cfg.LogLevel, effectiveconfig.LogLevelDebug},
		{"metrics stays fixed", cfg.MetricsLevel, effectiveconfig.MetricsLevelExtensive},
		{"tls min", cfg.TLSMinVersion, effectiveconfig.TLSMinVersion12},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s = %v, want %v", c.name, c.got, c.want)
		}
	}
	if len(cfg.TLSCipherSuites) != 2 || cfg.TLSCipherSuites[0] != suiteAES256GCM {
		t.Errorf("cipher suites = %v", cfg.TLSCipherSuites)
	}
}

// TestResolveRejects asserts the conversions and bounds that fail closed.
func TestResolveRejects(t *testing.T) {
	cases := []struct {
		name string
		spec etcdclusterv1alpha1.TuningSpec
		want string // substring of the error
	}{
		{
			name: "sub-millicore CPU is never rounded",
			spec: etcdclusterv1alpha1.TuningSpec{Resources: etcdclusterv1alpha1.TuningResourcesSpec{
				CPURequest: quantity("1001u"),
			}},
			want: "whole millicores",
		},
		{
			// Required curve preferences are explicitly represented at the
			// policy boundary and rejected by the same conversion every
			// resolver and validator runs (#15 RC) — beside a valid minimum,
			// because a valid rest of the policy must not soften it.
			name: "required curve preferences beside a valid minimum",
			spec: etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
				MinVersion:       effectiveconfig.TLSMinVersion12,
				CipherSuites:     []string{suiteAES256GCM},
				CurvePreferences: []string{"X25519"},
			}},
			want: "curvePreferences",
		},
		{
			name: "sub-byte memory is never rounded",
			spec: etcdclusterv1alpha1.TuningSpec{Resources: etcdclusterv1alpha1.TuningResourcesSpec{
				MemoryRequest: quantity("600.5"),
			}},
			want: "whole bytes",
		},
		{
			name: "a CPU request below the member floor",
			spec: etcdclusterv1alpha1.TuningSpec{Resources: etcdclusterv1alpha1.TuningResourcesSpec{
				CPURequest: quantity("5m"),
			}},
			want: "cpuRequestMillis",
		},
		{
			name: "a quota below the member floor",
			spec: etcdclusterv1alpha1.TuningSpec{BackendQuota: quantity("512Mi")},
			want: "backendQuotaBytes",
		},
		{
			name: "a quota above the supported cap",
			spec: etcdclusterv1alpha1.TuningSpec{BackendQuota: quantity("16Gi")},
			want: "at most 8Gi",
		},
		{
			// A limit set without a request clears the partial pair (0
			// request) but undercuts the RESOLVED baseline request of 300m:
			// admission must reject it, not only the reconcile-time gate
			// (#15 RC).
			name: "a limit below the resolved default request",
			spec: etcdclusterv1alpha1.TuningSpec{Resources: etcdclusterv1alpha1.TuningResourcesSpec{
				CPULimit: quantity("200m"),
			}},
			want: "cpuLimitMillis",
		},
		{
			name: "a memory limit below the resolved default request",
			spec: etcdclusterv1alpha1.TuningSpec{Resources: etcdclusterv1alpha1.TuningResourcesSpec{
				MemoryLimit: quantity("128Mi"),
			}},
			want: "memoryLimitBytes",
		},
		{
			name: "a partially set Raft timing pair",
			spec: etcdclusterv1alpha1.TuningSpec{RaftTiming: etcdclusterv1alpha1.RaftTimingSpec{
				HeartbeatIntervalMillis: 200,
			}},
			want: "creation-time pair",
		},
		{
			name: "an election timeout under the ten-times margin",
			spec: etcdclusterv1alpha1.TuningSpec{RaftTiming: etcdclusterv1alpha1.RaftTimingSpec{
				HeartbeatIntervalMillis: 200,
				ElectionTimeoutMillis:   1999,
			}},
			want: "ten times",
		},
		{
			name: "a limit below its request",
			spec: etcdclusterv1alpha1.TuningSpec{Resources: etcdclusterv1alpha1.TuningResourcesSpec{
				CPURequest: quantity("1"),
				CPULimit:   quantity("500m"),
			}},
			want: "cpuLimitMillis",
		},
		{
			name: "cipher suites under a TLS 1.3 minimum",
			spec: etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
				MinVersion:   effectiveconfig.TLSMinVersion13,
				CipherSuites: []string{"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"},
			}},
			want: "TLS 1.3 has no configurable cipher list",
		},
		{
			name: "an unsupported cipher suite",
			spec: etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
				MinVersion:   effectiveconfig.TLSMinVersion12,
				CipherSuites: []string{"TLS_RSA_WITH_3DES_EDE_CBC_SHA"},
			}},
			want: "tlsCipherSuites",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Resolve(tc.spec)
			if err == nil {
				t.Fatalf("Resolve accepted an unsupported policy: %+v", tc.spec)
			}
			if !contains(err.Error(), tc.want) {
				t.Errorf("error %q does not name %q", err, tc.want)
			}
		})
	}
}

func contains(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || len(sub) == 0 || indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

// TestValidateEmpty asserts an omitted policy validates trivially, and that
// Validate agrees with Resolve on the rejections.
func TestValidateEmpty(t *testing.T) {
	if errs := Validate(etcdclusterv1alpha1.TuningSpec{}); len(errs) != 0 {
		t.Fatalf("Validate(empty) = %v", errs)
	}
	errs := Validate(etcdclusterv1alpha1.TuningSpec{
		BackendQuota: quantity("512Mi"),
	})
	if len(errs) == 0 {
		t.Fatal("Validate accepted a below-floor quota")
	}
	if errs[0].Field != "spec.effectiveConfig.backendQuotaBytes" &&
		errs[0].Field != "backendQuotaBytes" {
		t.Fatalf("Validate reported under %q: %v", errs[0].Field, errs)
	}
}

// TestValidateFloor grammar-checks the storage floor at admission (#15 RC):
// a set floor must be positive, whole bytes and at least 1Gi, whatever the
// backend quota — the floor is checked even when the quota is unchanged.
func TestValidateFloor(t *testing.T) {
	cases := []struct {
		name  string
		floor *resource.Quantity
		want  string
	}{
		{name: "a floor below 1Gi", floor: quantity("512Mi"), want: "minimumDataVolumeSize"},
		{name: "a floor that is not whole bytes", floor: quantity("1.5"), want: "whole bytes"},
		{name: "a negative floor", floor: quantity("-1Gi"), want: "positive"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			errs := Validate(etcdclusterv1alpha1.TuningSpec{MinimumDataVolumeSize: tc.floor})
			if len(errs) == 0 {
				t.Fatalf("Validate accepted floor %s", tc.floor)
			}
			if !contains(errs.ToAggregate().Error(), tc.want) {
				t.Errorf("error %q does not name %q", errs.ToAggregate(), tc.want)
			}
		})
	}
	if errs := Validate(etcdclusterv1alpha1.TuningSpec{MinimumDataVolumeSize: quantity("16Gi")}); len(errs) != 0 {
		t.Fatalf("Validate rejected a valid floor: %v", errs)
	}
}

// TestAppliedRoundTrip asserts the applied form survives the API server: a
// JSON round trip (as the status subresource takes) keeps the values Equal,
// and the reverse conversion rebuilds the member configuration exactly.
func TestAppliedRoundTrip(t *testing.T) {
	cfg, err := Resolve(etcdclusterv1alpha1.TuningSpec{
		Resources: etcdclusterv1alpha1.TuningResourcesSpec{
			CPURequest:    quantity("300m"),
			MemoryRequest: quantity("600Mi"),
			MemoryLimit:   quantity("1Gi"),
		},
		TLS: etcdclusterv1alpha1.TLSTuningSpec{
			MinVersion:   effectiveconfig.TLSMinVersion12,
			CipherSuites: []string{"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"},
		},
	})
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	applied := AppliedOf(cfg)
	if !applied.Configured() {
		t.Fatal("AppliedOf(resolved) is not configured")
	}
	if !Equal(applied, AppliedOf(cfg)) {
		t.Fatal("two resolutions of one spec are not Equal")
	}

	// The API-server round trip: marshal and unmarshal the whole status.
	raw, err := json.Marshal(applied)
	if err != nil {
		t.Fatalf("marshaling the applied form: %v", err)
	}
	var roundTripped etcdclusterv1alpha1.AppliedTuningConfig
	if err := json.Unmarshal(raw, &roundTripped); err != nil {
		t.Fatalf("unmarshaling the applied form: %v", err)
	}
	if !Equal(applied, roundTripped) {
		t.Fatalf("the applied form did not survive its JSON round trip: %s", raw)
	}

	// The reverse conversion rebuilds the member configuration exactly —
	// the rollback target is what the members ran.
	back := MemberConfigOf(roundTripped)
	if diff := cmp.Diff(cfg, back); diff != "" {
		t.Fatalf("reverse conversion diff (-resolved +rebuilt):\n%s", diff)
	}
}

// TestAppliedLegacy asserts an unset form renders no configuration and
// never equals a resolved one.
func TestAppliedLegacy(t *testing.T) {
	var unset etcdclusterv1alpha1.AppliedTuningConfig
	if AppliedOf(nil).Configured() {
		t.Fatal("AppliedOf(nil) is configured")
	}
	if got := MemberConfigOf(unset); got != nil {
		t.Fatalf("MemberConfigOf(unset) = %v", got)
	}
	cfg, err := Resolve(etcdclusterv1alpha1.TuningSpec{})
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if Equal(unset, AppliedOf(cfg)) {
		t.Fatal("a legacy quorum's unset applied config equals the baseline")
	}
	if !Equal(unset, unset) {
		t.Fatal("unset does not equal unset")
	}
	if QuotaBytesOf(unset) != LegacyQuotaBytes {
		t.Fatalf("QuotaBytesOf(unset) = %d", QuotaBytesOf(unset))
	}
}

// TestMaintenanceOf resolves the maintenance mode's adoption defaults.
func TestMaintenanceOf(t *testing.T) {
	cases := []struct {
		name string
		q    *etcdclusterv1alpha1.EtcdCluster
		want string
	}{
		{
			name: "spec wins",
			q: &etcdclusterv1alpha1.EtcdCluster{Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Tuning: etcdclusterv1alpha1.TuningSpec{Maintenance: etcdclusterv1alpha1.MaintenanceDisabled},
			}},
			want: etcdclusterv1alpha1.MaintenanceDisabled,
		},
		{
			name: "baseline defaults to automatic",
			q: &etcdclusterv1alpha1.EtcdCluster{Status: etcdclusterv1alpha1.EtcdClusterStatus{
				Tuning: etcdclusterv1alpha1.TuningStatus{Adoption: etcdclusterv1alpha1.TuningAdoptionBaseline},
			}},
			want: etcdclusterv1alpha1.MaintenanceAutomatic,
		},
		{
			name: "legacy stays off until adopted",
			q: &etcdclusterv1alpha1.EtcdCluster{Status: etcdclusterv1alpha1.EtcdClusterStatus{
				Tuning: etcdclusterv1alpha1.TuningStatus{Adoption: etcdclusterv1alpha1.TuningAdoptionLegacy},
			}},
			want: etcdclusterv1alpha1.MaintenanceDisabled,
		},
		{
			// A maintenance-only spec adopts no workload (#15 RC): the
			// election is explicit and separate, but the workload is not.
			name: "a maintenance-only spec on a legacy quorum elects automatic without adopting the workload",
			q: &etcdclusterv1alpha1.EtcdCluster{
				Spec: etcdclusterv1alpha1.EtcdClusterSpec{Tuning: etcdclusterv1alpha1.TuningSpec{
					Maintenance: etcdclusterv1alpha1.MaintenanceAutomatic,
				}},
				Status: etcdclusterv1alpha1.EtcdClusterStatus{Tuning: etcdclusterv1alpha1.TuningStatus{
					Adoption: etcdclusterv1alpha1.TuningAdoptionLegacy,
				}},
			},
			want: etcdclusterv1alpha1.MaintenanceAutomatic,
		},
		{
			// A legacy quorum whose workload was adopted defaults to
			// automatic: the election follows the workload adoption.
			name: "a legacy quorum with adopted workload defaults to automatic",
			q: &etcdclusterv1alpha1.EtcdCluster{
				Spec: etcdclusterv1alpha1.EtcdClusterSpec{Tuning: etcdclusterv1alpha1.TuningSpec{
					LogLevel: effectiveconfig.LogLevelDebug,
				}},
				Status: etcdclusterv1alpha1.EtcdClusterStatus{Tuning: etcdclusterv1alpha1.TuningStatus{
					Adoption: etcdclusterv1alpha1.TuningAdoptionLegacy,
				}},
			},
			want: etcdclusterv1alpha1.MaintenanceAutomatic,
		},
		{
			// An enrollment that completed is durable: the applied
			// configuration keeps the automatic default after the workload
			// fields are cleared.
			name: "a cleared enrollment keeps the automatic default while the applied configuration stands",
			q: &etcdclusterv1alpha1.EtcdCluster{Status: etcdclusterv1alpha1.EtcdClusterStatus{
				Tuning: etcdclusterv1alpha1.TuningStatus{
					Adoption: etcdclusterv1alpha1.TuningAdoptionLegacy,
					AppliedConfig: etcdclusterv1alpha1.AppliedTuningConfig{
						BackendQuota: quantity("8Gi"),
					},
				},
			}},
			want: etcdclusterv1alpha1.MaintenanceAutomatic,
		},
		{
			name: "unstamped defaults to off",
			q:    &etcdclusterv1alpha1.EtcdCluster{},
			want: etcdclusterv1alpha1.MaintenanceDisabled,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := MaintenanceOf(tc.q); got != tc.want {
				t.Errorf("MaintenanceOf = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestConfigured reports which fields adopt a legacy quorum.
func TestConfigured(t *testing.T) {
	if (etcdclusterv1alpha1.TuningSpec{}).Configured() {
		t.Error("an empty policy is not configured")
	}
	if !(etcdclusterv1alpha1.TuningSpec{LogLevel: effectiveconfig.LogLevelDebug}).Configured() {
		t.Error("a set log level is configured")
	}
	if !(etcdclusterv1alpha1.TuningSpec{Resources: etcdclusterv1alpha1.TuningResourcesSpec{
		MemoryLimit: quantity("1Gi"),
	}}).Configured() {
		t.Error("a set memory limit is configured")
	}
	if !(etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
		MinVersion: "VersionTLS13",
	}}).Configured() {
		t.Error("a set TLS policy is configured")
	}
}

// TestWorkloadConfigured reports which fields adopt a legacy quorum's
// WORKLOAD (#15 RC): maintenance is control-plane policy and adopts
// nothing, while every other field does.
func TestWorkloadConfigured(t *testing.T) {
	maintenanceOnly := etcdclusterv1alpha1.TuningSpec{Maintenance: etcdclusterv1alpha1.MaintenanceAutomatic}
	if !maintenanceOnly.Configured() {
		t.Error("a maintenance-only policy is a set policy")
	}
	if maintenanceOnly.WorkloadConfigured() {
		t.Error("a maintenance-only policy adopts no workload: its election is separate")
	}
	workload := maintenanceOnly
	workload.LogLevel = effectiveconfig.LogLevelDebug
	if !workload.WorkloadConfigured() {
		t.Error("a workload field beside maintenance adopts the workload")
	}
	if !(etcdclusterv1alpha1.TuningSpec{MinimumDataVolumeSize: quantity("16Gi")}).WorkloadConfigured() {
		t.Error("the storage floor is a workload field")
	}
}
