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
	"k8s.io/apimachinery/pkg/api/resource"
)

// Tuning adoption values (#15): the durable discriminator status.tuning.
// adoption carries, established by the control operator at a quorum's
// first projection and immutable afterwards.
const (
	// TuningAdoptionBaseline marks a quorum whose members are projected
	// with a resolved effective workload configuration: a quorum created
	// under an operator that resolves tuning. Omitted tuning fields of
	// such a quorum resolve to the production baseline.
	TuningAdoptionBaseline = "Baseline"
	// TuningAdoptionLegacy marks a quorum that predates the tuning
	// contract: its members were projected without an effective
	// configuration and keep their legacy render byte for byte until
	// spec.tuning explicitly adopts the new settings.
	TuningAdoptionLegacy = "Legacy"
)

// TuningEnrollmentPinned is the one value status.tuning.enrollment carries
// (#15 RC): the durable record that a legacy quorum's workload enrollment
// began — its first member under the adopted policy was dispatched. The
// stamp is what keeps an enrollment that has not yet completed resolving a
// workload configuration when the spec clears partway through it; see the
// enrollment field of TuningStatus.
const TuningEnrollmentPinned = "Enrolled"

// Maintenance defrag modes (#15): whether the hub-coordinated whole-quorum
// defrag maintenance runs. The mode is control-plane policy only — it never
// reaches a member's effective configuration or its restart hash.
const (
	// MaintenanceAutomatic lets the hub coordinate the periodic defrag of
	// a healthy HA quorum: every ten minutes it checks each voter and
	// defragments the ones past both thresholds, followers first, the
	// leader last.
	MaintenanceAutomatic = "Automatic"
	// MaintenanceDisabled turns the hub-coordinated defrag off. Single
	// voter quorums never defragment under either mode.
	MaintenanceDisabled = "Disabled"
)

// TuningSpec is the workload tuning of one quorum (#15): the user's typed
// policy for how the quorum's etcd members are configured — backend quota,
// Raft snapshot interval, Raft timing, container resources, pod priority,
// log level, TLS policy, storage floor and maintenance mode — resolved by
// the control operator into the Member contract's effective workload
// configuration and rolled out through member replacement, exactly like an
// image change. It is a small typed policy, never an etcd argument bag: no
// field exists for unsafe fsync, WAL settings, corruption checks or any
// free-form flags, environment or feature gates, and none may be added
// without measured support across every supported operand binary; the one
// deliberately unrepresentable requirement — TLS curve preferences — has
// its own always-rejected field (tls.curvePreferences), so a policy that
// needs it fails closed instead of being silently approximated. Changes
// to every field except raftTiming roll through data-retaining member
// replacement; raftTiming is bound at creation.
//
// A fresh quorum resolves every omitted field to the production baseline:
// an 8 GiB backend quota, a Raft snapshot every 10,000 entries, the
// 100/1000 ms Raft timing pair, 300m CPU and 600Mi memory requests with no
// limits, the etcd-multicluster-member priority class, normal logging,
// extensive metrics and a TLS 1.2 minimum. A quorum that predates this
// field keeps its legacy render until spec.tuning explicitly adopts the
// new settings — a workload field, never maintenance alone — and an
// adoption is durable: clearing the workload fields again resolves the
// baseline, never the legacy render; see status.tuning.adoption.
//
// +kubebuilder:validation:MinProperties=1
type TuningSpec struct {
	// backendQuota is the etcd backend quota of every member, as a
	// Kubernetes quantity (--quota-backend-bytes, rendered in bytes). When
	// omitted, the default is 8Gi, which is part of the API contract. The
	// value must be at least 1Gi and at most 8Gi: 8 GiB is the largest
	// supported quota. A quota reduction of a running quorum — including
	// removing an override whose baseline would be lower — is rejected;
	// raising the quota additionally requires every member's bound data
	// claim to hold at least twice the new quota.
	//
	// +optional
	BackendQuota *resource.Quantity `json:"backendQuota,omitempty"`

	// snapshotCount is the number of Raft entries between Raft snapshots
	// (--snapshot-count). When omitted, the default is 10000, which is
	// part of the API contract. The value must be between 1000 and 100000,
	// inclusive. Raft snapshots bound catch-up and disk churn; they are
	// not backups.
	//
	// +optional
	// +kubebuilder:validation:Minimum=1000
	// +kubebuilder:validation:Maximum=100000
	SnapshotCount int32 `json:"snapshotCount,omitempty"`

	// raftTiming is the quorum's Raft timing pair, in milliseconds: one
	// heartbeat and election timeout for the whole quorum, not per member.
	// It is a creation-time pair — both fields must be set together — and
	// immutable for the life of the EtcdCluster: a running quorum never
	// mixes timing domains, so changing the pair means delete and recreate
	// the EtcdCluster. When omitted, the default is the measured binary
	// profile of 100 ms heartbeat and 1000 ms election timeout, which is
	// part of the API contract.
	//
	// +optional
	RaftTiming RaftTimingSpec `json:"raftTiming,omitzero"`

	// resources are the etcd container's requests and limits. Requests
	// must be expressible in whole millicores (CPU) and whole bytes
	// (memory); limits are optional and must be at least the requests.
	// When omitted, the defaults are 300m CPU and 600Mi memory requests
	// with no limits, which is part of the API contract: requests, not
	// limits, are the production posture, and a Guaranteed QoS class is
	// not mandated.
	//
	// +optional
	Resources TuningResourcesSpec `json:"resources,omitzero"`

	// priorityClassName names the member pod's PriorityClass. When
	// omitted, the default is etcd-multicluster-member, which is part of
	// the API contract: the member manifests install a non-global-default,
	// non-preempting class of that name on every data plane, and a site
	// may substitute its own class by name. The class must exist on every
	// plane hosting a member before a change to it rolls out. It must not
	// be empty, must be at most 253 characters and must be a DNS
	// subdomain when set.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:XValidation:rule=`self.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?([.][a-z0-9]([-a-z0-9]*[a-z0-9])?)*$')`,message="priorityClassName must be a DNS subdomain"
	PriorityClassName string `json:"priorityClassName,omitempty"`

	// logLevel selects the etcd log level. When set to Normal, etcd logs
	// at info. When set to Debug, etcd logs at debug. When omitted, the
	// default is Normal, which is part of the API contract.
	//
	// +optional
	// +kubebuilder:validation:Enum=Normal;Debug
	LogLevel string `json:"logLevel,omitempty"`

	// tls is the effective TLS policy of the members' client and peer
	// listeners: a bounded minimum version and, under a TLS 1.2 minimum, a
	// secure cipher-suite allowlist. Curve preferences are not
	// configurable: every supported operand binary rejects the curve flag,
	// so the tls.curvePreferences field exists only to be rejected at
	// admission with a reason, and any other unknown field is pruned by the
	// API server before this policy is ever read. When omitted, the default is a TLS 1.2
	// minimum with the Go runtime's secure cipher defaults, which is part
	// of the API contract.
	//
	// +optional
	TLS TLSTuningSpec `json:"tls,omitzero"`

	// minimumDataVolumeSize is the per-quorum floor for a member's data
	// volume: a fresh data claim is sized to the largest of the Dataplane
	// template's request, this floor and twice the effective backend
	// quota. It never applies to a claim that already exists — a live
	// claim is never shrunk or silently resized — and it cannot be
	// verified for a hostPath member, whose data directory has no bound
	// claim at all. It must be at least 1Gi when set.
	//
	// +optional
	MinimumDataVolumeSize *resource.Quantity `json:"minimumDataVolumeSize,omitempty"`

	// maintenance selects whether the hub-coordinated defrag maintenance
	// runs against this quorum (#15). When set to Automatic, a healthy HA
	// quorum is checked every ten minutes and defragmented when a voter
	// passes both thresholds, followers first, the leader last. When set
	// to Disabled, no maintenance is coordinated. When omitted, the
	// default follows the quorum's workload adoption: Automatic for a
	// baseline quorum and for a legacy quorum whose workload settings this
	// field's siblings have adopted, Disabled for a legacy quorum that
	// carries no effective configuration. The mode is elected separately
	// from the workload policy: setting it on a legacy quorum adopts no
	// workload setting — the members keep their legacy render — and it
	// never reaches a member's effective configuration. It must be
	// Automatic or Disabled when set.
	//
	// +optional
	// +kubebuilder:validation:Enum=Automatic;Disabled
	Maintenance string `json:"maintenance,omitempty"`
}

// RaftTimingSpec is the creation-time Raft timing pair of one quorum
// (#15): the heartbeat interval and the election timeout, in milliseconds,
// one pair for the whole quorum. Both fields must be set together — a
// partially set pair is rejected — and the pair is immutable for the life
// of the EtcdCluster: mixed-timing rolls are not qualified, so changing it
// means delete and recreate the EtcdCluster.
//
// + ---
//
// The bounds keep the measured operating margin: the election timeout must
// stay at least ten times the heartbeat (the binary accepts five), and
// both stay under the binary's 50,000 ms election ceiling. The measured
// profile is 100/1000 ms; see ADR-0028 in the design repository for what
// was and was not measured.
//
// +kubebuilder:validation:XValidation:rule=`(has(self.heartbeatIntervalMillis) && has(self.electionTimeoutMillis)) || (!has(self.heartbeatIntervalMillis) && !has(self.electionTimeoutMillis))`,message="heartbeatIntervalMillis and electionTimeoutMillis are a creation-time pair: set both or neither"
// +kubebuilder:validation:XValidation:rule=`!has(self.heartbeatIntervalMillis) || !has(self.electionTimeoutMillis) || self.electionTimeoutMillis >= 10 * self.heartbeatIntervalMillis`,message="electionTimeoutMillis must be at least ten times heartbeatIntervalMillis"
// +kubebuilder:validation:MinProperties=1
type RaftTimingSpec struct {
	// heartbeatIntervalMillis is the Raft heartbeat interval, in
	// milliseconds (--heartbeat-interval), one value for the whole quorum.
	// It is a creation-time pair with electionTimeoutMillis and immutable
	// for the life of the EtcdCluster. The value must be between 100 and
	// 5000, inclusive; the default of an omitted pair is 100.
	//
	// +optional
	// +kubebuilder:validation:Minimum=100
	// +kubebuilder:validation:Maximum=5000
	HeartbeatIntervalMillis int32 `json:"heartbeatIntervalMillis,omitempty"`

	// electionTimeoutMillis is the Raft election timeout, in milliseconds
	// (--election-timeout), one value for the whole quorum. It is a
	// creation-time pair with heartbeatIntervalMillis and immutable for
	// the life of the EtcdCluster. The value must be between 1000 and
	// 50000, inclusive, and at least ten times heartbeatIntervalMillis;
	// the default of an omitted pair is 1000.
	//
	// +optional
	// +kubebuilder:validation:Minimum=1000
	// +kubebuilder:validation:Maximum=50000
	ElectionTimeoutMillis int32 `json:"electionTimeoutMillis,omitempty"`
}

// TuningResourcesSpec is the etcd container's compute policy (#15): CPU
// and memory requests, and optional limits at least as large. Requests are
// the production posture; limits are omitted by default and a Guaranteed
// QoS class is not mandated.
//
// +kubebuilder:validation:MinProperties=1
type TuningResourcesSpec struct {
	// cpuRequest is the etcd container's CPU request. It must be
	// expressible in whole millicores and, when resolved, between 10m and
	// 32000m. When omitted, the default is 300m, which is part of the API
	// contract.
	//
	// +optional
	CPURequest *resource.Quantity `json:"cpuRequest,omitempty"`

	// cpuLimit is the etcd container's CPU limit. When omitted, the
	// container carries no CPU limit. When set, it must be expressible in
	// whole millicores, at least cpuRequest, and at most 32000m.
	//
	// +optional
	CPULimit *resource.Quantity `json:"cpuLimit,omitempty"`

	// memoryRequest is the etcd container's memory request. It must be
	// expressible in whole bytes and, when resolved, between 32Mi and
	// 64Gi. When omitted, the default is 600Mi, which is part of the API
	// contract.
	//
	// +optional
	MemoryRequest *resource.Quantity `json:"memoryRequest,omitempty"`

	// memoryLimit is the etcd container's memory limit. When omitted, the
	// container carries no memory limit. When set, it must be expressible
	// in whole bytes, at least memoryRequest, and at most 64Gi.
	//
	// +optional
	MemoryLimit *resource.Quantity `json:"memoryLimit,omitempty"`
}

// TLSTuningSpec is the effective TLS policy of a quorum's client and peer
// listeners (#15): a bounded minimum version and, under a TLS 1.2 minimum,
// an explicit list of secure cipher suites by IANA name. The members'
// server and peer mTLS is always required; this policy only bounds the
// protocol floor and the TLS 1.2 suite list. Curve preferences are not
// configurable: every supported operand binary rejects the curve flag and
// ignores its environment counterpart, so a policy that REQUIRES specific
// groups is represented by the curvePreferences field below and rejected
// explicitly — never silently approximated, never pruned into silence.
//
// +kubebuilder:validation:XValidation:rule=`!has(self.curvePreferences)`,message="curvePreferences is not supported: every supported operand binary rejects curve preferences; remove the field and keep the Go runtime's negotiated groups, or use a quorum whose binaries support them"
// +kubebuilder:validation:MinProperties=1
type TLSTuningSpec struct {
	// minVersion is the minimum TLS version of the members' client and
	// peer listeners. When set to VersionTLS12, the minimum is TLS 1.2.
	// When set to VersionTLS13, the minimum is TLS 1.3 and cipherSuites
	// must be unset, because TLS 1.3 suites are not configurable. When
	// omitted, the default is VersionTLS12, which is part of the API
	// contract. The floor never lowers below TLS 1.2.
	//
	// +optional
	// +kubebuilder:validation:Enum=VersionTLS12;VersionTLS13
	MinVersion string `json:"minVersion,omitempty"`

	// cipherSuites names the TLS 1.2 cipher suites of the members' client
	// and peer listeners, in order, by IANA name. When omitted, the Go
	// runtime's secure defaults apply. Each entry must be one of
	// TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
	// TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
	// TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
	// TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
	// TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256 or
	// TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256 — AEAD suites with
	// forward-secret ECDHE key exchange only. The list must contain at
	// least 1 and at most 6 entries and requires minVersion VersionTLS12.
	//
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=6
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=64
	// +kubebuilder:validation:XValidation:rule=`self.all(x, x in ['TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256','TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384','TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256','TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384','TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256','TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256'])`,message="cipherSuites supports only the secure TLS 1.2 AEAD suites"
	CipherSuites []string `json:"cipherSuites,omitempty"`

	// curvePreferences names REQUIRED TLS group preferences (curve
	// preferences) the policy cannot run without. Every supported operand
	// binary rejects the curve flag and ignores its environment counterpart
	// with a warning, so no policy that requires specific groups can be
	// represented: setting this field is rejected — the quorum keeps its
	// current TLS policy and the refusal names the remedy. The field exists
	// in the schema precisely so a required group preference is never
	// silently pruned by the API server (fieldValidation=Warn or Ignore
	// drops unknown fields, and a dropped requirement is a silently
	// approximated one); it reaches this rejection instead, whatever the
	// client's field validation mode. When omitted — the only supported
	// value — the Go runtime's negotiated groups apply.
	//
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=64
	CurvePreferences []string `json:"curvePreferences,omitempty"`
}

// TuningStatus reports a quorum's tuning state (#15): the durable adoption
// discriminator established at first projection, and the resolved
// effective configuration its members ran as of the last completed roll.
//
// +kubebuilder:validation:MinProperties=1
type TuningStatus struct {
	// adoption is the durable discriminator of how this quorum's members
	// are projected (#15), established by the control operator at the
	// quorum's first projection and immutable afterwards. Baseline means
	// the quorum's members carry a resolved effective workload
	// configuration — every omitted tuning field of the spec resolves to
	// the production baseline. Legacy means the quorum predates the tuning
	// contract: its members keep their legacy render byte for byte until
	// spec.tuning explicitly adopts the new settings. It must be Baseline
	// or Legacy when set.
	//
	// +optional
	// +kubebuilder:validation:Enum=Baseline;Legacy
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	Adoption string `json:"adoption,omitempty"`

	// enrollment is the durable record that this quorum's workload
	// enrollment began (#15 RC): set to Enrolled at the moment a legacy
	// quorum's first member under the adopted policy is dispatched — before
	// any voter change — and never cleared afterwards. It closes the window
	// an uncompleted enrollment has between the user adopting spec.tuning
	// and the applied configuration recording the finished roll: a spec
	// that clears partway through the enrollment keeps resolving the
	// workload baseline, so the nil legacy fast-path and a policy removal
	// can never undo requirements voters already run. A baseline quorum
	// never sets it — its adoption stamp already resolves the workload —
	// and a legacy quorum that never enrolled sets nothing here. It must be
	// Enrolled when set.
	//
	// +optional
	// +kubebuilder:validation:Enum=Enrolled
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	Enrollment string `json:"enrollment,omitempty"`

	// appliedConfig is the resolved effective workload configuration the
	// quorum's settled members ran as of the last completed roll: the
	// configuration every projected Member carries in
	// spec.effectiveConfig, which advances only after a roll's every
	// member passed its health gate. When omitted, no configuration has
	// been applied yet — a legacy quorum's members carry none.
	//
	// +optional
	AppliedConfig AppliedTuningConfig `json:"appliedConfig,omitzero"`
}

// AppliedTuningConfig is the resolved effective workload configuration of
// a quorum's members as of the last completed roll (#15): the applied
// counterpart of spec.tuning after resolution. The control operator writes
// it; users read it. Every field except the limits is set whenever the
// configuration is.
//
// +kubebuilder:validation:MinProperties=1
type AppliedTuningConfig struct {
	// backendQuota is the etcd backend quota every member runs, in bytes
	// rendered as a Kubernetes quantity. It must be at least 1Gi and at
	// most 8Gi.
	//
	// +required
	BackendQuota *resource.Quantity `json:"backendQuota,omitempty"`

	// snapshotCount is the number of Raft entries between Raft snapshots.
	// The value must be between 1000 and 100000, inclusive.
	//
	// +required
	// +kubebuilder:validation:Minimum=1000
	// +kubebuilder:validation:Maximum=100000
	SnapshotCount int32 `json:"snapshotCount,omitempty"`

	// heartbeatIntervalMillis is the Raft heartbeat interval, in
	// milliseconds. The value must be between 100 and 5000, inclusive.
	//
	// +required
	// +kubebuilder:validation:Minimum=100
	// +kubebuilder:validation:Maximum=5000
	HeartbeatIntervalMillis int32 `json:"heartbeatIntervalMillis,omitempty"`

	// electionTimeoutMillis is the Raft election timeout, in milliseconds.
	// The value must be between 1000 and 50000, inclusive.
	//
	// +required
	// +kubebuilder:validation:Minimum=1000
	// +kubebuilder:validation:Maximum=50000
	ElectionTimeoutMillis int32 `json:"electionTimeoutMillis,omitempty"`

	// cpuRequest is the etcd container's CPU request.
	//
	// +required
	CPURequest *resource.Quantity `json:"cpuRequest,omitempty"`

	// memoryRequest is the etcd container's memory request.
	//
	// +required
	MemoryRequest *resource.Quantity `json:"memoryRequest,omitempty"`

	// cpuLimit is the etcd container's CPU limit. When omitted, the
	// container carries no CPU limit.
	//
	// +optional
	CPULimit *resource.Quantity `json:"cpuLimit,omitempty"`

	// memoryLimit is the etcd container's memory limit. When omitted, the
	// container carries no memory limit.
	//
	// +optional
	MemoryLimit *resource.Quantity `json:"memoryLimit,omitempty"`

	// priorityClassName is the member pod's PriorityClass. It must not be
	// empty and must be at most 253 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	PriorityClassName string `json:"priorityClassName,omitempty"`

	// logLevel is the etcd log level: Normal or Debug.
	//
	// +required
	// +kubebuilder:validation:Enum=Normal;Debug
	LogLevel string `json:"logLevel,omitempty"`

	// tlsMinVersion is the minimum TLS version of the members' client and
	// peer listeners: VersionTLS12 or VersionTLS13.
	//
	// +required
	// +kubebuilder:validation:Enum=VersionTLS12;VersionTLS13
	TLSMinVersion string `json:"tlsMinVersion,omitempty"`

	// tlsCipherSuites names the TLS 1.2 cipher suites of the members'
	// client and peer listeners, in order, by IANA name. When omitted, the
	// Go runtime's secure defaults apply. The list must contain at least 1
	// and at most 6 entries, each at most 64 characters.
	//
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=6
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=64
	TLSCipherSuites []string `json:"tlsCipherSuites,omitempty"`
}

// Configured reports whether the applied configuration is present: the
// control operator always writes the required fields together, so the
// backend quota being set means the whole configuration is. A zero value is
// an omitted configuration — a legacy quorum's members carry none.
func (a AppliedTuningConfig) Configured() bool {
	return a.BackendQuota != nil
}

// Configured reports whether any tuning field is set: a zero TuningSpec is
// an omitted policy, and for a legacy quorum it means the legacy render
// stands until a field is set. Quantities are compared by value because a
// Quantity is not comparable with ==.
func (t TuningSpec) Configured() bool {
	if t.BackendQuota != nil || t.MinimumDataVolumeSize != nil {
		return true
	}
	if t.SnapshotCount != 0 || t.PriorityClassName != "" || t.LogLevel != "" || t.Maintenance != "" {
		return true
	}
	if t.RaftTiming != (RaftTimingSpec{}) || t.Resources.Configured() || t.TLS.Configured() {
		return true
	}
	return false
}

// WorkloadConfigured reports whether any WORKLOAD tuning field is set
// (#15): every field except maintenance, which is control-plane policy and
// adopts nothing. A legacy quorum whose spec carries only maintenance keeps
// its legacy render — the maintenance election is separate — while setting
// any workload field adopts the resolved baseline for the rest.
func (t TuningSpec) WorkloadConfigured() bool {
	workload := t
	workload.Maintenance = ""
	return workload.Configured()
}

// Configured reports whether any resource field is set.
func (r TuningResourcesSpec) Configured() bool {
	return r.CPURequest != nil || r.CPULimit != nil || r.MemoryRequest != nil || r.MemoryLimit != nil
}

// Configured reports whether any TLS field is set — curvePreferences
// included: a set but unsupported requirement is a set policy, one the
// resolver rejects.
func (s TLSTuningSpec) Configured() bool {
	return s.MinVersion != "" || len(s.CipherSuites) > 0 || len(s.CurvePreferences) > 0
}
