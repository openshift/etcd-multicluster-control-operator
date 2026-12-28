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

// MemberEffectiveConfig is the effective workload configuration of a
// member's etcd process (#15): the tuning the control operator resolves
// and projects at member creation, immutable for the member's life —
// tuning changes roll out through member replacement, exactly like image
// changes. The member operator renders it as canonical etcd flags,
// container resources and the pod's priority on every launch: first
// bootstrap, snapshot restore, restart and replacement alike.
//
// An entirely empty config is the production baseline: an 8 GiB backend
// quota, a Raft snapshot every 10,000 entries, the 100/1000 ms Raft timing
// pair, 300m CPU and 600Mi memory requests with no limits, the
// etcd-multicluster-member priority class, normal logging, extensive
// metrics and a TLS 1.2 minimum. Every field left unset resolves to that
// baseline, and the resolved values are part of the API contract. Nothing
// is defaulted into a Member without the config: a Member whose
// effectiveConfig is unset keeps the legacy render byte for byte.
//
// The resolution, the validation and the canonical flag render live in
// pkg/effectiveconfig, one definition shared by this operator, its
// admission webhook and the control operator that vendors this module.
//
// +kubebuilder:validation:MinProperties=0
// +kubebuilder:validation:XValidation:rule=`(has(self.heartbeatIntervalMillis) && has(self.electionTimeoutMillis)) || (!has(self.heartbeatIntervalMillis) && !has(self.electionTimeoutMillis))`,message="heartbeatIntervalMillis and electionTimeoutMillis are a creation-time pair: set both or neither"
// +kubebuilder:validation:XValidation:rule=`!has(self.heartbeatIntervalMillis) || !has(self.electionTimeoutMillis) || self.electionTimeoutMillis >= 10 * self.heartbeatIntervalMillis`,message="electionTimeoutMillis must be at least ten times heartbeatIntervalMillis"
// +kubebuilder:validation:XValidation:rule=`!has(self.cpuLimitMillis) || self.cpuLimitMillis >= self.cpuRequestMillis`,message="cpuLimitMillis must be greater than or equal to cpuRequestMillis"
// +kubebuilder:validation:XValidation:rule=`!has(self.memoryLimitBytes) || self.memoryLimitBytes >= self.memoryRequestBytes`,message="memoryLimitBytes must be greater than or equal to memoryRequestBytes"
// +kubebuilder:validation:XValidation:rule=`!has(self.tlsCipherSuites) || self.tlsMinVersion == 'VersionTLS12'`,message="tlsCipherSuites requires a TLS 1.2 minimum; TLS 1.3 has no configurable cipher list"
type MemberEffectiveConfig struct {
	// backendQuotaBytes is the etcd backend quota, in bytes
	// (--quota-backend-bytes). When omitted, the default is 8589934592
	// (8 GiB), which is part of the API contract. The value must be
	// between 1073741824 (1 GiB) and 8589934592 (8 GiB), inclusive: 8 GiB
	// is the largest supported quota.
	//
	// +optional
	// +kubebuilder:validation:Minimum=1073741824
	// +kubebuilder:validation:Maximum=8589934592
	// +default=8589934592
	BackendQuotaBytes int64 `json:"backendQuotaBytes,omitempty"`

	// snapshotCount is the number of Raft entries between Raft snapshots
	// (--snapshot-count). When omitted, the default is 10000, which is
	// part of the API contract. The value must be between 1000 and 100000,
	// inclusive. Raft snapshots bound catch-up and disk churn; they are
	// not backups.
	//
	// +optional
	// +kubebuilder:validation:Minimum=1000
	// +kubebuilder:validation:Maximum=100000
	// +default=10000
	SnapshotCount int32 `json:"snapshotCount,omitempty"`

	// heartbeatIntervalMillis is the Raft heartbeat interval, in
	// milliseconds (--heartbeat-interval), one value for the whole quorum.
	// It is a creation-time pair with electionTimeoutMillis: both must be
	// set together, or both left unset for the 100/1000 default. The value
	// must be between 100 and 5000, inclusive.
	//
	// +optional
	// +kubebuilder:validation:Minimum=100
	// +kubebuilder:validation:Maximum=5000
	HeartbeatIntervalMillis int32 `json:"heartbeatIntervalMillis,omitempty"`

	// electionTimeoutMillis is the Raft election timeout, in milliseconds
	// (--election-timeout), one value for the whole quorum. It is a
	// creation-time pair with heartbeatIntervalMillis: both must be set
	// together, or both left unset for the 100/1000 default. The value
	// must be between 1000 and 50000, inclusive, and at least ten times
	// heartbeatIntervalMillis.
	//
	// +optional
	// +kubebuilder:validation:Minimum=1000
	// +kubebuilder:validation:Maximum=50000
	ElectionTimeoutMillis int32 `json:"electionTimeoutMillis,omitempty"`

	// cpuRequestMillis is the etcd container's CPU request, in millicores.
	// When omitted, the default is 300 (300m), which is part of the API
	// contract. The value must be between 10 and 32000, inclusive.
	//
	// +optional
	// +kubebuilder:validation:Minimum=10
	// +kubebuilder:validation:Maximum=32000
	// +default=300
	CPURequestMillis int32 `json:"cpuRequestMillis,omitempty"`

	// memoryRequestBytes is the etcd container's memory request, in bytes.
	// When omitted, the default is 629145600 (600Mi), which is part of the
	// API contract. The value must be between 33554432 (32Mi) and
	// 68719476736 (64Gi), inclusive.
	//
	// +optional
	// +kubebuilder:validation:Minimum=33554432
	// +kubebuilder:validation:Maximum=68719476736
	// +default=629145600
	MemoryRequestBytes int64 `json:"memoryRequestBytes,omitempty"`

	// cpuLimitMillis is the etcd container's CPU limit, in millicores.
	// When omitted, the container carries no CPU limit. When set, the
	// value must be between 10 and 32000, inclusive, and greater than or
	// equal to cpuRequestMillis.
	//
	// +optional
	// +kubebuilder:validation:Minimum=10
	// +kubebuilder:validation:Maximum=32000
	CPULimitMillis int32 `json:"cpuLimitMillis,omitempty"`

	// memoryLimitBytes is the etcd container's memory limit, in bytes.
	// When omitted, the container carries no memory limit. When set, the
	// value must be between 33554432 (32Mi) and 68719476736 (64Gi),
	// inclusive, and greater than or equal to memoryRequestBytes.
	//
	// +optional
	// +kubebuilder:validation:Minimum=33554432
	// +kubebuilder:validation:Maximum=68719476736
	MemoryLimitBytes int64 `json:"memoryLimitBytes,omitempty"`

	// priorityClassName names the member pod's PriorityClass. When
	// omitted, the default is etcd-multicluster-member, which is part of
	// the API contract: the member manifests install a non-global-default,
	// non-preempting class of that name, and the plane must have the class
	// before a member referencing it is created; a site may substitute its
	// own class by name. It must not be empty, must be at most 253
	// characters, and must be a DNS subdomain.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:XValidation:rule=`self.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?([.][a-z0-9]([-a-z0-9]*[a-z0-9])?)*$')`,message="priorityClassName must be a DNS subdomain"
	// +default="etcd-multicluster-member"
	PriorityClassName string `json:"priorityClassName,omitempty"`

	// logLevel selects the etcd log level (--log-level). When set to
	// Normal, etcd logs at info. When set to Debug, etcd logs at debug.
	// When omitted, the default is Normal, which is part of the API
	// contract.
	//
	// +optional
	// +kubebuilder:validation:Enum=Normal;Debug
	// +default="Normal"
	LogLevel string `json:"logLevel,omitempty"`

	// metricsLevel selects the etcd metrics exposure (--metrics). When set
	// to Basic, only basic metrics are served. When set to Extensive,
	// extensive metrics are served. When omitted, the default is
	// Extensive, which is part of the API contract.
	//
	// +optional
	// +kubebuilder:validation:Enum=Basic;Extensive
	// +default="Extensive"
	MetricsLevel string `json:"metricsLevel,omitempty"`

	// tlsMinVersion is the minimum TLS version of the member's client and
	// peer listeners (--tls-min-version). When set to VersionTLS12, the
	// minimum is TLS 1.2. When set to VersionTLS13, the minimum is TLS 1.3
	// and tlsCipherSuites must be unset, because TLS 1.3 suites are not
	// configurable. When omitted, the default is VersionTLS12, which is
	// part of the API contract. Curve preferences are not configurable and
	// no field exists for them.
	//
	// +optional
	// +kubebuilder:validation:Enum=VersionTLS12;VersionTLS13
	// +default="VersionTLS12"
	TLSMinVersion string `json:"tlsMinVersion,omitempty"`

	// tlsCipherSuites names the TLS 1.2 cipher suites of the member's
	// client and peer listeners, in order, by IANA name (--cipher-suites).
	// When omitted, the Go runtime's secure defaults apply. Each entry
	// must be between 1 and 64 characters and one of
	// TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
	// TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
	// TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
	// TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
	// TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256 or
	// TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256. The list must contain
	// at least 1 and at most 6 entries and requires a TLS 1.2 minimum.
	//
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=6
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=64
	// +kubebuilder:validation:XValidation:rule=`self.all(x, x in ['TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256','TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384','TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256','TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384','TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256','TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256'])`,message="tlsCipherSuites supports only the secure TLS 1.2 AEAD suites"
	TLSCipherSuites []string `json:"tlsCipherSuites,omitempty"`
}
