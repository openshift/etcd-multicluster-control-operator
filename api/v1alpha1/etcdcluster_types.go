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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// ConditionEndpointReady is True when the VIP is declared, its SAN is
// present on every member certificate and the VIP answers a health
// probe. It is reported alongside QuorumHealthy but never gates it: a
// quorum whose VIP is down still has a healthy raft group.
const ConditionEndpointReady = "EndpointReady"

// ConditionPlacementVerified reports whether the members' observed
// placement satisfies spec.failureDomain: True when every member runs on a
// distinct Dataplane (cluster) and, under clusterZone, in a distinct
// availability zone observed from the pod's node. False carries reason
// ZoneCollision, ZoneUnknown, PlaneCollision or NoZoneAvailable.
const ConditionPlacementVerified = "PlacementVerified"

// ConditionQuorumLost is True when a BOOTSTRAPPED quorum no longer has a
// majority of answering members (#21, ADR-0052): recovery is a gated,
// runbooked human procedure (a per-object paused annotation plus a
// release-blocking runbook), never an automatic action. False carries the
// reason the quorum holds (QuorumIntact). Unknown carries
// QuorumEvidenceIncomplete while a drift restart is pending on a record
// that never measured its voting roster and the membership does not
// answer: no majority can be counted, so neither loss nor health is
// stated. A quorum that has never bootstrapped reports nothing here:
// bootstrapping is not quorum loss.
const ConditionQuorumLost = "QuorumLost"

// ConditionAutoReplacement reports the automatic failure response's state
// (#24, ADR-0052): False while no replacement is active (reasons Idle,
// Disabled, PausedQuorumLost, SingleMemberProtected or CorrelatedFailure),
// True while one is (Suggested under SuggestOnly, Replacing under Enabled).
// It is never acted on while ConditionQuorumLost is True.
const ConditionAutoReplacement = "AutoReplacement"

// ConditionPaused is True while reconciliation of the object is halted by
// the etcd-multicluster.managed.openshift.io/paused annotation (#21,
// ADR-0052): a recovery operation in progress on the members themselves.
// Deletion finalizers are still honored while paused.
const ConditionPaused = "Paused"

// AnnotationBackupTrigger is the on-demand backup trigger of #6 (ADR-0034
// amending ADR-0011): setting it to a new non-empty value requests an
// immediate S3 snapshot outside the schedule. The operator records the
// consumed value in status.backup.lastTrigger, so bumping the annotation
// (any value the status does not carry yet) triggers exactly one snapshot.
// No operation CR is introduced: the annotation is the whole request.
const AnnotationBackupTrigger = "etcd-multicluster.managed.openshift.io/backup-trigger"

// ConditionBackupRecent is True when spec.backup is configured and the
// latest snapshot succeeded within the staleness window (twice
// intervalSeconds, at least 15 minutes); False with reason BackupStale,
// BackupFailed or BackupPending while a snapshot is overdue, failing or
// still running (#6). It is absent while spec.backup is not configured.
const ConditionBackupRecent = "BackupRecent"

// ConditionSnapshotRestored is True once the creation-time spec.restore
// snapshot has been restored onto the founding member and the member
// reports healthy with a leader; False with reason Restoring while the
// restore is still in progress, or RestoreFailed when it failed (#6). It
// is absent while spec.restore is not configured.
const ConditionSnapshotRestored = "SnapshotRestored"

// BackupStorageTypeS3 names Amazon S3 (or an S3-compatible store via its
// endpoint override) as the backup snapshot store (#6, ADR-0055).
const BackupStorageTypeS3 = "S3"

// Auto-replace modes (#24, ADR-0052, OD-1): the effective mode is
// spec.autoReplace when set, else the operator's --auto-replace-mode.
const (
	// AutoReplaceEnabled replaces a sustained single-member failure
	// automatically: same-plane on an Available plane (OD-2), cross-plane
	// when the plane is gapped.
	AutoReplaceEnabled = "Enabled"
	// AutoReplaceSuggestOnly reports a recommended replacement and never
	// mutates anything.
	AutoReplaceSuggestOnly = "SuggestOnly"
	// AutoReplaceDisabled turns the failure response off entirely.
	AutoReplaceDisabled = "Disabled"
)

// Endpoint providers. External means the VIP is provisioned outside the
// operator (harness HAProxy, IaC NLB); the operator picks its client port
// and health-reports it. AWSNLB means the operator owns the fleet's pool of AWS
// Network Load Balancers and publishes the resolved URL in status.endpoint.
const (
	EndpointProviderExternal = "external"
	EndpointProviderAWSNLB   = "aws-nlb"
)

// Failure domain policies (EtcdCluster.spec.failureDomain, #8, ADR-0036).
// Cluster means each member runs on a distinct Dataplane (structural: one
// member per listed plane). ClusterZone adds that each member runs in a
// distinct availability zone of its plane.
const (
	FailureDomainCluster     = "cluster"
	FailureDomainClusterZone = "clusterZone"
)

// FailureDomainPolicy returns the effective failure domain policy of an
// EtcdCluster spec: an omitted field is cluster, the implicit behavior
// that predates the field.
func (s *EtcdClusterSpec) FailureDomainPolicy() string {
	if s.FailureDomain == "" {
		return FailureDomainCluster
	}
	return s.FailureDomain
}

// EtcdClusterSpec defines the desired state of EtcdCluster: an etcd quorum
// spanning data-plane clusters, one member per data plane. The spec carries
// intent only — how many members, which version, which endpoint — never the
// planes hosting them: placement is the control operator's decision,
// reported in status.placement (#42, ND3').
type EtcdClusterSpec struct {
	// members is the quorum size: exactly one etcd member is placed on
	// each data plane. When set to 1, the quorum runs a single member,
	// which can later grow to 3. When set to 3, the quorum runs three
	// members with quorum-of-two semantics. The value must be 1 or 3.
	//
	// + ---
	//
	// The planes hosting the members are selected by the control
	// operator and reported in status.placement (#42, ND3'); this field
	// says only how many members the quorum has.
	//
	// +required
	// +kubebuilder:validation:Enum=1;3
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=3
	Members int32 `json:"members,omitempty"`

	// image is the operand image reference for every member, pinned by
	// digest: the reference must end in @sha256 followed by exactly 64
	// hex characters (the OKD origin-etcd image in development; the
	// productized ose-etcd-rhel9 by digest for real environments). A tag
	// can be re-pointed, so only a digest names the binary the quorum
	// runs; the operator measures the etcd version of exactly this
	// reference (#44, ADR-0042) and the reference itself carries no
	// ordering information — downgrade protection compares etcd versions,
	// not the image. It must not be empty and must be at most 512
	// characters.
	//
	// + ---
	//
	// A same-delivered-version image re-pin is always allowed. See
	// ADR-0025 in the design repository.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:XValidation:rule="self.matches('@sha256:[0-9a-f]{64}$')",message="image must be pinned by digest: end in @sha256 followed by exactly 64 hex characters"
	Image string `json:"image,omitempty"`

	// deliveredVersion is the version the operator is asked to deliver,
	// in X.Y.Z form — the OpenShift or container rung the image belongs
	// to today. Update classification and forward-only ordering read it:
	// a patch change is rolled in place, a minor or major change
	// replaces members, and the value may never move backwards. The
	// operator validates its shape and ordering only — it cannot verify
	// a declared version against a digest-pinned image. It must not be
	// empty, must be at most 32 characters, and must match X.Y.Z with
	// three numeric components; pre-release strings are rejected.
	//
	// + ---
	//
	// Raising deliveredVersion requires a new spec.image: a declaration
	// may not run ahead of its delivery. See ADR-0038 in the design
	// repository.
	//
	// +required
	// +kubebuilder:validation:MinLength=5
	// +kubebuilder:validation:MaxLength=32
	// +kubebuilder:validation:XValidation:rule="self.matches(r'^[0-9]+\\.[0-9]+\\.[0-9]+$')",message="deliveredVersion must be three numeric components (X.Y.Z); pre-release strings are rejected"
	DeliveredVersion string `json:"deliveredVersion,omitempty"`

	// failureDomain is the placement policy the control operator must
	// satisfy for every member, at selection and at every replacement:
	//
	//   - cluster: each member runs on a distinct Dataplane.
	//   - clusterZone: cluster, plus each member runs in a distinct
	//     availability zone of its plane. Every plane the placement
	//     selector admits must have reconciled zones (status.zones).
	//
	// The field is immutable after creation. When omitted, the default is
	// cluster. Must be cluster or clusterZone.
	//
	// + ---
	//
	// Zones are observed from the plane's registered subnets, never
	// declared; see ADR-0036 in the design repository.
	//
	// +optional
	// +kubebuilder:validation:Enum=cluster;clusterZone
	// +default="cluster"
	FailureDomain string `json:"failureDomain,omitempty"`

	// autoReplace selects how the operator responds to a sustained single
	// member failure (#24, ADR-0052, OD-1): Enabled replaces the member
	// automatically after the storage-appropriate debounce (same-plane
	// successor on an Available plane, cross-plane swap when the plane is
	// gapped), SuggestOnly only reports a recommendation, Disabled turns
	// the response off. When omitted, the operator's --auto-replace-mode
	// is inherited. It must be Enabled, SuggestOnly or Disabled when set.
	//
	// + ---
	//
	// The response never acts while QuorumLost is True, on a 1-member
	// quorum, or while more than one member fails at once; see ADR-0052
	// in the design repository.
	//
	// +optional
	// +kubebuilder:validation:Enum=Enabled;SuggestOnly;Disabled
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	AutoReplace string `json:"autoReplace,omitempty"`

	// endpoint declares the single stable VIP that fronts the members.
	// Consumers (kube-apiservers) use it and never the per-member URLs in
	// status.endpoints.
	//
	// +required
	Endpoint EndpointSpec `json:"endpoint,omitzero"`

	// backup configures periodic etcd snapshots of this quorum, uploaded to
	// S3 by Jobs the operator runs on THIS cluster — the management cluster —
	// so the data planes stay free of cloud IAM (#6, ADR-0055 amending
	// ADR-0011). Snapshotting runs only against a healthy quorum with a
	// leader; the latest result and its S3 URL are reported in
	// status.backup and the BackupRecent condition. When omitted, no backup
	// is taken and the BackupRecent condition stays absent.
	//
	// + ---
	//
	// On-demand snapshots are requested by bumping the
	// etcd-multicluster.managed.openshift.io/backup-trigger annotation, not
	// by an operation CR (ADR-0034).
	//
	// +optional
	Backup BackupSpec `json:"backup,omitzero"`

	// restore names the etcd v3 snapshot this quorum is created from,
	// instead of bootstrapping an empty cluster: the founding member alone
	// is placed, downloads the snapshot and restores it; once it reports
	// healthy with a leader the restore is marked done and the quorum grows
	// to spec.members through learner joins (#6, ADR-0055). The field is
	// immutable after creation: a snapshot is a creation-time input, and the
	// quorum it seeds must never be re-seeded. When omitted, the quorum
	// bootstraps empty.
	//
	// +optional
	Restore RestoreSpec `json:"restore,omitzero"`

	// tuning is the quorum's workload tuning (#15): the user's typed
	// policy for backend quota, Raft snapshots, Raft timing, container
	// resources, pod priority, log level, TLS policy, storage floor and
	// maintenance mode, resolved by the control operator into the Member
	// contract's effective workload configuration. Every omitted field
	// resolves to the production baseline of a fresh quorum; a quorum that
	// predates this field keeps its legacy render until tuning explicitly
	// adopts the new settings (status.tuning.adoption). Changes to every
	// field except raftTiming roll out through member replacement, exactly
	// like image changes; raftTiming is creation-time and immutable.
	//
	// + ---
	//
	// It is a small typed policy, never an etcd argument bag: no unsafe
	// fsync, WAL settings, corruption checks, curve preferences or
	// free-form flags, environment or feature gates exist anywhere in the
	// schema, and nothing outside it can reach the operand.
	//
	// +optional
	Tuning TuningSpec `json:"tuning,omitzero"`
}

// EndpointSpec declares the single stable client endpoint (VIP) that
// fronts every member. The operator chooses the port and publishes the
// consumer URL in status.endpoint; consumers (kube-apiservers) read only
// status.endpoint and never the per-member URLs in status.endpoints.
//
// +kubebuilder:validation:XValidation:rule="(has(self.provider) && self.provider == 'aws-nlb') || (has(self.host) && self.host.size() > 0)",message="spec.endpoint.host is required unless spec.endpoint.provider is aws-nlb"
// +kubebuilder:validation:MinProperties=1
type EndpointSpec struct {
	// host is the VIP's DNS name or IP address. It is required when
	// provider is external: a DNS name is needed where the load
	// balancer's address is provider-generated, and declaring it here
	// keeps the member certificate SANs stable across LB recreation. When
	// provider is aws-nlb, host may be omitted: the operator resolves the
	// DNS name of the pool NLB that fronts the quorum and publishes the
	// consumer URL in status.endpoint. When set it must be at most 253
	// characters; an empty value is only valid with provider aws-nlb.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Host string `json:"host,omitempty"`

	// provider names who owns the VIP's implementation. External means
	// the VIP is provisioned outside the operator (harness HAProxy, IaC
	// NLB): the operator picks the client port on the declared host,
	// publishes it in status.endpoint and health-reports it, and the
	// VIP's owner reads the port from status.endpoint. When omitted, the
	// default is external. Must be external or aws-nlb.
	//
	// +optional
	// +kubebuilder:validation:Enum=external;aws-nlb
	// +default="external"
	Provider string `json:"provider,omitempty"`
}

// BackupSpec is the declarative backup configuration of one quorum (#6,
// ADR-0055): where snapshots are stored, how often they run and how many
// are kept. Snapshots are taken from the management cluster by Jobs the
// operator owns, never from the data planes.
//
// +kubebuilder:validation:MinProperties=1
type BackupSpec struct {
	// storage is where snapshots are uploaded. When backup is configured,
	// storage is required.
	//
	// +required
	Storage BackupStorageSpec `json:"storage,omitzero"`

	// intervalSeconds is how often a snapshot of the quorum is taken, in
	// seconds. When omitted, the default is 3600 (one hour), which is part
	// of the API contract. It must be at least 60 and at most 604800 (7
	// days).
	//
	// +optional
	// +kubebuilder:validation:Minimum=60
	// +kubebuilder:validation:Maximum=604800
	// +default=3600
	IntervalSeconds int32 `json:"intervalSeconds,omitempty"`

	// retentionCount is how many of the quorum's snapshots are kept in the
	// bucket before the oldest are pruned; each snapshot of the quorum
	// uploads under its own key, so pruning never touches another quorum's
	// snapshots. When omitted, the default is 24, which is part of the API
	// contract. It must be at least 1 and at most 100.
	//
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	// +default=24
	RetentionCount int32 `json:"retentionCount,omitempty"`

	// serviceAccountName is the ServiceAccount, in the EtcdCluster's
	// namespace, the backup Job's upload container runs as. It must not be
	// empty and must be at most 253 characters when set. When omitted, the
	// operator chooses: etcd-backup-job when the storage credentials carry
	// an IAM role ARN (the ServiceAccount is created and its projected
	// token exchanges for the role through the cluster's OIDC trust), and
	// no ServiceAccount at all for ambient or static credentials.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	ServiceAccountName string `json:"serviceAccountName,omitempty"`
}

// BackupStorageSpec names the snapshot store of a quorum's backup (#6,
// ADR-0055). S3 is the only store today; the shape leaves room for more
// without a breaking change.
//
// +kubebuilder:validation:XValidation:rule="self.storageType != 'S3' || has(self.s3)",message="storageType S3 requires s3"
// +kubebuilder:validation:MinProperties=1
type BackupStorageSpec struct {
	// storageType names the kind of store snapshots are uploaded to. When
	// set to S3, snapshots go to Amazon S3 (or an S3-compatible store named
	// by s3.endpoint) and the s3 field is required. It must not be empty,
	// must be at most 32 characters and must be S3.
	//
	// +required
	// +kubebuilder:validation:Enum=S3
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	StorageType string `json:"storageType,omitempty"`

	// s3 configures the S3 bucket snapshots are uploaded to. It is required
	// when storageType is S3. When omitted, storageType must not be S3.
	//
	// +optional
	S3 S3BackupStorage `json:"s3,omitzero"`
}

// S3BackupStorage is the Amazon S3 destination of a quorum's snapshots
// (#6, ADR-0055): a bucket, the region it lives in, the key prefix the
// operator writes under, and how the management cluster authenticates to
// AWS.
//
// +kubebuilder:validation:MinProperties=1
type S3BackupStorage struct {
	// bucket is the S3 bucket snapshots are uploaded to. It must not be
	// empty and must be at most 63 characters (the S3 bucket name limit).
	//
	// +required
	// +kubebuilder:validation:MinLength=3
	// +kubebuilder:validation:MaxLength=63
	Bucket string `json:"bucket,omitempty"`

	// region is the AWS region the bucket lives in; uploads and presigned
	// URLs are signed for it. It must not be empty and must be at most 64
	// characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	Region string `json:"region,omitempty"`

	// keyPrefix is the S3 key prefix the quorum's snapshots are written
	// under, as <keyPrefix>/<fleetID>/<unix-timestamp>.db; retention
	// pruning lists and deletes only under it, so two quorums sharing a
	// bucket never prune each other. When omitted, the operator derives the
	// default from the quorum's fleet identity, which is subject to change
	// over time; the current default is the EtcdCluster's name. It must not
	// be empty and must be at most 256 characters when set.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	KeyPrefix string `json:"keyPrefix,omitempty"`

	// credentials names the Secret, in the EtcdCluster's namespace, holding
	// the AWS credentials the backup Jobs and the restore presigning use:
	// its credentials key holds either a bare IAM role ARN
	// (arn:aws:iam::...) assumed through the backup ServiceAccount's OIDC
	// token, or a static AWS shared credentials file ([default] INI with
	// aws_access_key_id and aws_secret_access_key). When omitted, the
	// operator's own ambient credentials are used (IRSA on the management
	// cluster, or the environment).
	//
	// +optional
	Credentials BackupCredentialsReference `json:"credentials,omitzero"`

	// kmsKeyARN is the ARN of the AWS KMS key snapshots are encrypted with
	// (SSE-KMS). When omitted, snapshots use the bucket's default
	// encryption. It must not be empty and must be at most 2048 characters
	// when set.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=2048
	KMSKeyARN string `json:"kmsKeyARN,omitempty"`

	// endpoint is a custom S3 endpoint URL for S3-compatible stores (MinIO,
	// an in-cluster test server); uploads use path-style addressing against
	// it. When omitted, snapshots go to Amazon S3 itself. It must not be
	// empty, must be at most 512 characters and must start with http:// or
	// https:// when set.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:XValidation:rule="self.matches('^https?://')",message="endpoint must start with http:// or https://"
	Endpoint string `json:"endpoint,omitempty"`
}

// BackupCredentialsReference locates the Secret holding a quorum's backup
// AWS credentials, in the EtcdCluster's namespace.
type BackupCredentialsReference struct {
	// name is the name of the Secret, in the EtcdCluster's namespace, whose
	// credentials key holds the AWS credentials (a bare IAM role ARN or a
	// static AWS shared credentials file). It must not be empty and must be
	// at most 253 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name,omitempty"`
}

// RestoreSpec is the creation-time snapshot restore configuration of a
// quorum (#6, ADR-0055): the URL of an etcd v3 snapshot file the founding
// member restores instead of bootstrapping an empty cluster. Immutable for
// the life of the EtcdCluster.
//
// +kubebuilder:validation:XValidation:rule="!self.url.startsWith('s3://') || (has(self.s3) && self.s3.region.size() > 0)",message="url s3:// requires s3.region"
// +kubebuilder:validation:MinProperties=1
type RestoreSpec struct {
	// url is the URL of the etcd v3 snapshot file the founding member
	// restores: either an s3://bucket/key URL (the operator presigns a
	// short-lived HTTPS download URL with the management cluster's
	// credentials) or an https:// URL used as-is. It must not be empty, must
	// be at least 8 and at most 2048 characters, and must start with s3://
	// or https://.
	//
	// +required
	// +kubebuilder:validation:MinLength=8
	// +kubebuilder:validation:MaxLength=2048
	// +kubebuilder:validation:XValidation:rule="self.matches('^(https|s3)://')",message="url must start with s3:// or https://"
	URL string `json:"url,omitempty"`

	// s3 configures how an s3:// url is presigned into a download URL: the
	// region to sign for, the credentials to sign with and an optional
	// custom endpoint for S3-compatible stores. It is required when url
	// starts with s3:// and ignored otherwise. When omitted, https:// urls
	// need nothing here.
	//
	// +optional
	S3 RestoreS3Options `json:"s3,omitzero"`
}

// RestoreS3Options configures the presigning of an s3:// restore URL (#6,
// ADR-0055): the SigV4 signature is minted on the management cluster, so
// the data plane never sees an AWS credential.
//
// +kubebuilder:validation:MinProperties=1
type RestoreS3Options struct {
	// region is the AWS region the snapshot's bucket lives in; the presigned
	// download URL is signed for it. It must not be empty, must be at most
	// 64 characters, and is required when spec.restore.url starts with
	// s3://.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	Region string `json:"region,omitempty"`

	// credentials names the Secret, in the EtcdCluster's namespace, holding
	// the AWS credentials the presigning uses: its credentials key holds
	// either a bare IAM role ARN (arn:aws:iam::...) or a static AWS shared
	// credentials file. When omitted, the operator's own ambient
	// credentials are used.
	//
	// +optional
	Credentials BackupCredentialsReference `json:"credentials,omitzero"`

	// endpoint is a custom S3 endpoint URL for S3-compatible stores
	// (MinIO, an in-cluster test server); the presigned download URL is
	// minted against it with path-style addressing. When omitted, Amazon S3
	// itself is used. It must not be empty, must be at most 512 characters
	// and must start with http:// or https:// when set.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:XValidation:rule="self.matches('^https?://')",message="endpoint must start with http:// or https://"
	Endpoint string `json:"endpoint,omitempty"`
}

// DataplaneReference identifies a Dataplane resource. It appears only in
// status (the placement history, knownDataplanes) since placement moved out
// of the spec (#42, ND3').
type DataplaneReference struct {
	// name is the name of the Dataplane resource. It must not be empty
	// and must be at most 253 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name,omitempty"`
}

// EtcdClusterStatus defines the observed state of EtcdCluster.
//
// +kubebuilder:validation:MinProperties=1
type EtcdClusterStatus struct {
	// conditions represent the state of the quorum. PKIReady is true when
	// all member and client certificates are issued; MembersReady is true
	// when every projected member runs the desired image; QuorumHealthy
	// is true when the etcd quorum has the expected voters, all endpoints
	// answer, and a leader exists; EndpointReady is true when the declared
	// VIP answers a health probe (reported, never required for
	// QuorumHealthy); Scaling and Updating report in-flight membership
	// and image changes. The list must contain at least one and at most
	// 32 entries.
	//
	// +optional
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=32
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// observedGeneration is the generation most recently reconciled. It
	// must be at least 1; the apiserver assigns generation 1 at creation,
	// so 0 is never a valid observation.
	//
	// +optional
	// +kubebuilder:validation:Minimum=1
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// appliedImage is the image every member currently runs; it advances
	// only after a controlled update completes. It must not be empty and
	// must be at most 512 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	AppliedImage string `json:"appliedImage,omitempty"`

	// appliedVersion is the delivered version last rolled successfully;
	// it advances only after every member passed its update gate. When
	// omitted, no delivered version has been applied yet. It must not be
	// empty and must be at most 32 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	AppliedVersion string `json:"appliedVersion,omitempty"`

	// measuredImage is the canary's measurement of spec.image (#44,
	// ADR-0042): the control operator runs a short-lived pod executing
	// the image's own etcd binary on every plane of the placement and
	// records the version the binary reports, before any restart or
	// replacement starts — the ImageVerified condition carries the
	// verdict. The measurement lags spec.image while the canary runs and
	// is rebuilt by running the canary again; it never gates creation.
	// When omitted, no measurement has completed yet.
	//
	// +optional
	MeasuredImage MeasuredImage `json:"measuredImage,omitzero"`

	// bootstrapTarget is the pinned image and canonical effective
	// configuration a bootstrapping quorum's founders converge on (#15 RC):
	// persisted once, ahead of the first partial projection, and reused for
	// every founder this quorum materializes until the bootstrap is earned —
	// so a spec edit between the first founder and the last, a controller
	// restart, or a delayed plane cannot leave the founding set running
	// divergent images or configurations no roll could ever recover (the
	// bootstrap records only what all voters agree on). Once the applied
	// state is earned from the serving voters the pin is cleared and the
	// ordinary roll converges the declaration. For a quorum that already
	// carries projected founders the pin is derived from what they run:
	// founders that agree pin their agreed target; founders that diverge are
	// reported for human remediation and no new founder is projected. When
	// omitted, either the quorum is bootstrapped or no founder has been
	// projected yet.
	//
	// +optional
	BootstrapTarget BootstrapTarget `json:"bootstrapTarget,omitzero"`

	// clientSecretName is the name of the Secret holding the consumer
	// client certificate (ca.crt, tls.crt, tls.key) on this cluster. It
	// must not be empty and must be at most 253 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	ClientSecretName string `json:"clientSecretName,omitempty"`

	// endpoint is the single stable client URL, ready for a consumer's
	// --etcd-servers (for example https://cluster1-vip.example:2379). The
	// operator chooses its port and keeps it for the life of the quorum:
	// for provider external the host is spec.endpoint.host, for provider
	// aws-nlb it is the DNS name of the pool NLB holding the quorum's
	// listener. When omitted, the endpoint has not been assigned yet. It
	// must be at least 1 and at most 320 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=320
	Endpoint string `json:"endpoint,omitempty"`

	// endpoints are the member client URLs. The list must contain at
	// least one and at most three entries, each between 1 and 1024
	// characters.
	//
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=3
	// +listType=atomic
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=1024
	Endpoints []string `json:"endpoints,omitempty"`

	// memberStatuses is the observed per-member state, aggregated from
	// the data planes. The list must contain at least one and at most
	// three entries.
	//
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=3
	// +listType=atomic
	MemberStatuses []MemberStatus `json:"memberStatuses,omitempty"`

	// placement is where the quorum's members run (current) and where
	// the control operator is converging them (target). Both are
	// reports of a control decision, never owner declarations: the spec
	// says how many members the quorum has, not which planes host them
	// (#42, ND3'). When omitted, no placement has been selected yet.
	//
	// +optional
	Placement PlacementStatus `json:"placement,omitzero"`

	// fleet is the quorum's fleet-global identity (#54, ADR-0049). Every
	// fleet-global name the operator creates derives from it — the
	// per-quorum namespace on each data plane (which equals id), the AWS
	// target-group name ("<id>-tg") and the listener tag value — so two
	// hubs owning same-named EtcdClusters never share a fleet object.
	// When omitted, the identity is not resolvable yet and nothing has
	// been projected.
	//
	// +optional
	Fleet FleetStatus `json:"fleet,omitzero"`

	// knownDataplanes records every Dataplane this quorum has used.
	// Retired planes leave the placement but still need their projections
	// cleaned up during member removal, retirement, and finalization; the
	// Dataplane finalizer holds until that cleanup is done (ADR-0027), so
	// each name here still resolves to a Dataplane while it has residue.
	// The list grows with the quorum's history, not its size: it must
	// contain at least one and at most 32 entries.
	//
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=32
	// +listType=map
	// +listMapKey=name
	KnownDataplanes []DataplaneReference `json:"knownDataplanes,omitempty"`

	// knownMembers records where each member has been placed (name, data
	// plane, peer URL) so removal — including unstarted learners, which
	// etcd lists namelessly — can attribute members to their data planes
	// for projection cleanup. The peer URL is the only identity an
	// unstarted learner has. The list grows with the quorum's history of
	// replacements, not its size: it must contain at least one and at
	// most 32 entries.
	//
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=32
	// +listType=atomic
	KnownMembers []KnownMember `json:"knownMembers,omitempty"`

	// backup reports the latest S3 snapshot of the quorum (#6, ADR-0055):
	// when it was taken, where it lives and how large it is. When omitted,
	// no snapshot has completed yet.
	//
	// +optional
	Backup BackupStatus `json:"backup,omitzero"`

	// maintenance reports the quorum's hub-coordinated defrag maintenance
	// state (#15): the durable record of the periodic threshold check and
	// the serialized, leader-last defrag cycle it drives — when the check
	// last ran, which voters the current cycle still owes, the in-flight
	// action intent persisted before every dispatch, and the cool-down an
	// uncertain outcome holds. It is control-plane state only: no part of
	// it reaches a member's effective configuration, and the MaintenanceDefrag
	// condition reports the verdicts. When omitted, no maintenance state
	// has been recorded (the effective mode is Disabled, or the quorum has
	// not yet run a check).
	//
	// +optional
	Maintenance MaintenanceStatus `json:"maintenance,omitzero"`

	// tuning reports the quorum's tuning state (#15): the durable adoption
	// discriminator established at first projection, and the resolved
	// effective configuration its members ran as of the last completed
	// roll. When omitted, no tuning state has been recorded yet.
	//
	// +optional
	Tuning TuningStatus `json:"tuning,omitzero"`
}

// BackupStatus reports a quorum's latest completed snapshot (#6,
// ADR-0055). At least one field is set whenever a snapshot is.
//
// +kubebuilder:validation:MinProperties=1
type BackupStatus struct {
	// lastSnapshotURL is the s3:// URL of the latest completed snapshot
	// (for example s3://quorum-backups/one/1712345678.db). Feeding it to a
	// new EtcdCluster's spec.restore.url restores the quorum from this
	// snapshot. It must not be empty and must be at most 2048 characters
	// when set.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=2048
	LastSnapshotURL string `json:"lastSnapshotURL,omitempty"`

	// lastBackupTime is when the latest completed snapshot finished. When
	// omitted, no snapshot has completed yet.
	//
	// +optional
	LastBackupTime *metav1.Time `json:"lastBackupTime,omitempty"`

	// lastTrigger is the backup-trigger annotation value the latest
	// snapshot was requested by, set only for on-demand snapshots. When
	// omitted, the latest snapshot ran on the schedule. It must not be
	// empty and must be at most 128 characters when set.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	LastTrigger string `json:"lastTrigger,omitempty"`

	// lastSnapshotSizeBytes is the size of the latest completed snapshot
	// file, in bytes. It must be at least 0.
	//
	// +optional
	// +kubebuilder:validation:Minimum=0
	LastSnapshotSizeBytes *int64 `json:"lastSnapshotSizeBytes,omitempty"`

	// lastJobName is the name of the backup Job that produced the latest
	// completed snapshot, so a failed run can be inspected with kubectl
	// describe job. It must not be empty and must be at most 63 characters
	// when set.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	LastJobName string `json:"lastJobName,omitempty"`
}

// MeasuredImage is the etcd version measured by executing an image's own
// etcd binary (#44, ADR-0042): the canary's record of what spec.image
// delivered at measurement time. At least one of the two fields is set
// whenever the measurement is.
//
// +kubebuilder:validation:MinProperties=1
type MeasuredImage struct {
	// image is the image reference the etcd version was measured from —
	// spec.image at measurement time. It must not be empty and must be at
	// most 512 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	Image string `json:"image,omitempty"`

	// etcdVersion is the etcd version the image's binary reported, in
	// X.Y.Z form. It must not be empty and must be at most 32 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	EtcdVersion string `json:"etcdVersion,omitempty"`
}

// BootstrapTarget is the pinned founding target of a bootstrapping quorum
// (#15 RC): the image and canonical effective configuration every founder
// this quorum materializes carries, established once ahead of the first
// partial projection and reused until the bootstrap is earned from the
// serving voters. At least one of the two fields is set whenever the target
// is.
//
// +kubebuilder:validation:MinProperties=1
type BootstrapTarget struct {
	// image is the image reference every founder of the bootstrapping
	// quorum carries — spec.image at the moment the pin was established,
	// or the image the already-materialized founders agree on. It must not
	// be empty and must be at most 512 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	Image string `json:"image,omitempty"`

	// config is the canonical effective workload configuration every
	// founder carries, in the same applied form status.tuning.appliedConfig
	// reports. When omitted, the founders carry no effective configuration —
	// a legacy bootstrap whose members keep the legacy render, which the
	// ordinary roll adopts once the bootstrap is earned.
	//
	// +optional
	Config AppliedTuningConfig `json:"config,omitzero"`
}

// Pinned reports whether a bootstrap target is recorded: the image is the
// pin's marker — the control operator always writes it first, ahead of the
// first partial projection.
func (b BootstrapTarget) Pinned() bool {
	return b.Image != ""
}

// MemberStatus is the observed state of one quorum member.
type MemberStatus struct {
	// name is the etcd member name (quorumName-dataPlane). It must not be
	// empty and must be at most 63 characters. It is always set by the
	// controller.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Name string `json:"name,omitempty"`

	// dataPlane is the data plane hosting the member. It must not be
	// empty and must be at most 63 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	DataPlane string `json:"dataPlane,omitempty"`

	// advertisedAddress is the member's node IP. It must not be empty and
	// must be at most 45 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=45
	AdvertisedAddress string `json:"advertisedAddress,omitempty"`

	// peerEndpoint is the member's advertised peer URL. It must not be
	// empty and must be at most 1024 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	PeerEndpoint string `json:"peerEndpoint,omitempty"`

	// clientEndpoint is the member's advertised client URL. It must not
	// be empty and must be at most 1024 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	ClientEndpoint string `json:"clientEndpoint,omitempty"`

	// podStatus is the phase of the member pod on its data plane, as
	// observed by the data-plane operator. It must not be empty and must
	// be at most 32 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	PodStatus string `json:"podStatus,omitempty"`

	// serverVersion is the etcd version the member's pod runs, measured
	// by executing the binary at pod start: the member operator's
	// etcd-version init container stamps it on the Member and the
	// control operator copies it here. It must not be empty and must be
	// at most 32 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	ServerVersion string `json:"serverVersion,omitempty"`

	// health is the member's etcd health as probed with the client
	// certificate: Healthy, Unhealthy, or Unknown. It must not be empty
	// and must be at most 32 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	Health string `json:"health,omitempty"`

	// zone is the availability zone the member pod actually runs in,
	// observed from the zone label of the pod's node (the account-local
	// zone name, for example us-east-2a). It is empty until the pod is
	// scheduled onto a node that reports a zone, and always empty on data
	// planes that cannot report zones. It must not be empty and must be at
	// most 63 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Zone string `json:"zone,omitempty"`

	// raftTerm is the member's raft term as answered by a local Status
	// probe of its client endpoint (#21, ADR-0052), the survivor telemetry
	// the quorum-loss runbook picks the recovery source from. Absent when
	// the endpoint does not answer. It must be at least 0.
	//
	// +optional
	// +kubebuilder:validation:Minimum=0
	RaftTerm *int64 `json:"raftTerm,omitempty"`

	// raftIndex is the member's last applied raft index as answered by a
	// local Status probe of its client endpoint (#21, ADR-0052). Absent
	// when the endpoint does not answer. It must be at least 0.
	//
	// +optional
	// +kubebuilder:validation:Minimum=0
	RaftIndex *int64 `json:"raftIndex,omitempty"`

	// revision is the member's last committed key-value store revision as
	// answered by a local Status probe of its client endpoint (#21,
	// ADR-0052): the freshness measure of the data the member holds.
	// Absent when the endpoint does not answer. It must be at least 0.
	//
	// +optional
	// +kubebuilder:validation:Minimum=0
	Revision *int64 `json:"revision,omitempty"`
}

// FleetStatus reports the quorum's fleet-global identity (#54, ADR-0049).
// At least one field is set whenever the identity is.
//
// +kubebuilder:validation:MinProperties=1
type FleetStatus struct {
	// id is the bounded identity every fleet-global name derives from: the
	// per-quorum namespace on each data plane, the AWS target-group name
	// with its "-tg" suffix, and the listener tag value. It is a
	// DNS-1123 label of at most 29 characters, so the target-group name
	// stays inside the 32-character ELBv2 cap. It is derived from the
	// management cluster's kube-system Namespace UID, the EtcdCluster's
	// namespace and its name, and is stable for the life of the quorum.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=29
	// +kubebuilder:validation:XValidation:rule="self.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$')",message="id must be a DNS-1123 label"
	ID string `json:"id,omitempty"`
}

// PlacementStatus reports the quorum's placement as two sets: where the
// members actually run (current) and the set the control operator is
// converging on (target) — the StatefulSet current/target reporting
// pattern. The control operator owns both and never writes the quorum's
// spec (#42, ND3'). A settled quorum's target equals its current; a
// version update never changes placement (#42, ND8). At least one of
// the two sets is set whenever the placement is.
//
// +kubebuilder:validation:MinProperties=1
type PlacementStatus struct {
	// current is the observed placement: one entry per member whose
	// Member object exists on its plane. A member being retired leaves it
	// once its projection is gone. The list must contain at most three
	// entries. When omitted, no member has been placed yet.
	//
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=3
	Current []PlacementMember `json:"current,omitempty"`

	// target is the placement the control operator is converging on: the
	// set every member is moving toward. It changes only on a gap — a
	// current plane that is deleting, not Ready or missing — and exactly
	// one plane is admitted per pass; a settled quorum's target equals
	// its current. The list must contain at most three entries. When
	// omitted, no placement has been selected yet.
	//
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=3
	Target []PlacementMember `json:"target,omitempty"`
}

// PlacementMember is one member's place: the Dataplane hosting it, the
// member's name, and its zone under failureDomain clusterZone.
type PlacementMember struct {
	// name is the Dataplane hosting the member. It must not be empty and
	// must be at most 253 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name,omitempty"`

	// member is the member's name (<quorum>-<plane>-a or -b). It drives
	// the projected Member, its Certificate, its data dir and its claim
	// name: a member's name is not derived from its plane alone — the
	// suffix alternates so a successor can coexist with the member it
	// replaces on the same plane (#42, ND11). It must not be empty and
	// must be at most 63 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Member string `json:"member,omitempty"`

	// zone is the availability zone of the member. In target it is the
	// zone chosen at selection: always under failureDomain clusterZone,
	// and under cluster opportunistically whenever the chosen Dataplane
	// reports zones, so single-member quorums spread across availability
	// zones too (#53). In current it is the zone the member runs in:
	// its Member's spec.zone. When omitted, the member's Dataplane
	// reports no zones, or the zone is not known yet. It must not be
	// empty and must be at most 63 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Zone string `json:"zone,omitempty"`
}

// KnownMember maps a member identity to its placement.
type KnownMember struct {
	// memberName is the etcd member name (quorumName-dataPlane). It must
	// not be empty and must be at most 63 characters. It is always set by
	// the controller.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	MemberName string `json:"memberName,omitempty"`

	// dataPlane is the data plane hosting the member. It must not be
	// empty and must be at most 63 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	DataPlane string `json:"dataPlane,omitempty"`

	// peerURL is the member's advertised peer URL — the only identity an
	// unstarted learner has. It must not be empty and must be at most
	// 1024 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	PeerURL string `json:"peerURL,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=ec
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 44",message="name must be at most 44 characters: a member is named <name>-<plane>-a|b and must fit the 63-character DNS-label budget (16 characters reserved for dataplane names)"
// +kubebuilder:printcolumn:name="PKI",type=string,JSONPath=`.status.conditions[?(@.type=='PKIReady')].status`,description="Whether all member and client certificates are issued"
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=='QuorumHealthy')].status`,description="Whether the etcd quorum is healthy with a leader"
// +kubebuilder:printcolumn:name="Image",type=string,JSONPath=`.status.appliedImage`,description="Image every member currently runs"
// +kubebuilder:printcolumn:name="Version",type=string,JSONPath=`.status.appliedVersion`,description="Delivered version last rolled successfully"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`,description="Time since the quorum was created"

// EtcdCluster is the Schema for the etcdclusters API: the service instance
// reconciled on the management cluster.
type EtcdCluster struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	//
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of EtcdCluster
	//
	// +required
	Spec EtcdClusterSpec `json:"spec,omitzero"`

	// status defines the observed state of EtcdCluster
	//
	// +optional
	Status EtcdClusterStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// EtcdClusterList contains a list of EtcdCluster
type EtcdClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []EtcdCluster `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &EtcdCluster{}, &EtcdClusterList{})
		return nil
	})
}
