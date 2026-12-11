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
// reason the quorum holds (QuorumIntact). A quorum that has never
// bootstrapped reports nothing here: bootstrapping is not quorum loss.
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
