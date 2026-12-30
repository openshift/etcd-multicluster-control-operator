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
	"path"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// DefaultDataRoot is the host directory under which member data lives
// when spec.dataDir is omitted. It sits under /var/lib/kubelet because
// that is where node-local fast storage is mounted on the target
// profiles (EKS Auto Mode instance-store NVMe, ~10x lower fsync latency
// than the EBS /var). Data there counts toward the kubelet's nodefs
// eviction thresholds. This is the single definition of the default:
// the control operator (projection and stale-data cleaning), the member
// operator fallback and the harness kind cleanup all derive from it.
// The ownership labels the control operator stamps on a quorum's namespace
// (#54, ADR-0049). The namespace is named by the quorum's fleet identity —
// (management cluster, management namespace, name) rendered as one bounded
// label — so the quorum's own name cannot be read off the namespace name.
// These labels are how the plane knows whose namespace it is holding, and
// they are the contract the Member webhook checks a projection against.
const (
	LabelQuorumNamespace = "etcd-multicluster.managed.openshift.io/quorum-namespace"
	LabelQuorumName      = "etcd-multicluster.managed.openshift.io/quorum-name"
	AnnotationQuorumUID  = "etcd-multicluster.managed.openshift.io/quorum-uid"
)

const DefaultDataRoot = "/var/lib/kubelet/etcd-multicluster"

// DefaultDataDir is the default host path for a member's data:
// DefaultDataRoot/<clusterName>/<memberName>.
func DefaultDataDir(clusterName, memberName string) string {
	return path.Join(DefaultDataRoot, clusterName, memberName)
}

// AnnotationReplacedFrom is the Member annotation carrying the UID of the
// Member this one replaced through the control operator's data-retaining
// in-place replacement (#42, ADR-0040): the control operator stamps it on
// the successor, and the member operator hands it to the join wipe, which
// keeps data marked with that UID — the retained data the successor must
// restart on. It is a contract between the two operators, so the key is
// defined once, here, and both reference it: a key that drifted on either
// side would silently turn the keep into a wipe of retained data.
const AnnotationReplacedFrom = "etcd-multicluster.managed.openshift.io/replaced-from"

// AnnotationPaused is the quorum-loss recovery runbook's per-object pause
// (#21, ADR-0052 in the design repository): set to "true" on a Member it
// halts the data-plane operator's reconciliation of that one object — no
// pod, Service, PVC or bootstrap ConfigMap is created, deleted or
// mutated — so a human recovery can act on the survivor's data while
// nothing undoes their work. Pausing one object never touches the
// operator itself or any other quorum sharing the data plane. Removing
// the annotation resumes reconciliation, and deletion is never blocked:
// the deletion finalizer runs ahead of the pause check, so a paused
// Member still goes away cleanly. Like AnnotationReplacedFrom it is a
// contract between the two operators (control annotates EtcdClusters
// with its own copy), so the key is defined once, here.
const AnnotationPaused = "etcd-multicluster.managed.openshift.io/paused"

// ConditionPaused is the Member condition reported while reconciliation
// is halted by the pause annotation (#21, ADR-0052 in the design
// repository): True while the annotation says "true", and absent once it
// is removed.
const ConditionPaused = "Paused"

// RestoreSecretURLKey is the one key the restore Secret carries: its value
// is the HTTPS URL (for example a short-lived SigV4 presigned S3 URL) of
// the etcd v3 snapshot file a founding member restores at first start
// (#6, ADR-0055 in the design repository). The key is defined once, here,
// because it is a contract between the two operators — the control
// operator writes the Secret, the member operator's pod gate reads it —
// and a key that drifted on either side would silently turn the restore
// into a wait at the gate.
const RestoreSecretURLKey = "url"

// MemberSpec defines the desired state of Member: a single etcd
// member of a cross-cluster quorum, projected onto this data-plane cluster
// by the control operator. Everything the member pod needs is resolved by
// control and stated here; the data-plane operator adds nothing.
//
// +kubebuilder:validation:XValidation:rule=`!has(self.owner) || self.owner.name == self.quorumName`,message="owner.name must equal spec.quorumName"
type MemberSpec struct {
	// quorumName is the name of the owning quorum, used for labeling. It
	// must not be empty and must be at most 63 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	QuorumName string `json:"quorumName,omitempty"`

	// owner identifies the EtcdCluster and management cluster that
	// projected this Member onto this data plane. Native
	// metadata.ownerReferences cannot cross clusters — the data plane's
	// garbage collector resolves them against the local API server and
	// would treat the remote owner as missing, deleting the Member — so
	// cross-cluster provenance is carried here instead. When set, every
	// field must be populated, owner.name must equal spec.quorumName, and
	// the value is immutable for the life of the Member. When omitted, the
	// Member carries no cross-cluster provenance.
	//
	// + ---
	//
	// #53 (ADR-0048 in the design repository): the control operator stamps
	// it at projection time from the owning EtcdCluster and the management
	// cluster's kube-system Namespace UID; Members born before the field
	// existed keep it empty and stay valid without it.
	//
	// +optional
	Owner MemberOwner `json:"owner,omitzero"`

	// memberName is the etcd member name (--name) and the member pod's
	// name. It must not be empty and must be at most 63 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	MemberName string `json:"memberName,omitempty"`

	// image is the operand image reference for the etcd member. It must
	// not be empty and must be at most 512 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	Image string `json:"image,omitempty"`

	// zone is the availability zone (topology.kubernetes.io/zone label value,
	// e.g. us-east-2a) the member pod is constrained to. It is set once at
	// member creation by the control operator under the clusterZone failure
	// domain policy and is immutable for the member's life; zone changes roll
	// out through member replacement. When omitted the pod is unconstrained
	// by zone. It must be at most 253 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Zone string `json:"zone,omitempty"`

	// verifiedArchitectures is the member's platform scheduling
	// restriction: the linux GOARCH values — the kubernetes.io/arch node
	// label values — on which the member's image has been verified to run
	// the member's etcd arguments. It is written once at member creation
	// by the control operator and is immutable for the member's life:
	// architecture changes roll out through member replacement, exactly
	// like image changes. The data-plane operator projects it as native
	// scheduler constraints on every workload it renders for the member —
	// the one member pod of a first start, a restart, a snapshot restore
	// and a replacement alike. A single architecture renders as
	// kubernetes.io/os=linux and kubernetes.io/arch entries of the pod's
	// nodeSelector, ANDed with the zone and the hostPath hostname pin; a
	// set of architectures renders the same kubernetes.io/os=linux entry
	// plus a required node affinity whose one term admits any listed
	// architecture — the only OR-ed term in the render, so every term a
	// node can match on still enforces the restriction. The restriction
	// is purely additive: the zone, the hostPath hostname pin and a
	// PVC-backed member's preferred node affinity are preserved
	// unchanged. When omitted, the member carries no architecture
	// restriction and renders byte for byte what a Member created before
	// this field existed rendered. The list must contain at least one and
	// at most four entries, with no duplicates; each entry must be one of
	// the supported linux GOARCH values: amd64, arm64, ppc64le or s390x.
	//
	// + ---
	//
	// #15: the receiving half of the destination contract between the two
	// operators. The control operator runs the image+arguments probe and
	// lists here exactly the architectures it verified — a non-founder
	// replacement may only carry architectures the probe passed; the
	// data plane cannot verify the probe itself, so admission checks the
	// syntax and this projection enforces the result. There are no
	// user-facing EtcdCluster knobs for it: what control projects is
	// decided by its own probe, never by a user. Supporting another
	// architecture is a coordinated API change: the CRD allowlist below
	// and SupportedVerifiedArchitectures state the same values and move
	// together.
	//
	// +optional
	// +listType=set
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=4
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=8
	// +kubebuilder:validation:XValidation:rule=`self.all(a, a in ['amd64','arm64','ppc64le','s390x'])`,message="each verifiedArchitecture must be one of the supported linux GOARCH values: amd64, arm64, ppc64le, s390x"
	VerifiedArchitectures []string `json:"verifiedArchitectures,omitempty"`

	// advertisement is the address the member serves on and the node that
	// address belongs to: the control operator's agreed decision, as opposed to
	// status.nodeName and status.nodeIP, which are the data-plane operator's
	// observation of where the member pod was scheduled. When omitted, the
	// member has not been adopted yet: the pod exists, unpinned, and etcd does
	// not start. Once set it may be replaced as a whole when the member is
	// re-advertised, never removed.
	//
	// + ---
	//
	// The control operator writes it only after the serving certificate covers
	// the address and etcd's member list carries the peer URL (MemberAdd when a
	// member joins, MemberUpdate when it re-advertises). The spec and the status
	// differ exactly while a pod is pending adoption or has moved, and that
	// difference is what holds etcd back: the pod's gate starts etcd only when
	// advertisement.address equals the IP of the node the pod runs on. The same
	// split as pod.spec.nodeName (a binding decided by another controller)
	// against pod.status.hostIP (an observation); ADR-0036 in the design
	// repository.
	//
	// +optional
	Advertisement MemberAdvertisement `json:"advertisement,omitzero"`

	// clientPort is the etcd client port inside the member pod. When
	// omitted, the default is 2379, which is part of the API contract.
	// The value must be between 1024 and 65535, inclusive.
	//
	// + ---
	//
	// The member runs in the pod network, so its listeners cannot collide
	// with a node's own etcd. The port the member advertises is the
	// NodePort the plane's API server assigns to its client Service,
	// published in status.clientNodePort; see ADR-0030 in the design
	// repository.
	//
	// +optional
	// +kubebuilder:validation:Minimum=1024
	// +kubebuilder:validation:Maximum=65535
	// +default=2379
	ClientPort int32 `json:"clientPort,omitempty"`

	// peerPort is the etcd peer port inside the member pod. When omitted,
	// the default is 2380, which is part of the API contract. The value
	// must be between 1024 and 65535, inclusive.
	//
	// + ---
	//
	// The member runs in the pod network, so its listeners cannot collide
	// with a node's own etcd. The port the member advertises is the
	// NodePort the plane's API server assigns to its peer Service,
	// published in status.peerNodePort; see ADR-0030 in the design
	// repository.
	//
	// +optional
	// +kubebuilder:validation:Minimum=1024
	// +kubebuilder:validation:Maximum=65535
	// +default=2380
	PeerPort int32 `json:"peerPort,omitempty"`

	// initialClusterToken is the etcd bootstrap token, by convention the
	// quorum name. It must not be empty and must be at most 63
	// characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	InitialClusterToken string `json:"initialClusterToken,omitempty"`

	// initialClusterState selects how the etcd member treats the
	// bootstrap configuration. When set to new, the member bootstraps a
	// fresh cluster from initialCluster. When set to existing, the member
	// joins a cluster that is already running and must have been
	// registered with it (for example as a learner) before it starts.
	// When omitted, the default is new, which is part of the API
	// contract.
	//
	// +optional
	// +kubebuilder:validation:Enum=new;existing
	// +default="new"
	InitialClusterState string `json:"initialClusterState,omitempty"`

	// initialCluster is the member list the member boots with: for
	// founding members the full static list, for joining members the
	// current voters plus themselves — at most four entries, since a
	// joiner starts against every voter of a three-member quorum plus
	// itself. When omitted, the member has not been given its bootstrap
	// configuration yet and must not start; the member pod is created
	// regardless and waits. The control operator withholds it until every
	// founding member's address has been adopted, or until a joining
	// member's learner entry exists. When present it must contain at least
	// one entry.
	//
	// + ---
	//
	// etcd ignores the --initial-* flags whenever a data dir exists, so
	// restarts are safe and this field is immutable in effect. See
	// ADR-0017 and ADR-0019 in the design repository.
	//
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=4
	// +listType=atomic
	InitialCluster []MemberPeer `json:"initialCluster,omitempty"`

	// dataDir is the host path backing the member's data. When omitted,
	// this means the user has no opinion and the value is left to the
	// platform to choose a good default, which is subject to change over
	// time. The current default is
	// /var/lib/kubelet/etcd-multicluster/<quorumName>/<memberName>, which
	// is node-local fast storage on the supported profiles; note that
	// data under /var/lib/kubelet counts toward the kubelet's nodefs
	// eviction thresholds. It must not be empty and must be at most 1024
	// characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	DataDir string `json:"dataDir,omitempty"`

	// volumeClaimTemplates are the PVC templates backing this member's data,
	// copied verbatim from the Dataplane at creation time and immutable for
	// the life of the member: storage changes roll out through member
	// replacement, never in place. When set, the member runs on PVCs and
	// dataDir must be empty; when omitted, the member uses the hostPath
	// default. Exactly one claim named data is honored today; wal is
	// reserved. The list must contain at least one and at most 2 entries,
	// keyed by claim name.
	//
	// + ---
	//
	// Members created on a Dataplane receive these templates verbatim at
	// creation; changing the template affects only members created after
	// the change (ADR-0032 in the design repository).
	//
	// The item is a local type rather than corev1.PersistentVolumeClaim:
	// CRD schema generation prunes the embedded ObjectMeta of an external
	// type to an empty object, so a claim's name would not survive
	// admission. Carrying the name as an item property keeps the list a
	// map keyed by name, the statefulset convention.
	//
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=2
	VolumeClaimTemplates []MemberVolumeClaimTemplate `json:"volumeClaimTemplates,omitempty"`

	// retainData keeps this member's data alive through the member's own
	// deletion. It is a one-way latch set by the control operator
	// immediately before it deletes the member for an in-place update:
	// while true, deletion retains the data — a PVC-backed member's claims
	// are stripped of their owner references and annotated, a hostPath
	// member's data directory is left on its node — so a successor Member
	// of the same name restarts on it, and a DataRetained event is
	// recorded. Clearing it is rejected: the successor member adopts the
	// data. When omitted, deletion cleans the data as usual.
	//
	// + ---
	//
	// Retention is a delete-time contract, not an immutability carve-out:
	// spec.image stays frozen for the member's life (the plane cannot
	// verify a digest-pinned image), and the latch never admits an
	// in-place image change. A claim left retained by a member that never
	// comes back is collected by the operator's retention sweep.
	//
	// +optional
	//
	// A bool on purpose (#42 ND1): the field is a one-way latch with
	// exactly two states, not an evolving enum — clearing it is rejected
	// by admission, so no third state can ever be needed.
	RetainData bool `json:"retainData,omitempty"` //nolint:kubeapilinter // one-way latch, #42 ND1

	// tls references the Secrets holding the member's PKI material: the
	// quorum CA (ca.crt) and the member serving certificate
	// (tls.crt/tls.key), the same certificate serving the client and peer
	// listeners and the peer client-auth role. It is required.
	//
	// +required
	TLS MemberTLS `json:"tls,omitzero"`

	// restore names the Secret holding the URL of the etcd snapshot this
	// member restores at first start, instead of bootstrapping an empty
	// cluster. The Secret must live in this Member's namespace and carry
	// a url key whose value is an HTTPS URL — for example a short-lived
	// SigV4 presigned S3 URL — pointing to an etcd v3 snapshot file. The
	// member pod mounts the Secret read-only, downloads the snapshot onto
	// its own data volume and restores it with this Member's bootstrap
	// metadata (member name, peer URL, initial cluster and token) before
	// etcd starts. restore is only valid on a founding member
	// (initialClusterState new) that boots a new cluster identity: a
	// joining member replicates the cluster's data through Raft catch-up,
	// and setting restore alongside initialClusterState existing is
	// rejected. The value is immutable for the life of the Member and may
	// only be set at creation. Once the restore has succeeded the control
	// operator deletes the Secret, so a pod restart or reschedule skips
	// the restore and starts etcd on the restored data. When omitted, the
	// member bootstraps normally — a founding member starts an empty
	// cluster, a joining member catches up over Raft — and no snapshot
	// restore happens.
	//
	// + ---
	//
	// #6 (ADR-0055 in the design repository): the restore runs inside the
	// member pod's gate script, after the data wipe has stamped the
	// member UID marker and after the bootstrap address has been adopted.
	// It stages under <dataDir>/.restore-staging on the member's own data
	// volume, so a multi-gigabyte snapshot never spills into the
	// container's root filesystem, and it leaves the UID marker untouched
	// when it swaps the restored member directory in. The Secret volume is
	// Optional so deleting the Secret after a successful restore can never
	// wedge a pod restart.
	//
	// +optional
	Restore MemberRestore `json:"restore,omitzero"`

	// effectiveConfig is the member's effective workload configuration:
	// the resolved tuning the control operator projects at member
	// creation, rendered by the data-plane operator as canonical etcd
	// flags, container resources and the pod's priority on every launch —
	// first bootstrap, snapshot restore, restart and replacement alike.
	// When set, it is immutable for the member's life: tuning changes roll
	// out through member replacement, exactly like image changes. Every
	// field it leaves unset resolves to the production baseline, so an
	// entirely empty config is a valid way to opt a member into that
	// baseline. When omitted, the member carries no effective
	// configuration: nothing is defaulted into it and its render — pod
	// template, hash, flags and resources — stays byte for byte what a
	// Member created before this field existed renders.
	//
	// + ---
	//
	// #15: the baseline is the HyperShift production posture (8 GiB
	// backend quota, a Raft snapshot every 10,000 entries, the 100/1000 ms
	// Raft timing pair, 300m/600Mi requests with no limits, the
	// etcd-multicluster-member non-preempting priority class, normal
	// logging, extensive metrics, a TLS 1.2 minimum). The control operator
	// resolves the baseline for fresh quorums and projects the result
	// here; pre-existing quorums keep their legacy settings until the
	// operator or user explicitly adopts them.
	//
	// +optional
	EffectiveConfig *MemberEffectiveConfig `json:"effectiveConfig,omitempty"`
}

// MemberRestore is the creation-time snapshot restore configuration of a
// Member: the Secret holding the URL of the etcd snapshot a founding
// member restores instead of bootstrapping an empty cluster (#6). It is
// immutable for the life of the Member.
//
// +kubebuilder:validation:MinProperties=1
type MemberRestore struct {
	// secretName is the name of the Secret, in this Member's namespace,
	// holding the url key: the HTTPS URL of the etcd v3 snapshot file the
	// member restores at first start. The Secret is short-lived — the
	// control operator deletes it once the restore has succeeded — so the
	// member pod mounts it as an optional volume: after the deletion a
	// restart finds the restored data and skips the restore. It must not
	// be empty and must be at most 253 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	SecretName string `json:"secretName,omitempty"`
}

// MemberOwner identifies the remote EtcdCluster and management cluster that
// projected a Member onto this data plane. It is either entirely absent or
// entirely populated: a partially populated owner is rejected by admission.
type MemberOwner struct {
	// clusterID is the metadata.uid of the kube-system Namespace on the
	// management cluster that reconciles the owning EtcdCluster (the
	// standard Kubernetes cluster-ID convention), identifying the source
	// cluster without exposing any control-plane network endpoint. It must
	// not be empty and must be at most 63 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	ClusterID string `json:"clusterID,omitempty"`

	// namespace is the metadata.namespace of the owning EtcdCluster on its
	// management cluster. It must not be empty and must be at most 63
	// characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Namespace string `json:"namespace,omitempty"`

	// name is the metadata.name of the owning EtcdCluster; it must equal
	// spec.quorumName. It must not be empty and must be at most 63
	// characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Name string `json:"name,omitempty"`

	// uid is the metadata.uid of the owning EtcdCluster on its management
	// cluster, distinguishing incarnations and cross-hub collisions of the
	// same namespace/name. It must not be empty and must be at most 63
	// characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	UID string `json:"uid,omitempty"`
}

// MemberAdvertisement is the agreed advertisement of a member: the node IP its
// etcd peer and client URLs use and the node that IP belongs to.
type MemberAdvertisement struct {
	// address is the node IP the member serves on, in IPv4 or IPv6 textual
	// form. It must equal the IP of the node the member pod runs on: etcd
	// does not start until it does, and the pod waits for the control operator
	// to re-adopt a changed address. The serving certificate covers it as an IP
	// SAN and etcd's member list carries the peer URL built from it. It must
	// not be empty and must be at most 45 characters (the longest possible IP
	// address representation).
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=45
	Address string `json:"address,omitempty"`

	// nodeName is the node that address belongs to: the node the member pod was
	// scheduled to when the control operator adopted its address. A hostPath
	// member's pod is pinned to it (its data lives there) and its stale-data
	// cleaning runs there; a PVC-backed member only prefers it. It moves only
	// when the member is re-advertised. It must not be empty and must be at
	// most 253 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	NodeName string `json:"nodeName,omitempty"`
}

// MemberVolumeClaimTemplate is one PVC template backing a member's data:
// the claim's name and the claim spec, which is applied verbatim to the
// claim the data-plane operator creates.
type MemberVolumeClaimTemplate struct {
	// name is the claim name. Exactly one claim named data is honored
	// today; wal is reserved for a separate WAL volume. It must not be
	// empty, must be a DNS label and must be at most 63 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:XValidation:rule=`self.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$')`,message="name must be a DNS label"
	Name string `json:"name,omitempty"`

	// spec is the persistent volume claim spec, applied verbatim to the
	// claim the data-plane operator creates, and immutable for the life of
	// the member.
	//
	// +required
	Spec *corev1.PersistentVolumeClaimSpec `json:"spec,omitempty"`
}

// MemberPeer is one entry of the static etcd initial cluster.
type MemberPeer struct {
	// name is the etcd member name. It must not be empty and must be at
	// most 63 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Name string `json:"name,omitempty"`

	// peerURL is the member's advertised peer URL. It must not be empty
	// and must be at most 1024 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	PeerURL string `json:"peerURL,omitempty"`
}

// MemberTLS references the member's certificate material.
type MemberTLS struct {
	// caSecretName is the name of the Secret holding the quorum CA
	// (ca.crt) in this namespace. It must not be empty and must be at
	// most 253 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	CASecretName string `json:"caSecretName,omitempty"`

	// certSecretName is the name of the Secret holding the member serving
	// certificate (tls.crt and tls.key) in this namespace. It must not be
	// empty and must be at most 253 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	CertSecretName string `json:"certSecretName,omitempty"`
}

// MemberStatus defines the observed state of Member.
//
// +kubebuilder:validation:MinProperties=1
type MemberStatus struct {
	// conditions represent the state of the member's pod as observed by
	// the data-plane operator. The PodRunning condition is true when the
	// member pod is running and ready; its reason distinguishes pending,
	// failed, and not-ready states. The list must contain at least one
	// and at most 32 entries.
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

	// podName is the member pod's name. It must not be empty and must be
	// at most 253 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	PodName string `json:"podName,omitempty"`

	// nodeName is the node the member pod was last observed scheduled to.
	// It is retained while the pod is being recreated, so the control
	// operator can tell a moved member from one that is merely pending.
	// When omitted, no pod has been scheduled yet. It must not be empty and
	// must be at most 253 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	NodeName string `json:"nodeName,omitempty"`

	// nodeIP is the IP of the node in nodeName as the pod reports it
	// (status.hostIP), in IPv4 or IPv6 textual form: the address the
	// control operator adopts as spec.advertisement.address. When omitted, no
	// pod has been scheduled yet. It must not be empty and must be at most
	// 45 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=45
	NodeIP string `json:"nodeIP,omitempty"`

	// podIP is the IP of the member's own pod (status.podIP), in IPv4 or
	// IPv6 textual form. Two members of one quorum on one data plane peer
	// pod-to-pod, so the connection source is the dialer's pod IP: the
	// control operator names it in the member's serving certificate
	// alongside the node IP (#42, ND12). Unlike nodeName and nodeIP it is
	// NOT retained while the pod is gone — a pod IP belongs to one pod
	// only — so it is empty whenever no pod is scheduled. It must not be
	// empty and must be at most 45 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=45
	PodIP string `json:"podIP,omitempty"`

	// podUID is the UID of the member pod the status was observed from
	// (#15). Like podIP it belongs to exactly one pod and is NOT retained
	// while the pod is gone: the control operator reads the live pod and
	// requires its UID to match, so an observation — the applied
	// configuration identity below, the measured version — can never be
	// attributed to a pod that no longer exists, and a member whose pod
	// was recreated reports empty until the new pod is observed. When
	// omitted, no pod observation stands.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	PodUID string `json:"podUID,omitempty"`

	// image is the image the member pod currently runs. It must not be
	// empty and must be at most 512 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	Image string `json:"image,omitempty"`

	// etcdVersion is the etcd version the member's binary reports,
	// measured at pod start: the etcd-version init container executes
	// `etcd --version` from the operand image and the data-plane operator
	// parses its termination message (#44, ADR-0042). Like podIP it is NOT
	// retained while the pod is gone or before the init container has
	// finished — it certifies one pod's binary, not the member — so when
	// omitted, the running etcd version is unknown and the control
	// operator falls back to the measured version of the pod's image
	// digest. It must be between 5 and 32 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=5
	// +kubebuilder:validation:MaxLength=32
	EtcdVersion string `json:"etcdVersion,omitempty"`

	// appliedConfigHash is the canonical identity of the effective
	// workload configuration observed RUNNING on the member's pod (#15):
	// the fingerprint of the resolved spec.effectiveConfig, reported only
	// once the live pod exists, matches the currently rendered template
	// (no PodTemplateStale condition) and is running and ready — never
	// merely derived from spec. It is the proof the control operator's
	// roll gate requires before advancing: an older member operator that
	// renders no effective configuration reports nothing here, a pod
	// rendered by an older template reports nothing here, and a drifted or
	// deleted pod clears it. A member without spec.effectiveConfig (the
	// legacy render) never reports one: there is no configuration to
	// observe, and the value stays empty while the pod's other
	// observations stand. It is 16 lowercase hex characters, the same
	// fingerprint convention as the pod template hash, derived by
	// pkg/effectiveconfig — the package the control operator vendors — so
	// both operators compute the same identity from the same resolved
	// values. When omitted, no applied configuration is proven.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	// +kubebuilder:validation:XValidation:rule=`self.matches('^[0-9a-f]{16}$')`,message="must be 16 lowercase hex characters"
	AppliedConfigHash string `json:"appliedConfigHash,omitempty"`

	// clientNodePort is the NodePort the plane's API server assigned to
	// this member's client Service port. It is assigned once at Service
	// creation and is stable for the life of the Service; it is the port
	// in the member's advertised client URL. The value must be between 1
	// and 65535, inclusive.
	//
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	ClientNodePort int32 `json:"clientNodePort,omitempty"`

	// peerNodePort is the NodePort the plane's API server assigned to
	// this member's peer Service port. It is assigned once at Service
	// creation and is stable for the life of the Service; it is the port
	// in the member's advertised peer URL. The value must be between 1
	// and 65535, inclusive.
	//
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	PeerNodePort int32 `json:"peerNodePort,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=em
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=='PodRunning')].status`,description="Whether the member pod is running and ready"
// +kubebuilder:printcolumn:name="Image",type=string,JSONPath=`.status.image`,description="Image the member pod currently runs"
// +kubebuilder:printcolumn:name="Etcd",type=string,JSONPath=`.status.etcdVersion`,description="etcd version the member's binary reports"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`,description="Time since the member was created"

// Member is the Schema for the members API: one etcd member of
// a cross-cluster quorum, reconciled on the member cluster it lands on.
type Member struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	//
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of Member
	//
	// +required
	Spec MemberSpec `json:"spec,omitzero"`

	// status defines the observed state of Member
	//
	// +optional
	Status MemberStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// MemberList contains a list of Member
type MemberList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Member `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &Member{}, &MemberList{})
		return nil
	})
}
