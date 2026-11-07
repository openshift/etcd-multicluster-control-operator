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

// EtcdQuorumSpec defines the desired state of EtcdQuorum: an etcd quorum
// spanning data-plane clusters, one member per data plane (ADR-0009's
// placement invariant, fixed at three members in the MVP).
type EtcdQuorumSpec struct {
	// members is the quorum size: 1 (single-member, can grow) or 3
	// (ADR-0019). Exactly one etcd member is placed on each data plane.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Enum=1;3
	Members int `json:"members"`

	// image is the operand image reference for every member.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// dataPlanes lists the member clusters and how to reach their
	// Kubernetes APIs (kubeconfig Secrets on this cluster; ADR-0014).
	// Exactly one etcd member is placed on each; the count must equal
	// spec.members. The founding member set is static (ADR-0017);
	// growth and shrink go through the learner/member-removal flows
	// (ADR-0019).
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=3
	DataPlanes []DataPlaneRef `json:"dataPlanes"`
}

// DataPlaneRef references one member cluster.
type DataPlaneRef struct {
	// name is a short data-plane identifier (used in member names).
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`

	// kubeconfigSecret locates the data-plane kubeconfig on this cluster.
	// +kubebuilder:validation:Required
	KubeconfigSecret KubeconfigSecretRef `json:"kubeconfigSecret"`
}

// KnownMember maps a member identity to its placement.
type KnownMember struct {
	// memberName is the etcd member name (<quorum>-<dataPlane>).
	// +optional
	MemberName string `json:"memberName,omitempty"`

	// dataPlane is the data plane hosting the member.
	// +optional
	DataPlane string `json:"dataPlane,omitempty"`

	// peerURL is the member's advertised peer URL — the only identity an
	// unstarted learner has.
	// +optional
	PeerURL string `json:"peerURL,omitempty"`
}

// KubeconfigSecretRef locates a kubeconfig Secret.
type KubeconfigSecretRef struct {
	// name of the Secret in this namespace.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`

	// key holding the kubeconfig (default "kubeconfig").
	// +kubebuilder:validation:MinLength=1
	// +optional
	Key string `json:"key,omitempty"`
}

// EtcdQuorumStatus defines the observed state of EtcdQuorum.
type EtcdQuorumStatus struct {
	// observedGeneration is the generation most recently reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// appliedImage is the image every member currently runs.
	// +optional
	AppliedImage string `json:"appliedImage,omitempty"`

	// pkiReady is true when all member and client certificates are issued.
	// +optional
	PKIReady bool `json:"pkiReady,omitempty"`

	// clientSecretRef names the consumer client Certificate's Secret
	// (ca.crt/tls.crt/tls.key) on this cluster.
	// +optional
	ClientSecretRef string `json:"clientSecretRef,omitempty"`

	// knownDataPlanes records every data plane this quorum has used.
	// Shrunk-away planes leave spec but still need their projections
	// cleaned up (member removal, finalizer) — their kubeconfig refs are
	// resolved from here (ADR-0019).
	// +optional
	KnownDataPlanes []DataPlaneRef `json:"knownDataPlanes,omitempty"`

	// knownMembers records where each member was placed, so removal —
	// including unstarted learners, which etcd lists namelessly — can
	// attribute members to their data planes for projection cleanup
	// (ADR-0019).
	// +optional
	KnownMembers []KnownMember `json:"knownMembers,omitempty"`

	// endpoints are the member client URLs (https://<nodeIP>:12379).
	// +optional
	Endpoints []string `json:"endpoints,omitempty"`

	// members is the observed per-member state, aggregated from the data
	// planes.
	// +optional
	Members []MemberStatus `json:"members,omitempty"`

	// conditions represent the current state of the EtcdQuorum resource.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// MemberStatus is the observed state of one quorum member.
type MemberStatus struct {
	// name is the etcd member name (<quorum>-<dataPlane>).
	// +optional
	Name string `json:"name,omitempty"`

	// dataPlane is the member cluster's identifier.
	// +optional
	DataPlane string `json:"dataPlane,omitempty"`

	// advertisedAddress is the member's node IP.
	// +optional
	AdvertisedAddress string `json:"advertisedAddress,omitempty"`

	// peerEndpoint is the member's advertised peer URL.
	// +optional
	PeerEndpoint string `json:"peerEndpoint,omitempty"`

	// clientEndpoint is the member's advertised client URL.
	// +optional
	ClientEndpoint string `json:"clientEndpoint,omitempty"`

	// podPhase mirrors the data-plane QuorumMember's pod phase.
	// +optional
	PodPhase string `json:"podPhase,omitempty"`

	// serverVersion is the etcd version the member reports (health probe).
	// +optional
	ServerVersion string `json:"serverVersion,omitempty"`

	// health is the member's etcd health as probed with the client cert.
	// +optional
	Health string `json:"health,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced
// +kubebuilder:printcolumn:name="PKI",type=string,JSONPath=`.status.pkiReady`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=='QuorumHealthy')].status`
// +kubebuilder:printcolumn:name="Image",type=string,JSONPath=`.status.appliedImage`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// EtcdQuorum is the Schema for the etcdquorums API: the service instance
// reconciled on the management cluster.
type EtcdQuorum struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of EtcdQuorum
	// +required
	Spec EtcdQuorumSpec `json:"spec"`

	// status defines the observed state of EtcdQuorum
	// +optional
	Status EtcdQuorumStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// EtcdQuorumList contains a list of EtcdQuorum
type EtcdQuorumList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []EtcdQuorum `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &EtcdQuorum{}, &EtcdQuorumList{})
		return nil
	})
}
