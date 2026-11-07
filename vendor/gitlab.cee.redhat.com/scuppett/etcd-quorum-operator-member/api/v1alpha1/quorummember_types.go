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

// QuorumMemberSpec defines the desired state of QuorumMember: a single etcd
// member of a cross-cluster quorum, projected onto this data-plane cluster
// by the control operator (ADR-0014). Everything the member pod needs is
// resolved by control and stated here — the data-plane operator adds nothing.
type QuorumMemberSpec struct {
	// quorumName is the name of the owning quorum; used for labeling.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	QuorumName string `json:"quorumName"`

	// memberName is the etcd member name (--name); also the pod name.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	MemberName string `json:"memberName"`

	// image is the operand image reference (registry-local in the harness).
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// nodeName is the node the member pod is pinned to (its IP is the
	// advertised address; ADR-0016 hostNetwork placement).
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	NodeName string `json:"nodeName"`

	// advertisedAddress is the node IP the member serves on.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	AdvertisedAddress string `json:"advertisedAddress"`

	// clientPort is the etcd client port on the node (default 12379;
	// kind control-plane nodes already bind 2379 for their own etcd —
	// ADR-0013).
	// +kubebuilder:validation:Minimum=1024
	// +kubebuilder:validation:Maximum=65535
	// +optional
	ClientPort int `json:"clientPort,omitempty"`

	// peerPort is the etcd peer port on the node (default 12380).
	// +kubebuilder:validation:Minimum=1024
	// +kubebuilder:validation:Maximum=65535
	// +optional
	PeerPort int `json:"peerPort,omitempty"`

	// initialClusterToken is the etcd bootstrap token (the quorum name).
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	InitialClusterToken string `json:"initialClusterToken"`

	// initialClusterState is "new" for founding members and "existing"
	// for members joining a running cluster (learner flow, ADR-0019).
	// Immutable in effect: etcd ignores the --initial-* flags whenever a
	// data dir exists. Empty means "new" (pre-existing CRs).
	// +kubebuilder:validation:Enum=new;existing
	// +kubebuilder:default=new
	// +optional
	InitialClusterState string `json:"initialClusterState,omitempty"`

	// initialCluster is the member list the member boots with: for
	// founding members the full static list (ADR-0017); for joining
	// members the current voters plus themselves with state "existing".
	// etcd ignores the --initial-* flags when a data dir exists, so
	// restarts are safe.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinItems=1
	InitialCluster []MemberPeer `json:"initialCluster"`

	// dataDir is the host path backing the member's data (hostPath volume;
	// dev-harness scope only, ADR-0016).
	// +optional
	DataDir string `json:"dataDir,omitempty"`

	// tls references the Secrets holding the member's PKI material
	// (ADR-0015): ca.crt in caSecretName, tls.crt/tls.key in
	// certSecretName — the same certificate serves client and peer
	// listeners and the peer client-auth role.
	// +kubebuilder:validation:Required
	TLS QuorumMemberTLS `json:"tls"`
}

// MemberPeer is one entry of the static etcd initial cluster.
type MemberPeer struct {
	// name is the etcd member name.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`

	// peerURL is the member's advertised peer URL
	// (https://<nodeIP>:<peerPort>, ADR-0013).
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	PeerURL string `json:"peerURL"`
}

// QuorumMemberTLS references the member's certificate material.
type QuorumMemberTLS struct {
	// caSecretName holds ca.crt (the quorum CA).
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	CASecretName string `json:"caSecretName"`

	// certSecretName holds tls.crt/tls.key (the member serving cert).
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	CertSecretName string `json:"certSecretName"`
}

// QuorumMemberStatus defines the observed state of QuorumMember.
type QuorumMemberStatus struct {
	// podName is the member pod's name.
	// +optional
	PodName string `json:"podName,omitempty"`

	// podPhase is the member pod's phase.
	// +optional
	PodPhase string `json:"podPhase,omitempty"`

	// ready is true when the member pod reports ready.
	// +optional
	Ready bool `json:"ready,omitempty"`

	// image is the image the member pod currently runs.
	// +optional
	Image string `json:"image,omitempty"`

	// conditions represent the current state of the QuorumMember resource.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=qm
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.ready`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.podPhase`
// +kubebuilder:printcolumn:name="Image",type=string,JSONPath=`.status.image`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// QuorumMember is the Schema for the quorummembers API: one etcd member of
// a cross-cluster quorum, reconciled on the member cluster it lands on.
type QuorumMember struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of QuorumMember
	// +required
	Spec QuorumMemberSpec `json:"spec"`

	// status defines the observed state of QuorumMember
	// +optional
	Status QuorumMemberStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// QuorumMemberList contains a list of QuorumMember
type QuorumMemberList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []QuorumMember `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &QuorumMember{}, &QuorumMemberList{})
		return nil
	})
}
