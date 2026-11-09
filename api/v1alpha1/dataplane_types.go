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

const (
	// ConditionDataplaneReady is True when the data plane's kubeconfig
	// Secret resolves and its Kubernetes API answers.
	ConditionDataplaneReady = "Ready"

	// ConditionDataplaneEvacuating is True while a deleted Dataplane is
	// being drained of etcd members (ADR-0027).
	ConditionDataplaneEvacuating = "Evacuating"

	// ConditionDataplaneEvacuationBlocked is True when a deleted
	// Dataplane cannot be drained yet — for example because no spare
	// Dataplane exists (reason NoSpareDataplane). The finalizer stays in
	// place: blocking beats losing a member.
	ConditionDataplaneEvacuationBlocked = "EvacuationBlocked"
)

// DataplaneSpec defines the desired state of a member cluster data plane.
type DataplaneSpec struct {
	// kubeconfigSecret locates the data plane's kubeconfig Secret on this
	// cluster. It is required.
	//
	// +required
	KubeconfigSecret KubeconfigSecretReference `json:"kubeconfigSecret,omitzero"`

	// failureDomain declares the failure domain (for example a cloud
	// availability zone or an on-prem site) of this data plane. Evacuation
	// prefers a spare data plane outside the failure domains the cluster
	// already occupies. When omitted, the data plane declares no failure
	// domain and placement treats it as distinct from every other. It must
	// be at most 253 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	FailureDomain string `json:"failureDomain,omitempty"`
}

// KubeconfigSecretReference locates a kubeconfig Secret.
type KubeconfigSecretReference struct {
	// name is the name of the Secret. It must not be empty and must be at
	// most 253 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name,omitempty"`

	// namespace is the namespace of the Secret. When omitted, the default
	// is the namespace the control operator runs in. It must not be empty
	// and must be at most 253 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Namespace string `json:"namespace,omitempty"`

	// key is the key of the Secret holding the kubeconfig. When omitted,
	// the default is kubeconfig, which is part of the API contract. It
	// must not be empty and must be at most 253 characters.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +default="kubeconfig"
	Key string `json:"key,omitempty"`
}

// DataplaneStatus defines the observed state of Dataplane.
//
// +kubebuilder:validation:MinProperties=1
type DataplaneStatus struct {
	// conditions represent the observed state of the data plane. Ready
	// reports whether its kubeconfig resolves and its API answers.
	// Evacuating and EvacuationBlocked report progress while the
	// Dataplane is being deleted. The list must contain at least one and
	// at most 8 entries.
	//
	// +optional
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=8
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// activeClusters lists the EtcdClusters (as namespace/name) that
	// currently place a member on this data plane. The list must contain
	// at least one and at most 64 entries, each between 1 and 317
	// characters.
	//
	// +optional
	// +listType=set
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=317
	ActiveClusters []string `json:"activeClusters,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=dp
// +kubebuilder:printcolumn:name="FailureDomain",type=string,JSONPath=`.spec.failureDomain`,description="Failure domain of the data plane"
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=='Ready')].status`,description="Whether the data plane's API answers"
// +kubebuilder:printcolumn:name="Evacuating",type=string,JSONPath=`.status.conditions[?(@.type=='Evacuating')].status`,description="Whether members are being drained off the data plane"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`,description="Time since the data plane was registered"

// Dataplane registers a member cluster where etcd members can be placed:
// how to reach its Kubernetes API and which failure domain it sits in.
// EtcdClusters reference Dataplanes by name; deleting a Dataplane drains
// every member off it first (ADR-0027).
type Dataplane struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	//
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of Dataplane
	//
	// +required
	Spec DataplaneSpec `json:"spec,omitzero"`

	// status defines the observed state of Dataplane
	//
	// +optional
	Status DataplaneStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// DataplaneList contains a list of Dataplane
type DataplaneList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Dataplane `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &Dataplane{}, &DataplaneList{})
		return nil
	})
}
