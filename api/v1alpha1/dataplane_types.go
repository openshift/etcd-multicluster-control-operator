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
	corev1 "k8s.io/api/core/v1"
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
	// Dataplane exists (reason NoSpareDataplane) or no spare offers a
	// zone the evacuating cluster has free (reason NoZoneCompatibleSpare,
	// #8). The finalizer stays in
	// place: blocking beats losing a member.
	ConditionDataplaneEvacuationBlocked = "EvacuationBlocked"

	// ConditionDataplaneAvailable is True when the plane passes every
	// operational probe and is therefore eligible for NEW placements
	// (#59, ADR-0052): its API answers (countMembers), the data-plane
	// member operator's deployment is up, and its webhook has a ready
	// endpoint. It flips False immediately on the first failed probe,
	// unlike Ready, which debounces so a transient blip never churns a
	// settled quorum.
	ConditionDataplaneAvailable = "Available"
)

// Zone availability values (#59, ADR-0052): observed on each
// DataplaneZone from the plane's own member pods.
const (
	// ZoneAvailabilityAvailable is a zone that schedules member pods.
	ZoneAvailabilityAvailable = "Available"
	// ZoneAvailabilityImpaired is a zone where a member pod has been
	// stuck Pending with PodScheduled=False beyond the operator's
	// --dataplane-zone-pending-threshold: new placements skip it.
	ZoneAvailabilityImpaired = "Impaired"
)

// DataplaneSpec defines the desired state of a member cluster data plane.
//
// +kubebuilder:validation:MinProperties=1
type DataplaneSpec struct {
	// kubeconfigSecret locates the data plane's kubeconfig Secret on this
	// cluster. Exactly one of kubeconfigSecret or sts must be set;
	// kubeconfigSecret is the kind/dev profile, sts the cloud profile.
	//
	// +optional
	KubeconfigSecret KubeconfigSecretReference `json:"kubeconfigSecret,omitzero"`

	// sts configures AWS STS assume-role access to an EKS data plane
	// (#18, ADR-0035). Mutually exclusive with kubeconfigSecret. Auth
	// fields are mutable: changing them rebuilds the data-plane client
	// only; members are unaffected.
	//
	// +optional
	STS STSAuth `json:"sts,omitzero"`

	// volumeClaimTemplates are the PVC templates backing the data of
	// members placed on this data plane. Members created on this data
	// plane receive these templates verbatim at creation; changing them
	// affects only members created after the change, because a member's
	// storage is immutable for its life and rolls out through member
	// replacement. When set, members run on PVCs and their dataDir is
	// left empty; when omitted, members use the hostPath default.
	// Exactly one claim named data is honored today; wal is reserved.
	// The list must contain at least one and at most 2 entries, keyed by
	// claim name.
	//
	// + ---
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
	VolumeClaimTemplates []DataplaneVolumeClaimTemplate `json:"volumeClaimTemplates,omitempty"`
}

// DataplaneVolumeClaimTemplate is one PVC template backing a member's
// data on this data plane: the claim's name and the claim spec, applied
// verbatim to the claim the data-plane operator creates.
type DataplaneVolumeClaimTemplate struct {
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
	// reports whether the plane stays reachable, debounced through
	// --dataplane-gap-debounce (#59, ADR-0052); Available reports the
	// immediate verdict of every operational probe and gates NEW
	// placements. Evacuating and EvacuationBlocked report progress while
	// the Dataplane is being deleted. The list must contain at least one
	// and at most 16 entries.
	//
	// +optional
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// members is the number of etcd members this data plane hosts, read
	// from the plane itself: every Member object on it, whichever control
	// operator projected it. Dataplanes are cluster-scoped and shared, so
	// a count of only the EtcdClusters one hub can list would under-report
	// a plane another hub also uses. It is absent while the plane's API
	// cannot be read (see the Ready condition) and 0 for a plane that
	// hosts nothing. It must be at least 0.
	//
	// +optional
	// +kubebuilder:validation:Minimum=0
	Members *int32 `json:"members,omitempty"`

	// zones are the availability zones this plane can place members in,
	// reconciled from the plane's registered subnets (EKS
	// resourcesVpcConfig.subnetIds resolved through ec2:DescribeSubnets).
	// id is the physical zone identity (for example use2-az1), stable
	// across AWS accounts; name is the account-local label form (for
	// example us-east-2a) used by node selectors. Empty for planes that
	// cannot report zones (the kubeconfig profile). The list is sorted by
	// id and must contain at least one and at most 8 entries.
	//
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=8
	Zones []DataplaneZone `json:"zones,omitempty"`
}

// DataplaneZone is one availability zone a Dataplane can place members
// in. The item is a local type, never an external one, so the CRD schema
// stays closed.
type DataplaneZone struct {
	// id is the physical zone identity (for example use2-az1), stable
	// across AWS accounts. It must not be empty and must be at most 63
	// characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	ID string `json:"id,omitempty"`

	// name is the account-local zone name (for example us-east-2a), the
	// value carried by topology.kubernetes.io/zone labels. It must not be
	// empty and must be at most 63 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Name string `json:"name,omitempty"`

	// subnets are the plane's registered subnets in this zone. The list
	// must contain at least one and at most 16 entries, each between 1 and
	// 63 characters.
	//
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=63
	Subnets []string `json:"subnets,omitempty"`

	// members is the number of etcd Member objects on this data plane
	// placed in this zone, across every control operator sharing the
	// plane (#53, ADR-0048). A Member's zone is taken from its immutable
	// spec.zone when set, or from the topology.kubernetes.io/zone label
	// of its scheduled node (status.nodeName) otherwise. Absent while the
	// plane's API cannot be read (see the Ready condition) and 0 when
	// reachable with no member in this zone. It must be at least 0.
	//
	// +optional
	// +kubebuilder:validation:Minimum=0
	Members *int32 `json:"members,omitempty"`

	// availability is the zone's scheduling health, observed from the
	// plane's own member pods (#59, ADR-0052): Available when the zone
	// schedules member pods, Impaired when a member pod has been stuck
	// Pending with PodScheduled=False (unschedulable, or pending beyond
	// the operator's --dataplane-zone-pending-threshold). New placements
	// skip an Impaired zone. Absent while the plane cannot be read or its
	// probes fail. Must be Available or Impaired when set.
	//
	// +optional
	// +kubebuilder:validation:Enum=Available;Impaired
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=32
	Availability string `json:"availability,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=dp
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 16",message="name must be at most 16 characters: a member is named <quorum>-<name>-a|b and must fit the 63-character DNS-label budget"
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=='Ready')].status`,description="Whether the data plane's API answers"
// +kubebuilder:printcolumn:name="Available",type=string,JSONPath=`.status.conditions[?(@.type=='Available')].status`,description="Whether the plane passes every operational health probe"
// +kubebuilder:printcolumn:name="Members",type=integer,JSONPath=`.status.members`,description="etcd members the data plane hosts, from every hub"
// +kubebuilder:printcolumn:name="Evacuating",type=string,JSONPath=`.status.conditions[?(@.type=='Evacuating')].status`,description="Whether members are being drained off the data plane"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`,description="Time since the data plane was registered"

// Dataplane registers a member cluster where etcd members can be placed:
// how to reach its Kubernetes API. Its availability zones are observed
// into status.zones, never declared (#8, ADR-0036).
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
