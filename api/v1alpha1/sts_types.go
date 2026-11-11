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

// STSAuth configures AWS-native authentication to an EKS data plane
// (#18, ADR-0035): the control operator assumes roleARN with its own
// AWS identity (IRSA on the management cluster) and reaches the EKS
// cluster's Kubernetes API through an EKS access entry mapped to that
// role.
type STSAuth struct {
	// clusterName is the EKS cluster name of this data plane. The
	// operator resolves its API endpoint and CA with DescribeCluster.
	// It must not be empty.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=100
	ClusterName string `json:"clusterName,omitempty"`

	// roleARN is the data-plane administration IAM role the control
	// operator assumes before authenticating to this data plane. It is
	// mapped to Kubernetes RBAC by an EKS access entry on clusterName.
	// When omitted, the operator's --aws-sts-role-arn flag supplies the
	// role it assumes for every data plane; when set, it overrides that
	// flag for this data plane only. It must be an IAM role ARN when set.
	//
	// +optional
	// +kubebuilder:validation:MinLength=20
	// +kubebuilder:validation:MaxLength=2048
	// +kubebuilder:validation:XValidation:rule=`self.matches('^arn:[^:]+:iam::[^:]*:role/.+$')`,message="roleARN must be an IAM role ARN (arn:aws:iam::<account>:role/<name>)"
	RoleARN string `json:"roleARN,omitempty"`

	// region is the AWS region of clusterName. When omitted, the
	// operator's --aws-region flag supplies it. It must not be empty
	// when the operator itself runs without --aws-region.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Region string `json:"region,omitempty"`
}

// Configured reports whether the sts block is set: any non-zero field
// means it is present. A zero value is omitted from the wire form, and
// the CRD requires clusterName whenever the block appears, so the only
// way to reach code with a zero STSAuth is for the block to be absent.
func (s STSAuth) Configured() bool {
	return s != STSAuth{}
}
