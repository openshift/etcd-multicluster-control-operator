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

// Package awsnlb owns the fleet's pool of AWS Network Load Balancers used by
// EtcdClusters whose endpoint provider is aws-nlb. The operator creates
// internal NLBs eqo-vip-0, eqo-vip-1, ... on demand (at most one listener per
// port of the endpoint port range on each), and one target group and one
// listener per quorum; target membership is rendered by the control operator
// as TargetGroupBindings and maintained by the AWS Load Balancer Controller on
// each data plane (ADR-0031).
package awsnlb

import (
	"strings"

	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/fleet"
)

// Config describes the operator-owned NLB pool. Every field comes from
// an operator flag; Configured reports whether the aws-nlb provider was
// enabled at startup.
type Config struct {
	// Region is the AWS region holding the pool.
	Region string
	// LoadBalancerName is the pool base (--aws-nlb-name, at most
	// MaxPoolBaseLength characters): member i is PoolName(base, i).
	LoadBalancerName string
	// VPCID is the VPC the pool lives in (a member VPC, ADR-0010).
	VPCID string
	// SubnetIDs are the private subnets each NLB is placed across.
	SubnetIDs []string
	// AssumeRoleARN is an IAM role in the data-plane account to assume for
	// pool NLB operations. Empty keeps the default credential chain, which
	// is what single-account deployments use.
	AssumeRoleARN string `json:"assumeRoleARN,omitempty"`
	// ExternalID is the External ID the assumed role's trust policy may
	// require. It is ignored unless AssumeRoleARN is set.
	ExternalID string `json:"externalID,omitempty"`
}

// Configured reports whether every flag the provider needs was set.
func (c Config) Configured() bool {
	return c.Region != "" && c.LoadBalancerName != "" && c.VPCID != "" && len(c.SubnetIDs) > 0
}

// Fleet is the fleet tag value. The pool base is named "<fleet>-vip", as
// the harness has always named it; resources are tagged fleet=<fleet> so
// the harness' read-only helpers can find them.
func (c Config) Fleet() string {
	return strings.TrimSuffix(c.LoadBalancerName, "-vip")
}

// TargetGroupName is the quorum's target-group name: its fleet identity plus
// "-tg", always. The identity is at most fleet.MaxIDLength (29) characters, so
// the name always fits the 32-character ELBv2 cap and the conditional hashed
// form ADR-0031 inherited is gone (#54, ADR-0049). No shell re-implements this
// rule any more: harness helpers find a quorum's group by its listener tag.
func TargetGroupName(fleetID string) string {
	return fleet.TargetGroupName(fleetID)
}
