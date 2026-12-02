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

package awsnlb

import (
	"context"
	"errors"
)

// Errors reported by Client implementations. The reconciler reports
// ErrListenerConflict as a ProviderError: the operator picks every port from
// the pool snapshot, so a port that already forwards elsewhere means the
// snapshot and AWS disagree.
var (
	// ErrLoadBalancerNotEmpty means DeleteLoadBalancerIfEmpty refused to
	// delete a pool NLB because a listener still fronts a quorum.
	ErrLoadBalancerNotEmpty = errors.New("load balancer still has listeners")
	// ErrListenerConflict means the port already forwards to a different
	// target group.
	ErrListenerConflict = errors.New("listener port already forwards to another target group")
	// ErrTargetGroupInUse means a target group still has attached
	// listeners and cannot be deleted yet.
	ErrTargetGroupInUse = errors.New("target group is still in use")
)

// LoadBalancer identifies one pool NLB.
type LoadBalancer struct {
	// ARN is the load balancer's ARN.
	ARN string
	// DNSName is the provider-generated DNS name consumers resolve.
	DNSName string
}

// Health is the target-health summary of one target group.
type Health struct {
	// Total is the number of registered targets.
	Total int
	// Healthy is the number of targets in the healthy state.
	Healthy int
}

// AllHealthy reports whether the target group has at least one target and
// every registered target is healthy. EndpointReady requires it.
func (h Health) AllHealthy() bool {
	return h.Total > 0 && h.Healthy == h.Total
}

// Client is the AWS ELB API surface the control operator needs. The SDK
// implementation lives in client_sdk.go; tests use FakeClient. All
// methods are idempotent: an ensure converges existing state, never
// duplicates it, and spends a write call only on drift — the ELB API
// account budget is shared and small (#37).
type Client interface {
	// DescribePool lists the fleet's pool NLBs (names <cfg.LoadBalancerName>-<n>)
	// with their listeners and each listener's quorum tag. It pages
	// DescribeLoadBalancers without naming the members (a by-name list errors
	// when any one is absent), rejects a member in a VPC other than cfg.VPCID,
	// and reads listener tags 20 ARNs per call.
	DescribePool(ctx context.Context, cfg Config) (Pool, error)

	// EnsureLoadBalancerAt creates pool member <index> as an internal NLB
	// across cfg's private subnets when absent, enables cross-zone load
	// balancing, and returns its ARN and DNS name.
	EnsureLoadBalancerAt(ctx context.Context, cfg Config, index int) (LoadBalancer, error)

	// EnsureTargetGroup converges the quorum's TCP/IP target group
	// (health-check port traffic-port, 5s interval, 2/2 thresholds,
	// deregistration delay 0, fleet/etcdcluster tags) and returns its ARN.
	EnsureTargetGroup(ctx context.Context, cfg Config, fleetID string, port int32) (string, error)

	// EnsureListener attaches one TCP listener on the quorum's port to the
	// target group and returns its ARN, which the pool snapshot records so a
	// later delete needs no rebuild. A listener already on that port must
	// forward to the same target group or ErrListenerConflict is returned.
	EnsureListener(ctx context.Context, cfg Config, lbARN, fleetID string, port int32, targetGroupARN string) (string, error)

	// DeleteListener deletes one listener; a listener already gone is success.
	DeleteListener(ctx context.Context, listenerARN string) error

	// DeleteTargetGroup deletes the quorum's target group, retrying while AWS
	// still reports it in use; an absent group is success.
	DeleteTargetGroup(ctx context.Context, fleetID string) error

	// DeleteLoadBalancerIfEmpty deletes pool member <index> only when it has
	// no listeners (ErrLoadBalancerNotEmpty otherwise), so a teardown cannot
	// silently break another quorum's consumers.
	DeleteLoadBalancerIfEmpty(ctx context.Context, cfg Config, index int) error

	// TargetHealth summarises the registered targets' health.
	TargetHealth(ctx context.Context, targetGroupARN string) (Health, error)
}
