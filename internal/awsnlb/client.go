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

// Errors reported by Client implementations. Reconcile turns
// ErrListenerConflict into an endpoint PortConflict condition: two
// quorums may not share one listener.
var (
	// ErrLoadBalancerNotEmpty means DeleteLoadBalancerIfEmpty refused to
	// delete the fleet NLB because a listener still fronts a quorum.
	ErrLoadBalancerNotEmpty = errors.New("load balancer still has listeners")
	// ErrListenerConflict means the port already forwards to a different
	// target group.
	ErrListenerConflict = errors.New("listener port already forwards to another target group")
	// ErrTargetGroupInUse means a target group still has attached
	// listeners and cannot be deleted yet.
	ErrTargetGroupInUse = errors.New("target group is still in use")
)

// LoadBalancer identifies the fleet NLB.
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
	// EnsureLoadBalancer creates the internal fleet NLB across cfg's
	// private subnets when absent, enables cross-zone load balancing, and
	// returns its ARN and DNS name.
	EnsureLoadBalancer(ctx context.Context, cfg Config) (LoadBalancer, error)

	// EnsureTargetGroup converges the quorum's TCP/IP target group
	// (health-check port traffic-port, 5s interval, 2/2 thresholds,
	// deregistration delay 0, fleet/etcdcluster tags) and returns its ARN.
	EnsureTargetGroup(ctx context.Context, cfg Config, quorum string, port int32) (string, error)

	// EnsureListener attaches one TCP listener on the quorum's port to the
	// target group. A listener already on that port must forward to the
	// same target group or ErrListenerConflict is returned.
	EnsureListener(ctx context.Context, cfg Config, lbARN, quorum string, port int32, targetGroupARN string) error

	// DeleteQuorum deletes the quorum's listeners (found by the
	// etcdcluster tag on the fleet NLB named by cfg) and its target group,
	// retrying while AWS still reports the target group in use.
	DeleteQuorum(ctx context.Context, cfg Config, quorum string) error

	// TargetHealth summarises the registered targets' health.
	TargetHealth(ctx context.Context, targetGroupARN string) (Health, error)

	// DeleteLoadBalancerIfEmpty deletes the fleet NLB only when it has no
	// listeners, so a teardown cannot silently break another quorum's
	// consumers.
	DeleteLoadBalancerIfEmpty(ctx context.Context, cfg Config) error
}
