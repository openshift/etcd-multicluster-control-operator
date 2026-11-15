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

package controller

import (
	"context"
	"errors"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/awsnlb"
)

// awsnlbFinalizerName gates teardown of the quorum's listener and target
// group. AWS resources cannot be garbage-collected with the object, so
// they need an explicit finalizer (ADR-0031).
const awsnlbFinalizerName = "etcdmulticluster.io/aws-nlb"

// awsnlbState is what the projection needs from the fleet NLB: the
// quorum's target-group ARN (rendered into every TargetGroupBinding) and
// the published endpoint facts.
type awsnlbState struct {
	TargetGroupARN string
	Endpoint       string
	Health         awsnlb.Health
}

// ensureAWSNLBFinalizer adds the aws-nlb teardown finalizer.
func (r *EtcdClusterReconciler) ensureAWSNLBFinalizer(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) error {
	if containsString(q.Finalizers, awsnlbFinalizerName) {
		return nil
	}
	q.Finalizers = append(q.Finalizers, awsnlbFinalizerName)
	return r.Update(ctx, q)
}

// ensureAWSNLB converges the fleet NLB, the quorum's target group and its
// listener, then publishes status.endpoint and EndpointReady. Target
// membership itself is not registered here: the plane Load Balancer
// Controllers own it through TargetGroupBindings (ADR-0031), so
// EndpointReady follows DescribeTargetHealth.
func (r *EtcdClusterReconciler) ensureAWSNLB(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster) (awsnlbState, error) {

	if r.NLBClient == nil || r.AWSNLB == nil {
		return awsnlbState{}, fmt.Errorf("aws-nlb provider has no client")
	}
	cfg := *r.AWSNLB
	port := endpointPort(q.Spec.Endpoint)

	// One fleet NLB for every quorum: serialise creation so two
	// concurrent reconciles cannot race two create calls.
	r.awsnlbMu.Lock()
	lb, err := r.NLBClient.EnsureLoadBalancer(ctx, cfg)
	r.awsnlbMu.Unlock()
	if err != nil {
		return awsnlbState{}, fmt.Errorf("ensuring fleet NLB %s: %w", cfg.LoadBalancerName, err)
	}

	targetGroupARN, err := r.NLBClient.EnsureTargetGroup(ctx, cfg, q.Name, port)
	if err != nil {
		return awsnlbState{}, fmt.Errorf("ensuring target group for %s: %w", q.Name, err)
	}
	if err := r.NLBClient.EnsureListener(ctx, cfg, lb.ARN, q.Name, port, targetGroupARN); err != nil {
		return awsnlbState{}, fmt.Errorf("ensuring listener :%d for %s: %w", port, q.Name, err)
	}
	health, err := r.NLBClient.TargetHealth(ctx, targetGroupARN)
	if err != nil {
		return awsnlbState{}, fmt.Errorf("reading target health for %s: %w", q.Name, err)
	}

	endpoint := fmt.Sprintf("https://%s:%d", lb.DNSName, port)
	q.Status.Endpoint = endpoint
	cond := metav1.Condition{
		Type:               etcdclusterv1alpha1.ConditionEndpointReady,
		ObservedGeneration: q.Generation,
	}
	switch {
	case health.Total == 0:
		cond.Status = metav1.ConditionFalse
		cond.Reason = "NoTargets"
		cond.Message = fmt.Sprintf("target group %s has no registered targets yet", awsnlb.TargetGroupName(q.Name))
	case health.AllHealthy():
		cond.Status = metav1.ConditionTrue
		cond.Reason = "TargetsHealthy"
		cond.Message = fmt.Sprintf("endpoint %s: all %d registered targets are healthy", endpoint, health.Total)
	default:
		cond.Status = metav1.ConditionFalse
		cond.Reason = "TargetsUnhealthy"
		cond.Message = fmt.Sprintf("endpoint %s: %d of %d registered targets are healthy",
			endpoint, health.Healthy, health.Total)
	}
	meta.SetStatusCondition(&q.Status.Conditions, cond)
	if err := r.persistStatus(ctx, q); err != nil {
		return awsnlbState{}, fmt.Errorf("publishing aws-nlb endpoint for %s: %w", q.Name, err)
	}
	return awsnlbState{TargetGroupARN: targetGroupARN, Endpoint: endpoint, Health: health}, nil
}

// deleteQuorumTargetGroupBindings removes the quorum's bindings from every
// data plane it has used. Namespace deletion covers unproject and move;
// this covers a provider switch away from aws-nlb, where the namespaces
// (and the Members) stay.
func (r *EtcdClusterReconciler) deleteQuorumTargetGroupBindings(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) {
	type binding struct{ plane, member string }
	seen := map[string]bool{}
	var bindings []binding
	add := func(plane, member string) {
		if member == "" || seen[member] {
			return
		}
		seen[member] = true
		bindings = append(bindings, binding{plane: plane, member: member})
	}
	for _, pm := range q.Status.Placement.Current {
		add(pm.Name, pm.Member)
	}
	for _, pm := range q.Status.Placement.Target {
		add(pm.Name, pm.Member)
	}
	for _, km := range q.Status.KnownMembers {
		add(km.DataPlane, km.MemberName)
	}
	for _, b := range bindings {
		remote, err := r.dataplaneClient(ctx, b.plane)
		if err != nil {
			continue
		}
		if err := deleteTargetGroupBinding(ctx, remote, q.Name, b.member); err != nil {
			logf.FromContext(ctx).Error(err, "Failed to delete TargetGroupBinding", "dataPlane", b.plane)
		}
	}
}

// deleteAWSNLB deletes the quorum's listener and target group, then the
// fleet NLB when it no longer fronts anything. An operator without the
// aws-nlb flags cannot clean AWS resources; it says so and lets teardown
// proceed rather than blocking deletion forever.
func (r *EtcdClusterReconciler) deleteAWSNLB(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) error {
	if r.NLBClient == nil || !r.awsnlbConfigured() {
		r.record(q, "Warning", "AWSNLBCleanupSkipped",
			"the aws-nlb provider is not configured on this operator; its AWS resources need manual cleanup")
		return nil
	}
	cfg := *r.AWSNLB
	r.awsnlbMu.Lock()
	defer r.awsnlbMu.Unlock()

	if err := r.NLBClient.DeleteQuorum(ctx, cfg, q.Name); err != nil {
		return fmt.Errorf("deleting aws-nlb resources for %s: %w", q.Name, err)
	}
	if err := r.NLBClient.DeleteLoadBalancerIfEmpty(ctx, cfg); err != nil {
		if errors.Is(err, awsnlb.ErrLoadBalancerNotEmpty) {
			return nil // other quorums still front the fleet NLB
		}
		return fmt.Errorf("deleting the empty fleet NLB: %w", err)
	}
	return nil
}
