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
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/awsnlb"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/endpointalloc"
)

const (
	// awsnlbFinalizerName gates teardown of the quorum's listener and target
	// group. AWS resources cannot be garbage-collected with the object, so
	// they need an explicit finalizer (ADR-0031).
	awsnlbFinalizerName = "etcdmulticluster.io/aws-nlb"

	// poolCacheTTL bounds how long the pool snapshot, and a quorum's verified
	// slot, are trusted before they are checked against AWS again (#37: a
	// steady pass spends one ELB call, DescribeTargetHealth).
	poolCacheTTL = 10 * time.Minute

	// Events and condition reasons of the pool.
	reasonPoolGrew      = "NLBPoolGrew"
	reasonPoolShrank    = "NLBPoolShrank"
	reasonPoolExhausted = "PoolExhausted"
)

// awsnlbState is what the projection needs from the pool: the quorum's
// target-group ARN (rendered into every TargetGroupBinding) and the
// published endpoint facts.
type awsnlbState struct {
	TargetGroupARN string
	Endpoint       string
	Health         awsnlb.Health
}

// slotState is one quorum's verified place in the pool: which NLB and port it
// holds, the NLB's DNS name and its target group, and when AWS last confirmed
// it.
type slotState struct {
	index      int
	port       int32
	lbName     string
	lbDNS      string
	tgARN      string
	verifiedAt time.Time
}

// nlbPool is the operator-scoped state of the aws-nlb provider: the last
// DescribePool snapshot and each quorum's verified slot. The listener tags in
// AWS are the assignment store; this is a cache of them, rebuilt after any
// error and after poolCacheTTL.
//
// mu is the pool lock. It spans snapshot -> pick -> create listener (and the
// delete path), so concurrent reconciles never pick the same slot. slotMu
// guards only slots, so the steady path reads its cache entry without waiting
// behind an assignment that is making AWS calls.
type nlbPool struct {
	mu        sync.Mutex
	snapshot  awsnlb.Pool
	builtAt   time.Time
	lbEnsured map[int]bool // pool members converged (cross-zone) this process lifetime
	slotMu    sync.RWMutex
	slots     map[string]slotState // quorum name -> slot
	nowFunc   func() time.Time
	haveBuilt bool
}

func newNLBPool() *nlbPool {
	return &nlbPool{
		lbEnsured: map[int]bool{},
		slots:     map[string]slotState{},
		nowFunc:   time.Now,
	}
}

func (p *nlbPool) now() time.Time { return p.nowFunc() }

// slot returns the quorum's cached slot when AWS verified it within the TTL.
func (p *nlbPool) slot(quorum string) (slotState, bool) {
	p.slotMu.RLock()
	defer p.slotMu.RUnlock()
	s, ok := p.slots[quorum]
	if !ok || p.now().Sub(s.verifiedAt) >= poolCacheTTL {
		return slotState{}, false
	}
	return s, true
}

// cached returns the quorum's cached slot regardless of age.
func (p *nlbPool) cached(quorum string) (slotState, bool) {
	p.slotMu.RLock()
	defer p.slotMu.RUnlock()
	s, ok := p.slots[quorum]
	return s, ok
}

func (p *nlbPool) setSlot(quorum string, s slotState) {
	p.slotMu.Lock()
	defer p.slotMu.Unlock()
	p.slots[quorum] = s
}

func (p *nlbPool) forget(quorum string) {
	p.slotMu.Lock()
	defer p.slotMu.Unlock()
	delete(p.slots, quorum)
}

// invalidateLocked makes the next assign or delete rebuild the snapshot from
// AWS. The caller holds mu.
func (p *nlbPool) invalidateLocked() {
	p.haveBuilt = false
}

// refreshLocked rebuilds the snapshot when it is missing or older than the
// TTL (or when force is set) and reports whether it did. The caller holds mu.
func (p *nlbPool) refreshLocked(ctx context.Context, c awsnlb.Client, cfg awsnlb.Config, force bool) (bool, error) {
	if !force && p.haveBuilt && p.now().Sub(p.builtAt) < poolCacheTTL {
		return false, nil
	}
	pool, err := c.DescribePool(ctx, cfg)
	if err != nil {
		p.invalidateLocked()
		return false, fmt.Errorf("describing the NLB pool: %w", err)
	}
	p.snapshot = pool
	p.builtAt = p.now()
	p.haveBuilt = true
	// A member that left the pool needs converging again if it returns.
	for index := range p.lbEnsured {
		if p.snapshot.LB(index) == nil {
			delete(p.lbEnsured, index)
		}
	}
	awsnlb.ObservePool(p.snapshot)
	return true, nil
}

// nlbPool returns the operator's pool state, creating it on first use.
func (r *EtcdClusterReconciler) nlbPool() *nlbPool {
	r.nlbOnce.Do(func() {
		if r.nlb == nil {
			r.nlb = newNLBPool()
		}
	})
	return r.nlb
}

// portRange is the operator's endpoint port range, defaulted when the
// reconciler was built without one (tests).
func (r *EtcdClusterReconciler) portRange() endpointalloc.PortRange {
	if r.PortRange == (endpointalloc.PortRange{}) {
		rng, _ := endpointalloc.ParsePortRange(endpointalloc.DefaultPortRange)
		return rng
	}
	return r.PortRange
}

// maxNLBPool is the most NLBs the pool may grow to.
func (r *EtcdClusterReconciler) maxNLBPool() int {
	if r.MaxNLBPool <= 0 {
		return endpointalloc.DefaultMaxPool
	}
	return r.MaxNLBPool
}

// ensureAWSNLBFinalizer adds the aws-nlb teardown finalizer.
func (r *EtcdClusterReconciler) ensureAWSNLBFinalizer(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) error {
	if containsString(q.Finalizers, awsnlbFinalizerName) {
		return nil
	}
	q.Finalizers = append(q.Finalizers, awsnlbFinalizerName)
	return r.Update(ctx, q)
}

// ensureAWSNLB gives the quorum its slot on the pool, converges that slot's
// listener and target group, then publishes status.endpoint and EndpointReady.
// A quorum with a verified cached slot spends one ELB call, DescribeTargetHealth.
// Target membership itself is not registered here: the plane Load Balancer
// Controllers own it through TargetGroupBindings (ADR-0031), so EndpointReady
// follows DescribeTargetHealth.
func (r *EtcdClusterReconciler) ensureAWSNLB(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster) (awsnlbState, error) {

	if r.NLBClient == nil || r.AWSNLB == nil {
		return awsnlbState{}, fmt.Errorf("aws-nlb provider has no client")
	}
	cfg := *r.AWSNLB
	p := r.nlbPool()

	slot, ok := p.slot(r.fleetNamespace(ctx, q))
	if !ok {
		var err error
		if slot, err = r.assignAWSNLBSlot(ctx, cfg, q); err != nil {
			return awsnlbState{}, err
		}
	}
	health, err := r.NLBClient.TargetHealth(ctx, slot.tgARN)
	if err != nil {
		p.forget(r.fleetNamespace(ctx, q)) // any ELB error on the steady path: verify again next pass
		return awsnlbState{}, fmt.Errorf("reading target health for %s: %w", q.Name, err)
	}

	endpoint := endpointURL(slot.lbDNS, slot.port)
	where := r.slotDescription(slot)
	cond := metav1.Condition{}
	switch {
	case health.Total == 0:
		cond.Status = metav1.ConditionFalse
		cond.Reason = "NoTargets"
		cond.Message = fmt.Sprintf("target group %s has no registered targets yet", awsnlb.TargetGroupName(r.fleetNamespace(ctx, q)))
	case health.AllHealthy():
		cond.Status = metav1.ConditionTrue
		cond.Reason = "TargetsHealthy"
		cond.Message = fmt.Sprintf("endpoint %s (%s): all %d registered targets are healthy", endpoint, where, health.Total)
	default:
		cond.Status = metav1.ConditionFalse
		cond.Reason = "TargetsUnhealthy"
		cond.Message = fmt.Sprintf("endpoint %s (%s): %d of %d registered targets are healthy",
			endpoint, where, health.Healthy, health.Total)
	}
	if err := r.publishEndpoint(ctx, q, endpoint, cond); err != nil {
		return awsnlbState{}, fmt.Errorf("publishing aws-nlb endpoint for %s: %w", q.Name, err)
	}
	return awsnlbState{TargetGroupARN: slot.tgARN, Endpoint: endpoint, Health: health}, nil
}

// slotDescription names a slot for the EndpointReady message: the pool member
// and the listener's position among the member's slots (port range ordinal).
func (r *EtcdClusterReconciler) slotDescription(s slotState) string {
	rng := r.portRange()
	return fmt.Sprintf("%s, listener %d/%d", s.lbName, s.port-rng.First+1, rng.Size())
}

// assignAWSNLBSlot gives the quorum a slot under the pool lock: refresh the
// snapshot if needed, pick (the quorum's tagged listener always wins), ensure
// the pool member, target group and listener, and record the slot. The lock
// spans snapshot -> pick -> create listener so concurrent workers never pick
// the same slot. Any failure but exhaustion drops the snapshot, so the next
// attempt starts from AWS's truth.
func (r *EtcdClusterReconciler) assignAWSNLBSlot(ctx context.Context, cfg awsnlb.Config,
	q *etcdclusterv1alpha1.EtcdCluster) (slotState, error) {

	p := r.nlbPool()
	p.mu.Lock()
	defer p.mu.Unlock()

	slot, err := r.assignLocked(ctx, cfg, q, p)
	if err != nil {
		p.forget(r.fleetNamespace(ctx, q))
		if !errors.Is(err, endpointalloc.ErrExhausted) {
			p.invalidateLocked()
		}
		return slotState{}, err
	}
	return slot, nil
}

func (r *EtcdClusterReconciler) assignLocked(ctx context.Context, cfg awsnlb.Config,
	q *etcdclusterv1alpha1.EtcdCluster, p *nlbPool) (slotState, error) {

	rng := r.portRange()
	if _, err := p.refreshLocked(ctx, r.NLBClient, cfg, false); err != nil {
		return slotState{}, err
	}
	index, port, create, err := endpointalloc.Pick(p.snapshot.Hosts(), rng, r.fleetNamespace(ctx, q), true, r.maxNLBPool())
	if err != nil {
		return slotState{}, fmt.Errorf("the aws-nlb pool is full (%d NLBs of at most %d, ports %s each): %w",
			len(p.snapshot.LBs), r.maxNLBPool(), rng, err)
	}

	var lb awsnlb.LoadBalancer
	if existing := p.snapshot.LB(index); existing != nil {
		lb = awsnlb.LoadBalancer{ARN: existing.ARN, DNSName: existing.DNSName}
	}
	if create || !p.lbEnsured[index] {
		if lb, err = r.NLBClient.EnsureLoadBalancerAt(ctx, cfg, index); err != nil {
			return slotState{}, fmt.Errorf("ensuring pool NLB %s: %w", awsnlb.PoolName(cfg.LoadBalancerName, index), err)
		}
		p.lbEnsured[index] = true
		if create {
			p.snapshot.AddLB(awsnlb.PoolLB{
				Index: index, Name: awsnlb.PoolName(cfg.LoadBalancerName, index), ARN: lb.ARN, DNSName: lb.DNSName,
			})
			awsnlb.ObservePool(p.snapshot)
			r.record(q, "Normal", reasonPoolGrew, fmt.Sprintf(
				"created pool NLB %s: the existing NLBs have no free port in %s",
				awsnlb.PoolName(cfg.LoadBalancerName, index), rng))
		}
	}
	member := p.snapshot.LB(index)
	slot := slotState{index: index, port: port, lbName: member.Name, lbDNS: lb.DNSName, verifiedAt: p.now()}

	held, isHeld := heldListener(member, r.fleetNamespace(ctx, q), port)
	if cached, ok := p.cached(r.fleetNamespace(ctx, q)); isHeld && ok && cached.index == index && cached.port == port &&
		cached.tgARN == held.TargetGroupARN && cached.lbDNS == lb.DNSName {
		// AWS still shows exactly what this process verified: nothing to converge.
		slot.tgARN = cached.tgARN
		p.setSlot(r.fleetNamespace(ctx, q), slot)
		return slot, nil
	}

	slot.tgARN, err = r.NLBClient.EnsureTargetGroup(ctx, cfg, r.fleetNamespace(ctx, q), port)
	if err != nil {
		return slotState{}, fmt.Errorf("ensuring target group for %s: %w", q.Name, err)
	}
	if isHeld {
		if held.TargetGroupARN != slot.tgARN {
			return slotState{}, fmt.Errorf("%w: listener :%d on %s forwards to %s, not %s",
				awsnlb.ErrListenerConflict, port, member.Name, held.TargetGroupARN, slot.tgARN)
		}
	} else {
		arn, err := r.NLBClient.EnsureListener(ctx, cfg, lb.ARN, r.fleetNamespace(ctx, q), port, slot.tgARN)
		if err != nil {
			return slotState{}, fmt.Errorf("ensuring listener :%d for %s on %s: %w", port, q.Name, member.Name, err)
		}
		p.snapshot.AddListener(index, awsnlb.PoolListener{ARN: arn, Port: port, Quorum: r.fleetNamespace(ctx, q), TargetGroupARN: slot.tgARN})
		awsnlb.ObservePool(p.snapshot)
	}
	p.setSlot(r.fleetNamespace(ctx, q), slot)
	return slot, nil
}

// heldListener returns the quorum's listener on port of the pool member.
func heldListener(lb *awsnlb.PoolLB, quorum string, port int32) (awsnlb.PoolListener, bool) {
	for _, l := range lb.Listeners {
		if l.Port == port && l.Quorum == quorum {
			return l, true
		}
	}
	return awsnlb.PoolListener{}, false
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
		if err := deleteTargetGroupBinding(ctx, remote, r.fleetNamespace(ctx, q), b.member); err != nil {
			logf.FromContext(ctx).Error(err, "Failed to delete TargetGroupBinding", "dataPlane", b.plane)
		}
	}
}

// deleteAWSNLB deletes the quorum's listener, any pool NLB left without
// listeners, and then its target group. An operator without the aws-nlb flags
// cannot clean AWS resources; it says so and lets teardown proceed rather than
// blocking deletion forever.
func (r *EtcdClusterReconciler) deleteAWSNLB(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) error {
	if r.NLBClient == nil || !r.awsnlbConfigured() {
		r.record(q, "Warning", "AWSNLBCleanupSkipped",
			"the aws-nlb provider is not configured on this operator; its AWS resources need manual cleanup")
		return nil
	}
	cfg := *r.AWSNLB
	if err := r.releaseSlot(ctx, cfg, q); err != nil {
		return err
	}
	// The target group goes outside the pool lock: its in-use retry sleeps up
	// to a minute and must not stall other quorums' assignments.
	if err := r.NLBClient.DeleteTargetGroup(ctx, r.cleanupNamespace(ctx, q)); err != nil {
		return fmt.Errorf("deleting the target group of %s: %w", q.Name, err)
	}
	return nil
}

// releaseSlot deletes the quorum's tagged listeners under the pool lock, then
// every pool NLB left with none, so zero quorums means zero NLBs. A quorum the
// snapshot does not know is looked up again in a fresh snapshot before it is
// believed absent: leaking a listener is worse than one more describe sweep.
func (r *EtcdClusterReconciler) releaseSlot(ctx context.Context, cfg awsnlb.Config,
	q *etcdclusterv1alpha1.EtcdCluster) error {

	p := r.nlbPool()
	p.mu.Lock()
	defer p.mu.Unlock()

	err := r.releaseLocked(ctx, cfg, q, p)
	if err != nil {
		p.invalidateLocked()
	}
	return err
}

func (r *EtcdClusterReconciler) releaseLocked(ctx context.Context, cfg awsnlb.Config,
	q *etcdclusterv1alpha1.EtcdCluster, p *nlbPool) error {

	refreshed, err := p.refreshLocked(ctx, r.NLBClient, cfg, false)
	if err != nil {
		return err
	}
	owned := p.snapshot.ListenersOf(r.fleetNamespace(ctx, q))
	if len(owned) == 0 && !refreshed {
		if _, err := p.refreshLocked(ctx, r.NLBClient, cfg, true); err != nil {
			return err
		}
		owned = p.snapshot.ListenersOf(r.fleetNamespace(ctx, q))
	}
	for _, l := range owned {
		if err := r.NLBClient.DeleteListener(ctx, l.ARN); err != nil {
			return fmt.Errorf("deleting listener :%d of %s: %w", l.Port, q.Name, err)
		}
		p.snapshot.RemoveListener(l.ARN)
	}
	p.forget(r.fleetNamespace(ctx, q))

	var empty []int
	for _, lb := range p.snapshot.LBs {
		if len(lb.Listeners) == 0 {
			empty = append(empty, lb.Index)
		}
	}
	for _, index := range empty {
		name := awsnlb.PoolName(cfg.LoadBalancerName, index)
		switch err := r.NLBClient.DeleteLoadBalancerIfEmpty(ctx, cfg, index); {
		case errors.Is(err, awsnlb.ErrLoadBalancerNotEmpty):
			// AWS shows a listener the snapshot missed: look again next time.
			p.invalidateLocked()
		case err != nil:
			return fmt.Errorf("deleting the empty pool NLB %s: %w", name, err)
		default:
			p.snapshot.RemoveLB(index)
			delete(p.lbEnsured, index)
			r.record(q, "Normal", reasonPoolShrank, fmt.Sprintf("deleted pool NLB %s: its last listener is gone", name))
		}
	}
	awsnlb.ObservePool(p.snapshot)
	return nil
}
