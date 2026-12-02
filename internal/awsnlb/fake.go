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
	"fmt"
	"slices"
	"strings"
	"sync"
)

// defaultFakeListenerQuota is the AWS listener quota of one NLB, which the
// fake enforces so a test proves the allocator never overfills an NLB.
const defaultFakeListenerQuota = 50

// FakeListener is one listener in the FakeClient.
type FakeListener struct {
	ARN            string
	Port           int32
	TargetGroupARN string
	Quorum         string
}

// FakeLB is one pool NLB in the FakeClient.
type FakeLB struct {
	Index   int
	Name    string
	ARN     string
	DNSName string
	// Listeners maps listener port to listener.
	Listeners map[int32]FakeListener
}

// FakeClient is an in-memory multi-NLB Client for tests. It mirrors the SDK
// implementation's idempotency rules and records every call in Calls.
type FakeClient struct {
	mu sync.Mutex

	// LBs maps pool index to the NLB, absent until EnsureLoadBalancerAt
	// created it.
	LBs map[int]*FakeLB
	// TargetGroups maps target-group name to ARN.
	TargetGroups map[string]string
	// HealthByTG is the health TargetHealth reports per target-group ARN;
	// unknown groups report zero targets.
	HealthByTG map[string]Health
	// MaxListeners is the listener quota per NLB; zero means the AWS limit
	// of 50. A create beyond it fails like the real API would.
	MaxListeners int
	// Calls records method invocations in order.
	Calls []string
}

// NewFakeClient returns an empty FakeClient.
func NewFakeClient() *FakeClient {
	return &FakeClient{
		LBs:          map[int]*FakeLB{},
		TargetGroups: map[string]string{},
		HealthByTG:   map[string]Health{},
	}
}

func fakeARN(kind, name string) string {
	return fmt.Sprintf("arn:aws:elasticloadbalancing:us-east-1:000000000000:%s/%s/0123456789abcdef", kind, name)
}

func (f *FakeClient) record(call string) {
	f.Calls = append(f.Calls, call)
}

func (f *FakeClient) quota() int {
	if f.MaxListeners > 0 {
		return f.MaxListeners
	}
	return defaultFakeListenerQuota
}

// DescribePool implements Client.
func (f *FakeClient) DescribePool(_ context.Context, _ Config) (Pool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("DescribePool")
	var pool Pool
	for _, lb := range f.LBs {
		p := PoolLB{Index: lb.Index, Name: lb.Name, ARN: lb.ARN, DNSName: lb.DNSName}
		for _, l := range lb.Listeners {
			p.Listeners = append(p.Listeners, PoolListener{
				ARN: l.ARN, Port: l.Port, Quorum: l.Quorum, TargetGroupARN: l.TargetGroupARN,
			})
		}
		slices.SortFunc(p.Listeners, func(a, b PoolListener) int { return int(a.Port - b.Port) })
		pool.AddLB(p)
	}
	return pool, nil
}

// EnsureLoadBalancerAt implements Client.
func (f *FakeClient) EnsureLoadBalancerAt(_ context.Context, cfg Config, index int) (LoadBalancer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record(fmt.Sprintf("EnsureLoadBalancerAt/%d", index))
	lb, ok := f.LBs[index]
	if !ok {
		name := PoolName(cfg.LoadBalancerName, index)
		lb = &FakeLB{
			Index:     index,
			Name:      name,
			ARN:       fakeARN("loadbalancer/net", name),
			DNSName:   name + "-0123456789abcdef.elb.us-east-1.amazonaws.com",
			Listeners: map[int32]FakeListener{},
		}
		f.LBs[index] = lb
	}
	return LoadBalancer{ARN: lb.ARN, DNSName: lb.DNSName}, nil
}

// EnsureTargetGroup implements Client.
func (f *FakeClient) EnsureTargetGroup(_ context.Context, _ Config, fleetID string, _ int32) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("EnsureTargetGroup/" + fleetID)
	name := TargetGroupName(fleetID)
	if arn, ok := f.TargetGroups[name]; ok {
		return arn, nil
	}
	arn := fakeARN("targetgroup", name)
	f.TargetGroups[name] = arn
	return arn, nil
}

// EnsureListener implements Client.
func (f *FakeClient) EnsureListener(_ context.Context, _ Config, lbARN, fleetID string, port int32, targetGroupARN string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record(fmt.Sprintf("EnsureListener/%s/%d", fleetID, port))
	lb := f.lbByARN(lbARN)
	if lb == nil {
		return "", fmt.Errorf("fake: no load balancer %s", lbARN)
	}
	if existing, ok := lb.Listeners[port]; ok {
		if existing.TargetGroupARN != targetGroupARN {
			return "", ErrListenerConflict
		}
		return existing.ARN, nil
	}
	if len(lb.Listeners) >= f.quota() {
		return "", fmt.Errorf("fake: TooManyListeners on %s (quota %d)", lb.Name, f.quota())
	}
	l := FakeListener{
		ARN:            fakeARN("listener/net", fmt.Sprintf("%s/%s-%d", lb.Name, fleetID, port)),
		Port:           port,
		TargetGroupARN: targetGroupARN,
		Quorum:         fleetID,
	}
	lb.Listeners[port] = l
	return l.ARN, nil
}

// DeleteListener implements Client.
func (f *FakeClient) DeleteListener(_ context.Context, listenerARN string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("DeleteListener/" + listenerARN)
	for _, lb := range f.LBs {
		for port, l := range lb.Listeners {
			if l.ARN == listenerARN {
				delete(lb.Listeners, port)
			}
		}
	}
	return nil
}

// DeleteTargetGroup implements Client.
func (f *FakeClient) DeleteTargetGroup(_ context.Context, fleetID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("DeleteTargetGroup/" + fleetID)
	name := TargetGroupName(fleetID)
	arn, ok := f.TargetGroups[name]
	if !ok {
		return nil
	}
	for _, lb := range f.LBs {
		for _, l := range lb.Listeners {
			if l.TargetGroupARN == arn {
				return ErrTargetGroupInUse
			}
		}
	}
	delete(f.TargetGroups, name)
	delete(f.HealthByTG, arn)
	return nil
}

// TargetHealth implements Client.
func (f *FakeClient) TargetHealth(_ context.Context, targetGroupARN string) (Health, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("TargetHealth")
	return f.HealthByTG[targetGroupARN], nil
}

// DeleteLoadBalancerIfEmpty implements Client.
func (f *FakeClient) DeleteLoadBalancerIfEmpty(_ context.Context, _ Config, index int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record(fmt.Sprintf("DeleteLoadBalancerIfEmpty/%d", index))
	lb, ok := f.LBs[index]
	if !ok {
		return nil
	}
	if len(lb.Listeners) > 0 {
		return ErrLoadBalancerNotEmpty
	}
	delete(f.LBs, index)
	return nil
}

func (f *FakeClient) lbByARN(arn string) *FakeLB {
	for _, lb := range f.LBs {
		if lb.ARN == arn {
			return lb
		}
	}
	return nil
}

// LBIndexes returns the indexes of the existing NLBs, ascending.
func (f *FakeClient) LBIndexes() []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]int, 0, len(f.LBs))
	for i := range f.LBs {
		out = append(out, i)
	}
	slices.Sort(out)
	return out
}

// ListenerPorts returns the ports with a listener on NLB index, ascending.
func (f *FakeClient) ListenerPorts(index int) []int32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	lb, ok := f.LBs[index]
	if !ok {
		return nil
	}
	out := make([]int32, 0, len(lb.Listeners))
	for p := range lb.Listeners {
		out = append(out, p)
	}
	slices.Sort(out)
	return out
}

// ListenerOf returns the NLB index and listener tagged for quorum.
func (f *FakeClient) ListenerOf(quorum string) (int, FakeListener, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, lb := range f.LBs {
		for _, l := range lb.Listeners {
			if l.Quorum == quorum {
				return lb.Index, l, true
			}
		}
	}
	return 0, FakeListener{}, false
}

// DNSName returns the DNS name of NLB index, empty when it does not exist.
func (f *FakeClient) DNSName(index int) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if lb, ok := f.LBs[index]; ok {
		return lb.DNSName
	}
	return ""
}

// CallLog returns a copy of the recorded calls.
func (f *FakeClient) CallLog() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.Calls)
}

// ResetCalls clears the call log.
func (f *FakeClient) ResetCalls() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Calls = nil
}

// CallsWithPrefix counts recorded calls whose name starts with prefix.
func (f *FakeClient) CallsWithPrefix(prefix string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.Calls {
		if strings.HasPrefix(c, prefix) {
			n++
		}
	}
	return n
}

// SetHealth sets the health TargetHealth reports for quorum's target group.
func (f *FakeClient) SetHealth(quorum string, h Health) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if arn, ok := f.TargetGroups[TargetGroupName(quorum)]; ok {
		f.HealthByTG[arn] = h
	}
}
