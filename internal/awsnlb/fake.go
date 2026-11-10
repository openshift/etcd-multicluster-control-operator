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
	"sync"
)

// FakeListener is one listener in the FakeClient.
type FakeListener struct {
	ARN            string
	Port           int32
	TargetGroupARN string
	Quorum         string
}

// FakeClient is an in-memory Client for tests. It mirrors the SDK
// implementation's idempotency rules and records every call in Calls.
type FakeClient struct {
	mu sync.Mutex

	// LB is the fleet NLB, nil until EnsureLoadBalancer created it.
	LB *LoadBalancer
	// TargetGroups maps target-group name to ARN.
	TargetGroups map[string]string
	// Listeners maps listener port to listener.
	Listeners map[int32]FakeListener
	// HealthByTG is the health TargetHealth reports per target-group ARN;
	// unknown groups report zero targets.
	HealthByTG map[string]Health
	// Calls records method invocations in order.
	Calls []string
}

// NewFakeClient returns an empty FakeClient.
func NewFakeClient() *FakeClient {
	return &FakeClient{
		TargetGroups: map[string]string{},
		Listeners:    map[int32]FakeListener{},
		HealthByTG:   map[string]Health{},
	}
}

func fakeARN(kind, name string) string {
	return fmt.Sprintf("arn:aws:elasticloadbalancing:us-east-1:000000000000:%s/%s/0123456789abcdef", kind, name)
}

func (f *FakeClient) record(call string) {
	f.Calls = append(f.Calls, call)
}

// EnsureLoadBalancer implements Client.
func (f *FakeClient) EnsureLoadBalancer(_ context.Context, cfg Config) (LoadBalancer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("EnsureLoadBalancer")
	if f.LB == nil {
		f.LB = &LoadBalancer{
			ARN:     fakeARN("loadbalancer/app", cfg.LoadBalancerName),
			DNSName: cfg.LoadBalancerName + "-0123456789abcdef.elb.us-east-1.amazonaws.com",
		}
	}
	return *f.LB, nil
}

// EnsureTargetGroup implements Client.
func (f *FakeClient) EnsureTargetGroup(_ context.Context, _ Config, quorum string, _ int32) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("EnsureTargetGroup/" + quorum)
	name := TargetGroupName(quorum)
	if arn, ok := f.TargetGroups[name]; ok {
		return arn, nil
	}
	arn := fakeARN("targetgroup", name)
	f.TargetGroups[name] = arn
	return arn, nil
}

// EnsureListener implements Client.
func (f *FakeClient) EnsureListener(_ context.Context, _ Config, _ string, quorum string, port int32, targetGroupARN string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record(fmt.Sprintf("EnsureListener/%s/%d", quorum, port))
	if existing, ok := f.Listeners[port]; ok {
		if existing.TargetGroupARN != targetGroupARN {
			return ErrListenerConflict
		}
		return nil
	}
	f.Listeners[port] = FakeListener{
		ARN:            fakeARN("listener/app", fmt.Sprintf("%s-%d", quorum, port)),
		Port:           port,
		TargetGroupARN: targetGroupARN,
		Quorum:         quorum,
	}
	return nil
}

// DeleteQuorum implements Client.
func (f *FakeClient) DeleteQuorum(_ context.Context, _ Config, _ string, quorum string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("DeleteQuorum/" + quorum)

	for port, l := range f.Listeners {
		if l.Quorum == quorum {
			delete(f.Listeners, port)
		}
	}
	name := TargetGroupName(quorum)
	arn, ok := f.TargetGroups[name]
	if !ok {
		return nil
	}
	for _, l := range f.Listeners {
		if l.TargetGroupARN == arn {
			return ErrTargetGroupInUse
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
func (f *FakeClient) DeleteLoadBalancerIfEmpty(_ context.Context, _ Config) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("DeleteLoadBalancerIfEmpty")
	if f.LB == nil {
		return nil
	}
	if len(f.Listeners) > 0 {
		return ErrLoadBalancerNotEmpty
	}
	f.LB = nil
	return nil
}
