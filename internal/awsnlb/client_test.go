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
	"strings"
	"testing"

	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/fleet"
)

func TestConfig(t *testing.T) {
	complete := Config{Region: testRegion, LoadBalancerName: testLBName, VPCID: testVPC, SubnetIDs: []string{testSubnetA}}
	if !complete.Configured() {
		t.Fatal("a complete config must report configured")
	}
	if got := complete.Fleet(); got != testFleet {
		t.Fatalf("Fleet() = %q, want eqo", got)
	}

	for name, cfg := range map[string]Config{
		"no region": {LoadBalancerName: testLBName, VPCID: testVPC, SubnetIDs: []string{testSubnetA}},
		"no name":   {Region: testRegion, VPCID: testVPC, SubnetIDs: []string{testSubnetA}},
		"no vpc":    {Region: testRegion, LoadBalancerName: testLBName, SubnetIDs: []string{testSubnetA}},
		"no subnet": {Region: testRegion, LoadBalancerName: testLBName, VPCID: testVPC},
	} {
		if cfg.Configured() {
			t.Errorf("%s: incomplete config must not report configured", name)
		}
	}
}

// TestTargetGroupName pins the one format ADR-0049 left behind: the fleet
// identity plus "-tg", never a second hashed form. The identity is bounded at
// fleet.MaxIDLength, so a maximum-length identity lands exactly on the 32-
// character ELBv2 cap; anything longer is a caller bug the identity function
// makes impossible, and the name is not silently truncated.
func TestTargetGroupName(t *testing.T) {
	for _, id := range []string{"q1", "orders-1a2b3c4d", strings.Repeat("a", fleet.MaxIDLength)} {
		got := TargetGroupName(id)
		if want := id + "-tg"; got != want {
			t.Errorf("TargetGroupName(%q) = %q, want %q", id, got, want)
		}
		if len(got) > 32 {
			t.Errorf("TargetGroupName(%q) = %q has %d characters, more than 32", id, got, len(got))
		}
	}
	if got := TargetGroupName(strings.Repeat("a", fleet.MaxIDLength)); len(got) != 32 {
		t.Errorf("a maximum-length identity yields %d characters, want exactly 32", len(got))
	}
}

func TestHealthAllHealthy(t *testing.T) {
	cases := []struct {
		health Health
		want   bool
	}{
		{Health{}, false},
		{Health{Total: 3, Healthy: 2}, false},
		{Health{Total: 3, Healthy: 3}, true},
	}
	for _, tc := range cases {
		if got := tc.health.AllHealthy(); got != tc.want {
			t.Errorf("%+v.AllHealthy() = %v, want %v", tc.health, got, tc.want)
		}
	}
}

func TestFakeClientLifecycle(t *testing.T) {
	ctx := context.Background()
	cfg := Config{Region: testRegion, LoadBalancerName: testLBName, VPCID: testVPC, SubnetIDs: []string{testSubnetA}}
	f := NewFakeClient()

	first, err := f.EnsureLoadBalancerAt(ctx, cfg, 0)
	if err != nil {
		t.Fatalf("EnsureLoadBalancerAt: %v", err)
	}
	second, err := f.EnsureLoadBalancerAt(ctx, cfg, 0)
	if err != nil {
		t.Fatalf("EnsureLoadBalancerAt again: %v", err)
	}
	if first != second {
		t.Fatalf("EnsureLoadBalancerAt is not idempotent: %+v vs %+v", first, second)
	}
	if first.DNSName == "" || first.ARN == "" {
		t.Fatalf("EnsureLoadBalancerAt returned an incomplete load balancer: %+v", first)
	}
	other, err := f.EnsureLoadBalancerAt(ctx, cfg, 1)
	if err != nil || other.ARN == first.ARN || other.DNSName == first.DNSName {
		t.Fatalf("pool member 1 = %+v (err %v), want its own ARN and DNS name", other, err)
	}

	tg1, err := f.EnsureTargetGroup(ctx, cfg, testQuorum, 2379)
	if err != nil {
		t.Fatalf("EnsureTargetGroup: %v", err)
	}
	tg2, err := f.EnsureTargetGroup(ctx, cfg, testQuorum, 2379)
	if err != nil || tg1 != tg2 {
		t.Fatalf("EnsureTargetGroup is not idempotent: %q vs %q (err %v)", tg1, tg2, err)
	}

	listenerARN, err := f.EnsureListener(ctx, cfg, first.ARN, testQuorum, 2379, tg1)
	if err != nil {
		t.Fatalf("EnsureListener: %v", err)
	}
	if again, err := f.EnsureListener(ctx, cfg, first.ARN, testQuorum, 2379, tg1); err != nil || again != listenerARN {
		t.Fatalf("EnsureListener again = %q, %v; want the same listener %q", again, err, listenerARN)
	}
	if got := f.ListenerPorts(0); len(got) != 1 {
		t.Fatalf("EnsureListener created %d listeners, want 1", len(got))
	}

	pool, err := f.DescribePool(ctx, cfg)
	if err != nil || len(pool.LBs) != 2 {
		t.Fatalf("DescribePool = %+v (err %v), want both members", pool, err)
	}
	if ls := pool.ListenersOf(testQuorum); len(ls) != 1 || ls[0].Port != 2379 || ls[0].TargetGroupARN != tg1 {
		t.Fatalf("pool listeners of the quorum = %+v", ls)
	}

	f.HealthByTG[tg1] = Health{Total: 3, Healthy: 3}
	health, err := f.TargetHealth(ctx, tg1)
	if err != nil || !health.AllHealthy() {
		t.Fatalf("TargetHealth = %+v, err %v; want all healthy", health, err)
	}

	testFakeClientDeletes(t, f, cfg, pool.ListenersOf(testQuorum)[0].ARN)
}

// testFakeClientDeletes walks the delete half of the lifecycle: a non-empty NLB
// and an attached target group refuse deletion, then both go once the listener
// is deleted, and every delete is idempotent.
func testFakeClientDeletes(t *testing.T, f *FakeClient, cfg Config, listenerARN string) {
	t.Helper()
	ctx := context.Background()
	if err := f.DeleteLoadBalancerIfEmpty(ctx, cfg, 0); !errors.Is(err, ErrLoadBalancerNotEmpty) {
		t.Fatalf("DeleteLoadBalancerIfEmpty with a listener = %v, want ErrLoadBalancerNotEmpty", err)
	}
	if err := f.DeleteTargetGroup(ctx, testQuorum); !errors.Is(err, ErrTargetGroupInUse) {
		t.Fatalf("DeleteTargetGroup while a listener forwards to it = %v, want ErrTargetGroupInUse", err)
	}

	if err := f.DeleteListener(ctx, listenerARN); err != nil {
		t.Fatalf("DeleteListener: %v", err)
	}
	if err := f.DeleteTargetGroup(ctx, testQuorum); err != nil {
		t.Fatalf("DeleteTargetGroup: %v", err)
	}
	if len(f.ListenerPorts(0)) != 0 || len(f.TargetGroups) != 0 {
		t.Fatalf("delete left state behind: listeners=%v targetGroups=%v", f.ListenerPorts(0), f.TargetGroups)
	}
	if err := f.DeleteTargetGroup(ctx, testQuorum); err != nil {
		t.Fatalf("DeleteTargetGroup is not idempotent: %v", err)
	}

	if err := f.DeleteLoadBalancerIfEmpty(ctx, cfg, 0); err != nil {
		t.Fatalf("DeleteLoadBalancerIfEmpty: %v", err)
	}
	if got := f.LBIndexes(); len(got) != 1 || got[0] != 1 {
		t.Fatalf("DeleteLoadBalancerIfEmpty(0) left %v, want only member 1", got)
	}
	if err := f.DeleteLoadBalancerIfEmpty(ctx, cfg, 0); err != nil {
		t.Fatalf("DeleteLoadBalancerIfEmpty is not idempotent: %v", err)
	}
}

func TestFakeClientListenerConflict(t *testing.T) {
	ctx := context.Background()
	cfg := Config{Region: testRegion, LoadBalancerName: testLBName, VPCID: testVPC, SubnetIDs: []string{testSubnetA}}
	f := NewFakeClient()

	lb, _ := f.EnsureLoadBalancerAt(ctx, cfg, 0)
	tgA, _ := f.EnsureTargetGroup(ctx, cfg, testQuorum, 2379)
	tgB, _ := f.EnsureTargetGroup(ctx, cfg, "quorum-b", 2379)
	if _, err := f.EnsureListener(ctx, cfg, lb.ARN, testQuorum, 2379, tgA); err != nil {
		t.Fatalf("EnsureListener(quorum-a): %v", err)
	}
	if _, err := f.EnsureListener(ctx, cfg, lb.ARN, "quorum-b", 2379, tgB); !errors.Is(err, ErrListenerConflict) {
		t.Fatalf("EnsureListener(quorum-b) = %v, want ErrListenerConflict", err)
	}
}

func TestFakeClientEnforcesTheListenerQuota(t *testing.T) {
	ctx := context.Background()
	cfg := Config{Region: testRegion, LoadBalancerName: testLBName, VPCID: testVPC, SubnetIDs: []string{testSubnetA}}
	f := NewFakeClient()
	f.MaxListeners = 2

	lb, _ := f.EnsureLoadBalancerAt(ctx, cfg, 0)
	for i, q := range []string{"a", "b"} {
		tg, _ := f.EnsureTargetGroup(ctx, cfg, q, 2379)
		if _, err := f.EnsureListener(ctx, cfg, lb.ARN, q, int32(2379+i), tg); err != nil {
			t.Fatalf("EnsureListener(%s): %v", q, err)
		}
	}
	tg, _ := f.EnsureTargetGroup(ctx, cfg, "c", 2379)
	if _, err := f.EnsureListener(ctx, cfg, lb.ARN, "c", 2381, tg); err == nil {
		t.Fatal("a third listener must exceed the quota of 2")
	}
}
