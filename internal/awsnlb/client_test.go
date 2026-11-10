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
	"testing"
)

func TestConfig(t *testing.T) {
	complete := Config{Region: "us-east-1", LoadBalancerName: "eqo-vip", VPCID: "vpc-1", SubnetIDs: []string{"subnet-a"}}
	if !complete.Configured() {
		t.Fatal("a complete config must report configured")
	}
	if got := complete.Fleet(); got != "eqo" {
		t.Fatalf("Fleet() = %q, want eqo", got)
	}

	for name, cfg := range map[string]Config{
		"no region": {LoadBalancerName: "eqo-vip", VPCID: "vpc-1", SubnetIDs: []string{"subnet-a"}},
		"no name":   {Region: "us-east-1", VPCID: "vpc-1", SubnetIDs: []string{"subnet-a"}},
		"no vpc":    {Region: "us-east-1", LoadBalancerName: "eqo-vip", SubnetIDs: []string{"subnet-a"}},
		"no subnet": {Region: "us-east-1", LoadBalancerName: "eqo-vip", VPCID: "vpc-1"},
	} {
		if cfg.Configured() {
			t.Errorf("%s: incomplete config must not report configured", name)
		}
	}
}

func TestTargetGroupName(t *testing.T) {
	cases := []struct {
		quorum string
		want   string
	}{
		{"q1", "q1-tg"},
		{"abcdefghijklmnopqrstuvwxyzab", "abcdefghijklmnopqrstuvwxyzab-tg"}, // 31 chars: fits
		{"abcdefghijklmnopqrstuvwxyzabcd", "abcdefghijklmnopqrstuvw-df2d142f"},
		{"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "aaaaaaaaaaaaaaaaaaaaaaa-e33cdf9c"},
	}
	for _, tc := range cases {
		got := TargetGroupName(tc.quorum)
		if got != tc.want {
			t.Errorf("TargetGroupName(%q) = %q, want %q", tc.quorum, got, tc.want)
		}
		if len(got) > 32 {
			t.Errorf("TargetGroupName(%q) = %q has %d characters, more than 32", tc.quorum, got, len(got))
		}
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
	cfg := Config{Region: "us-east-1", LoadBalancerName: "eqo-vip", VPCID: "vpc-1", SubnetIDs: []string{"subnet-a"}}
	f := NewFakeClient()

	first, err := f.EnsureLoadBalancer(ctx, cfg)
	if err != nil {
		t.Fatalf("EnsureLoadBalancer: %v", err)
	}
	second, err := f.EnsureLoadBalancer(ctx, cfg)
	if err != nil {
		t.Fatalf("EnsureLoadBalancer again: %v", err)
	}
	if first != second {
		t.Fatalf("EnsureLoadBalancer is not idempotent: %+v vs %+v", first, second)
	}
	if first.DNSName == "" || first.ARN == "" {
		t.Fatalf("EnsureLoadBalancer returned an incomplete load balancer: %+v", first)
	}

	tg1, err := f.EnsureTargetGroup(ctx, cfg, "quorum-a", 2379)
	if err != nil {
		t.Fatalf("EnsureTargetGroup: %v", err)
	}
	tg2, err := f.EnsureTargetGroup(ctx, cfg, "quorum-a", 2379)
	if err != nil || tg1 != tg2 {
		t.Fatalf("EnsureTargetGroup is not idempotent: %q vs %q (err %v)", tg1, tg2, err)
	}

	if err := f.EnsureListener(ctx, cfg, first.ARN, "quorum-a", 2379, tg1); err != nil {
		t.Fatalf("EnsureListener: %v", err)
	}
	if err := f.EnsureListener(ctx, cfg, first.ARN, "quorum-a", 2379, tg1); err != nil {
		t.Fatalf("EnsureListener again: %v", err)
	}
	if got := len(f.Listeners); got != 1 {
		t.Fatalf("EnsureListener created %d listeners, want 1", got)
	}

	f.HealthByTG[tg1] = Health{Total: 3, Healthy: 3}
	health, err := f.TargetHealth(ctx, tg1)
	if err != nil || !health.AllHealthy() {
		t.Fatalf("TargetHealth = %+v, err %v; want all healthy", health, err)
	}

	if err := f.DeleteLoadBalancerIfEmpty(ctx, cfg); !errors.Is(err, ErrLoadBalancerNotEmpty) {
		t.Fatalf("DeleteLoadBalancerIfEmpty with a listener = %v, want ErrLoadBalancerNotEmpty", err)
	}

	if err := f.DeleteQuorum(ctx, cfg, first.ARN, "quorum-a"); err != nil {
		t.Fatalf("DeleteQuorum: %v", err)
	}
	if len(f.Listeners) != 0 || len(f.TargetGroups) != 0 {
		t.Fatalf("DeleteQuorum left state behind: listeners=%v targetGroups=%v", f.Listeners, f.TargetGroups)
	}
	if err := f.DeleteQuorum(ctx, cfg, first.ARN, "quorum-a"); err != nil {
		t.Fatalf("DeleteQuorum is not idempotent: %v", err)
	}

	if err := f.DeleteLoadBalancerIfEmpty(ctx, cfg); err != nil {
		t.Fatalf("DeleteLoadBalancerIfEmpty: %v", err)
	}
	if f.LB != nil {
		t.Fatalf("DeleteLoadBalancerIfEmpty left the load balancer behind")
	}
	if err := f.DeleteLoadBalancerIfEmpty(ctx, cfg); err != nil {
		t.Fatalf("DeleteLoadBalancerIfEmpty is not idempotent: %v", err)
	}
}

func TestFakeClientListenerConflict(t *testing.T) {
	ctx := context.Background()
	cfg := Config{Region: "us-east-1", LoadBalancerName: "eqo-vip", VPCID: "vpc-1", SubnetIDs: []string{"subnet-a"}}
	f := NewFakeClient()

	tgA, _ := f.EnsureTargetGroup(ctx, cfg, "quorum-a", 2379)
	tgB, _ := f.EnsureTargetGroup(ctx, cfg, "quorum-b", 2379)
	if err := f.EnsureListener(ctx, cfg, "lb", "quorum-a", 2379, tgA); err != nil {
		t.Fatalf("EnsureListener(quorum-a): %v", err)
	}
	if err := f.EnsureListener(ctx, cfg, "lb", "quorum-b", 2379, tgB); !errors.Is(err, ErrListenerConflict) {
		t.Fatalf("EnsureListener(quorum-b) = %v, want ErrListenerConflict", err)
	}
}
