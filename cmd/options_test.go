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

package main

import (
	"strings"
	"testing"
	"time"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awsnlb"
	"github.com/openshift/etcd-multicluster-control-operator/internal/controller"
	"github.com/openshift/etcd-multicluster-control-operator/internal/endpointalloc"
)

func TestAWSNLBConfig(t *testing.T) {
	if got := awsnlbConfig("", "", "", "", "", ""); got != nil {
		t.Fatalf("no flags must leave the provider absent, got %+v", got)
	}
	got := awsnlbConfig("us-east-1", "eqo-vip", "vpc-123", " subnet-a, ,subnet-b ", "", "")
	if got == nil {
		t.Fatal("flags must produce a config")
	}
	if !got.Configured() {
		t.Fatalf("expected a complete config, got %+v", got)
	}
	if got.Fleet() != "eqo" {
		t.Fatalf("fleet tag should trim the -vip suffix, got %q", got.Fleet())
	}
	if len(got.SubnetIDs) != 2 || got.SubnetIDs[0] != "subnet-a" || got.SubnetIDs[1] != "subnet-b" {
		t.Fatalf("subnets should be trimmed and empty entries dropped, got %v", got.SubnetIDs)
	}
	if partial := awsnlbConfig("us-east-1", "", "", "", "", ""); partial.Configured() {
		t.Fatal("an incomplete flag set must not report configured")
	}
	assumed := awsnlbConfig("us-east-1", "eqo-vip", "vpc-123", "subnet-a",
		"arn:aws:iam::123456789012:role/eqo-nlb", "eqo-42")
	if !assumed.Configured() {
		t.Fatalf("assume-role flags must not affect configuration completeness, got %+v", assumed)
	}
	if assumed.AssumeRoleARN != "arn:aws:iam::123456789012:role/eqo-nlb" || assumed.ExternalID != "eqo-42" {
		t.Fatalf("assume-role flags not threaded: %+v", assumed)
	}
}

func TestCacheOptions(t *testing.T) {
	if got := cacheOptions(""); len(got.DefaultNamespaces) != 0 {
		t.Fatalf("empty watch namespace must leave the cache cluster-wide, got %v", got.DefaultNamespaces)
	}
	got := cacheOptions("hub2")
	if len(got.DefaultNamespaces) != 1 {
		t.Fatalf("expected exactly one scoped namespace, got %v", got.DefaultNamespaces)
	}
	if _, ok := got.DefaultNamespaces["hub2"]; !ok {
		t.Fatalf("expected the cache scoped to hub2, got %v", got.DefaultNamespaces)
	}
}

func TestEndpointOptions(t *testing.T) {
	const fullRange = endpointalloc.DefaultPortRange
	nlb := func(name string) *awsnlb.Config {
		return awsnlbConfig("us-east-1", name, "vpc-123", "subnet-a", "", "")
	}
	cases := []struct {
		name     string
		rng      string
		maxPool  int
		cfg      *awsnlb.Config
		want     endpointalloc.PortRange
		wantText string // substring of the error; empty means success
	}{
		{name: "defaults without aws-nlb", rng: fullRange, maxPool: 10,
			want: endpointalloc.PortRange{First: 2379, Last: 2428}},
		{name: "external may use a wide range", rng: "20000-20999", maxPool: 10,
			want: endpointalloc.PortRange{First: 20000, Last: 20999}},
		{name: "fifty slots fit one NLB", rng: fullRange, maxPool: 10, cfg: nlb("eqo-vip"),
			want: endpointalloc.PortRange{First: 2379, Last: 2428}},
		{name: "a narrow range proves spill-over", rng: "2379-2381", maxPool: 10, cfg: nlb("eqo-vip"),
			want: endpointalloc.PortRange{First: 2379, Last: 2381}},
		{name: "fifty-one slots exceed the listener quota", rng: "2379-2429", maxPool: 10, cfg: nlb("eqo-vip"),
			wantText: "50"},
		{name: "pool base of 29 characters fits", rng: fullRange, maxPool: 10, cfg: nlb(strings.Repeat("a", 29)),
			want: endpointalloc.PortRange{First: 2379, Last: 2428}},
		{name: "pool base of 30 characters does not", rng: fullRange, maxPool: 10, cfg: nlb(strings.Repeat("a", 30)),
			wantText: "29"},
		{name: "malformed range", rng: "2379", maxPool: 10, wantText: "--endpoint-port-range"},
		{name: "reversed range", rng: "2428-2379", maxPool: 10, wantText: "--endpoint-port-range"},
		{name: "max pool of zero", rng: fullRange, maxPool: 0, wantText: "--aws-nlb-max-pool"},
		{name: "max pool beyond the 50 member names", rng: fullRange, maxPool: 51, wantText: "--aws-nlb-max-pool"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := endpointOptions(c.rng, c.maxPool, c.cfg)
			if c.wantText != "" {
				if err == nil || !strings.Contains(err.Error(), c.wantText) {
					t.Fatalf("endpointOptions = %v, want an error containing %q", err, c.wantText)
				}
				return
			}
			if err != nil || got != c.want {
				t.Fatalf("endpointOptions = %+v, %v; want %+v", got, err, c.want)
			}
		})
	}
}

func TestThroughputOptions(t *testing.T) {
	cases := []struct {
		name       string
		concurrent int
		qps        float64
		burst      int
		want       controller.PlaneLimits
		wantText   string // substring of the error; empty means success
	}{
		{name: "the defaults", concurrent: controller.DefaultMaxConcurrentReconciles,
			qps: controller.DefaultPlaneQPS, burst: controller.DefaultPlaneBurst,
			want: controller.PlaneLimits{QPS: 50, Burst: 100}},
		{name: "one worker is the serial baseline", concurrent: 1, qps: 5, burst: 10,
			want: controller.PlaneLimits{QPS: 5, Burst: 10}},
		{name: "zero workers", concurrent: 0, qps: 50, burst: 100, wantText: "--max-concurrent-reconciles"},
		{name: "negative workers", concurrent: -1, qps: 50, burst: 100, wantText: "--max-concurrent-reconciles"},
		{name: "zero qps would fall back to client-go's 5", concurrent: 8, qps: 0, burst: 100, wantText: "--dataplane-qps"},
		{name: "negative qps would disable the limiter", concurrent: 8, qps: -1, burst: 100, wantText: "--dataplane-qps"},
		{name: "zero burst", concurrent: 8, qps: 50, burst: 0, wantText: "--dataplane-burst"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := throughputOptions(c.concurrent, c.qps, c.burst)
			if c.wantText != "" {
				if err == nil || !strings.Contains(err.Error(), c.wantText) {
					t.Fatalf("throughputOptions = %v, want an error containing %q", err, c.wantText)
				}
				return
			}
			if err != nil || got != c.want {
				t.Fatalf("throughputOptions = %+v, %v; want %+v", got, err, c.want)
			}
		})
	}
}

func TestAvailabilityOptions(t *testing.T) {
	// The flag defaults: a 90s gap debounce, a 3m zone threshold, a 60s
	// hostPath and a 5m PVC debounce, auto-replace Enabled.
	defaults := func() (time.Duration, time.Duration, time.Duration, time.Duration, string) {
		return controller.DefaultGapDebounce, controller.DefaultZonePendingThreshold,
			controller.DefaultAutoReplaceHostPathDebounce, controller.DefaultAutoReplacePVCDebounce,
			etcdclusterv1alpha1.AutoReplaceEnabled
	}
	t.Run("the defaults pass", func(t *testing.T) {
		gap, zone, hostPath, pvc, mode := defaults()
		if err := availabilityOptions(gap, zone, hostPath, pvc, mode); err != nil {
			t.Fatalf("availabilityOptions(defaults) = %v, want nil", err)
		}
		if gap != 90*time.Second || zone != 3*time.Minute {
			t.Fatalf("unexpected #59 defaults: gap=%s zone=%s", gap, zone)
		}
		if hostPath != 60*time.Second || pvc != 5*time.Minute {
			t.Fatalf("unexpected #24 defaults: hostPath=%s pvc=%s", hostPath, pvc)
		}
	})
	for _, mode := range []string{etcdclusterv1alpha1.AutoReplaceSuggestOnly, etcdclusterv1alpha1.AutoReplaceDisabled} {
		t.Run("accepts mode "+mode, func(t *testing.T) {
			if err := availabilityOptions(controller.DefaultGapDebounce, controller.DefaultZonePendingThreshold,
				controller.DefaultAutoReplaceHostPathDebounce, controller.DefaultAutoReplacePVCDebounce, mode); err != nil {
				t.Fatalf("availabilityOptions(mode=%s) = %v, want nil", mode, err)
			}
		})
	}
	// One non-positive duration per flag, and an unknown mode.
	for _, c := range []struct {
		flag string
		mut  func(gap, zone, hostPath, pvc *time.Duration, mode *string)
	}{
		{flag: "--dataplane-gap-debounce", mut: func(gap, _, _, _ *time.Duration, _ *string) { *gap = 0 }},
		{flag: "--dataplane-gap-debounce", mut: func(gap, _, _, _ *time.Duration, _ *string) { *gap = -time.Second }},
		{flag: "--dataplane-zone-pending-threshold", mut: func(_, zone, _, _ *time.Duration, _ *string) { *zone = 0 }},
		{flag: "--auto-replace-hostpath-debounce",
			mut: func(_, _, hostPath, _ *time.Duration, _ *string) { *hostPath = -time.Minute }},
		{flag: "--auto-replace-pvc-debounce", mut: func(_, _, _, pvc *time.Duration, _ *string) { *pvc = 0 }},
		{flag: "--auto-replace-mode", mut: func(_, _, _, _ *time.Duration, mode *string) { *mode = "on" }},
	} {
		t.Run(c.flag+" rejects an invalid value", func(t *testing.T) {
			gap, zone, hostPath, pvc, mode := defaults()
			c.mut(&gap, &zone, &hostPath, &pvc, &mode)
			err := availabilityOptions(gap, zone, hostPath, pvc, mode)
			if err == nil || !strings.Contains(err.Error(), c.flag) {
				t.Fatalf("availabilityOptions() = %v, want an error naming %s", err, c.flag)
			}
		})
	}
}

func TestEnvDefaults(t *testing.T) {
	t.Run("unset returns fallback", func(t *testing.T) {
		if got := envOrDefault("TEST_EQO_UNSET_STR", "fallback"); got != "fallback" {
			t.Fatalf("envOrDefault = %q, want fallback", got)
		}
		if got, err := envIntOrDefault("TEST_EQO_UNSET_INT", 42); err != nil || got != 42 {
			t.Fatalf("envIntOrDefault = (%d, %v), want (42, nil)", got, err)
		}
		if got, err := envFloatOrDefault("TEST_EQO_UNSET_FLOAT", 12.5); err != nil || got != 12.5 {
			t.Fatalf("envFloatOrDefault = (%v, %v), want (12.5, nil)", got, err)
		}
	})
	t.Run("set trims whitespace and parses", func(t *testing.T) {
		t.Setenv("TEST_EQO_STR", " us-east-2 ")
		t.Setenv("TEST_EQO_INT", " 16 ")
		t.Setenv("TEST_EQO_FLOAT", " 75.5 ")
		if got := envOrDefault("TEST_EQO_STR", "fallback"); got != "us-east-2" {
			t.Fatalf("envOrDefault = %q, want us-east-2", got)
		}
		if got, err := envIntOrDefault("TEST_EQO_INT", 42); err != nil || got != 16 {
			t.Fatalf("envIntOrDefault = (%d, %v), want (16, nil)", got, err)
		}
		if got, err := envFloatOrDefault("TEST_EQO_FLOAT", 12.5); err != nil || got != 75.5 {
			t.Fatalf("envFloatOrDefault = (%v, %v), want (75.5, nil)", got, err)
		}
	})
	t.Run("malformed numeric env fails closed", func(t *testing.T) {
		t.Setenv("TEST_EQO_BAD_INT", "eight")
		t.Setenv("TEST_EQO_BAD_FLOAT", "fast")
		if _, err := envIntOrDefault("TEST_EQO_BAD_INT", 8); err == nil ||
			!strings.Contains(err.Error(), "TEST_EQO_BAD_INT") {
			t.Fatalf("envIntOrDefault(bad) = %v, want error naming TEST_EQO_BAD_INT", err)
		}
		if _, err := envFloatOrDefault("TEST_EQO_BAD_FLOAT", 50); err == nil ||
			!strings.Contains(err.Error(), "TEST_EQO_BAD_FLOAT") {
			t.Fatalf("envFloatOrDefault(bad) = %v, want error naming TEST_EQO_BAD_FLOAT", err)
		}
	})
}
