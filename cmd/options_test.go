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
	"testing"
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
