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

package awsiam

import (
	"os"
	"path/filepath"
	"testing"
)

// Test literals shared between the matcher and renderer tests.
const (
	describeAllActions = "elasticloadbalancing:Describe*"
	describeCluster    = "eks:DescribeCluster"
	assumeRoleAction   = "sts:AssumeRole"
	dpAdminARN         = "arn:aws:iam::123456789012:role/eqofleet-dp-admin"
	statementKey       = "Statement"
	effectKey          = "Effect"
	allowEffect        = "Allow"
	actionKey          = "Action"
	resourceKey        = "Resource"
	testRegion         = "us-west-2"
)

func TestWildcardMatch(t *testing.T) {
	tests := []struct {
		pattern   string
		s         string
		foldCase  bool
		wantMatch bool
	}{
		// The policy shapes under test: a Describe* family and exact names.
		{describeAllActions, "elasticloadbalancing:DescribeTargetHealth", true, true},
		{describeAllActions, "elasticloadbalancing:describeTargetHealth", true, true},
		{describeAllActions, "elasticloadbalancing:DeleteListener", true, false},
		{describeCluster, describeCluster, true, true},
		// Anchored: a prefix must not leak into a longer action name.
		{describeCluster, "eks:DescribeClusterExtra", true, false},
		{"eks:?escribeCluster", describeCluster, true, true},
		{"eks:?escribeCluster", "eks::DescribeCluster", true, false},
		// Resource ARNs are case-sensitive.
		{dpAdminARN, dpAdminARN, false, true},
		{dpAdminARN, "arn:aws:iam::123456789012:role/EQOFLEET-DP-ADMIN", false, false},
		// ARN glob from the NLB policy.
		{"arn:aws:elasticloadbalancing:us-west-2:123456789012:targetgroup/*-tg/*",
			"arn:aws:elasticloadbalancing:us-west-2:123456789012:targetgroup/eqo-one-tg/84cffabc12345678", false, true},
	}
	for _, tt := range tests {
		if got := wildcardMatch(tt.pattern, tt.s, tt.foldCase); got != tt.wantMatch {
			t.Errorf("wildcardMatch(%q, %q, foldCase=%v) = %v, want %v", tt.pattern, tt.s, tt.foldCase, got, tt.wantMatch)
		}
	}
}

func TestGrantsActionAndAllows(t *testing.T) {
	doc := map[string]any{
		statementKey: []any{
			map[string]any{
				"Sid":       "EndpointInspection",
				effectKey:   allowEffect,
				actionKey:   describeAllActions,
				resourceKey: "*",
			},
			map[string]any{
				"Sid":       "AssumeDataplaneAdmin",
				effectKey:   "Deny",
				actionKey:   assumeRoleAction,
				resourceKey: dpAdminARN,
			},
		},
	}
	if !GrantsAction(doc, "elasticloadbalancing:DescribeTargetGroups") {
		t.Error("GrantsAction should match a wildcarded Allow action")
	}
	if GrantsAction(doc, assumeRoleAction) {
		t.Error("GrantsAction should not match a Deny statement")
	}
	if !Allows(doc, "elasticloadbalancing:DescribeListeners", "*") {
		t.Error("Allows should grant a Describe action on resource *")
	}
	if Allows(doc, "elasticloadbalancing:DeleteListener", "*") {
		t.Error("Allows should not grant an action no statement lists")
	}
}

func TestRender(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "doc.json.tpl")
	if err := os.WriteFile(path, []byte(`{"Resource": "${DATAPLANE_CLUSTER_ARNS}", "Region": "${AWS_REGION}"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	vars := map[string]string{
		"AWS_REGION":             testRegion,
		"DATAPLANE_CLUSTER_ARNS": `["arn:aws:eks:us-west-2:123456789012:cluster/eqofleet-dp1"]`,
	}
	doc, err := Render(path, vars)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"Region":    testRegion,
		resourceKey: []any{"arn:aws:eks:us-west-2:123456789012:cluster/eqofleet-dp1"},
	}
	if !Equivalent(doc, want) {
		t.Errorf("Render = %v, want %v", doc, want)
	}
}

func TestRenderRejectsBadTemplates(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	tests := []struct {
		name string
		body string
		vars map[string]string
	}{
		{
			name: "placeholder outside the closed set",
			body: `{"A": "${NOT_IN_THE_SET}"}`,
			vars: map[string]string{"NOT_IN_THE_SET": "x"},
		},
		{
			name: "placeholder with no value",
			body: `{"A": "${AWS_REGION}"}`,
			vars: map[string]string{},
		},
		{
			name: "cluster ARN list is not a JSON array",
			body: `{"Resource": "${DATAPLANE_CLUSTER_ARNS}"}`,
			vars: map[string]string{"DATAPLANE_CLUSTER_ARNS": `arn:aws:eks:us-west-2:1:cluster/a`},
		},
		{
			name: "rendered document is not JSON",
			body: `{"A": "${AWS_REGION}"`,
			vars: map[string]string{"AWS_REGION": testRegion},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := Render(write(tt.name+".tpl", tt.body), tt.vars); err == nil {
				t.Error("Render should fail")
			}
		})
	}
}

func TestEquivalentIgnoresKeyOrderAndWhitespace(t *testing.T) {
	a := map[string]any{"Version": "2012-10-17", statementKey: []any{map[string]any{effectKey: allowEffect, actionKey: assumeRoleAction}}}
	b := map[string]any{statementKey: []any{map[string]any{actionKey: assumeRoleAction, effectKey: allowEffect}}, "Version": "2012-10-17"}
	if !Equivalent(a, b) {
		t.Error("Equivalent should ignore key order")
	}
	b["Version"] = "2008-10-17"
	if Equivalent(a, b) {
		t.Error("Equivalent should not ignore values")
	}
}
