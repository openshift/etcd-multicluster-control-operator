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

package awssts

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/awsiam"
)

// iamDir holds the repo's versioned IAM templates (#45): the roles this
// package's calls run under are defined there, not in the harness.
const iamDir = "../../config/aws/iam"

// iamBaselineVars are the neutrality-fixture inputs: rendered from the
// pre-#45 harness heredocs (superproject dd3caa1) with exactly these
// values, the templates must produce JSON-equivalent documents.
func iamBaselineVars() map[string]string {
	return map[string]string{
		"AWS_REGION":                      "us-west-2",
		"ACCOUNT_ID":                      "123456789012",
		"RESOURCE_PREFIX":                 "eqofleet",
		"NLB_NAME":                        "eqofleet-vip",
		"OIDC_PROVIDER_ARN":               "arn:aws:iam::123456789012:oidc-provider/oidc.eks.us-west-2.amazonaws.com/id/ABCDEF0123456789",
		"OIDC_ISSUER":                     "oidc.eks.us-west-2.amazonaws.com/id/ABCDEF0123456789",
		"CONTROL_SERVICE_ACCOUNT_SUBJECT": "system:serviceaccount:etcd-multicluster-operator:etcd-multicluster-operator-controller-manager",
		"CONTROL_ROLE_ARN":                "arn:aws:iam::123456789012:role/eqofleet-mgmt-control-operator",
		"DATAPLANE_ADMIN_ROLE_ARN":        "arn:aws:iam::123456789012:role/eqofleet-dp-admin",
		"DATAPLANE_CLUSTER_ARNS":          `["arn:aws:eks:us-west-2:123456789012:cluster/eqofleet-dp1","arn:aws:eks:us-west-2:123456789012:cluster/eqofleet-dp2","arn:aws:eks:us-west-2:123456789012:cluster/eqofleet-dp3","arn:aws:eks:us-west-2:123456789012:cluster/eqofleet-dp4"]`,
	}
}

// loadFixture reads one testdata neutrality fixture as a document.
func loadFixture(t *testing.T, name string) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(iamDir, "testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("%s: fixture is not valid JSON: %v", name, err)
	}
	return doc
}

// TestDataplaneAdminTemplatesNeutral proves the template conversion
// (#45) changed nothing: each template rendered with the baseline inputs
// is JSON-equivalent to the fixture rendered from the pre-#45 heredoc.
func TestDataplaneAdminTemplatesNeutral(t *testing.T) {
	for _, tpl := range []string{
		"dataplane-admin.trust.json.tpl",
		"dataplane-admin.policy.json.tpl",
		"control-operator-assume-dataplane.policy.json.tpl",
	} {
		doc, err := awsiam.Render(filepath.Join(iamDir, tpl), iamBaselineVars())
		if err != nil {
			t.Errorf("%s: %v", tpl, err)
			continue
		}
		if !awsiam.Equivalent(doc, loadFixture(t, tpl[:len(tpl)-len(".tpl")])) {
			t.Errorf("%s: rendered document is not equivalent to the pre-#45 fixture", tpl)
		}
	}
}

// TestEveryDataplaneAdminMethodGranted proves the data-plane
// administration policy grants every EKS and EC2 call this package makes
// on the assumed role. PresignGetCallerIdentity is not reflected: it is a
// local SigV4 operation, not an AWS API call, so no IAM action exists to
// grant.
func TestEveryDataplaneAdminMethodGranted(t *testing.T) {
	doc, err := awsiam.Render(filepath.Join(iamDir, "dataplane-admin.policy.json.tpl"), iamBaselineVars())
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		service string
		typ     reflect.Type
	}{
		{"eks", reflect.TypeFor[eksAPI]()},
		{"ec2", reflect.TypeFor[ec2API]()},
	} {
		if tc.typ.Kind() != reflect.Interface {
			t.Fatalf("%v is not an interface", tc.typ)
		}
		for m := range tc.typ.Methods() {
			method := m.Name
			action := tc.service + ":" + method
			if !awsiam.GrantsAction(doc, action) {
				t.Errorf("%s method %s is not granted by the data-plane administration policy (the call would be denied as %s)", tc.typ, method, action)
			}
		}
	}
}

// TestAssumeDataplanePolicyGrantsAssumeRole proves the control operator's
// sts-assume-role policy grants sts:AssumeRole on the data-plane
// administration role and nothing broader: without it, RestConfig's
// assume-role provider would be denied at STS.
func TestAssumeDataplanePolicyGrantsAssumeRole(t *testing.T) {
	vars := iamBaselineVars()
	doc, err := awsiam.Render(filepath.Join(iamDir, "control-operator-assume-dataplane.policy.json.tpl"), vars)
	if err != nil {
		t.Fatal(err)
	}
	if !awsiam.Allows(doc, "sts:AssumeRole", vars["DATAPLANE_ADMIN_ROLE_ARN"]) {
		t.Error("the assume-dataplane policy should grant sts:AssumeRole on the data-plane administration role ARN")
	}
	if awsiam.Allows(doc, "sts:AssumeRole", "arn:aws:iam::123456789012:role/another-role") {
		t.Error("the assume-dataplane policy should not grant sts:AssumeRole on any other role")
	}
}
