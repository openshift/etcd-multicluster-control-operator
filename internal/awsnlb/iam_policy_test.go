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
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/awsiam"
)

// iamDir holds the repo's versioned IAM templates (#45): the role this
// package's calls run under is defined there, not in the harness.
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

// TestControlOperatorTemplatesNeutral proves the template conversion
// (#45) changed nothing: each template rendered with the baseline inputs
// is JSON-equivalent to the fixture rendered from the pre-#45 heredoc.
func TestControlOperatorTemplatesNeutral(t *testing.T) {
	for _, tpl := range []string{"control-operator.trust.json.tpl", "control-operator-nlb.policy.json.tpl"} {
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

// TestEveryELBv2MethodGranted proves the nlb-lifecycle policy grants
// every ELBv2 call this package can make: the control operator's IRSA
// role would have the method denied at AWS otherwise. Actions match
// case-insensitively with IAM wildcards, so elasticloadbalancing:Describe*
// covers the describe family.
func TestEveryELBv2MethodGranted(t *testing.T) {
	doc, err := awsiam.Render(filepath.Join(iamDir, "control-operator-nlb.policy.json.tpl"), iamBaselineVars())
	if err != nil {
		t.Fatal(err)
	}
	typ := reflect.TypeFor[elbv2API]()
	if typ.Kind() != reflect.Interface {
		t.Fatalf("%v is not an interface", typ)
	}
	for m := range typ.Methods() {
		method := m.Name
		action := "elasticloadbalancing:" + method
		if !awsiam.GrantsAction(doc, action) {
			t.Errorf("elbv2API method %s is not granted by the nlb-lifecycle policy (the call would be denied as %s)", method, action)
		}
	}
}
