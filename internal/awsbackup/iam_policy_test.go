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

package awsbackup

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/openshift/etcd-multicluster-control-operator/internal/awsiam"
)

// iamDir holds the repo's versioned IAM templates (#45): the role this
// package's calls run under is defined there, not in the harness.
const iamDir = "../../config/aws/iam"

// iamBaselineVars are the fixed inputs the backup template's fixture is
// rendered with (#6): site-neutral values, matching the shape of the
// pre-#45 fixtures.
func iamBaselineVars() map[string]string {
	return map[string]string{
		"AWS_REGION":         "us-west-2",
		"ACCOUNT_ID":         "123456789012",
		"RESOURCE_PREFIX":    "eqofleet",
		"BACKUP_BUCKET_ARN":  "arn:aws:s3:::eqofleet-backups",
		"BACKUP_KMS_KEY_ARN": "arn:aws:kms:us-west-2:123456789012:key/1234abcd-12ab-34cd-56ef-1234567890ab",
	}
}

// loadFixture reads one testdata fixture as a document.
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

// TestBackupTemplateMatchesFixture proves the committed fixture is the
// template rendered with the baseline inputs: the fixture is what a site
// renders, so drifting from it would silently deploy a different policy
// than the one reviewed.
func TestBackupTemplateMatchesFixture(t *testing.T) {
	doc, err := awsiam.Render(filepath.Join(iamDir, "control-operator-backup.policy.json.tpl"), iamBaselineVars())
	if err != nil {
		t.Fatal(err)
	}
	if !awsiam.Equivalent(doc, loadFixture(t, "control-operator-backup.policy.json")) {
		t.Error("rendered backup policy is not equivalent to the committed fixture")
	}
}

// s3MethodActions maps every s3API method to the IAM action its call is
// authorized as. S3 method names do not follow action names one-to-one
// (ListObjectsV2 is authorized as s3:ListBucket), so the mapping is
// explicit and the reflection test fails closed on a method it does not
// know — a new SDK call cannot be added silently without its grant.
var s3MethodActions = map[string]string{
	"PutObject":     "s3:PutObject",
	"ListObjectsV2": "s3:ListBucket",
	"DeleteObject":  "s3:DeleteObject",
}

// TestEveryS3MethodGranted proves the backup policy grants every S3 call
// this package can make: the role the uploads run under would have the
// method denied at AWS otherwise. PresignGetObject is not reflected: like
// awssts's PresignGetCallerIdentity it is a local SigV4 operation, not an
// AWS API call — the presigned URL's use is authorized as s3:GetObject,
// which the policy must (and does) grant.
func TestEveryS3MethodGranted(t *testing.T) {
	doc, err := awsiam.Render(filepath.Join(iamDir, "control-operator-backup.policy.json.tpl"), iamBaselineVars())
	if err != nil {
		t.Fatal(err)
	}
	typ := reflect.TypeFor[s3API]()
	if typ.Kind() != reflect.Interface {
		t.Fatalf("%v is not an interface", typ)
	}
	for m := range typ.Methods() {
		method := m.Name
		action, mapped := s3MethodActions[method]
		if !mapped {
			t.Errorf("s3API method %s has no mapped IAM action; add it to s3MethodActions and grant it in control-operator-backup.policy.json.tpl", method)
			continue
		}
		if !awsiam.GrantsAction(doc, action) {
			t.Errorf("s3API method %s is not granted by the backup policy (the call would be denied as %s)", method, action)
		}
	}
	if !awsiam.GrantsAction(doc, "s3:GetObject") {
		t.Error("the backup policy must grant s3:GetObject: presigned restore download URLs exercise it")
	}
	if !awsiam.GrantsAction(doc, "kms:GenerateDataKey") || !awsiam.GrantsAction(doc, "kms:Decrypt") {
		t.Error("the backup policy must grant kms:GenerateDataKey and kms:Decrypt for SSE-KMS snapshot encryption")
	}
}
