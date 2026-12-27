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
	"testing"
)

// Shared test literals (goconst keeps one name per value).
const (
	testBackupBucket  = "quorum-backups"
	testBackupRoleARN = "arn:aws:iam::123456789012:role/eqofleet-backup"
)

func TestParseS3URL(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		bucket  string
		key     string
		wantErr bool
	}{
		{name: "plain object", raw: "s3://" + testBackupBucket + "/one/1712345678.db", bucket: testBackupBucket, key: "one/1712345678.db"},
		{name: "key with slashes", raw: "s3://b/a/b/c.db", bucket: "b", key: "a/b/c.db"},
		{name: "no bucket", raw: "s3:///key.db", wantErr: true},
		{name: "no key", raw: "s3://bucket/", wantErr: true},
		{name: "bucket only", raw: "s3://bucket", wantErr: true},
		{name: "https scheme", raw: "https://example.com/snap.db", wantErr: true},
		{name: "query string", raw: "s3://bucket/key.db?X-Amz-Signature=x", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bucket, key, err := ParseS3URL(tt.raw)
			if tt.wantErr {
				if err == nil {
					t.Errorf("ParseS3URL(%q) = %q, %q, nil; want error", tt.raw, bucket, key)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseS3URL(%q): %v", tt.raw, err)
			}
			if bucket != tt.bucket || key != tt.key {
				t.Errorf("ParseS3URL(%q) = %q, %q; want %q, %q", tt.raw, bucket, key, tt.bucket, tt.key)
			}
		})
	}
}

func TestParseCredentialsData(t *testing.T) {
	tests := []struct {
		name    string
		data    string
		mode    string
		roleARN string
		static  bool
		wantErr bool
	}{
		{
			name:    "bare role ARN",
			data:    testBackupRoleARN,
			mode:    CredModeRoleARN,
			roleARN: testBackupRoleARN,
		},
		{
			name:    "role ARN with surrounding whitespace",
			data:    "  " + testBackupRoleARN + "\n",
			mode:    CredModeRoleARN,
			roleARN: testBackupRoleARN,
		},
		{
			name:    "govCloud partition role ARN",
			data:    "arn:aws-us-gov:iam::123456789012:role/eqofleet-backup",
			mode:    CredModeRoleARN,
			roleARN: "arn:aws-us-gov:iam::123456789012:role/eqofleet-backup",
		},
		{
			name:    "China partition role ARN",
			data:    "arn:aws-cn:iam::123456789012:role/eqofleet-backup",
			mode:    CredModeRoleARN,
			roleARN: "arn:aws-cn:iam::123456789012:role/eqofleet-backup",
		},
		{
			name:   "static credentials file",
			data:   "[default]\naws_access_key_id = AKIA...\naws_secret_access_key = secret\n",
			mode:   CredModeStaticFile,
			static: true,
		},
		{
			name:    "empty payload",
			data:    "   \n",
			wantErr: true,
		},
		{
			name:    "ini without default section",
			data:    "[production]\naws_access_key_id = AKIA...\naws_secret_access_key = secret\n",
			wantErr: true,
		},
		{
			name:    "ini without access keys",
			data:    "[default]\nregion = us-west-2\n",
			wantErr: true,
		},
		{
			name:    "arbitrary text",
			data:    "not credentials at all",
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mode, roleARN, staticCreds, err := ParseCredentialsData([]byte(tt.data))
			if tt.wantErr {
				if err == nil {
					t.Errorf("ParseCredentialsData(%q) = %q, %q, %v; want error", tt.data, mode, roleARN, staticCreds)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseCredentialsData(%q): %v", tt.data, err)
			}
			if mode != tt.mode {
				t.Errorf("ParseCredentialsData(%q) mode = %q; want %q", tt.data, mode, tt.mode)
			}
			if roleARN != tt.roleARN {
				t.Errorf("ParseCredentialsData(%q) roleARN = %q; want %q", tt.data, roleARN, tt.roleARN)
			}
			if tt.static != (len(staticCreds) > 0) {
				t.Errorf("ParseCredentialsData(%q) static payload present = %v; want %v", tt.data, len(staticCreds) > 0, tt.static)
			}
		})
	}
}

func TestParseStaticCredentials(t *testing.T) {
	id, secret, token, err := ParseStaticCredentials([]byte(
		"; a comment\n[default]\naws_access_key_id=AKIAEXAMPLE\naws_secret_access_key = topsecret\n\n[other]\naws_access_key_id=IGNORED\n"))
	if err != nil {
		t.Fatal(err)
	}
	if id != "AKIAEXAMPLE" || secret != "topsecret" || token != "" {
		t.Errorf("ParseStaticCredentials = %q, %q, %q; want AKIAEXAMPLE, topsecret, \"\"", id, secret, token)
	}

	// An optional aws_session_token is parsed; other sections' keys are
	// ignored.
	id, secret, token, err = ParseStaticCredentials([]byte(
		"[default]\naws_access_key_id = AKIAEXAMPLE\naws_secret_access_key = topsecret\naws_session_token = sessiontoken\n[other]\naws_session_token = IGNORED\n"))
	if err != nil {
		t.Fatal(err)
	}
	if id != "AKIAEXAMPLE" || secret != "topsecret" || token != "sessiontoken" {
		t.Errorf("ParseStaticCredentials = %q, %q, %q; want AKIAEXAMPLE, topsecret, sessiontoken", id, secret, token)
	}

	if _, _, _, err := ParseStaticCredentials([]byte("[default]\nregion = us-west-2\n")); err == nil {
		t.Error("ParseStaticCredentials should reject a file without access keys under [default]")
	}
}
