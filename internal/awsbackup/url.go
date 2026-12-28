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

// Package awsbackup implements the S3 side of #6 (ADR-0055 amending
// ADR-0011): uploading etcd snapshots to S3 with optional SSE-KMS
// encryption, pruning them under a retention count, and presigning
// short-lived SigV4 download URLs for the creation-time restore. Every AWS
// call and every signature is minted on the management cluster — a data
// plane never sees an AWS credential. The credential payload a quorum's
// backup Secret carries follows the ROSA managed-services-credentials
// format: a bare IAM role ARN (assumed with the caller's own chain, which
// resolves IRSA web identity or static keys) or a static AWS shared
// credentials file.
package awsbackup

import (
	"bytes"
	"errors"
	"fmt"
	"net/url"
	"strings"
)

// Credential modes of a backup Secret's credentials payload (#6,
// ADR-0055): a bare IAM role ARN assumed from the ambient chain, or a
// static AWS shared credentials file. Defined as constants rather than a
// bool because the mode is reported and selected on, never just known.
const (
	// CredModeRoleARN marks a payload holding a bare IAM role ARN
	// (arn:aws:iam::..., arn:aws-us-gov:iam::... or arn:aws-cn:iam::...).
	CredModeRoleARN = "role-arn"
	// CredModeStaticFile marks a payload holding a static AWS shared
	// credentials file: a [default] INI section with aws_access_key_id and
	// aws_secret_access_key.
	CredModeStaticFile = "static-file"
)

// roleARNPrefixes are the IAM role ARN prefixes a credentials payload is
// recognized by, across the AWS partitions a fleet may run in.
var roleARNPrefixes = []string{
	"arn:aws:iam::",
	"arn:aws-us-gov:iam::",
	"arn:aws-cn:iam::",
}

// credentialsKey is the key of a backup credentials Secret the payload is
// read from. Defined here so the subcommand, the controller and the docs
// name one key.
const credentialsKey = "credentials"

// CredentialsKey is the Secret key holding a quorum's backup AWS
// credentials payload: a bare IAM role ARN or a static AWS shared
// credentials file.
func CredentialsKey() string { return credentialsKey }

// ParseS3URL parses an s3://bucket/key URL into its bucket and key,
// rejecting anything with an empty bucket or key (the presigner and the
// uploader would otherwise silently sign or write the bucket root).
func ParseS3URL(raw string) (bucket, key string, err error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", "", fmt.Errorf("parsing s3 URL %q: %w", raw, err)
	}
	if u.Scheme != "s3" {
		return "", "", fmt.Errorf("s3 URL %q must start with s3://", raw)
	}
	bucket, key = u.Host, strings.TrimPrefix(u.Path, "/")
	if bucket == "" || key == "" {
		return "", "", fmt.Errorf("s3 URL %q must name a bucket and a key (s3://bucket/key)", raw)
	}
	if u.RawQuery != "" {
		return "", "", fmt.Errorf("s3 URL %q must not carry a query string", raw)
	}
	return bucket, key, nil
}

// ParseCredentialsData detects the mode of a backup Secret's credentials
// payload: a bare IAM role ARN (CredModeRoleARN) or a static AWS shared
// credentials file (CredModeStaticFile). roleARN carries the trimmed role
// ARN in role-arn mode; staticCreds carries the trimmed file in
// static-file mode. Anything else — an empty payload, an ARN in another
// service, a credentials file without the required keys — is an error, so
// a misconfigured Secret fails at the operator, never at the AWS call.
func ParseCredentialsData(data []byte) (mode, roleARN string, staticCreds []byte, err error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return "", "", nil, errors.New("the credentials payload is empty")
	}
	for _, prefix := range roleARNPrefixes {
		if bytes.HasPrefix(trimmed, []byte(prefix)) {
			return CredModeRoleARN, string(trimmed), nil, nil
		}
	}
	for _, required := range []string{"[default]", "aws_access_key_id", "aws_secret_access_key"} {
		if !bytes.Contains(trimmed, []byte(required)) {
			return "", "", nil, fmt.Errorf("the credentials payload is neither an IAM role ARN nor a static AWS credentials file: missing %q", required)
		}
	}
	return CredModeStaticFile, "", trimmed, nil
}

// ParseStaticCredentials parses a static AWS shared credentials file's
// [default] section into its access key ID, secret access key and optional
// session token. Only the flat INI shape the AWS CLI writes is honored:
// key = value lines under [default]; comments and blank lines are skipped.
func ParseStaticCredentials(data []byte) (accessKeyID, secretAccessKey, sessionToken string, err error) {
	section := ""
	for line := range strings.SplitSeq(string(data), "\n") {
		line = strings.TrimSpace(line)
		switch {
		case line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, ";"):
			continue
		case strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]"):
			section = strings.TrimSpace(line[1 : len(line)-1])
			continue
		}
		if section != "default" {
			continue
		}
		name, value, found := strings.Cut(line, "=")
		if !found {
			continue
		}
		switch strings.TrimSpace(name) {
		case "aws_access_key_id":
			accessKeyID = strings.TrimSpace(value)
		case "aws_secret_access_key":
			secretAccessKey = strings.TrimSpace(value)
		case "aws_session_token":
			sessionToken = strings.TrimSpace(value)
		}
	}
	if accessKeyID == "" || secretAccessKey == "" {
		return "", "", "", errors.New("the static credentials file has no aws_access_key_id or aws_secret_access_key under [default]")
	}
	return accessKeyID, secretAccessKey, sessionToken, nil
}
