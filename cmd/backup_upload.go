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
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/openshift/etcd-multicluster-control-operator/internal/awsbackup"
)

// runBackupUpload is the backup-upload subcommand: the entry point a
// backup Job's upload container runs (#6, ADR-0055). It uploads one etcd
// snapshot file to S3 with the credentials the container environment
// provides — the standard SDK chain, which resolves the ROSA STS/IRSA web
// identity (AWS_ROLE_ARN + AWS_WEB_IDENTITY_TOKEN_FILE) or the static
// credentials file (AWS_SHARED_CREDENTIALS_FILE) the Job template sets —
// then prunes old snapshots under the retention prefix and writes the
// compact JSON outcome ({"url":...,"sizeBytes":...}) to the termination
// log and stdout. The Job's controller parses that outcome into
// status.backup; a failed run leaves its error message in the same log.
//
// The subcommand runs the operator's own image: no third-party backup
// image enters the fleet.
func runBackupUpload(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("backup-upload", flag.ContinueOnError)
	var file, bucket, region, key, kmsKeyARN, endpoint string
	var retentionPrefix, terminationLog string
	var retentionCount int
	fs.StringVar(&file, "file", "", "Path of the local snapshot file to upload (required).")
	fs.StringVar(&bucket, "bucket", "", "S3 bucket to upload to (required).")
	fs.StringVar(&region, "region", "", "AWS region of the bucket (required).")
	fs.StringVar(&key, "key", "", "S3 object key to upload under (required).")
	fs.StringVar(&kmsKeyARN, "kms-key-arn", "",
		"ARN of the KMS key for SSE-KMS encryption; empty uses the bucket default.")
	fs.StringVar(&endpoint, "endpoint", "",
		"Custom S3 endpoint URL for S3-compatible stores; empty uses Amazon S3.")
	fs.StringVar(&retentionPrefix, "retention-prefix", "",
		"Prune this quorum's snapshots under this key prefix when retention-count is set.")
	fs.IntVar(&retentionCount, "retention-count", 0,
		"Keep this many newest snapshots under retention-prefix, pruning the rest; 0 disables pruning.")
	fs.StringVar(&terminationLog, "termination-log", "/dev/termination-log",
		"Path the JSON outcome (or the error message) is written to for the Job controller.")
	if err := fs.Parse(args); err != nil {
		return err
	}
	for name, value := range map[string]string{
		"--file": file, "--bucket": bucket, "--region": region, "--key": key,
	} {
		if value == "" {
			return fmt.Errorf("%s is required", name)
		}
	}

	// A failure anywhere past the flag parse leaves its message in the
	// termination log, so kubectl describe pod names the cause without the
	// operator reading pod logs.
	fail := func(err error) error {
		if werr := os.WriteFile(terminationLog, []byte(err.Error()+"\n"), 0o600); werr != nil {
			return fmt.Errorf("%v (also failed to write the termination log at %s: %v)", err, terminationLog, werr)
		}
		return err
	}

	uploader, err := awsbackup.NewUploader(ctx, awsbackup.Options{Region: region, Endpoint: endpoint})
	if err != nil {
		return fail(err)
	}
	outcome, err := uploader.Upload(ctx, file, bucket, key, kmsKeyARN)
	if err != nil {
		return fail(err)
	}
	if retentionCount > 0 && retentionPrefix != "" {
		if err := uploader.PruneOldSnapshots(ctx, bucket, retentionPrefix, retentionCount); err != nil {
			return fail(err)
		}
	}
	raw, err := json.Marshal(outcome)
	if err != nil {
		return fail(fmt.Errorf("encoding the upload outcome: %w", err))
	}
	if werr := os.WriteFile(terminationLog, append(raw, '\n'), 0o600); werr != nil {
		return fail(fmt.Errorf("writing the termination log at %s: %w", terminationLog, werr))
	}
	fmt.Println(string(raw))
	return nil
}
