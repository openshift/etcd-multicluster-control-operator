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
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/openshift/etcd-multicluster-control-operator/internal/awsbackup"
)

// uploadStub is a minimal path-style S3 endpoint: it accepts the upload
// and answers an empty list for retention pruning.
type uploadStub struct {
	addr     string
	putPath  string
	listHits int
}

// Shared flag literals (goconst keeps one name per value).
const (
	testUploadRegion = "us-east-1"
	flagRegionArg    = "--region=" + testUploadRegion
	flagFileArg      = "--file=f"
	flagBucketArg    = "--bucket=b"
	flagKeyArg       = "--key=k"
)

func newUploadStub(t *testing.T) *uploadStub {
	t.Helper()
	stub := &uploadStub{}
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /backup-bucket/{key...}", func(w http.ResponseWriter, r *http.Request) {
		stub.putPath = r.URL.Path
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /backup-bucket", func(w http.ResponseWriter, _ *http.Request) {
		stub.listHits++
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>backup-bucket</Name><Prefix>one/</Prefix><KeyCount>0</KeyCount>
  <MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>
</ListBucketResult>`))
	})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: mux}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	stub.addr = "http://" + listener.Addr().String()
	return stub
}

// TestRunBackupUpload proves the whole subcommand against an HTTP S3 stub:
// the upload lands path-style at the custom endpoint, retention pruning
// runs, and the JSON outcome (url, sizeBytes) reaches the termination log
// in the compact shape the Job controller parses.
func TestRunBackupUpload(t *testing.T) {
	stub := newUploadStub(t)
	t.Setenv("AWS_ACCESS_KEY_ID", "TESTKEY")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "TESTSECRET")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")

	dir := t.TempDir()
	snapshot := filepath.Join(dir, "snapshot.db")
	if err := os.WriteFile(snapshot, []byte("a tiny etcd snapshot"), 0o600); err != nil {
		t.Fatal(err)
	}
	termLog := filepath.Join(dir, "termination-log")

	err := runBackupUpload(context.Background(), []string{
		"--file=" + snapshot,
		"--bucket=backup-bucket",
		"--region=" + testUploadRegion,
		"--key=one/1712345678.db",
		"--kms-key-arn=arn:aws:kms:us-west-2:123456789012:key/abcd",
		"--endpoint=" + stub.addr,
		"--retention-prefix=one/",
		"--retention-count=2",
		"--termination-log=" + termLog,
	})
	if err != nil {
		t.Fatal(err)
	}
	if stub.putPath != "/backup-bucket/one/1712345678.db" {
		t.Errorf("PUT path = %q; want /backup-bucket/one/1712345678.db", stub.putPath)
	}
	if stub.listHits == 0 {
		t.Error("retention pruning never listed the bucket")
	}
	raw, err := os.ReadFile(termLog)
	if err != nil {
		t.Fatal(err)
	}
	var outcome awsbackup.UploadResult
	if err := json.Unmarshal(raw, &outcome); err != nil {
		t.Fatalf("termination log %q is not the JSON outcome: %v", string(raw), err)
	}
	if outcome.URL != "s3://backup-bucket/one/1712345678.db" {
		t.Errorf("outcome url = %q", outcome.URL)
	}
	if outcome.SizeBytes != int64(len("a tiny etcd snapshot")) {
		t.Errorf("outcome sizeBytes = %d", outcome.SizeBytes)
	}
	if !strings.Contains(string(raw), `"url":"s3://backup-bucket/one/1712345678.db"`) {
		t.Errorf("termination log %q is not the compact outcome JSON", string(raw))
	}
}

// TestRunBackupUploadFailureWritesTerminationLog proves a failed upload
// leaves its error in the termination log: the operator surfaces the
// cause in the BackupFailed condition without reading pod logs.
func TestRunBackupUploadFailureWritesTerminationLog(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "TESTKEY")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "TESTSECRET")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")

	dir := t.TempDir()
	termLog := filepath.Join(dir, "termination-log")
	err := runUploadExpectError(t, dir, termLog)
	if err == nil {
		t.Fatal("upload against a closed endpoint should fail")
	}
	raw, readErr := os.ReadFile(termLog)
	if readErr != nil {
		t.Fatalf("the failed run wrote no termination log: %v", readErr)
	}
	if len(raw) == 0 {
		t.Error("the termination log is empty; it must carry the error message")
	}
}

// runUploadExpectError points the subcommand at a closed port: every dial
// fails, which is the simplest deterministic failure.
func runUploadExpectError(t *testing.T, dir, termLog string) error {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := "http://" + listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	snapshot := filepath.Join(dir, "snapshot.db")
	if err := os.WriteFile(snapshot, []byte("snapshot"), 0o600); err != nil {
		t.Fatal(err)
	}
	return runBackupUpload(context.Background(), []string{
		"--file=" + snapshot,
		"--bucket=backup-bucket",
		"--region=" + testUploadRegion,
		"--key=one/1712345678.db",
		"--endpoint=" + deadAddr,
		"--termination-log=" + termLog,
	})
}

func TestRunBackupUploadRequiresFlags(t *testing.T) {
	for _, args := range [][]string{
		{},
		{flagBucketArg, flagRegionArg, flagKeyArg},
		{flagFileArg, flagRegionArg, flagKeyArg},
		{flagFileArg, flagBucketArg, flagKeyArg},
		{flagFileArg, flagBucketArg, flagRegionArg},
	} {
		if err := runBackupUpload(context.Background(), args); err == nil {
			t.Errorf("runBackupUpload(%v) should reject the missing required flag", args)
		}
	}
}
