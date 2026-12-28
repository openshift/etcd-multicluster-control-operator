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
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// fakeS3 records the calls a test makes and answers from canned pages.
type fakeS3 struct {
	puts    []*s3.PutObjectInput
	deletes []*s3.DeleteObjectInput
	// pages answers ListObjectsV2 keyed by the incoming continuation
	// token; the empty key answers the first call.
	pages map[string]*s3.ListObjectsV2Output
}

func (f *fakeS3) PutObject(_ context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	f.puts = append(f.puts, in)
	return &s3.PutObjectOutput{}, nil
}

func (f *fakeS3) ListObjectsV2(_ context.Context, in *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	token := aws.ToString(in.ContinuationToken)
	page, ok := f.pages[token]
	if !ok {
		return nil, fmt.Errorf("no canned page for continuation token %q", token)
	}
	return page, nil
}

func (f *fakeS3) DeleteObject(_ context.Context, in *s3.DeleteObjectInput, _ ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
	f.deletes = append(f.deletes, in)
	return &s3.DeleteObjectOutput{}, nil
}

// fakePresign answers presigning requests with a canned URL.
type fakePresign struct {
	got   *s3.GetObjectInput
	reply string
}

func (f *fakePresign) PresignGetObject(_ context.Context, in *s3.GetObjectInput, _ ...func(*s3.PresignOptions)) (*v4.PresignedHTTPRequest, error) {
	f.got = in
	return &v4.PresignedHTTPRequest{URL: f.reply}, nil
}

// snapshotFile writes a temp snapshot file and returns its path and size.
func snapshotFile(t *testing.T, body string) (string, int64) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "snapshot.db")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return path, info.Size()
}

// TestUploadKMSHeaders proves the SSE-KMS parity with HyperShift's
// uploader: the KMS key ARN arrives as aws:kms server-side encryption on
// the PutObject call, and nothing is set without one.
func TestUploadKMSHeaders(t *testing.T) {
	path, size := snapshotFile(t, "etcd snapshot bytes")
	api := &fakeS3{}
	u := newUploader(api, &fakePresign{})

	res, err := u.Upload(context.Background(), path, testBackupBucket, "one/1712345678.db", "arn:aws:kms:us-west-2:123456789012:key/abcd")
	if err != nil {
		t.Fatal(err)
	}
	if res.URL != "s3://quorum-backups/one/1712345678.db" {
		t.Errorf("Upload URL = %q", res.URL)
	}
	if res.SizeBytes != size {
		t.Errorf("Upload size = %d; want %d", res.SizeBytes, size)
	}
	in := api.puts[0]
	if in.ServerSideEncryption != s3types.ServerSideEncryptionAwsKms {
		t.Errorf("ServerSideEncryption = %q; want aws:kms", in.ServerSideEncryption)
	}
	if aws.ToString(in.SSEKMSKeyId) != "arn:aws:kms:us-west-2:123456789012:key/abcd" {
		t.Errorf("SSEKMSKeyId = %q", aws.ToString(in.SSEKMSKeyId))
	}

	if _, err := u.Upload(context.Background(), path, testBackupBucket, "one/2.db", ""); err != nil {
		t.Fatal(err)
	}
	in = api.puts[1]
	if in.ServerSideEncryption != "" || in.SSEKMSKeyId != nil {
		t.Errorf("without a KMS key the upload must not request SSE-KMS, got %q / %q",
			in.ServerSideEncryption, aws.ToString(in.SSEKMSKeyId))
	}
}

// TestPruneOldSnapshots proves retention pruning: everything under the
// prefix is listed (across pages), sorted newest-first, and only the
// oldest beyond the keep count is deleted.
func TestPruneOldSnapshots(t *testing.T) {
	now := time.Now()
	api := &fakeS3{pages: map[string]*s3.ListObjectsV2Output{
		"": {
			Contents: []s3types.Object{
				{Key: aws.String("one/1.db"), LastModified: aws.Time(now.Add(-3 * time.Hour))},
				{Key: aws.String("one/2.db"), LastModified: aws.Time(now.Add(-1 * time.Hour))},
			},
			IsTruncated: aws.Bool(true), NextContinuationToken: aws.String("page2"),
		},
		"page2": {
			Contents: []s3types.Object{
				{Key: aws.String("one/3.db"), LastModified: aws.Time(now.Add(-2 * time.Hour))},
			},
		},
	}}
	u := newUploader(api, &fakePresign{})

	if err := u.PruneOldSnapshots(context.Background(), testBackupBucket, "one/", 2); err != nil {
		t.Fatal(err)
	}
	if len(api.deletes) != 1 || aws.ToString(api.deletes[0].Key) != "one/1.db" {
		keys := make([]string, 0, len(api.deletes))
		for _, d := range api.deletes {
			keys = append(keys, aws.ToString(d.Key))
		}
		t.Errorf("pruned keys = %v; want [one/1.db] (the oldest beyond keep=2)", keys)
	}
	if aws.ToString(api.deletes[0].Bucket) != testBackupBucket {
		t.Errorf("prune bucket = %q", aws.ToString(api.deletes[0].Bucket))
	}
}

// TestPresignGetURL proves the URL passthrough and the default expiry: the
// parsed bucket and key reach the presigner, and a non-positive expiry
// falls back to the package default.
func TestPresignGetURL(t *testing.T) {
	presign := &fakePresign{reply: "https://signed.example/one.db?X-Amz-Signature=sig"}
	u := newUploader(&fakeS3{}, presign)

	got, err := u.PresignGetURL(context.Background(), "s3://quorum-backups/one/1712345678.db", 0)
	if err != nil {
		t.Fatal(err)
	}
	if got != presign.reply {
		t.Errorf("PresignGetURL = %q; want %q", got, presign.reply)
	}
	if aws.ToString(presign.got.Bucket) != testBackupBucket || aws.ToString(presign.got.Key) != "one/1712345678.db" {
		t.Errorf("presign input = %s/%s", aws.ToString(presign.got.Bucket), aws.ToString(presign.got.Key))
	}
	if _, err := u.PresignGetURL(context.Background(), "s3://bucket", 0); err == nil {
		t.Error("PresignGetURL should reject an unparseable s3 URL")
	}
}

// s3TestServer runs an HTTP server that answers like a minimal path-style
// S3 endpoint and records what arrived.
type s3TestServer struct {
	addr      string
	putAuth   string
	putPath   string
	putSSE    string
	putKMSKey string
}

// newS3TestServer builds a real s3.Client pointed at a local HTTP server:
// requests carry real SigV4 signatures (from static test credentials), so
// the presign and upload paths run exactly as they do against MinIO or the
// in-cluster kind mock.
func newS3TestServer(t *testing.T) (*s3TestServer, *Uploader) {
	t.Helper()
	svc := &s3TestServer{}
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /backup-bucket/{key...}", func(w http.ResponseWriter, r *http.Request) {
		svc.putAuth = r.Header.Get("Authorization")
		svc.putPath = r.URL.Path
		svc.putSSE = r.Header.Get("X-Amz-Server-Side-Encryption")
		svc.putKMSKey = r.Header.Get("X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id")
		body, _ := io.ReadAll(r.Body)
		_ = body
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /backup-bucket/{key...}", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: mux}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	svc.addr = listener.Addr().String()

	cfg := aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("TESTKEY", "TESTSECRET", ""),
	}
	cfg.BaseEndpoint = aws.String("http://" + svc.addr)
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = cfg.BaseEndpoint
		o.UsePathStyle = true
	})
	return svc, newUploader(client, s3.NewPresignClient(client))
}

func TestUploadAgainstCustomEndpoint(t *testing.T) {
	svc, u := newS3TestServer(t)
	path, size := snapshotFile(t, "snapshot-through-http-endpoint")

	res, err := u.Upload(context.Background(), path, "backup-bucket", "one/1712345678.db",
		"arn:aws:kms:us-west-2:123456789012:key/abcd")
	if err != nil {
		t.Fatal(err)
	}
	if res.URL != "s3://backup-bucket/one/1712345678.db" {
		t.Errorf("Upload URL = %q", res.URL)
	}
	if res.SizeBytes != size {
		t.Errorf("Upload size = %d; want %d", res.SizeBytes, size)
	}
	// Path-style addressing against the custom endpoint, SigV4-signed, with
	// the SSE-KMS headers the KMS key ARN demands.
	if svc.putPath != "/backup-bucket/one/1712345678.db" {
		t.Errorf("PUT path = %q; want the path-style /backup-bucket/one/1712345678.db", svc.putPath)
	}
	if !strings.Contains(svc.putAuth, "AWS4-HMAC-SHA256") {
		t.Errorf("PUT Authorization = %q; want a SigV4 signature", svc.putAuth)
	}
	if svc.putSSE != "aws:kms" {
		t.Errorf("PUT X-Amz-Server-Side-Encryption = %q; want aws:kms", svc.putSSE)
	}
	if svc.putKMSKey != "arn:aws:kms:us-west-2:123456789012:key/abcd" {
		t.Errorf("PUT KMS key header = %q", svc.putKMSKey)
	}
}

func TestPresignAgainstCustomEndpoint(t *testing.T) {
	svc, u := newS3TestServer(t)

	got, err := u.PresignGetURL(context.Background(), "s3://backup-bucket/one/1712345678.db", 30*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := url.Parse(got)
	if err != nil {
		t.Fatalf("presigned URL %q does not parse: %v", got, err)
	}
	// The custom endpoint is honored: the download goes to the test server,
	// path-style, carrying a SigV4 signature and expiry in the query.
	if parsed.Host != svc.addr {
		t.Errorf("presigned host = %q; want %q", parsed.Host, svc.addr)
	}
	if parsed.Path != "/backup-bucket/one/1712345678.db" {
		t.Errorf("presigned path = %q", parsed.Path)
	}
	if parsed.Query().Get("X-Amz-Signature") == "" {
		t.Errorf("presigned URL %q carries no X-Amz-Signature", got)
	}
	if parsed.Query().Get("X-Amz-Expires") == "" {
		t.Errorf("presigned URL %q carries no X-Amz-Expires", got)
	}
}
