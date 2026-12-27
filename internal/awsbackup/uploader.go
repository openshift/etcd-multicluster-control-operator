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
	"os"
	"slices"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
)

// DefaultPresignExpiry is the default lifetime of a presigned restore
// download URL: long enough for a member pod to download a multi-gigabyte
// snapshot, short enough that the URL is single-purpose.
const DefaultPresignExpiry = 30 * time.Minute

// s3API is the subset of *s3.Client this package calls. The interface
// keeps the unit tests offline and gives the IAM reflection test the exact
// method surface to hold against the policy template.
type s3API interface {
	PutObject(context.Context, *s3.PutObjectInput, ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	ListObjectsV2(context.Context, *s3.ListObjectsV2Input, ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
	DeleteObject(context.Context, *s3.DeleteObjectInput, ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
}

// s3PresignAPI is the subset of *s3.PresignClient this package calls.
// Presigning is a local SigV4 operation — no AWS call is made — so the
// IAM reflection test holds s3:GetObject instead of a method-named action.
type s3PresignAPI interface {
	PresignGetObject(context.Context, *s3.GetObjectInput, ...func(*s3.PresignOptions)) (*v4.PresignedHTTPRequest, error)
}

// Options configures one Uploader: the region every call is signed for,
// an optional custom S3 endpoint for S3-compatible stores (uploads and
// presigned URLs then use path-style addressing against it), and an
// optional credentials payload from a backup Secret — a bare IAM role ARN
// or a static AWS credentials file. When CredentialsData is empty the
// default chain resolves credentials (IRSA, the environment, a shared
// profile), which is what the backup Job's container environment provides.
type Options struct {
	Region string
	// Endpoint is a custom S3 endpoint URL (http:// or https://). Empty
	// means Amazon S3 itself.
	Endpoint string
	// CredentialsData is the optional raw payload of a backup Secret's
	// credentials key; see ParseCredentialsData.
	CredentialsData []byte
}

// Uploader uploads etcd snapshots to S3, prunes them under a retention
// count and presigns short-lived download URLs. It is safe for concurrent
// use: the SDK client is, and it holds no mutable state.
type Uploader struct {
	api     s3API
	presign s3PresignAPI
}

// NewUploader builds an Uploader from the default AWS config chain for
// opts's region: credentials come from opts's payload when set, else from
// the chain (IRSA on the management cluster, the environment a Job
// container sets, or a shared profile). A custom endpoint redirects every
// call and presigned URL to an S3-compatible store with path-style
// addressing, which is how the kind e2e mock and MinIO are exercised.
func NewUploader(ctx context.Context, opts Options) (*Uploader, error) {
	cfg, err := loadConfig(ctx, opts)
	if err != nil {
		return nil, err
	}
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		if opts.Endpoint != "" {
			o.BaseEndpoint = aws.String(opts.Endpoint)
			o.UsePathStyle = true
		}
	})
	return &Uploader{api: client, presign: s3.NewPresignClient(client)}, nil
}

// newUploader builds an Uploader over injected API surfaces, for tests.
func newUploader(api s3API, presign s3PresignAPI) *Uploader {
	return &Uploader{api: api, presign: presign}
}

// loadConfig resolves the AWS config for opts, applying the credentials
// payload on top of the default chain. The custom endpoint stays off the
// config: it is S3-only and NewUploader already carries it on the S3
// client's own options, where the presign client inherits it too.
func loadConfig(ctx context.Context, opts Options) (aws.Config, error) {
	cfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(opts.Region))
	if err != nil {
		return aws.Config{}, fmt.Errorf("loading AWS config for region %s: %w", opts.Region, err)
	}
	if len(opts.CredentialsData) > 0 {
		mode, roleARN, staticCreds, err := ParseCredentialsData(opts.CredentialsData)
		if err != nil {
			return aws.Config{}, err
		}
		provider, err := credentialsProviderFor(cfg, mode, roleARN, staticCreds)
		if err != nil {
			return aws.Config{}, err
		}
		cfg.Credentials = provider
	}
	return cfg, nil
}

// credentialsProviderFor resolves the credentials provider a payload
// selects: a bare IAM role ARN is assumed from the ambient chain's
// credentials (IRSA or whatever the environment provides), a static
// credentials file is parsed into a static provider.
func credentialsProviderFor(cfg aws.Config, mode, roleARN string, staticCreds []byte) (aws.CredentialsProvider, error) {
	switch mode {
	case CredModeRoleARN:
		provider := stscreds.NewAssumeRoleProvider(sts.NewFromConfig(cfg), roleARN)
		return aws.NewCredentialsCache(provider), nil
	case CredModeStaticFile:
		id, secret, sessionToken, err := ParseStaticCredentials(staticCreds)
		if err != nil {
			return nil, err
		}
		return credentials.NewStaticCredentialsProvider(id, secret, sessionToken), nil
	default:
		return nil, fmt.Errorf("unknown credential mode %q", mode)
	}
}

// UploadResult reports one completed upload: the s3:// URL written and the
// number of bytes uploaded.
type UploadResult struct {
	URL       string `json:"url"`
	SizeBytes int64  `json:"sizeBytes"`
}

// Upload streams the file at path to s3://bucket/key. When kmsKeyARN is
// not empty the object is stored server-side-encrypted with that KMS key
// (SSE-KMS: the exact HyperShift s3_uploader.go parity). It returns the
// s3:// URL and the uploaded size.
func (u *Uploader) Upload(ctx context.Context, path, bucket, key, kmsKeyARN string) (UploadResult, error) {
	f, err := os.Open(path)
	if err != nil {
		return UploadResult{}, fmt.Errorf("opening snapshot file %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return UploadResult{}, fmt.Errorf("reading snapshot file %s: %w", path, err)
	}
	input := &s3.PutObjectInput{
		Bucket:        aws.String(bucket),
		Key:           aws.String(key),
		Body:          f,
		ContentLength: aws.Int64(info.Size()),
	}
	if kmsKeyARN != "" {
		input.ServerSideEncryption = s3types.ServerSideEncryptionAwsKms
		input.SSEKMSKeyId = aws.String(kmsKeyARN)
	}
	if _, err := u.api.PutObject(ctx, input); err != nil {
		return UploadResult{}, fmt.Errorf("uploading %s to s3://%s/%s: %w", path, bucket, key, err)
	}
	return UploadResult{URL: "s3://" + bucket + "/" + key, SizeBytes: info.Size()}, nil
}

// PruneOldSnapshots deletes the oldest snapshots under prefix until only
// keep remain, newest-first by S3 last-modified time. Only keys under the
// given prefix are listed or deleted, so two quorums sharing a bucket —
// each with its own prefix — never prune each other.
func (u *Uploader) PruneOldSnapshots(ctx context.Context, bucket, prefix string, keep int) error {
	type snapshot struct {
		key      string
		modified time.Time
	}
	var found []snapshot
	var token *string
	for {
		out, err := u.api.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket:            aws.String(bucket),
			Prefix:            aws.String(prefix),
			ContinuationToken: token,
		})
		if err != nil {
			return fmt.Errorf("listing s3://%s/%s: %w", bucket, prefix, err)
		}
		for _, o := range out.Contents {
			if o.Key == nil || o.LastModified == nil {
				continue
			}
			found = append(found, snapshot{key: *o.Key, modified: *o.LastModified})
		}
		if !aws.ToBool(out.IsTruncated) {
			break
		}
		token = out.NextContinuationToken
	}
	// Newest first: the entries beyond the first `keep` are the oldest and
	// go. The stable sort keeps AWS's listing order among equal timestamps.
	slices.SortStableFunc(found, func(a, b snapshot) int { return b.modified.Compare(a.modified) })
	if len(found) > keep {
		for _, s := range found[keep:] {
			if _, err := u.api.DeleteObject(ctx, &s3.DeleteObjectInput{
				Bucket: aws.String(bucket),
				Key:    aws.String(s.key),
			}); err != nil {
				return fmt.Errorf("pruning s3://%s/%s: %w", bucket, s.key, err)
			}
		}
	}
	return nil
}

// PresignGetURL mints a SigV4 presigned HTTPS GET URL for the s3:// URL's
// object, valid for expiry (DefaultPresignExpiry when non-positive). The
// signature is minted here, on the management cluster: the data plane
// downloads the snapshot with the URL alone and never sees a credential.
//
// The returned URL carries the SigV4 signature in its query string — never
// log it, never persist it, and never put it in an event or condition
// message.
func (u *Uploader) PresignGetURL(ctx context.Context, s3URL string, expiry time.Duration) (string, error) {
	if expiry <= 0 {
		expiry = DefaultPresignExpiry
	}
	bucket, key, err := ParseS3URL(s3URL)
	if err != nil {
		return "", err
	}
	req, err := u.presign.PresignGetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	}, func(o *s3.PresignOptions) {
		o.Expires = expiry
	})
	if err != nil {
		return "", fmt.Errorf("presigning %s: %w", s3URL, err)
	}
	return req.URL, nil
}
