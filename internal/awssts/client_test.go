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
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/eks"
	ekstypes "github.com/aws/aws-sdk-go-v2/service/eks/types"
)

// testAWSConfig is a static, offline SigV4 identity: presigning is a local
// operation, so no request ever leaves the process.
func testAWSConfig() aws.Config {
	return aws.Config{
		Region:      "us-east-2",
		Credentials: credentials.NewStaticCredentialsProvider("AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", ""),
	}
}

// fakeEKS stands in for the EKS API so DescribeCluster never touches the
// network.
type fakeEKS struct {
	endpoint string
	ca       string
	err      error
	calls    int
}

func (f *fakeEKS) DescribeCluster(_ context.Context, _ *eks.DescribeClusterInput,
	_ ...func(*eks.Options)) (*eks.DescribeClusterOutput, error) {
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	return &eks.DescribeClusterOutput{Cluster: &ekstypes.Cluster{
		Endpoint:             aws.String(f.endpoint),
		CertificateAuthority: &ekstypes.Certificate{Data: aws.String(f.ca)},
	}}, nil
}

func testBuilder(t *testing.T, describe eksAPI) *builder {
	t.Helper()
	b := newBuilder(testAWSConfig(), Config{ClusterName: "eqo-dp1", Region: "us-east-2"})
	b.describe = describe
	b.resolver = newClusterResolver(clusterInfoTTL, time.Now)
	return b
}

func TestTokenPrefix(t *testing.T) {
	b := testBuilder(t, &fakeEKS{})

	token, err := b.token(context.Background())
	if err != nil {
		t.Fatalf("token() error: %v", err)
	}
	if !strings.HasPrefix(token, tokenPrefix) {
		t.Fatalf("token %q does not start with %q", token, tokenPrefix)
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(token, tokenPrefix))
	if err != nil {
		t.Fatalf("token body is not raw-url base64: %v", err)
	}
	u, err := url.Parse(string(raw))
	if err != nil {
		t.Fatalf("token body is not a URL: %v", err)
	}
	if got, want := u.Host, "sts.us-east-2.amazonaws.com"; got != want {
		t.Errorf("token host = %q, want %q", got, want)
	}
	q := u.Query()
	if got := q.Get("Action"); got != "GetCallerIdentity" {
		t.Errorf("Action = %q, want GetCallerIdentity", got)
	}
	// The cluster header must be part of the signature, not an unsigned
	// extra: EKS rejects a token whose X-K8s-Aws-Id is not signed.
	signed := strings.ToLower(q.Get("X-Amz-SignedHeaders"))
	if !strings.Contains(signed, clusterIDHeader) {
		t.Errorf("X-Amz-SignedHeaders = %q, wanted it to include %q", signed, clusterIDHeader)
	}
	if got := q.Get("X-Amz-Expires"); got != "60" {
		t.Errorf("X-Amz-Expires = %q, want 60 (aws-iam-authenticator legacy value)", got)
	}
}

// recordingTransport captures the requests the wrapped transport sees.
type recordingTransport struct {
	reqs []*http.Request
}

func (r *recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r.reqs = append(r.reqs, req)
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader("")),
		Request:    req,
	}, nil
}

func TestRoundTripperSetsAuthorization(t *testing.T) {
	base := &recordingTransport{}
	minted := 0
	rt := &roundTripper{
		base: base,
		token: func(context.Context) (string, error) {
			minted++
			return fmt.Sprintf("%stoken-%d", tokenPrefix, minted), nil
		},
	}

	for i := 1; i <= 2; i++ {
		if _, err := rt.RoundTrip(httptest.NewRequest(http.MethodGet, "https://example.test/api", nil)); err != nil {
			t.Fatalf("round trip %d error: %v", i, err)
		}
	}

	if minted != 2 {
		t.Fatalf("minted %d tokens, want 2 (a fresh token per request)", minted)
	}
	for i, req := range base.reqs {
		want := fmt.Sprintf("Bearer %stoken-%d", tokenPrefix, i+1)
		if got := req.Header.Get("Authorization"); got != want {
			t.Errorf("request %d Authorization = %q, want %q", i+1, got, want)
		}
	}
}

func TestRoundTripperTokenError(t *testing.T) {
	boom := errors.New("boom")
	rt := &roundTripper{
		base:  &recordingTransport{},
		token: func(context.Context) (string, error) { return "", boom },
	}
	if _, err := rt.RoundTrip(httptest.NewRequest(http.MethodGet, "https://example.test/api", nil)); !errors.Is(err, boom) {
		t.Fatalf("RoundTrip error = %v, want %v", err, boom)
	}
}

func TestRestConfigTLS(t *testing.T) {
	caPEM := []byte("-----BEGIN CERTIFICATE-----\ntest-ca\n-----END CERTIFICATE-----\n")
	const endpoint = "https://ABC123.gr7.us-east-2.eks.amazonaws.com"
	fake := &fakeEKS{endpoint: endpoint, ca: base64.StdEncoding.EncodeToString(caPEM)}
	b := testBuilder(t, fake)

	cfg, err := b.restConfig(context.Background())
	if err != nil {
		t.Fatalf("restConfig() error: %v", err)
	}
	if cfg.Host != endpoint {
		t.Errorf("Host = %q, want %q", cfg.Host, endpoint)
	}
	if string(cfg.TLSClientConfig.CAData) != string(caPEM) {
		t.Errorf("CAData = %q, want the decoded CA %q", cfg.TLSClientConfig.CAData, caPEM)
	}
	if cfg.TLSClientConfig.Insecure {
		t.Error("TLS must never be insecure")
	}
	if cfg.WrapTransport == nil {
		t.Fatal("WrapTransport is nil: requests would carry no Authorization header")
	}
	if fake.calls != 1 {
		t.Errorf("DescribeCluster calls = %d, want 1", fake.calls)
	}
}

func TestDescribeClusterCached(t *testing.T) {
	now := time.Date(2026, 11, 11, 12, 0, 0, 0, time.UTC)
	fake := &fakeEKS{endpoint: "https://abc.eks.amazonaws.com", ca: base64.StdEncoding.EncodeToString([]byte("ca"))}
	b := testBuilder(t, fake)
	b.resolver = newClusterResolver(clusterInfoTTL, func() time.Time { return now })

	for i := 0; i < 2; i++ {
		if _, err := b.restConfig(context.Background()); err != nil {
			t.Fatalf("restConfig() call %d error: %v", i+1, err)
		}
	}
	if fake.calls != 1 {
		t.Fatalf("DescribeCluster calls = %d within the TTL, want 1", fake.calls)
	}

	now = now.Add(clusterInfoTTL + time.Second)
	if _, err := b.restConfig(context.Background()); err != nil {
		t.Fatalf("restConfig() after TTL error: %v", err)
	}
	if fake.calls != 2 {
		t.Fatalf("DescribeCluster calls = %d after the TTL, want 2", fake.calls)
	}
}

func TestRestConfigRejectsMissingFields(t *testing.T) {
	for name, cfg := range map[string]Config{
		"no cluster": {Region: "us-east-2"},
		"no region":  {ClusterName: "eqo-dp1"},
	} {
		if _, err := RestConfig(context.Background(), cfg); err == nil {
			t.Errorf("%s: RestConfig() succeeded, want a validation error", name)
		}
	}
}
