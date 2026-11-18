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
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/aws-sdk-go-v2/service/eks"
	ekstypes "github.com/aws/aws-sdk-go-v2/service/eks/types"
)

const testRegion = "us-east-2"

// testAWSConfig is a static, offline SigV4 identity: presigning is a local
// operation, so no request ever leaves the process.
func testAWSConfig() aws.Config {
	return aws.Config{
		Region:      testRegion,
		Credentials: credentials.NewStaticCredentialsProvider("AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", ""),
	}
}

// fakeEKS stands in for the EKS API so DescribeCluster never touches the
// network.
type fakeEKS struct {
	endpoint string
	ca       string
	subnets  []string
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
		ResourcesVpcConfig:   &ekstypes.VpcConfigResponse{SubnetIds: f.subnets},
	}}, nil
}

// fakeEC2 stands in for ec2:DescribeSubnets: subnet ID -> (zone name, zone ID).
type fakeEC2 struct {
	subnets map[string][2]string
	err     error
	calls   int
	asked   [][]string
}

func (f *fakeEC2) DescribeSubnets(_ context.Context, in *ec2.DescribeSubnetsInput,
	_ ...func(*ec2.Options)) (*ec2.DescribeSubnetsOutput, error) {
	f.calls++
	f.asked = append(f.asked, in.SubnetIds)
	if f.err != nil {
		return nil, f.err
	}
	out := &ec2.DescribeSubnetsOutput{}
	for _, id := range in.SubnetIds {
		z, ok := f.subnets[id]
		if !ok {
			continue
		}
		out.Subnets = append(out.Subnets, ec2types.Subnet{
			SubnetId: aws.String(id), AvailabilityZone: aws.String(z[0]), AvailabilityZoneId: aws.String(z[1]),
		})
	}
	return out, nil
}

func testBuilder(t *testing.T, describe eksAPI) *builder {
	t.Helper()
	b := newBuilder(testAWSConfig(), Config{ClusterName: "eqo-dp1", Region: testRegion})
	b.describe = describe
	b.resolver = newClusterResolver(clusterInfoTTL, time.Now)
	b.zones = newZoneResolver(clusterInfoTTL, time.Now)
	b.subnets = &fakeEC2{}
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
	if string(cfg.CAData) != string(caPEM) {
		t.Errorf("CAData = %q, want the decoded CA %q", cfg.CAData, caPEM)
	}
	if cfg.Insecure {
		t.Error("TLS must never be insecure")
	}
	if cfg.WrapTransport == nil {
		t.Fatal("WrapTransport is nil: requests would carry no Authorization header")
	}
	if fake.calls != 1 {
		t.Errorf("DescribeCluster calls = %d, want 1", fake.calls)
	}
}

// The client-go defaults (QPS 5, burst 10) are one worker's fan-out across a
// plane; the operator's --dataplane-qps/--dataplane-burst ride on the Config.
func TestRestConfigClientRateLimit(t *testing.T) {
	fake := &fakeEKS{endpoint: "https://limits.eks.amazonaws.com", ca: base64.StdEncoding.EncodeToString([]byte("ca"))}

	b := testBuilder(t, fake)
	b.cfg.QPS, b.cfg.Burst = 50, 100
	cfg, err := b.restConfig(context.Background())
	if err != nil {
		t.Fatalf("restConfig() error: %v", err)
	}
	if cfg.QPS != 50 || cfg.Burst != 100 {
		t.Errorf("QPS/Burst = %v/%d, want 50/100", cfg.QPS, cfg.Burst)
	}

	unset, err := testBuilder(t, fake).restConfig(context.Background())
	if err != nil {
		t.Fatalf("restConfig() error: %v", err)
	}
	if unset.QPS != 0 || unset.Burst != 0 {
		t.Errorf("an unset limit must leave the client-go defaults, got QPS/Burst %v/%d", unset.QPS, unset.Burst)
	}
}

func TestDescribeClusterCached(t *testing.T) {
	now := time.Date(2026, 11, 11, 12, 0, 0, 0, time.UTC)
	fake := &fakeEKS{endpoint: "https://abc.eks.amazonaws.com", ca: base64.StdEncoding.EncodeToString([]byte("ca"))}
	b := testBuilder(t, fake)
	b.resolver = newClusterResolver(clusterInfoTTL, func() time.Time { return now })

	for i := range 2 {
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

// Zone fixtures: the us-east-2 zones as ec2:DescribeSubnets reports them.
const (
	zoneAName = "us-east-2a"
	zoneBName = "us-east-2b"
	zoneCName = "us-east-2c"
	zoneAID   = "use2-az1"
	zoneBID   = "use2-az2"
	zoneCID   = "use2-az3"

	subnetA1 = "subnet-zone-a1"
	subnetA2 = "subnet-zone-a2"
	subnetB  = "subnet-zone-b"
	subnetC  = "subnet-zone-c"
)

// zonedBuilder is a builder over a plane with four subnets in three zones
// (two in use2-az1), deliberately listed out of order.
func zonedBuilder(t *testing.T) (*builder, *fakeEKS, *fakeEC2) {
	t.Helper()
	eksFake := &fakeEKS{
		endpoint: "https://abc.eks.amazonaws.com",
		ca:       base64.StdEncoding.EncodeToString([]byte("ca")),
		subnets:  []string{subnetC, subnetA2, subnetB, subnetA1},
	}
	ec2Fake := &fakeEC2{subnets: map[string][2]string{
		subnetA1: {zoneAName, zoneAID},
		subnetA2: {zoneAName, zoneAID},
		subnetB:  {zoneBName, zoneBID},
		subnetC:  {zoneCName, zoneCID},
	}}
	b := testBuilder(t, eksFake)
	b.subnets = ec2Fake
	return b, eksFake, ec2Fake
}

func TestResolveZonesGroupsBySubnetAndSortsByID(t *testing.T) {
	b, _, _ := zonedBuilder(t)

	zones, err := b.resolveZones(context.Background())
	if err != nil {
		t.Fatalf("resolveZones() error: %v", err)
	}
	want := []Zone{
		{ID: zoneAID, Name: zoneAName, Subnets: []string{subnetA1, subnetA2}},
		{ID: zoneBID, Name: zoneBName, Subnets: []string{subnetB}},
		{ID: zoneCID, Name: zoneCName, Subnets: []string{subnetC}},
	}
	if !reflect.DeepEqual(zones, want) {
		t.Errorf("zones = %+v, want %+v", zones, want)
	}
}

func TestResolveZonesAsksForTheClustersSubnets(t *testing.T) {
	b, _, ec2Fake := zonedBuilder(t)
	if _, err := b.resolveZones(context.Background()); err != nil {
		t.Fatalf("resolveZones() error: %v", err)
	}
	want := []string{subnetA1, subnetA2, subnetB, subnetC}
	if len(ec2Fake.asked) != 1 || !reflect.DeepEqual(ec2Fake.asked[0], want) {
		t.Errorf("DescribeSubnets asked for %v, want one call for %v", ec2Fake.asked, want)
	}
}

func TestResolveZonesNoSubnetsIsEmptyNotAnError(t *testing.T) {
	b, eksFake, ec2Fake := zonedBuilder(t)
	eksFake.subnets = nil

	zones, err := b.resolveZones(context.Background())
	if err != nil {
		t.Fatalf("resolveZones() error: %v, want none for a plane without subnets", err)
	}
	if len(zones) != 0 {
		t.Errorf("zones = %+v, want none", zones)
	}
	if ec2Fake.calls != 0 {
		t.Errorf("DescribeSubnets calls = %d, want 0 with nothing to look up", ec2Fake.calls)
	}
}

func TestResolveZonesCachedForTheTTL(t *testing.T) {
	const ttl = 5 * time.Minute
	now := time.Date(2026, 11, 11, 12, 0, 0, 0, time.UTC)
	b, eksFake, ec2Fake := zonedBuilder(t)
	b.resolver = newClusterResolver(ttl, func() time.Time { return now })
	b.zones = newZoneResolver(ttl, func() time.Time { return now })

	for i := range 2 {
		if _, err := b.resolveZones(context.Background()); err != nil {
			t.Fatalf("resolveZones() call %d error: %v", i+1, err)
		}
	}
	if eksFake.calls != 1 || ec2Fake.calls != 1 {
		t.Fatalf("calls within the TTL: describe=%d subnets=%d, want 1 and 1", eksFake.calls, ec2Fake.calls)
	}

	now = now.Add(ttl + time.Second)
	if _, err := b.resolveZones(context.Background()); err != nil {
		t.Fatalf("resolveZones() after TTL error: %v", err)
	}
	if eksFake.calls != 2 || ec2Fake.calls != 2 {
		t.Fatalf("calls after the TTL: describe=%d subnets=%d, want 2 and 2", eksFake.calls, ec2Fake.calls)
	}
}

func TestResolveZonesSharesTheEndpointDescribe(t *testing.T) {
	b, eksFake, _ := zonedBuilder(t)
	if _, err := b.restConfig(context.Background()); err != nil {
		t.Fatalf("restConfig() error: %v", err)
	}
	if _, err := b.resolveZones(context.Background()); err != nil {
		t.Fatalf("resolveZones() error: %v", err)
	}
	if eksFake.calls != 1 {
		t.Errorf("DescribeCluster calls = %d, want 1: zones reuse the endpoint resolution", eksFake.calls)
	}
}

func TestResolveZonesReturnsACopy(t *testing.T) {
	b, _, _ := zonedBuilder(t)
	first, _ := b.resolveZones(context.Background())
	first[0].ID = "mutated"
	second, _ := b.resolveZones(context.Background())
	if second[0].ID != zoneAID {
		t.Errorf("cached zones were mutated through the returned slice: %+v", second)
	}
}

func TestResolveZonesErrors(t *testing.T) {
	t.Run("subnet lookup fails", func(t *testing.T) {
		b, _, ec2Fake := zonedBuilder(t)
		ec2Fake.err = errors.New("UnauthorizedOperation: not authorized to perform ec2:DescribeSubnets")
		_, err := b.resolveZones(context.Background())
		if err == nil || !strings.Contains(err.Error(), "ec2:DescribeSubnets") {
			t.Fatalf("resolveZones() error = %v, want the AWS error carried through", err)
		}
	})
	t.Run("cluster describe fails", func(t *testing.T) {
		b, eksFake, _ := zonedBuilder(t)
		eksFake.err = errors.New("AccessDenied")
		if _, err := b.resolveZones(context.Background()); err == nil {
			t.Fatal("resolveZones() succeeded though DescribeCluster failed")
		}
	})
	t.Run("a subnet without a zone ID", func(t *testing.T) {
		b, _, ec2Fake := zonedBuilder(t)
		ec2Fake.subnets[subnetB] = [2]string{zoneBName, ""}
		if _, err := b.resolveZones(context.Background()); err == nil {
			t.Fatal("resolveZones() accepted a subnet with no AvailabilityZoneId")
		}
	})
	t.Run("failures are not cached", func(t *testing.T) {
		b, _, ec2Fake := zonedBuilder(t)
		ec2Fake.err = errors.New("throttled")
		_, _ = b.resolveZones(context.Background())
		ec2Fake.err = nil
		zones, err := b.resolveZones(context.Background())
		if err != nil || len(zones) != 3 {
			t.Fatalf("resolveZones() after recovery = %+v, %v; want 3 zones", zones, err)
		}
	})
}

func TestResolveZonesRejectsMissingFields(t *testing.T) {
	for name, cfg := range map[string]Config{
		"no cluster": {Region: "us-east-2"},
		"no region":  {ClusterName: "cluster-without-region"},
	} {
		if _, err := ResolveZones(context.Background(), cfg); err == nil {
			t.Errorf("%s: ResolveZones() succeeded, want a validation error", name)
		}
	}
}
