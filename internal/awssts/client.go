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

// Package awssts builds client-go clients for EKS data planes using AWS
// STS assume-role credentials (#18, ADR-0035): the operator's own AWS
// identity (IRSA on mgmt) assumes the data-plane administration role,
// DescribeCluster resolves the endpoint and CA, and every request
// carries a freshly presigned GetCallerIdentity bearer token (15-minute
// EKS token validity; presigning is a local SigV4 operation). The same
// assumed-role credentials also resolve the plane's registered subnets to
// availability zones (#8, ADR-0036): DescribeCluster lists the subnet IDs
// and ec2:DescribeSubnets maps them to zone names and physical zone IDs.
package awssts

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsv4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/eks"
	ekstypes "github.com/aws/aws-sdk-go-v2/service/eks/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"k8s.io/client-go/rest"
)

const (
	// tokenPrefix is the EKS bearer-token prefix (aws-iam-authenticator).
	tokenPrefix = "k8s-aws-v1."

	// clusterIDHeader carries the EKS cluster name inside the SigV4
	// signature. EKS rejects a token whose header is not signed.
	clusterIDHeader = "x-k8s-aws-id"

	// requestPresignParam is the X-Amz-Expires value. STS ignores it (the
	// presigned URL lives 15 minutes from x-amz-date regardless), but
	// authenticators 0.3.0 and older expect 0..60.
	requestPresignParam = 60

	// clusterInfoTTL bounds how long an endpoint/CA pair is trusted.
	// DescribeCluster is cached per cluster so four data planes cost four
	// calls per 15 minutes, not one per reconcile.
	clusterInfoTTL = 15 * time.Minute
)

// Config describes one EKS data plane.
type Config struct {
	// ClusterName is the EKS cluster name; DescribeCluster resolves its
	// endpoint and CA.
	ClusterName string
	// RoleARN is the data-plane administration role the operator assumes.
	// Empty uses the operator's own identity (single-account setups).
	RoleARN string
	// Region is the AWS region of ClusterName. The operator's
	// --aws-region flag supplies it when spec.sts.region is empty.
	Region string
	// ExternalID is the external ID the assumed role's trust policy may
	// require. Ignored unless RoleARN is set (parity with awsnlb).
	ExternalID string
	// QPS and Burst are the client-side rate limit of the plane's
	// Kubernetes client (the operator's --dataplane-qps/--dataplane-burst).
	// Zero keeps the client-go defaults (5 and 10). They do not select the
	// cluster, so no cache key uses them.
	QPS   float32
	Burst int
}

// eksAPI is the subset of *eks.Client used here, so tests stay offline.
type eksAPI interface {
	DescribeCluster(context.Context, *eks.DescribeClusterInput, ...func(*eks.Options)) (*eks.DescribeClusterOutput, error)
}

// ec2API is the subset of *ec2.Client used here (the subnet -> zone
// lookup); the dp-admin role needs ec2:DescribeSubnets for it.
type ec2API interface {
	DescribeSubnets(context.Context, *ec2.DescribeSubnetsInput, ...func(*ec2.Options)) (*ec2.DescribeSubnetsOutput, error)
}

// Zone is one availability zone a data plane's registered subnets reach:
// ID is the physical zone identity (for example use2-az1, stable across
// AWS accounts), Name the account-local label form (for example
// us-east-2a, the value of topology.kubernetes.io/zone), Subnets the
// plane's subnet IDs in the zone.
type Zone struct {
	ID      string
	Name    string
	Subnets []string
}

// presignAPI is the subset of *sts.PresignClient used here.
type presignAPI interface {
	PresignGetCallerIdentity(context.Context, *sts.GetCallerIdentityInput, ...func(*sts.PresignOptions)) (*awsv4.PresignedHTTPRequest, error)
}

// RestConfig returns a *rest.Config for the data plane's Kubernetes API.
// The AWS credential chain is loaded from the default chain (IRSA in
// cluster, environment or shared profile outside), and the assumed-role
// provider refreshes session credentials itself.
func RestConfig(ctx context.Context, cfg Config) (*rest.Config, error) {
	if cfg.ClusterName == "" {
		return nil, fmt.Errorf("awssts: cluster name is required")
	}
	if cfg.Region == "" {
		return nil, fmt.Errorf("awssts: region is required for cluster %s", cfg.ClusterName)
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(cfg.Region))
	if err != nil {
		return nil, fmt.Errorf("awssts: loading AWS config for region %s: %w", cfg.Region, err)
	}
	awsCfg.Credentials = credentialsFor(awsCfg, cfg)
	return newBuilder(awsCfg, cfg).restConfig(ctx)
}

// credentialsFor mirrors awsnlb: no RoleARN keeps the default chain
// (IRSA in cluster); an ARN makes that chain the source and assumes the
// data-plane administration role, optionally guarded by an ExternalID.
func credentialsFor(awsCfg aws.Config, cfg Config) aws.CredentialsProvider {
	if cfg.RoleARN == "" {
		return awsCfg.Credentials
	}
	provider := stscreds.NewAssumeRoleProvider(sts.NewFromConfig(awsCfg), cfg.RoleARN, assumeRoleOptions(cfg))
	return aws.NewCredentialsCache(provider)
}

// assumeRoleOptions configures the assume-role provider. The token
// provider is only consulted when the role's trust policy requires MFA.
func assumeRoleOptions(cfg Config) func(*stscreds.AssumeRoleOptions) {
	return func(o *stscreds.AssumeRoleOptions) {
		o.TokenProvider = stderrTokenProvider
		if cfg.ExternalID != "" {
			o.ExternalID = aws.String(cfg.ExternalID)
		}
	}
}

// stderrTokenProvider mirrors stscreds.StdinTokenProvider but writes its
// prompt to stderr, so an MFA prompt never corrupts structured logs on
// stdout. It is only reached when the assumed role requires MFA.
func stderrTokenProvider() (string, error) {
	fmt.Fprint(os.Stderr, "Assume role MFA token code: ")
	var v string
	_, err := fmt.Scanln(&v)
	return v, err
}

// builder holds one data plane's AWS clients. The seams (describe,
// presign, subnets, resolvers) let tests run entirely offline.
type builder struct {
	cfg      Config
	describe eksAPI
	presign  presignAPI
	subnets  ec2API
	resolver *clusterResolver
	zones    *zoneResolver
}

// defaultResolver caches endpoint/CA pairs across RestConfig calls;
// defaultZones caches the subnet -> zone lookup on the same TTL.
var (
	defaultResolver = newClusterResolver(clusterInfoTTL, time.Now)
	defaultZones    = newZoneResolver(clusterInfoTTL, time.Now)
)

func newBuilder(awsCfg aws.Config, cfg Config) *builder {
	return &builder{
		cfg:      cfg,
		describe: eks.NewFromConfig(awsCfg),
		presign:  sts.NewPresignClient(sts.NewFromConfig(awsCfg)),
		subnets:  ec2.NewFromConfig(awsCfg),
		resolver: defaultResolver,
		zones:    defaultZones,
	}
}

// ResolveZones returns the availability zones the data plane's registered
// subnets reach, sorted by zone ID (#8, ADR-0036). EKS DescribeCluster
// lists the subnet IDs (resourcesVpcConfig.subnetIds; Auto Mode
// computeConfig carries none) and ec2:DescribeSubnets resolves each to its
// zone name and physical zone ID, both on the assumed-role credentials the
// client build already uses. Results are cached with the endpoint TTL. A
// plane that reports no subnets has no zones: empty, not an error.
func ResolveZones(ctx context.Context, cfg Config) ([]Zone, error) {
	if cfg.ClusterName == "" {
		return nil, fmt.Errorf("awssts: cluster name is required")
	}
	if cfg.Region == "" {
		return nil, fmt.Errorf("awssts: region is required for cluster %s", cfg.ClusterName)
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(cfg.Region))
	if err != nil {
		return nil, fmt.Errorf("awssts: loading AWS config for region %s: %w", cfg.Region, err)
	}
	awsCfg.Credentials = credentialsFor(awsCfg, cfg)
	return newBuilder(awsCfg, cfg).resolveZones(ctx)
}

// resolveZones maps the cluster's registered subnets to availability
// zones (name + physical ID) with one DescribeSubnets call, grouping the
// subnets of a zone into one entry. The DescribeCluster result is shared
// with the endpoint resolution (same cache entry); the zone lookup is
// cached under the key plus the subnet set, so a changed subnet list
// misses and a stable one costs nothing between TTLs. The dp-admin role
// needs ec2:DescribeSubnets in addition to eks:DescribeCluster (#8,
// ADR-0036).
func (b *builder) resolveZones(ctx context.Context) ([]Zone, error) {
	info, err := b.resolver.resolve(ctx, b.clusterKey(), b.describeCluster)
	if err != nil {
		return nil, err
	}
	if len(info.subnetIDs) == 0 {
		return nil, nil
	}
	key := b.clusterKey() + "|" + strings.Join(info.subnetIDs, ",")
	return b.zones.resolve(ctx, key, func(ctx context.Context) ([]Zone, error) {
		return b.describeZones(ctx, info.subnetIDs)
	})
}

// describeZones groups the subnets by zone, sorted by zone ID.
func (b *builder) describeZones(ctx context.Context, subnetIDs []string) ([]Zone, error) {
	out, err := b.subnets.DescribeSubnets(ctx, &ec2.DescribeSubnetsInput{SubnetIds: subnetIDs})
	if err != nil {
		return nil, fmt.Errorf("describing subnets of EKS cluster %s: %w", b.cfg.ClusterName, err)
	}
	byID := map[string]*Zone{}
	for _, sn := range out.Subnets {
		id, name := aws.ToString(sn.AvailabilityZoneId), aws.ToString(sn.AvailabilityZone)
		if id == "" || name == "" {
			return nil, fmt.Errorf("subnet %s of EKS cluster %s reports no availability zone", aws.ToString(sn.SubnetId), b.cfg.ClusterName)
		}
		z, ok := byID[id]
		if !ok {
			z = &Zone{ID: id, Name: name}
			byID[id] = z
		}
		z.Subnets = append(z.Subnets, aws.ToString(sn.SubnetId))
	}
	zones := make([]Zone, 0, len(byID))
	for _, z := range byID {
		slices.Sort(z.Subnets)
		zones = append(zones, *z)
	}
	slices.SortFunc(zones, func(a, b Zone) int { return strings.Compare(a.ID, b.ID) })
	return zones, nil
}

// restConfig resolves the cluster endpoint and CA, then wraps the
// transport so every request carries a fresh EKS bearer token.
func (b *builder) restConfig(ctx context.Context) (*rest.Config, error) {
	info, err := b.resolver.resolve(ctx, b.clusterKey(), b.describeCluster)
	if err != nil {
		return nil, err
	}
	return &rest.Config{
		Host:            info.endpoint,
		QPS:             b.cfg.QPS,
		Burst:           b.cfg.Burst,
		TLSClientConfig: rest.TLSClientConfig{CAData: info.caData},
		WrapTransport: func(base http.RoundTripper) http.RoundTripper {
			return &roundTripper{base: base, token: b.token}
		},
	}, nil
}

// clusterKey scopes the cache by region and name: two accounts can host
// same-named clusters in different regions.
func (b *builder) clusterKey() string {
	return b.cfg.Region + "/" + b.cfg.ClusterName
}

// describeCluster resolves the API endpoint and CA with the assumed
// credentials. The dp-admin role needs only eks:DescribeCluster on this
// cluster; Kubernetes permission comes from the access entry, not IAM.
func (b *builder) describeCluster(ctx context.Context) (clusterInfo, error) {
	out, err := b.describe.DescribeCluster(ctx, &eks.DescribeClusterInput{Name: aws.String(b.cfg.ClusterName)})
	if err != nil {
		return clusterInfo{}, fmt.Errorf("describing EKS cluster %s: %w", b.cfg.ClusterName, err)
	}
	if out.Cluster == nil {
		return clusterInfo{}, fmt.Errorf("describing EKS cluster %s returned no cluster", b.cfg.ClusterName)
	}
	endpoint := aws.ToString(out.Cluster.Endpoint)
	encodedCA := aws.ToString(out.Cluster.CertificateAuthority.Data)
	if endpoint == "" || encodedCA == "" {
		return clusterInfo{}, fmt.Errorf("EKS cluster %s has no endpoint or certificate authority", b.cfg.ClusterName)
	}
	caData, err := base64.StdEncoding.DecodeString(encodedCA)
	if err != nil {
		return clusterInfo{}, fmt.Errorf("decoding the certificate authority of EKS cluster %s: %w", b.cfg.ClusterName, err)
	}
	return clusterInfo{endpoint: endpoint, caData: caData, subnetIDs: subnetIDs(out.Cluster)}, nil
}

// subnetIDs returns the subnets registered with the cluster, sorted (the
// zone cache key must not depend on AWS's list order). The EKS Auto Mode
// computeConfig carries no subnets; resourcesVpcConfig is the field.
func subnetIDs(c *ekstypes.Cluster) []string {
	if c.ResourcesVpcConfig == nil {
		return nil
	}
	ids := slices.Clone(c.ResourcesVpcConfig.SubnetIds)
	slices.Sort(ids)
	return ids
}

// token mints an EKS bearer token: a presigned STS GetCallerIdentity
// request with the cluster name inside the signature, base64url-encoded
// behind the k8s-aws-v1. prefix. Token construction matches
// aws-iam-authenticator v0.7.24, pkg/token/token.go, GetWithSTS.
//
// Minting is a local SigV4 operation, so a token per request costs
// nothing and never goes stale; the URL is valid for 15 minutes from its
// x-amz-date.
func (b *builder) token(ctx context.Context) (string, error) {
	presigned, err := b.presign.PresignGetCallerIdentity(ctx, &sts.GetCallerIdentityInput{},
		func(o *sts.PresignOptions) {
			o.ClientOptions = append(o.ClientOptions, func(so *sts.Options) {
				so.APIOptions = append(so.APIOptions,
					smithyhttp.SetHeaderValue(clusterIDHeader, b.cfg.ClusterName),
					smithyhttp.SetHeaderValue("X-Amz-Expires", strconv.Itoa(requestPresignParam)))
			})
		})
	if err != nil {
		return "", fmt.Errorf("presigning STS GetCallerIdentity for EKS cluster %s: %w", b.cfg.ClusterName, err)
	}
	return tokenPrefix + base64.RawURLEncoding.EncodeToString([]byte(presigned.URL)), nil
}

// roundTripper attaches a freshly minted bearer token to every request.
// It clones the request rather than mutating the caller's, and mints per
// attempt so a retry never reuses an expired token.
type roundTripper struct {
	base  http.RoundTripper
	token func(context.Context) (string, error)
}

func (rt *roundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	token, err := rt.token(req.Context())
	if err != nil {
		return nil, err
	}
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", "Bearer "+token)
	return rt.base.RoundTrip(req)
}

// clusterInfo is a data plane's resolved API endpoint, CA and registered
// subnets (the zone lookup's input).
type clusterInfo struct {
	endpoint  string
	caData    []byte
	subnetIDs []string
}

type clusterEntry struct {
	info      clusterInfo
	fetchedAt time.Time
}

// clusterResolver caches endpoint/CA pairs for clusterInfoTTL. An entry
// that ages out is re-resolved on the next client build, so an endpoint
// change self-heals within the TTL.
type clusterResolver struct {
	mu      sync.Mutex
	ttl     time.Duration
	now     func() time.Time
	entries map[string]clusterEntry
}

func newClusterResolver(ttl time.Duration, now func() time.Time) *clusterResolver {
	return &clusterResolver{ttl: ttl, now: now, entries: map[string]clusterEntry{}}
}

func (r *clusterResolver) resolve(ctx context.Context, key string, fetch func(context.Context) (clusterInfo, error)) (clusterInfo, error) {
	r.mu.Lock()
	if e, ok := r.entries[key]; ok && r.now().Sub(e.fetchedAt) < r.ttl {
		r.mu.Unlock()
		return e.info, nil
	}
	r.mu.Unlock()

	info, err := fetch(ctx)
	if err != nil {
		return clusterInfo{}, err
	}
	r.mu.Lock()
	r.entries[key] = clusterEntry{info: info, fetchedAt: r.now()}
	r.mu.Unlock()
	return info, nil
}

type zoneEntry struct {
	zones     []Zone
	fetchedAt time.Time
}

// zoneResolver caches subnet -> zone lookups for the same TTL as the
// endpoint cache. A plane's zones change only when its subnets do, which
// moves the cache key; the TTL bounds how long a stale lookup is trusted.
type zoneResolver struct {
	mu      sync.Mutex
	ttl     time.Duration
	now     func() time.Time
	entries map[string]zoneEntry
}

func newZoneResolver(ttl time.Duration, now func() time.Time) *zoneResolver {
	return &zoneResolver{ttl: ttl, now: now, entries: map[string]zoneEntry{}}
}

func (r *zoneResolver) resolve(ctx context.Context, key string, fetch func(context.Context) ([]Zone, error)) ([]Zone, error) {
	r.mu.Lock()
	if e, ok := r.entries[key]; ok && r.now().Sub(e.fetchedAt) < r.ttl {
		r.mu.Unlock()
		return slices.Clone(e.zones), nil
	}
	r.mu.Unlock()

	zones, err := fetch(ctx)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	r.entries[key] = zoneEntry{zones: zones, fetchedAt: r.now()}
	r.mu.Unlock()
	return slices.Clone(zones), nil
}
