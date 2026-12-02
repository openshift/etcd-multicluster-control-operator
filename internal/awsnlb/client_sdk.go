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

package awsnlb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	elbv2 "github.com/aws/aws-sdk-go-v2/service/elasticloadbalancingv2"
	elbv2types "github.com/aws/aws-sdk-go-v2/service/elasticloadbalancingv2/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
)

const (
	// The fastest health checks an NLB allows (ADR-0029 floor): TCP every
	// 5s, timeout 2s, 2 failures to unhealthy, 2 successes to healthy,
	// against each target's registered port (traffic-port).
	healthCheckIntervalSeconds = 5
	healthCheckTimeoutSeconds  = 2
	healthyThresholdCount      = 2
	unhealthyThresholdCount    = 2

	// deregistrationDelaySeconds is 0 so a retarget takes effect at once
	// (ADR-0029 floor). Connection termination makes the last connections
	// fail fast instead of draining.
	deregistrationDelaySeconds = "0"

	// deleteTargetGroupAttempts and deleteTargetGroupInterval mirror
	// harness/aws/nlb.sh: 6 attempts ten seconds apart while AWS still
	// reports the target group in use.
	deleteTargetGroupAttempts = 6
	deleteTargetGroupInterval = 10 * time.Second

	// describeTagsBatch is the most resource ARNs one DescribeTags call
	// accepts.
	describeTagsBatch = 20

	// retryMaxAttempts bounds the SDK's adaptive retries of a throttled or
	// transient ELB call (#37). Each retry spends a token of the account-wide
	// ELB API bucket, so the bound is deliberately finite.
	retryMaxAttempts = 6

	// crossZoneAttribute is the load-balancer attribute each pool NLB sets.
	crossZoneAttribute = "load_balancing.cross_zone.enabled"
	// trafficPort makes each target's health check use its registered port.
	trafficPort = "traffic-port"
)

// elbv2API is the subset of *elbv2.Client used here. Testing the request
// construction against this interface keeps the unit tests offline.
type elbv2API interface {
	DescribeLoadBalancers(context.Context, *elbv2.DescribeLoadBalancersInput, ...func(*elbv2.Options)) (*elbv2.DescribeLoadBalancersOutput, error)
	CreateLoadBalancer(context.Context, *elbv2.CreateLoadBalancerInput, ...func(*elbv2.Options)) (*elbv2.CreateLoadBalancerOutput, error)
	DescribeLoadBalancerAttributes(context.Context, *elbv2.DescribeLoadBalancerAttributesInput, ...func(*elbv2.Options)) (*elbv2.DescribeLoadBalancerAttributesOutput, error)
	ModifyLoadBalancerAttributes(context.Context, *elbv2.ModifyLoadBalancerAttributesInput, ...func(*elbv2.Options)) (*elbv2.ModifyLoadBalancerAttributesOutput, error)
	DescribeTargetGroups(context.Context, *elbv2.DescribeTargetGroupsInput, ...func(*elbv2.Options)) (*elbv2.DescribeTargetGroupsOutput, error)
	CreateTargetGroup(context.Context, *elbv2.CreateTargetGroupInput, ...func(*elbv2.Options)) (*elbv2.CreateTargetGroupOutput, error)
	ModifyTargetGroup(context.Context, *elbv2.ModifyTargetGroupInput, ...func(*elbv2.Options)) (*elbv2.ModifyTargetGroupOutput, error)
	DescribeTargetGroupAttributes(context.Context, *elbv2.DescribeTargetGroupAttributesInput, ...func(*elbv2.Options)) (*elbv2.DescribeTargetGroupAttributesOutput, error)
	ModifyTargetGroupAttributes(context.Context, *elbv2.ModifyTargetGroupAttributesInput, ...func(*elbv2.Options)) (*elbv2.ModifyTargetGroupAttributesOutput, error)
	DescribeListeners(context.Context, *elbv2.DescribeListenersInput, ...func(*elbv2.Options)) (*elbv2.DescribeListenersOutput, error)
	CreateListener(context.Context, *elbv2.CreateListenerInput, ...func(*elbv2.Options)) (*elbv2.CreateListenerOutput, error)
	DescribeTags(context.Context, *elbv2.DescribeTagsInput, ...func(*elbv2.Options)) (*elbv2.DescribeTagsOutput, error)
	DeleteListener(context.Context, *elbv2.DeleteListenerInput, ...func(*elbv2.Options)) (*elbv2.DeleteListenerOutput, error)
	DeleteTargetGroup(context.Context, *elbv2.DeleteTargetGroupInput, ...func(*elbv2.Options)) (*elbv2.DeleteTargetGroupOutput, error)
	DeleteLoadBalancer(context.Context, *elbv2.DeleteLoadBalancerInput, ...func(*elbv2.Options)) (*elbv2.DeleteLoadBalancerOutput, error)
	DescribeTargetHealth(context.Context, *elbv2.DescribeTargetHealthInput, ...func(*elbv2.Options)) (*elbv2.DescribeTargetHealthOutput, error)
}

// sdkClient implements Client with the AWS ELBv2 API.
type sdkClient struct {
	api elbv2API
	// retryInterval and retries gate target-group deletion. Fields rather
	// than constants so tests need not sleep.
	retryInterval time.Duration
	retries       int
}

// NewClient builds an ELBv2 client from the default AWS config chain:
// credentials come from IRSA on the management cluster with no code
// (ADR-0031). When Config.AssumeRoleARN is set, the default chain supplies
// the source credentials and the client instead assumes that role, which is
// how a management account reaches the pool NLBs in a data-plane account.
func NewClient(ctx context.Context, cfg Config) (Client, error) {
	awsCfg, err := loadAWSConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	awsCfg.Credentials = credentialsFor(awsCfg, cfg)
	return newSDKClient(elbv2.NewFromConfig(awsCfg)), nil
}

// loadAWSConfig resolves the default AWS config for cfg's region with the
// operator's ELB call policy (#37): adaptive client-side rate limiting with
// bounded retries, so throttled calls back off instead of hammering the
// account-wide bucket, and the call-counter middleware.
func loadAWSConfig(ctx context.Context, cfg Config) (aws.Config, error) {
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion(cfg.Region),
		awsconfig.WithRetryMode(aws.RetryModeAdaptive),
		awsconfig.WithRetryMaxAttempts(retryMaxAttempts),
	)
	if err != nil {
		return aws.Config{}, fmt.Errorf("loading AWS config for region %s: %w", cfg.Region, err)
	}
	awsCfg.APIOptions = append(awsCfg.APIOptions, awsAPIOptions()...)
	return awsCfg, nil
}

// credentialsFor resolves the credentials the ELBv2 client uses. With no
// AssumeRoleARN it returns the default chain unchanged: IRSA in cluster, the
// environment or a shared profile locally. With an ARN the default chain is
// the source and the returned provider assumes the role in the data-plane
// account, optionally guarded by an ExternalID.
func credentialsFor(awsCfg aws.Config, cfg Config) aws.CredentialsProvider {
	if cfg.AssumeRoleARN == "" {
		return awsCfg.Credentials
	}
	provider := stscreds.NewAssumeRoleProvider(sts.NewFromConfig(awsCfg), cfg.AssumeRoleARN, assumeRoleOptions(cfg))
	return aws.NewCredentialsCache(provider)
}

// assumeRoleOptions configures the assume-role provider. The token provider
// is only consulted when the role's trust policy requires MFA.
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

func newSDKClient(api elbv2API) *sdkClient {
	return &sdkClient{
		api:           api,
		retryInterval: deleteTargetGroupInterval,
		retries:       deleteTargetGroupAttempts,
	}
}

// tags renders the fleet tags. Every per-quorum object additionally carries
// etcdcluster=<fleet identity>, which is how teardown finds a quorum's
// listeners without trusting spec (ADR-0031). The value is the quorum's
// fleet-global identity, not its bare name (#54, ADR-0049): two hubs owning
// same-named EtcdClusters tag disjoint listeners, so neither teardown can find
// — let alone delete — the other's.
func tags(fleetName, fleetID string) []elbv2types.Tag {
	out := []elbv2types.Tag{{Key: aws.String("fleet"), Value: aws.String(fleetName)}}
	if fleetID != "" {
		out = append(out, elbv2types.Tag{Key: aws.String("etcdcluster"), Value: aws.String(fleetID)})
	}
	return out
}

func isNotFound(err error) bool {
	var lb *elbv2types.LoadBalancerNotFoundException
	var tg *elbv2types.TargetGroupNotFoundException
	var listener *elbv2types.ListenerNotFoundException
	return errors.As(err, &lb) || errors.As(err, &tg) || errors.As(err, &listener)
}

func (c *sdkClient) describeLoadBalancer(ctx context.Context, name string) (*LoadBalancer, error) {
	out, err := c.api.DescribeLoadBalancers(ctx, &elbv2.DescribeLoadBalancersInput{
		Names: []string{name},
	})
	if err != nil {
		if isNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("describing load balancer %s: %w", name, err)
	}
	if len(out.LoadBalancers) == 0 {
		return nil, nil
	}
	return &LoadBalancer{
		ARN:     aws.ToString(out.LoadBalancers[0].LoadBalancerArn),
		DNSName: aws.ToString(out.LoadBalancers[0].DNSName),
	}, nil
}

// EnsureLoadBalancerAt implements Client.
func (c *sdkClient) EnsureLoadBalancerAt(ctx context.Context, cfg Config, index int) (LoadBalancer, error) {
	name := PoolName(cfg.LoadBalancerName, index)
	lb, err := c.describeLoadBalancer(ctx, name)
	if err != nil {
		return LoadBalancer{}, err
	}
	created := lb == nil
	if created {
		out, err := c.api.CreateLoadBalancer(ctx, &elbv2.CreateLoadBalancerInput{
			Name:    aws.String(name),
			Type:    elbv2types.LoadBalancerTypeEnumNetwork,
			Scheme:  elbv2types.LoadBalancerSchemeEnumInternal,
			Subnets: cfg.SubnetIDs,
			Tags:    tags(cfg.Fleet(), ""),
		})
		if err != nil {
			return LoadBalancer{}, fmt.Errorf("creating load balancer %s: %w", name, err)
		}
		if len(out.LoadBalancers) == 0 {
			return LoadBalancer{}, fmt.Errorf("creating load balancer %s returned no load balancer", name)
		}
		lb = &LoadBalancer{
			ARN:     aws.ToString(out.LoadBalancers[0].LoadBalancerArn),
			DNSName: aws.ToString(out.LoadBalancers[0].DNSName),
		}
	}
	if err := c.ensureCrossZone(ctx, name, lb.ARN, created); err != nil {
		return LoadBalancer{}, err
	}
	return *lb, nil
}

// ensureCrossZone enables cross-zone load balancing. A load balancer just
// created is set without a describe; an existing one is described first so a
// converged pool NLB costs no write call (#37: Modify* calls are the
// expensive, tightly throttled ones).
func (c *sdkClient) ensureCrossZone(ctx context.Context, name, arn string, created bool) error {
	if !created {
		out, err := c.api.DescribeLoadBalancerAttributes(ctx, &elbv2.DescribeLoadBalancerAttributesInput{
			LoadBalancerArn: aws.String(arn),
		})
		if err != nil {
			return fmt.Errorf("describing attributes of load balancer %s: %w", name, err)
		}
		for _, a := range out.Attributes {
			if aws.ToString(a.Key) == crossZoneAttribute && aws.ToString(a.Value) == "true" {
				return nil
			}
		}
	}
	if _, err := c.api.ModifyLoadBalancerAttributes(ctx, &elbv2.ModifyLoadBalancerAttributesInput{
		LoadBalancerArn: aws.String(arn),
		Attributes: []elbv2types.LoadBalancerAttribute{{
			Key:   aws.String(crossZoneAttribute),
			Value: aws.String("true"),
		}},
	}); err != nil {
		return fmt.Errorf("enabling cross-zone load balancing on %s: %w", name, err)
	}
	return nil
}

func (c *sdkClient) describeTargetGroup(ctx context.Context, name string) (*elbv2types.TargetGroup, error) {
	out, err := c.api.DescribeTargetGroups(ctx, &elbv2.DescribeTargetGroupsInput{
		Names: []string{name},
	})
	if err != nil {
		if isNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("describing target group %s: %w", name, err)
	}
	if len(out.TargetGroups) == 0 {
		return nil, nil
	}
	return &out.TargetGroups[0], nil
}

// EnsureTargetGroup implements Client.
func (c *sdkClient) EnsureTargetGroup(ctx context.Context, cfg Config, fleetID string, port int32) (string, error) {
	name := TargetGroupName(fleetID)
	existing, err := c.describeTargetGroup(ctx, name)
	if err != nil {
		return "", err
	}

	var arn string
	if existing == nil {
		out, err := c.api.CreateTargetGroup(ctx, &elbv2.CreateTargetGroupInput{
			Name:                       aws.String(name),
			Protocol:                   elbv2types.ProtocolEnumTcp,
			Port:                       aws.Int32(port),
			TargetType:                 elbv2types.TargetTypeEnumIp,
			VpcId:                      aws.String(cfg.VPCID),
			HealthCheckProtocol:        elbv2types.ProtocolEnumTcp,
			HealthCheckPort:            aws.String(trafficPort),
			HealthCheckIntervalSeconds: aws.Int32(healthCheckIntervalSeconds),
			HealthCheckTimeoutSeconds:  aws.Int32(healthCheckTimeoutSeconds),
			HealthyThresholdCount:      aws.Int32(healthyThresholdCount),
			UnhealthyThresholdCount:    aws.Int32(unhealthyThresholdCount),
			Tags:                       tags(cfg.Fleet(), fleetID),
		})
		if err != nil {
			return "", fmt.Errorf("creating target group %s: %w", name, err)
		}
		if len(out.TargetGroups) == 0 {
			return "", fmt.Errorf("creating target group %s returned no target group", name)
		}
		arn = aws.ToString(out.TargetGroups[0].TargetGroupArn)
	} else {
		arn = aws.ToString(existing.TargetGroupArn)
		// A target group's VPC is immutable. A same-named group left over
		// from another VPC (a stale harness-era group, or a pool NLB moved
		// VPCs) would otherwise be adopted silently and every
		// CreateListener against it would fail with AWS's confusing
		// "target groups are in a different VPC than load balancer"
		// InvalidConfigurationRequest, forever. Gate-found at the #35 AWS
		// cue point: a stale dp1-VPC eqo-three-tg survived a teardown and
		// bricked the quorum's endpoint reconcile until manual deletion.
		if aws.ToString(existing.VpcId) != cfg.VPCID {
			return "", fmt.Errorf("target group %s already exists in VPC %s, but the pool is in VPC %s — delete the stale target group or change --aws-nlb-vpc-id (a target group's VPC is immutable)",
				name, aws.ToString(existing.VpcId), cfg.VPCID)
		}
		if err := c.convergeHealthCheck(ctx, name, existing); err != nil {
			return "", err
		}
	}

	if err := c.convergeTargetGroupAttributes(ctx, name, arn, existing == nil); err != nil {
		return "", err
	}
	return arn, nil
}

// healthCheckConverged reports whether tg already carries the fleet health
// check (ADR-0029 floor).
func healthCheckConverged(tg *elbv2types.TargetGroup) bool {
	return tg.HealthCheckProtocol == elbv2types.ProtocolEnumTcp &&
		aws.ToString(tg.HealthCheckPort) == trafficPort &&
		aws.ToInt32(tg.HealthCheckIntervalSeconds) == healthCheckIntervalSeconds &&
		aws.ToInt32(tg.HealthCheckTimeoutSeconds) == healthCheckTimeoutSeconds &&
		aws.ToInt32(tg.HealthyThresholdCount) == healthyThresholdCount &&
		aws.ToInt32(tg.UnhealthyThresholdCount) == unhealthyThresholdCount
}

// convergeHealthCheck modifies the health check of an existing target group
// only when the DescribeTargetGroups answer already in hand shows drift, so a
// converged group costs no write call (#37).
func (c *sdkClient) convergeHealthCheck(ctx context.Context, name string, tg *elbv2types.TargetGroup) error {
	if healthCheckConverged(tg) {
		return nil
	}
	if _, err := c.api.ModifyTargetGroup(ctx, &elbv2.ModifyTargetGroupInput{
		TargetGroupArn:             tg.TargetGroupArn,
		HealthCheckProtocol:        elbv2types.ProtocolEnumTcp,
		HealthCheckPort:            aws.String(trafficPort),
		HealthCheckIntervalSeconds: aws.Int32(healthCheckIntervalSeconds),
		HealthCheckTimeoutSeconds:  aws.Int32(healthCheckTimeoutSeconds),
		HealthyThresholdCount:      aws.Int32(healthyThresholdCount),
		UnhealthyThresholdCount:    aws.Int32(unhealthyThresholdCount),
	}); err != nil {
		return fmt.Errorf("converging target group %s health check: %w", name, err)
	}
	return nil
}

// convergeTargetGroupAttributes sets the fleet's deregistration attributes. A
// target group just created is set without a describe; an existing one is
// described first and modified only on drift (#37).
func (c *sdkClient) convergeTargetGroupAttributes(ctx context.Context, name, arn string, created bool) error {
	want := []elbv2types.TargetGroupAttribute{
		{Key: aws.String("deregistration_delay.timeout_seconds"), Value: aws.String(deregistrationDelaySeconds)},
		{Key: aws.String("deregistration_delay.connection_termination.enabled"), Value: aws.String("true")},
	}
	if !created {
		out, err := c.api.DescribeTargetGroupAttributes(ctx, &elbv2.DescribeTargetGroupAttributesInput{
			TargetGroupArn: aws.String(arn),
		})
		if err != nil {
			return fmt.Errorf("describing attributes of target group %s: %w", name, err)
		}
		if attributesConverged(out.Attributes, want) {
			return nil
		}
	}
	if _, err := c.api.ModifyTargetGroupAttributes(ctx, &elbv2.ModifyTargetGroupAttributesInput{
		TargetGroupArn: aws.String(arn),
		Attributes:     want,
	}); err != nil {
		return fmt.Errorf("converging target group %s attributes: %w", name, err)
	}
	return nil
}

// attributesConverged reports whether every wanted attribute is present with
// the wanted value. Attributes the fleet does not manage are ignored.
func attributesConverged(have, want []elbv2types.TargetGroupAttribute) bool {
	current := make(map[string]string, len(have))
	for _, a := range have {
		current[aws.ToString(a.Key)] = aws.ToString(a.Value)
	}
	for _, a := range want {
		if current[aws.ToString(a.Key)] != aws.ToString(a.Value) {
			return false
		}
	}
	return true
}

// listenerForwardTarget returns the target group a listener's default
// action forwards to.
func listenerForwardTarget(l elbv2types.Listener) string {
	if len(l.DefaultActions) == 0 {
		return ""
	}
	return aws.ToString(l.DefaultActions[0].TargetGroupArn)
}

// EnsureListener implements Client.
func (c *sdkClient) EnsureListener(ctx context.Context, cfg Config, lbARN, fleetID string, port int32, targetGroupARN string) (string, error) {
	out, err := c.api.DescribeListeners(ctx, &elbv2.DescribeListenersInput{
		LoadBalancerArn: aws.String(lbARN),
	})
	if err != nil {
		return "", fmt.Errorf("describing listeners on %s: %w", lbARN, err)
	}
	for _, l := range out.Listeners {
		if aws.ToInt32(l.Port) != port {
			continue
		}
		if current := listenerForwardTarget(l); current != targetGroupARN {
			return "", fmt.Errorf("%w: port %d forwards to %s, not %s", ErrListenerConflict, port, current, targetGroupARN)
		}
		return aws.ToString(l.ListenerArn), nil
	}
	created, err := c.api.CreateListener(ctx, &elbv2.CreateListenerInput{
		LoadBalancerArn: aws.String(lbARN),
		Protocol:        elbv2types.ProtocolEnumTcp,
		Port:            aws.Int32(port),
		DefaultActions: []elbv2types.Action{{
			Type:           elbv2types.ActionTypeEnumForward,
			TargetGroupArn: aws.String(targetGroupARN),
		}},
		Tags: tags(cfg.Fleet(), fleetID),
	})
	if err != nil {
		return "", fmt.Errorf("creating listener :%d for %s: %w", port, fleetID, err)
	}
	if len(created.Listeners) == 0 {
		return "", fmt.Errorf("creating listener :%d for %s returned no listener", port, fleetID)
	}
	return aws.ToString(created.Listeners[0].ListenerArn), nil
}

// DescribePool implements Client.
func (c *sdkClient) DescribePool(ctx context.Context, cfg Config) (Pool, error) {
	var pool Pool
	pattern := regexp.MustCompile("^" + regexp.QuoteMeta(cfg.LoadBalancerName) + `-\d+$`)
	var marker *string
	for {
		out, err := c.api.DescribeLoadBalancers(ctx, &elbv2.DescribeLoadBalancersInput{Marker: marker})
		if err != nil {
			return Pool{}, fmt.Errorf("listing load balancers: %w", err)
		}
		for _, lb := range out.LoadBalancers {
			name := aws.ToString(lb.LoadBalancerName)
			if !pattern.MatchString(name) {
				continue
			}
			index, ok := poolIndex(cfg.LoadBalancerName, name)
			if !ok {
				continue
			}
			// Same rule as target groups: a pool member in another VPC could
			// never forward to this fleet's groups, and CreateListener would
			// fail forever with a confusing InvalidConfigurationRequest.
			if vpc := aws.ToString(lb.VpcId); vpc != cfg.VPCID {
				return Pool{}, fmt.Errorf("load balancer %s is in VPC %s, but the pool is in VPC %s — delete it or change --aws-nlb-vpc-id (a load balancer's VPC is immutable)",
					name, vpc, cfg.VPCID)
			}
			pool.LBs = append(pool.LBs, PoolLB{
				Index:   index,
				Name:    name,
				ARN:     aws.ToString(lb.LoadBalancerArn),
				DNSName: aws.ToString(lb.DNSName),
			})
		}
		if marker = out.NextMarker; aws.ToString(marker) == "" {
			break
		}
	}
	slices.SortFunc(pool.LBs, func(a, b PoolLB) int { return a.Index - b.Index })
	for i := range pool.LBs {
		listeners, err := c.poolListeners(ctx, pool.LBs[i].ARN)
		if err != nil {
			return Pool{}, err
		}
		pool.LBs[i].Listeners = listeners
	}
	return pool, nil
}

// poolListeners lists one NLB's listeners with their quorum tags. Tags are
// read describeTagsBatch ARNs per call (#37: one call per 20 listeners
// instead of one per listener).
func (c *sdkClient) poolListeners(ctx context.Context, lbARN string) ([]PoolListener, error) {
	var listeners []PoolListener
	var marker *string
	for {
		out, err := c.api.DescribeListeners(ctx, &elbv2.DescribeListenersInput{
			LoadBalancerArn: aws.String(lbARN),
			Marker:          marker,
		})
		if err != nil {
			if isNotFound(err) {
				return nil, nil // deleted since the list
			}
			return nil, fmt.Errorf("describing listeners on %s: %w", lbARN, err)
		}
		for _, l := range out.Listeners {
			listeners = append(listeners, PoolListener{
				ARN:            aws.ToString(l.ListenerArn),
				Port:           aws.ToInt32(l.Port),
				TargetGroupARN: listenerForwardTarget(l),
			})
		}
		if marker = out.NextMarker; aws.ToString(marker) == "" {
			break
		}
	}

	byARN := make(map[string]int, len(listeners))
	arns := make([]string, 0, len(listeners))
	for i, l := range listeners {
		byARN[l.ARN] = i
		arns = append(arns, l.ARN)
	}
	for batch := range slices.Chunk(arns, describeTagsBatch) {
		descs, err := c.describeTags(ctx, batch)
		if err != nil {
			return nil, err
		}
		for _, d := range descs {
			if i, ok := byARN[aws.ToString(d.ResourceArn)]; ok {
				listeners[i].Quorum = tagValue(d.Tags, "etcdcluster")
			}
		}
	}
	return listeners, nil
}

// DeleteListener implements Client.
func (c *sdkClient) DeleteListener(ctx context.Context, listenerARN string) error {
	if _, err := c.api.DeleteListener(ctx, &elbv2.DeleteListenerInput{
		ListenerArn: aws.String(listenerARN),
	}); err != nil && !isNotFound(err) {
		return fmt.Errorf("deleting listener %s: %w", listenerARN, err)
	}
	return nil
}

// DeleteTargetGroup implements Client.
func (c *sdkClient) DeleteTargetGroup(ctx context.Context, fleetID string) error {
	tg, err := c.describeTargetGroup(ctx, TargetGroupName(fleetID))
	if err != nil || tg == nil {
		return err
	}
	tgARN := aws.ToString(tg.TargetGroupArn)

	var lastErr error
	for attempt := 0; attempt < c.retries; attempt++ {
		_, lastErr = c.api.DeleteTargetGroup(ctx, &elbv2.DeleteTargetGroupInput{
			TargetGroupArn: aws.String(tgARN),
		})
		if lastErr == nil || isNotFound(lastErr) {
			return nil
		}
		if attempt < c.retries-1 && c.retryInterval > 0 {
			time.Sleep(c.retryInterval)
		}
	}
	return fmt.Errorf("deleting target group %s for %s after %d attempts: %w",
		TargetGroupName(fleetID), fleetID, c.retries, lastErr)
}

// describeTags reads the tags of one batch of listeners. A batch naming a
// listener deleted since the list fails whole with ListenerNotFound; it is
// then re-read one listener at a time, skipping the vanished ones, so a race
// cannot hide the quorum's own listeners.
func (c *sdkClient) describeTags(ctx context.Context, batch []string) ([]elbv2types.TagDescription, error) {
	out, err := c.api.DescribeTags(ctx, &elbv2.DescribeTagsInput{ResourceArns: batch})
	if err == nil {
		return out.TagDescriptions, nil
	}
	if !isNotFound(err) {
		return nil, fmt.Errorf("describing tags of %d listener(s): %w", len(batch), err)
	}
	if len(batch) == 1 {
		return nil, nil
	}
	var descs []elbv2types.TagDescription
	for _, arn := range batch {
		one, err := c.describeTags(ctx, []string{arn})
		if err != nil {
			return nil, err
		}
		descs = append(descs, one...)
	}
	return descs, nil
}

func tagValue(tags []elbv2types.Tag, key string) string {
	for _, t := range tags {
		if aws.ToString(t.Key) == key {
			return aws.ToString(t.Value)
		}
	}
	return ""
}

// TargetHealth implements Client.
func (c *sdkClient) TargetHealth(ctx context.Context, targetGroupARN string) (Health, error) {
	out, err := c.api.DescribeTargetHealth(ctx, &elbv2.DescribeTargetHealthInput{
		TargetGroupArn: aws.String(targetGroupARN),
	})
	if err != nil {
		if isNotFound(err) {
			return Health{}, nil
		}
		return Health{}, fmt.Errorf("describing target health of %s: %w", targetGroupARN, err)
	}
	var health Health
	for _, d := range out.TargetHealthDescriptions {
		if d.TargetHealth == nil {
			continue
		}
		health.Total++
		if d.TargetHealth.State == elbv2types.TargetHealthStateEnumHealthy {
			health.Healthy++
		}
	}
	return health, nil
}

// DeleteLoadBalancerIfEmpty implements Client.
func (c *sdkClient) DeleteLoadBalancerIfEmpty(ctx context.Context, cfg Config, index int) error {
	name := PoolName(cfg.LoadBalancerName, index)
	lb, err := c.describeLoadBalancer(ctx, name)
	if err != nil || lb == nil {
		return err
	}
	out, err := c.api.DescribeListeners(ctx, &elbv2.DescribeListenersInput{
		LoadBalancerArn: aws.String(lb.ARN),
	})
	if err != nil {
		if !isNotFound(err) {
			return fmt.Errorf("describing listeners on %s: %w", name, err)
		}
		out = &elbv2.DescribeListenersOutput{}
	}
	if len(out.Listeners) > 0 {
		return fmt.Errorf("%w: %s has %d listener(s)", ErrLoadBalancerNotEmpty, name, len(out.Listeners))
	}
	if _, err := c.api.DeleteLoadBalancer(ctx, &elbv2.DeleteLoadBalancerInput{
		LoadBalancerArn: aws.String(lb.ARN),
	}); err != nil && !isNotFound(err) {
		return fmt.Errorf("deleting load balancer %s: %w", name, err)
	}
	return nil
}
