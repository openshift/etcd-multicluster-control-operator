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
)

// elbv2API is the subset of *elbv2.Client used here. Testing the request
// construction against this interface keeps the unit tests offline.
type elbv2API interface {
	DescribeLoadBalancers(context.Context, *elbv2.DescribeLoadBalancersInput, ...func(*elbv2.Options)) (*elbv2.DescribeLoadBalancersOutput, error)
	CreateLoadBalancer(context.Context, *elbv2.CreateLoadBalancerInput, ...func(*elbv2.Options)) (*elbv2.CreateLoadBalancerOutput, error)
	ModifyLoadBalancerAttributes(context.Context, *elbv2.ModifyLoadBalancerAttributesInput, ...func(*elbv2.Options)) (*elbv2.ModifyLoadBalancerAttributesOutput, error)
	DescribeTargetGroups(context.Context, *elbv2.DescribeTargetGroupsInput, ...func(*elbv2.Options)) (*elbv2.DescribeTargetGroupsOutput, error)
	CreateTargetGroup(context.Context, *elbv2.CreateTargetGroupInput, ...func(*elbv2.Options)) (*elbv2.CreateTargetGroupOutput, error)
	ModifyTargetGroup(context.Context, *elbv2.ModifyTargetGroupInput, ...func(*elbv2.Options)) (*elbv2.ModifyTargetGroupOutput, error)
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
// how a management account reaches a fleet NLB in a data-plane account.
func NewClient(ctx context.Context, cfg Config) (Client, error) {
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(cfg.Region))
	if err != nil {
		return nil, fmt.Errorf("loading AWS config for region %s: %w", cfg.Region, err)
	}
	awsCfg.Credentials = credentialsFor(awsCfg, cfg)
	return newSDKClient(elbv2.NewFromConfig(awsCfg)), nil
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

// tags renders the fleet tags. Every per-quorum object additionally
// carries etcdcluster=<quorum>, which is how teardown finds a quorum's
// listeners without trusting spec (ADR-0031).
func tags(fleet, quorum string) []elbv2types.Tag {
	out := []elbv2types.Tag{{Key: aws.String("fleet"), Value: aws.String(fleet)}}
	if quorum != "" {
		out = append(out, elbv2types.Tag{Key: aws.String("etcdcluster"), Value: aws.String(quorum)})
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

// EnsureLoadBalancer implements Client.
func (c *sdkClient) EnsureLoadBalancer(ctx context.Context, cfg Config) (LoadBalancer, error) {
	lb, err := c.describeLoadBalancer(ctx, cfg.LoadBalancerName)
	if err != nil {
		return LoadBalancer{}, err
	}
	if lb == nil {
		out, err := c.api.CreateLoadBalancer(ctx, &elbv2.CreateLoadBalancerInput{
			Name:    aws.String(cfg.LoadBalancerName),
			Type:    elbv2types.LoadBalancerTypeEnumNetwork,
			Scheme:  elbv2types.LoadBalancerSchemeEnumInternal,
			Subnets: cfg.SubnetIDs,
			Tags:    tags(cfg.Fleet(), ""),
		})
		if err != nil {
			return LoadBalancer{}, fmt.Errorf("creating load balancer %s: %w", cfg.LoadBalancerName, err)
		}
		if len(out.LoadBalancers) == 0 {
			return LoadBalancer{}, fmt.Errorf("creating load balancer %s returned no load balancer", cfg.LoadBalancerName)
		}
		lb = &LoadBalancer{
			ARN:     aws.ToString(out.LoadBalancers[0].LoadBalancerArn),
			DNSName: aws.ToString(out.LoadBalancers[0].DNSName),
		}
	}
	if _, err := c.api.ModifyLoadBalancerAttributes(ctx, &elbv2.ModifyLoadBalancerAttributesInput{
		LoadBalancerArn: aws.String(lb.ARN),
		Attributes: []elbv2types.LoadBalancerAttribute{{
			Key:   aws.String("load_balancing.cross_zone.enabled"),
			Value: aws.String("true"),
		}},
	}); err != nil {
		return LoadBalancer{}, fmt.Errorf("enabling cross-zone load balancing on %s: %w", cfg.LoadBalancerName, err)
	}
	return *lb, nil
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
func (c *sdkClient) EnsureTargetGroup(ctx context.Context, cfg Config, quorum string, port int32) (string, error) {
	name := TargetGroupName(quorum)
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
			HealthCheckPort:            aws.String("traffic-port"),
			HealthCheckIntervalSeconds: aws.Int32(healthCheckIntervalSeconds),
			HealthCheckTimeoutSeconds:  aws.Int32(healthCheckTimeoutSeconds),
			HealthyThresholdCount:      aws.Int32(healthyThresholdCount),
			UnhealthyThresholdCount:    aws.Int32(unhealthyThresholdCount),
			Tags:                       tags(cfg.Fleet(), quorum),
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
			return "", fmt.Errorf("target group %s already exists in VPC %s, but the fleet NLB is in VPC %s — delete the stale target group or change --aws-nlb-vpc-id (a target group's VPC is immutable)",
				name, aws.ToString(existing.VpcId), cfg.VPCID)
		}
		if _, err := c.api.ModifyTargetGroup(ctx, &elbv2.ModifyTargetGroupInput{
			TargetGroupArn:             aws.String(arn),
			HealthCheckProtocol:        elbv2types.ProtocolEnumTcp,
			HealthCheckPort:            aws.String("traffic-port"),
			HealthCheckIntervalSeconds: aws.Int32(healthCheckIntervalSeconds),
			HealthCheckTimeoutSeconds:  aws.Int32(healthCheckTimeoutSeconds),
			HealthyThresholdCount:      aws.Int32(healthyThresholdCount),
			UnhealthyThresholdCount:    aws.Int32(unhealthyThresholdCount),
		}); err != nil {
			return "", fmt.Errorf("converging target group %s health check: %w", name, err)
		}
	}

	if _, err := c.api.ModifyTargetGroupAttributes(ctx, &elbv2.ModifyTargetGroupAttributesInput{
		TargetGroupArn: aws.String(arn),
		Attributes: []elbv2types.TargetGroupAttribute{
			{Key: aws.String("deregistration_delay.timeout_seconds"), Value: aws.String(deregistrationDelaySeconds)},
			{Key: aws.String("deregistration_delay.connection_termination.enabled"), Value: aws.String("true")},
		},
	}); err != nil {
		return "", fmt.Errorf("converging target group %s attributes: %w", name, err)
	}
	return arn, nil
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
func (c *sdkClient) EnsureListener(ctx context.Context, cfg Config, lbARN, quorum string, port int32, targetGroupARN string) error {
	out, err := c.api.DescribeListeners(ctx, &elbv2.DescribeListenersInput{
		LoadBalancerArn: aws.String(lbARN),
	})
	if err != nil {
		return fmt.Errorf("describing listeners on %s: %w", lbARN, err)
	}
	for _, l := range out.Listeners {
		if aws.ToInt32(l.Port) != port {
			continue
		}
		if current := listenerForwardTarget(l); current != targetGroupARN {
			return fmt.Errorf("%w: port %d forwards to %s, not %s", ErrListenerConflict, port, current, targetGroupARN)
		}
		return nil
	}
	if _, err := c.api.CreateListener(ctx, &elbv2.CreateListenerInput{
		LoadBalancerArn: aws.String(lbARN),
		Protocol:        elbv2types.ProtocolEnumTcp,
		Port:            aws.Int32(port),
		DefaultActions: []elbv2types.Action{{
			Type:           elbv2types.ActionTypeEnumForward,
			TargetGroupArn: aws.String(targetGroupARN),
		}},
		Tags: tags(cfg.Fleet(), quorum),
	}); err != nil {
		return fmt.Errorf("creating listener :%d for %s: %w", port, quorum, err)
	}
	return nil
}

// DeleteQuorum implements Client.
func (c *sdkClient) DeleteQuorum(ctx context.Context, cfg Config, quorum string) error {
	lb, err := c.describeLoadBalancer(ctx, cfg.LoadBalancerName)
	if err != nil {
		return err
	}
	if lb != nil && lb.ARN != "" {
		lbARN := lb.ARN
		out, err := c.api.DescribeListeners(ctx, &elbv2.DescribeListenersInput{
			LoadBalancerArn: aws.String(lbARN),
		})
		if err != nil && !isNotFound(err) {
			return fmt.Errorf("describing listeners on %s: %w", lbARN, err)
		}
		for _, l := range out.Listeners {
			arn := aws.ToString(l.ListenerArn)
			tagOut, err := c.api.DescribeTags(ctx, &elbv2.DescribeTagsInput{
				ResourceArns: []string{arn},
			})
			if err != nil {
				if isNotFound(err) {
					continue
				}
				return fmt.Errorf("describing tags of listener %s: %w", arn, err)
			}
			if len(tagOut.TagDescriptions) == 0 || tagValue(tagOut.TagDescriptions[0].Tags, "etcdcluster") != quorum {
				continue
			}
			if _, err := c.api.DeleteListener(ctx, &elbv2.DeleteListenerInput{
				ListenerArn: aws.String(arn),
			}); err != nil && !isNotFound(err) {
				return fmt.Errorf("deleting listener %s of %s: %w", arn, quorum, err)
			}
		}
	}

	tg, err := c.describeTargetGroup(ctx, TargetGroupName(quorum))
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
		TargetGroupName(quorum), quorum, c.retries, lastErr)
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
func (c *sdkClient) DeleteLoadBalancerIfEmpty(ctx context.Context, cfg Config) error {
	lb, err := c.describeLoadBalancer(ctx, cfg.LoadBalancerName)
	if err != nil || lb == nil {
		return err
	}
	out, err := c.api.DescribeListeners(ctx, &elbv2.DescribeListenersInput{
		LoadBalancerArn: aws.String(lb.ARN),
	})
	if err != nil && !isNotFound(err) {
		return fmt.Errorf("describing listeners on %s: %w", cfg.LoadBalancerName, err)
	}
	if len(out.Listeners) > 0 {
		return fmt.Errorf("%w: %s has %d listener(s)", ErrLoadBalancerNotEmpty, cfg.LoadBalancerName, len(out.Listeners))
	}
	if _, err := c.api.DeleteLoadBalancer(ctx, &elbv2.DeleteLoadBalancerInput{
		LoadBalancerArn: aws.String(lb.ARN),
	}); err != nil && !isNotFound(err) {
		return fmt.Errorf("deleting load balancer %s: %w", cfg.LoadBalancerName, err)
	}
	return nil
}
