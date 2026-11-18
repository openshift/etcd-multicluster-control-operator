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
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscredentials "github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	elbv2 "github.com/aws/aws-sdk-go-v2/service/elasticloadbalancingv2"
	elbv2types "github.com/aws/aws-sdk-go-v2/service/elasticloadbalancingv2/types"
)

// Fixture identifiers for the SDK-client tests: the fleet NLB and the
// resources the mocked AWS hands back. Names, not values, are what the
// assertions are about.
const (
	testLBName  = "eqo-vip"
	testFleet   = "eqo"
	testLBARN   = "lb-arn"
	testTGARN   = "tg-arn"
	testQuorum  = "quorum-a"
	testRoleARN = "arn:aws:iam::123456789012:role/eqo-nlb"
	testSubnetA = "subnet-a"
	testRegion  = "us-east-1"
	testVPC     = "vpc-1"
	testVPCAlt  = "vpc-123"
	// testTagCluster is the quorum tag key the provider stamps and reads.
	testTagCluster = "etcdcluster"
	// testTGExisting and testListenerID are ids the mocked API hands back.
	testTGExisting = "tg-existing"
	// testTrue is the string AWS reports for an enabled boolean attribute.
	testTrue       = "true"
	testListenerID = "listener-quorum-a"
)

// mockELB records the request construction of the SDK client without any
// network. Every operation returns an empty success unless a test sets it.
type mockELB struct {
	describeLoadBalancersFn          func(*elbv2.DescribeLoadBalancersInput) (*elbv2.DescribeLoadBalancersOutput, error)
	createLoadBalancerFn             func(*elbv2.CreateLoadBalancerInput) (*elbv2.CreateLoadBalancerOutput, error)
	modifyLoadBalancerAttributesFn   func(*elbv2.ModifyLoadBalancerAttributesInput) (*elbv2.ModifyLoadBalancerAttributesOutput, error)
	describeLoadBalancerAttributesFn func(*elbv2.DescribeLoadBalancerAttributesInput) (*elbv2.DescribeLoadBalancerAttributesOutput, error)
	describeTargetGroupAttributesFn  func(*elbv2.DescribeTargetGroupAttributesInput) (*elbv2.DescribeTargetGroupAttributesOutput, error)
	describeTargetGroupsFn           func(*elbv2.DescribeTargetGroupsInput) (*elbv2.DescribeTargetGroupsOutput, error)
	createTargetGroupFn              func(*elbv2.CreateTargetGroupInput) (*elbv2.CreateTargetGroupOutput, error)
	modifyTargetGroupFn              func(*elbv2.ModifyTargetGroupInput) (*elbv2.ModifyTargetGroupOutput, error)
	modifyTargetGroupAttributesFn    func(*elbv2.ModifyTargetGroupAttributesInput) (*elbv2.ModifyTargetGroupAttributesOutput, error)
	describeListenersFn              func(*elbv2.DescribeListenersInput) (*elbv2.DescribeListenersOutput, error)
	createListenerFn                 func(*elbv2.CreateListenerInput) (*elbv2.CreateListenerOutput, error)
	describeTagsFn                   func(*elbv2.DescribeTagsInput) (*elbv2.DescribeTagsOutput, error)
	deleteListenerFn                 func(*elbv2.DeleteListenerInput) (*elbv2.DeleteListenerOutput, error)
	deleteTargetGroupFn              func(*elbv2.DeleteTargetGroupInput) (*elbv2.DeleteTargetGroupOutput, error)
	deleteLoadBalancerFn             func(*elbv2.DeleteLoadBalancerInput) (*elbv2.DeleteLoadBalancerOutput, error)
	describeTargetHealthFn           func(*elbv2.DescribeTargetHealthInput) (*elbv2.DescribeTargetHealthOutput, error)
}

func (m *mockELB) DescribeLoadBalancers(_ context.Context, in *elbv2.DescribeLoadBalancersInput, _ ...func(*elbv2.Options)) (*elbv2.DescribeLoadBalancersOutput, error) {
	if m.describeLoadBalancersFn != nil {
		return m.describeLoadBalancersFn(in)
	}
	return &elbv2.DescribeLoadBalancersOutput{}, nil
}

func (m *mockELB) CreateLoadBalancer(_ context.Context, in *elbv2.CreateLoadBalancerInput, _ ...func(*elbv2.Options)) (*elbv2.CreateLoadBalancerOutput, error) {
	if m.createLoadBalancerFn != nil {
		return m.createLoadBalancerFn(in)
	}
	return &elbv2.CreateLoadBalancerOutput{}, nil
}

func (m *mockELB) ModifyLoadBalancerAttributes(_ context.Context, in *elbv2.ModifyLoadBalancerAttributesInput, _ ...func(*elbv2.Options)) (*elbv2.ModifyLoadBalancerAttributesOutput, error) {
	if m.modifyLoadBalancerAttributesFn != nil {
		return m.modifyLoadBalancerAttributesFn(in)
	}
	return &elbv2.ModifyLoadBalancerAttributesOutput{}, nil
}

func (m *mockELB) DescribeLoadBalancerAttributes(_ context.Context, in *elbv2.DescribeLoadBalancerAttributesInput, _ ...func(*elbv2.Options)) (*elbv2.DescribeLoadBalancerAttributesOutput, error) {
	if m.describeLoadBalancerAttributesFn != nil {
		return m.describeLoadBalancerAttributesFn(in)
	}
	return &elbv2.DescribeLoadBalancerAttributesOutput{}, nil
}

func (m *mockELB) DescribeTargetGroupAttributes(_ context.Context, in *elbv2.DescribeTargetGroupAttributesInput, _ ...func(*elbv2.Options)) (*elbv2.DescribeTargetGroupAttributesOutput, error) {
	if m.describeTargetGroupAttributesFn != nil {
		return m.describeTargetGroupAttributesFn(in)
	}
	return &elbv2.DescribeTargetGroupAttributesOutput{}, nil
}

func (m *mockELB) DescribeTargetGroups(_ context.Context, in *elbv2.DescribeTargetGroupsInput, _ ...func(*elbv2.Options)) (*elbv2.DescribeTargetGroupsOutput, error) {
	if m.describeTargetGroupsFn != nil {
		return m.describeTargetGroupsFn(in)
	}
	return &elbv2.DescribeTargetGroupsOutput{}, nil
}

func (m *mockELB) CreateTargetGroup(_ context.Context, in *elbv2.CreateTargetGroupInput, _ ...func(*elbv2.Options)) (*elbv2.CreateTargetGroupOutput, error) {
	if m.createTargetGroupFn != nil {
		return m.createTargetGroupFn(in)
	}
	return &elbv2.CreateTargetGroupOutput{}, nil
}

func (m *mockELB) ModifyTargetGroup(_ context.Context, in *elbv2.ModifyTargetGroupInput, _ ...func(*elbv2.Options)) (*elbv2.ModifyTargetGroupOutput, error) {
	if m.modifyTargetGroupFn != nil {
		return m.modifyTargetGroupFn(in)
	}
	return &elbv2.ModifyTargetGroupOutput{}, nil
}

func (m *mockELB) ModifyTargetGroupAttributes(_ context.Context, in *elbv2.ModifyTargetGroupAttributesInput, _ ...func(*elbv2.Options)) (*elbv2.ModifyTargetGroupAttributesOutput, error) {
	if m.modifyTargetGroupAttributesFn != nil {
		return m.modifyTargetGroupAttributesFn(in)
	}
	return &elbv2.ModifyTargetGroupAttributesOutput{}, nil
}

func (m *mockELB) DescribeListeners(_ context.Context, in *elbv2.DescribeListenersInput, _ ...func(*elbv2.Options)) (*elbv2.DescribeListenersOutput, error) {
	if m.describeListenersFn != nil {
		return m.describeListenersFn(in)
	}
	return &elbv2.DescribeListenersOutput{}, nil
}

func (m *mockELB) CreateListener(_ context.Context, in *elbv2.CreateListenerInput, _ ...func(*elbv2.Options)) (*elbv2.CreateListenerOutput, error) {
	if m.createListenerFn != nil {
		return m.createListenerFn(in)
	}
	return &elbv2.CreateListenerOutput{}, nil
}

func (m *mockELB) DescribeTags(_ context.Context, in *elbv2.DescribeTagsInput, _ ...func(*elbv2.Options)) (*elbv2.DescribeTagsOutput, error) {
	if m.describeTagsFn != nil {
		return m.describeTagsFn(in)
	}
	return &elbv2.DescribeTagsOutput{}, nil
}

func (m *mockELB) DeleteListener(_ context.Context, in *elbv2.DeleteListenerInput, _ ...func(*elbv2.Options)) (*elbv2.DeleteListenerOutput, error) {
	if m.deleteListenerFn != nil {
		return m.deleteListenerFn(in)
	}
	return &elbv2.DeleteListenerOutput{}, nil
}

func (m *mockELB) DeleteTargetGroup(_ context.Context, in *elbv2.DeleteTargetGroupInput, _ ...func(*elbv2.Options)) (*elbv2.DeleteTargetGroupOutput, error) {
	if m.deleteTargetGroupFn != nil {
		return m.deleteTargetGroupFn(in)
	}
	return &elbv2.DeleteTargetGroupOutput{}, nil
}

func (m *mockELB) DeleteLoadBalancer(_ context.Context, in *elbv2.DeleteLoadBalancerInput, _ ...func(*elbv2.Options)) (*elbv2.DeleteLoadBalancerOutput, error) {
	if m.deleteLoadBalancerFn != nil {
		return m.deleteLoadBalancerFn(in)
	}
	return &elbv2.DeleteLoadBalancerOutput{}, nil
}

func (m *mockELB) DescribeTargetHealth(_ context.Context, in *elbv2.DescribeTargetHealthInput, _ ...func(*elbv2.Options)) (*elbv2.DescribeTargetHealthOutput, error) {
	if m.describeTargetHealthFn != nil {
		return m.describeTargetHealthFn(in)
	}
	return &elbv2.DescribeTargetHealthOutput{}, nil
}

func tagMap(tags []elbv2types.Tag) map[string]string {
	out := map[string]string{}
	for _, t := range tags {
		out[aws.ToString(t.Key)] = aws.ToString(t.Value)
	}
	return out
}

func testConfig() Config {
	return Config{Region: testRegion, LoadBalancerName: testLBName, VPCID: testVPCAlt, SubnetIDs: []string{testSubnetA, "subnet-b"}}
}

func TestCredentialsFor(t *testing.T) {
	static := awscredentials.NewStaticCredentialsProvider("AKID", "SECRET", "")
	awsCfg := aws.Config{Credentials: &static}

	t.Run("no assume-role ARN keeps the default chain", func(t *testing.T) {
		if got := credentialsFor(awsCfg, testConfig()); got != &static {
			t.Fatalf("credentialsFor = %T, want the default chain provider unchanged", got)
		}
	})

	t.Run("assume-role ARN wraps the default chain", func(t *testing.T) {
		cfg := testConfig()
		cfg.AssumeRoleARN = testRoleARN
		if _, ok := credentialsFor(awsCfg, cfg).(*aws.CredentialsCache); !ok {
			t.Fatalf("credentialsFor = %T, want *aws.CredentialsCache", credentialsFor(awsCfg, cfg))
		}
	})

	t.Run("external ID is passed to the assume-role provider", func(t *testing.T) {
		cfg := testConfig()
		cfg.AssumeRoleARN = testRoleARN
		cfg.ExternalID = "eqo-42"
		var opts stscreds.AssumeRoleOptions
		assumeRoleOptions(cfg)(&opts)
		if aws.ToString(opts.ExternalID) != "eqo-42" {
			t.Fatalf("ExternalID = %q, want eqo-42", aws.ToString(opts.ExternalID))
		}
		if opts.TokenProvider == nil {
			t.Fatal("TokenProvider must be set for MFA-protected roles")
		}
	})

	t.Run("no external ID leaves it unset", func(t *testing.T) {
		cfg := testConfig()
		cfg.AssumeRoleARN = testRoleARN
		var opts stscreds.AssumeRoleOptions
		assumeRoleOptions(cfg)(&opts)
		if opts.ExternalID != nil {
			t.Fatalf("ExternalID = %q, want nil", aws.ToString(opts.ExternalID))
		}
	})
}

func TestSDKEnsureLoadBalancerCreatesInternalNetworkLB(t *testing.T) {
	ctx := context.Background()
	mock := &mockELB{}
	var created *elbv2.CreateLoadBalancerInput
	var attributes *elbv2.ModifyLoadBalancerAttributesInput
	mock.describeLoadBalancersFn = func(*elbv2.DescribeLoadBalancersInput) (*elbv2.DescribeLoadBalancersOutput, error) {
		return nil, &elbv2types.LoadBalancerNotFoundException{}
	}
	mock.createLoadBalancerFn = func(in *elbv2.CreateLoadBalancerInput) (*elbv2.CreateLoadBalancerOutput, error) {
		created = in
		return &elbv2.CreateLoadBalancerOutput{LoadBalancers: []elbv2types.LoadBalancer{{
			LoadBalancerArn: aws.String(testLBARN),
			DNSName:         aws.String("eqo-vip.elb.amazonaws.com"),
		}}}, nil
	}
	mock.modifyLoadBalancerAttributesFn = func(in *elbv2.ModifyLoadBalancerAttributesInput) (*elbv2.ModifyLoadBalancerAttributesOutput, error) {
		attributes = in
		return &elbv2.ModifyLoadBalancerAttributesOutput{}, nil
	}

	lb, err := newSDKClient(mock).EnsureLoadBalancer(ctx, testConfig())
	if err != nil {
		t.Fatalf("EnsureLoadBalancer: %v", err)
	}
	if lb.ARN != testLBARN || lb.DNSName != "eqo-vip.elb.amazonaws.com" {
		t.Fatalf("EnsureLoadBalancer = %+v", lb)
	}
	if created == nil {
		t.Fatal("CreateLoadBalancer was not called")
	}
	if aws.ToString(created.Name) != testLBName || created.Type != elbv2types.LoadBalancerTypeEnumNetwork ||
		created.Scheme != elbv2types.LoadBalancerSchemeEnumInternal {
		t.Fatalf("CreateLoadBalancer input = %+v, want internal network LB named eqo-vip", created)
	}
	if len(created.Subnets) != 2 || created.Subnets[0] != testSubnetA {
		t.Fatalf("CreateLoadBalancer subnets = %v", created.Subnets)
	}
	if got := tagMap(created.Tags); got["fleet"] != testFleet {
		t.Fatalf("CreateLoadBalancer tags = %v, want fleet=eqo", got)
	}
	if attributes == nil || len(attributes.Attributes) != 1 ||
		aws.ToString(attributes.Attributes[0].Key) != "load_balancing.cross_zone.enabled" ||
		aws.ToString(attributes.Attributes[0].Value) != testTrue {
		t.Fatalf("cross-zone attribute not enabled: %+v", attributes)
	}
}

func TestSDKEnsureTargetGroupCreatesWithExactContract(t *testing.T) {
	ctx := context.Background()
	mock := &mockELB{}
	var created *elbv2.CreateTargetGroupInput
	var attributes *elbv2.ModifyTargetGroupAttributesInput
	mock.createTargetGroupFn = func(in *elbv2.CreateTargetGroupInput) (*elbv2.CreateTargetGroupOutput, error) {
		created = in
		return &elbv2.CreateTargetGroupOutput{TargetGroups: []elbv2types.TargetGroup{{
			TargetGroupArn: aws.String(testTGARN),
		}}}, nil
	}
	mock.modifyTargetGroupAttributesFn = func(in *elbv2.ModifyTargetGroupAttributesInput) (*elbv2.ModifyTargetGroupAttributesOutput, error) {
		attributes = in
		return &elbv2.ModifyTargetGroupAttributesOutput{}, nil
	}

	arn, err := newSDKClient(mock).EnsureTargetGroup(ctx, testConfig(), testQuorum, 2379)
	if err != nil {
		t.Fatalf("EnsureTargetGroup: %v", err)
	}
	if arn != testTGARN {
		t.Fatalf("EnsureTargetGroup ARN = %q", arn)
	}
	if created == nil {
		t.Fatal("CreateTargetGroup was not called")
	}
	if got := aws.ToString(created.Name); got != "quorum-a-tg" {
		t.Errorf("target group name = %q, want quorum-a-tg", got)
	}
	if created.Protocol != elbv2types.ProtocolEnumTcp || aws.ToInt32(created.Port) != 2379 {
		t.Errorf("protocol/port = %v/%d, want TCP/2379", created.Protocol, aws.ToInt32(created.Port))
	}
	if created.TargetType != elbv2types.TargetTypeEnumIp || aws.ToString(created.VpcId) != testVPCAlt {
		t.Errorf("target type/vpc = %v/%q, want ip/vpc-123", created.TargetType, aws.ToString(created.VpcId))
	}
	if created.HealthCheckProtocol != elbv2types.ProtocolEnumTcp ||
		aws.ToString(created.HealthCheckPort) != "traffic-port" ||
		aws.ToInt32(created.HealthCheckIntervalSeconds) != 5 ||
		aws.ToInt32(created.HealthCheckTimeoutSeconds) != 2 ||
		aws.ToInt32(created.HealthyThresholdCount) != 2 ||
		aws.ToInt32(created.UnhealthyThresholdCount) != 2 {
		t.Errorf("health check contract not preserved: %+v", created)
	}
	if got := tagMap(created.Tags); got["fleet"] != testFleet || got[testTagCluster] != testQuorum {
		t.Errorf("target group tags = %v, want fleet=eqo etcdcluster=quorum-a", got)
	}
	if attributes == nil {
		t.Fatal("ModifyTargetGroupAttributes was not called")
	}
	attrs := map[string]string{}
	for _, a := range attributes.Attributes {
		attrs[aws.ToString(a.Key)] = aws.ToString(a.Value)
	}
	if attrs["deregistration_delay.timeout_seconds"] != "0" ||
		attrs["deregistration_delay.connection_termination.enabled"] != testTrue {
		t.Errorf("target group attributes = %v", attrs)
	}
}

func TestSDKEnsureTargetGroupConvergesExisting(t *testing.T) {
	ctx := context.Background()
	mock := &mockELB{}
	var modify *elbv2.ModifyTargetGroupInput
	mock.describeTargetGroupsFn = func(*elbv2.DescribeTargetGroupsInput) (*elbv2.DescribeTargetGroupsOutput, error) {
		return &elbv2.DescribeTargetGroupsOutput{TargetGroups: []elbv2types.TargetGroup{{
			TargetGroupArn: aws.String(testTGExisting),
			VpcId:          aws.String(testVPCAlt),
		}}}, nil
	}
	mock.createTargetGroupFn = func(*elbv2.CreateTargetGroupInput) (*elbv2.CreateTargetGroupOutput, error) {
		t.Fatal("CreateTargetGroup must not be called for an existing target group")
		return nil, nil
	}
	mock.modifyTargetGroupFn = func(in *elbv2.ModifyTargetGroupInput) (*elbv2.ModifyTargetGroupOutput, error) {
		modify = in
		return &elbv2.ModifyTargetGroupOutput{}, nil
	}

	arn, err := newSDKClient(mock).EnsureTargetGroup(ctx, testConfig(), testQuorum, 2379)
	if err != nil {
		t.Fatalf("EnsureTargetGroup: %v", err)
	}
	if arn != testTGExisting {
		t.Fatalf("EnsureTargetGroup ARN = %q", arn)
	}
	if modify == nil || aws.ToString(modify.TargetGroupArn) != testTGExisting ||
		aws.ToString(modify.HealthCheckPort) != "traffic-port" ||
		aws.ToInt32(modify.HealthCheckIntervalSeconds) != 5 {
		t.Fatalf("ModifyTargetGroup input = %+v", modify)
	}
}

func TestSDKEnsureTargetGroupRejectsForeignVPC(t *testing.T) {
	ctx := context.Background()
	mock := &mockELB{}
	mock.describeTargetGroupsFn = func(*elbv2.DescribeTargetGroupsInput) (*elbv2.DescribeTargetGroupsOutput, error) {
		return &elbv2.DescribeTargetGroupsOutput{TargetGroups: []elbv2types.TargetGroup{{
			TargetGroupArn: aws.String("tg-stale"),
			VpcId:          aws.String("vpc-other"),
		}}}, nil
	}
	mock.createTargetGroupFn = func(*elbv2.CreateTargetGroupInput) (*elbv2.CreateTargetGroupOutput, error) {
		t.Fatal("CreateTargetGroup must not be called for an existing target group")
		return nil, nil
	}
	mock.modifyTargetGroupFn = func(in *elbv2.ModifyTargetGroupInput) (*elbv2.ModifyTargetGroupOutput, error) {
		t.Fatal("ModifyTargetGroup must not be called for a target group in a foreign VPC")
		return nil, nil
	}

	_, err := newSDKClient(mock).EnsureTargetGroup(ctx, testConfig(), testQuorum, 2379)
	if err == nil {
		t.Fatal("EnsureTargetGroup must reject a same-named target group in a foreign VPC")
	}
	if !strings.Contains(err.Error(), "vpc-other") || !strings.Contains(err.Error(), testVPCAlt) {
		t.Fatalf("error should name both VPCs for the operator, got: %v", err)
	}
}

func TestSDKEnsureListener(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig()

	t.Run("creates a TCP forward listener", func(t *testing.T) {
		mock := &mockELB{}
		var created *elbv2.CreateListenerInput
		mock.createListenerFn = func(in *elbv2.CreateListenerInput) (*elbv2.CreateListenerOutput, error) {
			created = in
			return &elbv2.CreateListenerOutput{}, nil
		}
		if err := newSDKClient(mock).EnsureListener(ctx, cfg, testLBARN, testQuorum, 2379, testTGARN); err != nil {
			t.Fatalf("EnsureListener: %v", err)
		}
		if created == nil {
			t.Fatal("CreateListener was not called")
		}
		if aws.ToString(created.LoadBalancerArn) != testLBARN || created.Protocol != elbv2types.ProtocolEnumTcp ||
			aws.ToInt32(created.Port) != 2379 {
			t.Errorf("CreateListener input = %+v", created)
		}
		if len(created.DefaultActions) != 1 ||
			created.DefaultActions[0].Type != elbv2types.ActionTypeEnumForward ||
			aws.ToString(created.DefaultActions[0].TargetGroupArn) != testTGARN {
			t.Errorf("default action = %+v", created.DefaultActions)
		}
		if got := tagMap(created.Tags); got[testTagCluster] != testQuorum {
			t.Errorf("listener tags = %v", got)
		}
	})

	t.Run("accepts an idempotent listener", func(t *testing.T) {
		mock := &mockELB{}
		mock.describeListenersFn = func(*elbv2.DescribeListenersInput) (*elbv2.DescribeListenersOutput, error) {
			return &elbv2.DescribeListenersOutput{Listeners: []elbv2types.Listener{{
				Port: aws.Int32(2379),
				DefaultActions: []elbv2types.Action{{
					Type: elbv2types.ActionTypeEnumForward, TargetGroupArn: aws.String(testTGARN),
				}},
			}}}, nil
		}
		mock.createListenerFn = func(*elbv2.CreateListenerInput) (*elbv2.CreateListenerOutput, error) {
			t.Fatal("CreateListener must not be called when the listener already matches")
			return nil, nil
		}
		if err := newSDKClient(mock).EnsureListener(ctx, cfg, testLBARN, testQuorum, 2379, testTGARN); err != nil {
			t.Fatalf("EnsureListener: %v", err)
		}
	})

	t.Run("rejects a port that forwards elsewhere", func(t *testing.T) {
		mock := &mockELB{}
		mock.describeListenersFn = func(*elbv2.DescribeListenersInput) (*elbv2.DescribeListenersOutput, error) {
			return &elbv2.DescribeListenersOutput{Listeners: []elbv2types.Listener{{
				Port: aws.Int32(2379),
				DefaultActions: []elbv2types.Action{{
					Type: elbv2types.ActionTypeEnumForward, TargetGroupArn: aws.String("tg-other"),
				}},
			}}}, nil
		}
		err := newSDKClient(mock).EnsureListener(ctx, cfg, testLBARN, testQuorum, 2379, testTGARN)
		if !errors.Is(err, ErrListenerConflict) {
			t.Fatalf("EnsureListener = %v, want ErrListenerConflict", err)
		}
	})
}

func TestSDKDeleteQuorum(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig()

	mock := &mockELB{}
	var deletedListeners []string
	var deleteCalls int
	mock.describeLoadBalancersFn = func(*elbv2.DescribeLoadBalancersInput) (*elbv2.DescribeLoadBalancersOutput, error) {
		return &elbv2.DescribeLoadBalancersOutput{LoadBalancers: []elbv2types.LoadBalancer{{
			LoadBalancerArn: aws.String(testLBARN),
		}}}, nil
	}
	mock.describeListenersFn = func(*elbv2.DescribeListenersInput) (*elbv2.DescribeListenersOutput, error) {
		return &elbv2.DescribeListenersOutput{Listeners: []elbv2types.Listener{
			{ListenerArn: aws.String(testListenerID), Port: aws.Int32(2379)},
			{ListenerArn: aws.String("listener-other"), Port: aws.Int32(2380)},
		}}, nil
	}
	mock.describeTagsFn = func(in *elbv2.DescribeTagsInput) (*elbv2.DescribeTagsOutput, error) {
		var out elbv2.DescribeTagsOutput
		for _, arn := range in.ResourceArns {
			quorum := "other"
			if arn == testListenerID {
				quorum = testQuorum
			}
			out.TagDescriptions = append(out.TagDescriptions, elbv2types.TagDescription{
				ResourceArn: aws.String(arn),
				Tags:        []elbv2types.Tag{{Key: aws.String(testTagCluster), Value: aws.String(quorum)}},
			})
		}
		return &out, nil
	}
	mock.deleteListenerFn = func(in *elbv2.DeleteListenerInput) (*elbv2.DeleteListenerOutput, error) {
		deletedListeners = append(deletedListeners, aws.ToString(in.ListenerArn))
		return &elbv2.DeleteListenerOutput{}, nil
	}
	mock.describeTargetGroupsFn = func(in *elbv2.DescribeTargetGroupsInput) (*elbv2.DescribeTargetGroupsOutput, error) {
		if len(in.Names) != 1 || in.Names[0] != "quorum-a-tg" {
			t.Fatalf("DescribeTargetGroups names = %v, want [quorum-a-tg]", in.Names)
		}
		return &elbv2.DescribeTargetGroupsOutput{TargetGroups: []elbv2types.TargetGroup{{
			TargetGroupArn: aws.String(testTGARN),
		}}}, nil
	}
	mock.deleteTargetGroupFn = func(in *elbv2.DeleteTargetGroupInput) (*elbv2.DeleteTargetGroupOutput, error) {
		deleteCalls++
		if aws.ToString(in.TargetGroupArn) != testTGARN {
			t.Fatalf("DeleteTargetGroup ARN = %q", aws.ToString(in.TargetGroupArn))
		}
		if deleteCalls == 1 {
			return nil, fmt.Errorf("ResourceInUse: target group still attached to a listener")
		}
		return &elbv2.DeleteTargetGroupOutput{}, nil
	}

	client := newSDKClient(mock)
	client.retries = 3
	client.retryInterval = 0
	if err := client.DeleteQuorum(ctx, cfg, testQuorum); err != nil {
		t.Fatalf("DeleteQuorum: %v", err)
	}
	if len(deletedListeners) != 1 || deletedListeners[0] != testListenerID {
		t.Fatalf("deleted listeners = %v, want only listener-quorum-a", deletedListeners)
	}
	if deleteCalls != 2 {
		t.Fatalf("DeleteTargetGroup calls = %d, want 2 (one in-use retry)", deleteCalls)
	}
}

func TestSDKDeleteTargetGroupRetryExhausted(t *testing.T) {
	ctx := context.Background()
	mock := &mockELB{}
	mock.describeTargetGroupsFn = func(*elbv2.DescribeTargetGroupsInput) (*elbv2.DescribeTargetGroupsOutput, error) {
		return &elbv2.DescribeTargetGroupsOutput{TargetGroups: []elbv2types.TargetGroup{{
			TargetGroupArn: aws.String(testTGARN),
		}}}, nil
	}
	mock.deleteTargetGroupFn = func(*elbv2.DeleteTargetGroupInput) (*elbv2.DeleteTargetGroupOutput, error) {
		return nil, fmt.Errorf("ResourceInUse")
	}
	client := newSDKClient(mock)
	client.retries = 2
	client.retryInterval = 0
	if err := client.DeleteQuorum(ctx, testConfig(), testQuorum); err == nil {
		t.Fatal("DeleteQuorum must fail when the target group never becomes deletable")
	}
}

func TestSDKTargetHealth(t *testing.T) {
	ctx := context.Background()
	mock := &mockELB{}
	mock.describeTargetHealthFn = func(*elbv2.DescribeTargetHealthInput) (*elbv2.DescribeTargetHealthOutput, error) {
		return &elbv2.DescribeTargetHealthOutput{TargetHealthDescriptions: []elbv2types.TargetHealthDescription{
			{TargetHealth: &elbv2types.TargetHealth{State: elbv2types.TargetHealthStateEnumHealthy}},
			{TargetHealth: &elbv2types.TargetHealth{State: elbv2types.TargetHealthStateEnumUnhealthy}},
			{TargetHealth: &elbv2types.TargetHealth{State: elbv2types.TargetHealthStateEnumHealthy}},
		}}, nil
	}
	health, err := newSDKClient(mock).TargetHealth(ctx, testTGARN)
	if err != nil {
		t.Fatalf("TargetHealth: %v", err)
	}
	if health.Total != 3 || health.Healthy != 2 || health.AllHealthy() {
		t.Fatalf("TargetHealth = %+v, want total 3 healthy 2", health)
	}
}

func TestSDKDeleteLoadBalancerIfEmpty(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig()

	t.Run("refuses while a listener exists", func(t *testing.T) {
		mock := &mockELB{}
		mock.describeLoadBalancersFn = func(*elbv2.DescribeLoadBalancersInput) (*elbv2.DescribeLoadBalancersOutput, error) {
			return &elbv2.DescribeLoadBalancersOutput{LoadBalancers: []elbv2types.LoadBalancer{{
				LoadBalancerArn: aws.String(testLBARN),
			}}}, nil
		}
		mock.describeListenersFn = func(*elbv2.DescribeListenersInput) (*elbv2.DescribeListenersOutput, error) {
			return &elbv2.DescribeListenersOutput{Listeners: []elbv2types.Listener{{ListenerArn: aws.String("l")}}}, nil
		}
		mock.deleteLoadBalancerFn = func(*elbv2.DeleteLoadBalancerInput) (*elbv2.DeleteLoadBalancerOutput, error) {
			t.Fatal("DeleteLoadBalancer must not be called while listeners exist")
			return nil, nil
		}
		if err := newSDKClient(mock).DeleteLoadBalancerIfEmpty(ctx, cfg); !errors.Is(err, ErrLoadBalancerNotEmpty) {
			t.Fatalf("DeleteLoadBalancerIfEmpty = %v, want ErrLoadBalancerNotEmpty", err)
		}
	})

	t.Run("deletes an idle load balancer", func(t *testing.T) {
		mock := &mockELB{}
		var deleted string
		mock.describeLoadBalancersFn = func(*elbv2.DescribeLoadBalancersInput) (*elbv2.DescribeLoadBalancersOutput, error) {
			return &elbv2.DescribeLoadBalancersOutput{LoadBalancers: []elbv2types.LoadBalancer{{
				LoadBalancerArn: aws.String(testLBARN),
			}}}, nil
		}
		mock.deleteLoadBalancerFn = func(in *elbv2.DeleteLoadBalancerInput) (*elbv2.DeleteLoadBalancerOutput, error) {
			deleted = aws.ToString(in.LoadBalancerArn)
			return &elbv2.DeleteLoadBalancerOutput{}, nil
		}
		if err := newSDKClient(mock).DeleteLoadBalancerIfEmpty(ctx, cfg); err != nil {
			t.Fatalf("DeleteLoadBalancerIfEmpty: %v", err)
		}
		if deleted != testLBARN {
			t.Fatalf("deleted load balancer = %q", deleted)
		}
	})
}

// existingLB returns a mock whose fleet NLB already exists with the given
// cross-zone attribute value, counting ModifyLoadBalancerAttributes calls.
func existingLB(crossZone string, modifies *int) *mockELB {
	mock := &mockELB{}
	mock.describeLoadBalancersFn = func(*elbv2.DescribeLoadBalancersInput) (*elbv2.DescribeLoadBalancersOutput, error) {
		return &elbv2.DescribeLoadBalancersOutput{LoadBalancers: []elbv2types.LoadBalancer{{
			LoadBalancerArn: aws.String(testLBARN),
			DNSName:         aws.String("eqo-vip.elb.amazonaws.com"),
		}}}, nil
	}
	mock.describeLoadBalancerAttributesFn = func(in *elbv2.DescribeLoadBalancerAttributesInput) (*elbv2.DescribeLoadBalancerAttributesOutput, error) {
		if aws.ToString(in.LoadBalancerArn) != testLBARN {
			return nil, fmt.Errorf("DescribeLoadBalancerAttributes ARN = %q", aws.ToString(in.LoadBalancerArn))
		}
		return &elbv2.DescribeLoadBalancerAttributesOutput{Attributes: []elbv2types.LoadBalancerAttribute{
			{Key: aws.String("deletion_protection.enabled"), Value: aws.String("false")},
			{Key: aws.String("load_balancing.cross_zone.enabled"), Value: aws.String(crossZone)},
		}}, nil
	}
	mock.modifyLoadBalancerAttributesFn = func(*elbv2.ModifyLoadBalancerAttributesInput) (*elbv2.ModifyLoadBalancerAttributesOutput, error) {
		*modifies++
		return &elbv2.ModifyLoadBalancerAttributesOutput{}, nil
	}
	return mock
}

func TestSDKEnsureLoadBalancerChecksBeforeSetting(t *testing.T) {
	ctx := context.Background()

	t.Run("cross-zone already enabled issues no modify", func(t *testing.T) {
		var modifies int
		lb, err := newSDKClient(existingLB(testTrue, &modifies)).EnsureLoadBalancer(ctx, testConfig())
		if err != nil {
			t.Fatalf("EnsureLoadBalancer: %v", err)
		}
		if lb.ARN != testLBARN {
			t.Fatalf("EnsureLoadBalancer = %+v", lb)
		}
		if modifies != 0 {
			t.Fatalf("ModifyLoadBalancerAttributes calls = %d, want 0", modifies)
		}
	})

	t.Run("cross-zone disabled is enabled exactly once", func(t *testing.T) {
		var modifies int
		if _, err := newSDKClient(existingLB("false", &modifies)).EnsureLoadBalancer(ctx, testConfig()); err != nil {
			t.Fatalf("EnsureLoadBalancer: %v", err)
		}
		if modifies != 1 {
			t.Fatalf("ModifyLoadBalancerAttributes calls = %d, want 1", modifies)
		}
	})

	t.Run("a new load balancer is set without a describe", func(t *testing.T) {
		var modifies int
		mock := existingLB("false", &modifies)
		mock.describeLoadBalancersFn = func(*elbv2.DescribeLoadBalancersInput) (*elbv2.DescribeLoadBalancersOutput, error) {
			return nil, &elbv2types.LoadBalancerNotFoundException{}
		}
		mock.createLoadBalancerFn = func(*elbv2.CreateLoadBalancerInput) (*elbv2.CreateLoadBalancerOutput, error) {
			return &elbv2.CreateLoadBalancerOutput{LoadBalancers: []elbv2types.LoadBalancer{{
				LoadBalancerArn: aws.String(testLBARN),
			}}}, nil
		}
		mock.describeLoadBalancerAttributesFn = func(*elbv2.DescribeLoadBalancerAttributesInput) (*elbv2.DescribeLoadBalancerAttributesOutput, error) {
			t.Fatal("DescribeLoadBalancerAttributes must not be called for a load balancer just created")
			return nil, nil
		}
		if _, err := newSDKClient(mock).EnsureLoadBalancer(ctx, testConfig()); err != nil {
			t.Fatalf("EnsureLoadBalancer: %v", err)
		}
		if modifies != 1 {
			t.Fatalf("ModifyLoadBalancerAttributes calls = %d, want 1", modifies)
		}
	})
}

// callCounts tallies the target-group write calls of one EnsureTargetGroup.
type callCounts struct {
	modifyTargetGroup, modifyAttributes, describeAttributes int
}

// existingTG returns a mock whose target group exists in the fleet VPC with
// the given health-check interval and deregistration attributes.
func existingTG(interval int32, attrs map[string]string, calls *callCounts) *mockELB {
	mock := &mockELB{}
	mock.describeTargetGroupsFn = func(*elbv2.DescribeTargetGroupsInput) (*elbv2.DescribeTargetGroupsOutput, error) {
		return &elbv2.DescribeTargetGroupsOutput{TargetGroups: []elbv2types.TargetGroup{{
			TargetGroupArn:             aws.String(testTGExisting),
			VpcId:                      aws.String(testVPCAlt),
			HealthCheckProtocol:        elbv2types.ProtocolEnumTcp,
			HealthCheckPort:            aws.String("traffic-port"),
			HealthCheckIntervalSeconds: aws.Int32(interval),
			HealthCheckTimeoutSeconds:  aws.Int32(healthCheckTimeoutSeconds),
			HealthyThresholdCount:      aws.Int32(healthyThresholdCount),
			UnhealthyThresholdCount:    aws.Int32(unhealthyThresholdCount),
		}}}, nil
	}
	mock.describeTargetGroupAttributesFn = func(in *elbv2.DescribeTargetGroupAttributesInput) (*elbv2.DescribeTargetGroupAttributesOutput, error) {
		calls.describeAttributes++
		if aws.ToString(in.TargetGroupArn) != testTGExisting {
			return nil, fmt.Errorf("DescribeTargetGroupAttributes ARN = %q", aws.ToString(in.TargetGroupArn))
		}
		out := &elbv2.DescribeTargetGroupAttributesOutput{}
		for k, v := range attrs {
			out.Attributes = append(out.Attributes, elbv2types.TargetGroupAttribute{Key: aws.String(k), Value: aws.String(v)})
		}
		return out, nil
	}
	mock.modifyTargetGroupFn = func(*elbv2.ModifyTargetGroupInput) (*elbv2.ModifyTargetGroupOutput, error) {
		calls.modifyTargetGroup++
		return &elbv2.ModifyTargetGroupOutput{}, nil
	}
	mock.modifyTargetGroupAttributesFn = func(*elbv2.ModifyTargetGroupAttributesInput) (*elbv2.ModifyTargetGroupAttributesOutput, error) {
		calls.modifyAttributes++
		return &elbv2.ModifyTargetGroupAttributesOutput{}, nil
	}
	return mock
}

func matchingTGAttributes() map[string]string {
	return map[string]string{
		"deregistration_delay.timeout_seconds":                "0",
		"deregistration_delay.connection_termination.enabled": testTrue,
		"stickiness.enabled":                                  "false",
	}
}

func TestSDKEnsureTargetGroupChecksBeforeSetting(t *testing.T) {
	ctx := context.Background()

	t.Run("a converged target group issues no modify", func(t *testing.T) {
		var calls callCounts
		arn, err := newSDKClient(existingTG(healthCheckIntervalSeconds, matchingTGAttributes(), &calls)).
			EnsureTargetGroup(ctx, testConfig(), testQuorum, 2379)
		if err != nil {
			t.Fatalf("EnsureTargetGroup: %v", err)
		}
		if arn != testTGExisting {
			t.Fatalf("EnsureTargetGroup ARN = %q", arn)
		}
		if calls.modifyTargetGroup != 0 || calls.modifyAttributes != 0 {
			t.Fatalf("ModifyTargetGroup/ModifyTargetGroupAttributes calls = %d/%d, want 0/0",
				calls.modifyTargetGroup, calls.modifyAttributes)
		}
	})

	t.Run("a drifted health-check interval is modified once", func(t *testing.T) {
		var calls callCounts
		if _, err := newSDKClient(existingTG(30, matchingTGAttributes(), &calls)).
			EnsureTargetGroup(ctx, testConfig(), testQuorum, 2379); err != nil {
			t.Fatalf("EnsureTargetGroup: %v", err)
		}
		if calls.modifyTargetGroup != 1 || calls.modifyAttributes != 0 {
			t.Fatalf("ModifyTargetGroup/ModifyTargetGroupAttributes calls = %d/%d, want 1/0",
				calls.modifyTargetGroup, calls.modifyAttributes)
		}
	})

	t.Run("drifted attributes are modified once", func(t *testing.T) {
		var calls callCounts
		attrs := matchingTGAttributes()
		attrs["deregistration_delay.timeout_seconds"] = "300"
		if _, err := newSDKClient(existingTG(healthCheckIntervalSeconds, attrs, &calls)).
			EnsureTargetGroup(ctx, testConfig(), testQuorum, 2379); err != nil {
			t.Fatalf("EnsureTargetGroup: %v", err)
		}
		if calls.modifyTargetGroup != 0 || calls.modifyAttributes != 1 {
			t.Fatalf("ModifyTargetGroup/ModifyTargetGroupAttributes calls = %d/%d, want 0/1",
				calls.modifyTargetGroup, calls.modifyAttributes)
		}
	})

	t.Run("a new target group sets attributes without a describe", func(t *testing.T) {
		var calls callCounts
		mock := existingTG(healthCheckIntervalSeconds, nil, &calls)
		mock.describeTargetGroupsFn = func(*elbv2.DescribeTargetGroupsInput) (*elbv2.DescribeTargetGroupsOutput, error) {
			return nil, &elbv2types.TargetGroupNotFoundException{}
		}
		mock.createTargetGroupFn = func(*elbv2.CreateTargetGroupInput) (*elbv2.CreateTargetGroupOutput, error) {
			return &elbv2.CreateTargetGroupOutput{TargetGroups: []elbv2types.TargetGroup{{
				TargetGroupArn: aws.String(testTGExisting),
			}}}, nil
		}
		if _, err := newSDKClient(mock).EnsureTargetGroup(ctx, testConfig(), testQuorum, 2379); err != nil {
			t.Fatalf("EnsureTargetGroup: %v", err)
		}
		if calls.describeAttributes != 0 || calls.modifyTargetGroup != 0 || calls.modifyAttributes != 1 {
			t.Fatalf("describe/modify/modifyAttributes calls = %d/%d/%d, want 0/0/1",
				calls.describeAttributes, calls.modifyTargetGroup, calls.modifyAttributes)
		}
	})
}

// listenersFixture returns n listeners, every third one tagged for testQuorum.
func listenersFixture(n int) (listeners []elbv2types.Listener, mine []string) {
	for i := range n {
		arn := fmt.Sprintf("listener-%d", i)
		listeners = append(listeners, elbv2types.Listener{ListenerArn: aws.String(arn), Port: aws.Int32(int32(2379 + i))})
		if i%3 == 0 {
			mine = append(mine, arn)
		}
	}
	return listeners, mine
}

func TestSDKDeleteQuorumBatchesDescribeTags(t *testing.T) {
	ctx := context.Background()
	listeners, mine := listenersFixture(45)

	newMock := func(tagsFn func(*elbv2.DescribeTagsInput) (*elbv2.DescribeTagsOutput, error), deleted *[]string) *mockELB {
		mock := &mockELB{}
		mock.describeLoadBalancersFn = func(*elbv2.DescribeLoadBalancersInput) (*elbv2.DescribeLoadBalancersOutput, error) {
			return &elbv2.DescribeLoadBalancersOutput{LoadBalancers: []elbv2types.LoadBalancer{{
				LoadBalancerArn: aws.String(testLBARN),
			}}}, nil
		}
		mock.describeListenersFn = func(*elbv2.DescribeListenersInput) (*elbv2.DescribeListenersOutput, error) {
			return &elbv2.DescribeListenersOutput{Listeners: listeners}, nil
		}
		mock.describeTagsFn = tagsFn
		mock.deleteListenerFn = func(in *elbv2.DeleteListenerInput) (*elbv2.DeleteListenerOutput, error) {
			*deleted = append(*deleted, aws.ToString(in.ListenerArn))
			return &elbv2.DeleteListenerOutput{}, nil
		}
		return mock
	}
	describe := func(arns []string) *elbv2.DescribeTagsOutput {
		out := &elbv2.DescribeTagsOutput{}
		for _, arn := range arns {
			quorum := "other"
			if slices.Contains(mine, arn) {
				quorum = testQuorum
			}
			out.TagDescriptions = append(out.TagDescriptions, elbv2types.TagDescription{
				ResourceArn: aws.String(arn),
				Tags:        []elbv2types.Tag{{Key: aws.String(testTagCluster), Value: aws.String(quorum)}},
			})
		}
		return out
	}

	t.Run("45 listeners take 3 DescribeTags calls of at most 20", func(t *testing.T) {
		var sizes []int
		var deleted []string
		mock := newMock(func(in *elbv2.DescribeTagsInput) (*elbv2.DescribeTagsOutput, error) {
			sizes = append(sizes, len(in.ResourceArns))
			return describe(in.ResourceArns), nil
		}, &deleted)
		if err := newSDKClient(mock).DeleteQuorum(ctx, testConfig(), testQuorum); err != nil {
			t.Fatalf("DeleteQuorum: %v", err)
		}
		if !slices.Equal(sizes, []int{20, 20, 5}) {
			t.Fatalf("DescribeTags batch sizes = %v, want [20 20 5]", sizes)
		}
		if !slices.Equal(deleted, mine) {
			t.Fatalf("deleted listeners = %v, want exactly the quorum's %v", deleted, mine)
		}
	})

	t.Run("a vanished listener in a batch falls back to one call per listener", func(t *testing.T) {
		var deleted []string
		mock := newMock(func(in *elbv2.DescribeTagsInput) (*elbv2.DescribeTagsOutput, error) {
			if slices.Contains(in.ResourceArns, "listener-1") {
				return nil, &elbv2types.ListenerNotFoundException{}
			}
			return describe(in.ResourceArns), nil
		}, &deleted)
		if err := newSDKClient(mock).DeleteQuorum(ctx, testConfig(), testQuorum); err != nil {
			t.Fatalf("DeleteQuorum: %v", err)
		}
		if !slices.Equal(deleted, mine) {
			t.Fatalf("deleted listeners = %v, want exactly the quorum's %v", deleted, mine)
		}
	})
}
