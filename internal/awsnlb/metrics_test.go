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
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	elbv2 "github.com/aws/aws-sdk-go-v2/service/elasticloadbalancingv2"
	"github.com/aws/smithy-go"
	dto "github.com/prometheus/client_model/go"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// stubHTTP answers every ELB request with the next canned response, so the
// real SDK middleware stack runs without a network.
type stubHTTP struct {
	responses []*http.Response
	requests  int
}

func (s *stubHTTP) Do(*http.Request) (*http.Response, error) {
	resp := s.responses[min(s.requests, len(s.responses)-1)]
	s.requests++
	return resp, nil
}

func xmlResponse(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"text/xml"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

const (
	// testOperation is the SDK operation the counter tests drive.
	testOperation = "DescribeTargetHealth"
	// Throttle error codes as the ELB API returns them.
	codeThrottling          = "Throttling"
	codeThrottlingException = "ThrottlingException"
	codeAccessDenied        = "AccessDenied"
)

const elbNamespace = "http://elasticloadbalancing.amazonaws.com/doc/2015-12-01/"

func errorXML(code string) string {
	return fmt.Sprintf(`<ErrorResponse xmlns=%q><Error><Type>Sender</Type><Code>%s</Code>`+
		`<Message>Rate exceeded</Message></Error><RequestId>req-1</RequestId></ErrorResponse>`, elbNamespace, code)
}

func counterValue(t *testing.T, outcome string) float64 {
	t.Helper()
	var m dto.Metric
	if err := apiCalls.WithLabelValues(testOperation, outcome).Write(&m); err != nil {
		t.Fatalf("reading counter: %v", err)
	}
	return m.GetCounter().GetValue()
}

func TestCallOutcome(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"no error", nil, outcomeSuccess},
		{codeThrottling, &smithy.GenericAPIError{Code: codeThrottling}, outcomeThrottled},
		{codeThrottlingException, &smithy.GenericAPIError{Code: codeThrottlingException}, outcomeThrottled},
		{"wrapped throttle", fmt.Errorf("operation error: %w", &smithy.GenericAPIError{Code: codeThrottling}), outcomeThrottled},
		{"other API error", &smithy.GenericAPIError{Code: codeAccessDenied}, outcomeError},
		{"transport error", errors.New("connection reset"), outcomeError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := callOutcome(tc.err); got != tc.want {
				t.Fatalf("callOutcome(%v) = %q, want %q", tc.err, got, tc.want)
			}
		})
	}
}

func TestAPICallsMetricIsRegistered(t *testing.T) {
	// A vector with no children is not gathered; touch one.
	apiCalls.WithLabelValues(testOperation, outcomeSuccess).Add(0)
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gathering controller-runtime registry: %v", err)
	}
	for _, f := range families {
		if f.GetName() == "etcd_multicluster_aws_elb_api_calls_total" {
			return
		}
	}
	t.Fatal("etcd_multicluster_aws_elb_api_calls_total is not in metrics.Registry")
}

// TestCallCounterCountsEveryAttempt drives a real elbv2 client: the counter
// sees each HTTP attempt (the unit of ELB API throttling), labelled with the
// SDK operation name, including a throttle that a retry then absorbs.
func TestCallCounterCountsEveryAttempt(t *testing.T) {
	ctx := context.Background()
	const emptyHealth = `<DescribeTargetHealthResponse xmlns="` + elbNamespace + `">` +
		`<DescribeTargetHealthResult><TargetHealthDescriptions/></DescribeTargetHealthResult>` +
		`<ResponseMetadata><RequestId>req-2</RequestId></ResponseMetadata></DescribeTargetHealthResponse>`

	stub := &stubHTTP{responses: []*http.Response{
		xmlResponse(http.StatusBadRequest, errorXML(codeThrottling)),
		xmlResponse(http.StatusOK, emptyHealth),
	}}
	client := elbv2.NewFromConfig(aws.Config{
		Region:           testRegion,
		Credentials:      aws.AnonymousCredentials{},
		HTTPClient:       stub,
		APIOptions:       awsAPIOptions(),
		RetryMaxAttempts: 2,
	})

	throttled := counterValue(t, outcomeThrottled)
	success := counterValue(t, outcomeSuccess)
	if _, err := client.DescribeTargetHealth(ctx, &elbv2.DescribeTargetHealthInput{TargetGroupArn: aws.String(testTGARN)}); err != nil {
		t.Fatalf("DescribeTargetHealth: %v", err)
	}
	if stub.requests != 2 {
		t.Fatalf("HTTP attempts = %d, want 2 (throttle, then retry)", stub.requests)
	}
	if got := counterValue(t, outcomeThrottled) - throttled; got != 1 {
		t.Errorf("throttled count delta = %v, want 1", got)
	}
	if got := counterValue(t, outcomeSuccess) - success; got != 1 {
		t.Errorf("success count delta = %v, want 1", got)
	}
}

func TestCallCounterCountsAPIError(t *testing.T) {
	ctx := context.Background()
	stub := &stubHTTP{responses: []*http.Response{xmlResponse(http.StatusForbidden, errorXML(codeAccessDenied))}}
	client := elbv2.NewFromConfig(aws.Config{
		Region:           testRegion,
		Credentials:      aws.AnonymousCredentials{},
		HTTPClient:       stub,
		APIOptions:       awsAPIOptions(),
		RetryMaxAttempts: 1,
	})

	before := counterValue(t, outcomeError)
	if _, err := client.DescribeTargetHealth(ctx, &elbv2.DescribeTargetHealthInput{TargetGroupArn: aws.String(testTGARN)}); err == nil {
		t.Fatal("DescribeTargetHealth must surface AccessDenied")
	}
	if got := counterValue(t, outcomeError) - before; got != 1 {
		t.Errorf("error count delta = %v, want 1", got)
	}
}

func TestLoadAWSConfigRetriesAdaptively(t *testing.T) {
	awsCfg, err := loadAWSConfig(context.Background(), testConfig())
	if err != nil {
		t.Fatalf("loadAWSConfig: %v", err)
	}
	if awsCfg.RetryMode != aws.RetryModeAdaptive {
		t.Errorf("RetryMode = %q, want %q", awsCfg.RetryMode, aws.RetryModeAdaptive)
	}
	if awsCfg.RetryMaxAttempts != 6 {
		t.Errorf("RetryMaxAttempts = %d, want 6", awsCfg.RetryMaxAttempts)
	}
	if awsCfg.Region != testRegion {
		t.Errorf("Region = %q, want %q", awsCfg.Region, testRegion)
	}
	if len(awsCfg.APIOptions) == 0 {
		t.Error("the ELB call counter middleware is not installed")
	}
}

// gaugeValues gathers a gauge family from controller-runtime's registry:
// label value (empty for an unlabelled gauge) -> value.
func gaugeValues(t *testing.T, name, label string) map[string]float64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gathering controller-runtime registry: %v", err)
	}
	out := map[string]float64{}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			key := ""
			for _, l := range m.GetLabel() {
				if l.GetName() == label {
					key = l.GetValue()
				}
			}
			out[key] = m.GetGauge().GetValue()
		}
	}
	return out
}

// TestObservePoolSetsTheUtilizationGauges: the pool-utilization surface #36
// asks for. A member that left the pool must not linger at its last count.
func TestObservePoolSetsTheUtilizationGauges(t *testing.T) {
	pool := testPool() // eqo-vip-0 with 2 listeners, eqo-vip-2 with 2
	ObservePool(pool)
	if got := gaugeValues(t, "etcd_multicluster_aws_nlb_pool_size", ""); got[""] != 2 {
		t.Fatalf("pool size = %v, want 2", got)
	}
	got := gaugeValues(t, "etcd_multicluster_aws_nlb_listeners", "load_balancer")
	if got["eqo-vip-0"] != 2 || got["eqo-vip-2"] != 2 || len(got) != 2 {
		t.Fatalf("listeners per NLB = %v, want eqo-vip-0 and eqo-vip-2 at 2 each", got)
	}

	pool.RemoveLB(2)
	pool.RemoveListener("l-a")
	ObservePool(pool)
	if got := gaugeValues(t, "etcd_multicluster_aws_nlb_pool_size", ""); got[""] != 1 {
		t.Fatalf("pool size = %v, want 1", got)
	}
	got = gaugeValues(t, "etcd_multicluster_aws_nlb_listeners", "load_balancer")
	if got["eqo-vip-0"] != 1 || len(got) != 1 {
		t.Fatalf("listeners per NLB = %v, want only eqo-vip-0 at 1", got)
	}
}
