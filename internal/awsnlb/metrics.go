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

	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// Outcomes of one ELB API attempt, the "outcome" label of apiCalls.
const (
	outcomeSuccess   = "success"
	outcomeThrottled = "throttled"
	outcomeError     = "error"

	// callCounterID names the middleware; retryMiddlewareID is the SDK's
	// retry middleware, which the counter is placed after.
	callCounterID     = "EtcdMulticlusterELBCallCounter"
	retryMiddlewareID = "Retry"
)

// apiCalls counts ELB API attempts by SDK operation and outcome. The account
// shares one ELB API token bucket (40 tokens, 10 per second) across every
// ELBv2 action and every caller, including the plane load balancer
// controllers, so this counter is the operator's measured share of it (#37).
// The harness perf suite scrapes the name.
var apiCalls = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "etcd_multicluster_aws_elb_api_calls_total",
	Help: "ELB API attempts made by the aws-nlb provider, by operation and outcome (success, throttled, error).",
}, []string{"operation", "outcome"})

// poolListeners and poolSize are the pool-utilization surface (#36): listener
// count per pool NLB against the per-NLB slot count, and the number of NLBs.
var (
	poolListeners = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "etcd_multicluster_aws_nlb_listeners",
		Help: "Listeners on each NLB of the aws-nlb pool.",
	}, []string{"load_balancer"})
	poolSize = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "etcd_multicluster_aws_nlb_pool_size",
		Help: "NLBs in the aws-nlb pool.",
	})
)

func init() {
	metrics.Registry.MustRegister(apiCalls, poolListeners, poolSize)
}

// ObservePool publishes the pool snapshot to the utilization gauges. The
// listener gauge is rebuilt whole, so an NLB that left the pool does not
// linger at its last count.
func ObservePool(p Pool) {
	poolListeners.Reset()
	for _, lb := range p.LBs {
		poolListeners.WithLabelValues(lb.Name).Set(float64(len(lb.Listeners)))
	}
	poolSize.Set(float64(len(p.LBs)))
}

// callOutcome classifies the result of one ELB API attempt. Throttled is the
// API's own rate-limit answer; every other failure, including transport
// errors, is error.
func callOutcome(err error) string {
	if err == nil {
		return outcomeSuccess
	}
	if apiErr, ok := errors.AsType[smithy.APIError](err); ok {
		switch apiErr.ErrorCode() {
		case "Throttling", "ThrottlingException":
			return outcomeThrottled
		}
	}
	return outcomeError
}

// addCallCounter installs a Finalize middleware that counts every attempt of
// every ELB operation. It sits after the SDK's retry middleware, so a
// throttled attempt that adaptive retry then absorbs is still counted: the
// attempt spent a token even though the caller never saw the error.
func addCallCounter(stack *middleware.Stack) error {
	return stack.Finalize.Insert(middleware.FinalizeMiddlewareFunc(callCounterID,
		func(ctx context.Context, in middleware.FinalizeInput, next middleware.FinalizeHandler) (
			middleware.FinalizeOutput, middleware.Metadata, error,
		) {
			out, md, err := next.HandleFinalize(ctx, in)
			apiCalls.WithLabelValues(middleware.GetOperationName(ctx), callOutcome(err)).Inc()
			return out, md, err
		}), retryMiddlewareID, middleware.After)
}

// awsAPIOptions is the SDK middleware the provider adds to every client.
func awsAPIOptions() []func(*middleware.Stack) error {
	return []func(*middleware.Stack) error{addCallCounter}
}
