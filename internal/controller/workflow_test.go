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

package controller

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awssts"
	"github.com/openshift/etcd-multicluster-control-operator/internal/fleet"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

func TestWorkflowPrecedence(t *testing.T) {
	held := waitForWorkflow(workflowHeld, requeuePKI)
	cases := []struct {
		name  string
		facts workflowFacts
		want  workflowDecision
	}{
		{"deletion wins", workflowFacts{deleting: true, paused: true, maintenanceHeld: true, inPlacePending: true,
			driftPending: true, quorumLost: true}, waitForWorkflow(workflowDeleting, 0)},
		{"pause wins", workflowFacts{paused: true, maintenanceHeld: true, inPlacePending: true,
			driftPending: true, quorumLost: true}, waitForWorkflow(workflowPaused, 0)},
		{"maintenance wins before placement", workflowFacts{maintenanceHeld: true, inPlacePending: true, driftPending: true},
			workflowDecision{state: workflowHeld, action: workflowResume, op: workflowOpMaintenanceGate}},
		{"maintenance holds membership", workflowFacts{stage: workflowBeforeMembership, maintenanceHeld: true},
			waitForWorkflow(workflowHeld, maintenanceStepRequeue)},
		{"maintenance holds the watchdog", workflowFacts{stage: workflowInPlaceHook, maintenanceHeld: true},
			waitForWorkflow(workflowHeld, maintenanceStepRequeue)},
		{"in-place intent resumes before placement", workflowFacts{inPlacePending: true, driftPending: true},
			workflowDecision{state: workflowUpdating, action: workflowResume, op: workflowOpInPlaceIntent}},
		{"drift holds the watchdog", workflowFacts{stage: workflowInPlaceHook, driftPending: true}, held},
		{"drift return checked before membership", workflowFacts{stage: workflowBeforeMembership, driftPending: true},
			workflowDecision{state: workflowHeld, action: workflowResume, op: workflowOpDriftResolve}},
		{"pending drift holds membership", workflowFacts{stage: workflowBeforeMembership, driftPending: true, driftChecked: true}, held},
		{"in-place still pending after drift release", workflowFacts{stage: workflowBeforeMembership, inPlacePending: true, driftChecked: true}, held},
		{"early drift release allows membership", workflowFacts{stage: workflowBeforeMembership, driftChecked: true},
			workflowDecision{state: workflowScaling, action: workflowStart, op: workflowOpMembership}},
		{"prerequisite blocked", workflowFacts{blocked: true}, waitForWorkflow(workflowBlocked, requeuePKI)},
		{"awaiting founder scheduling", workflowFacts{stage: workflowAfterHealth, awaitingScheduling: true},
			waitForWorkflow(workflowProvisioning, requeuePKI)},
		{"awaiting restore founder", workflowFacts{stage: workflowAfterHealth, restorePending: true},
			waitForWorkflow(workflowRestoring, requeuePKI)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := decideWorkflow(tc.facts); got != tc.want {
				t.Fatalf("decideWorkflow() = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestObservedWorkflow(t *testing.T) {
	held := waitForWorkflow(workflowHeld, requeuePKI)
	heldSteady := waitForWorkflow(workflowHeld, requeueSteady)
	healthy := workflowFacts{stage: workflowAfterHealth, probed: true, bootstrapped: true, allReady: true, healthy: true}
	cases := []struct {
		name string
		set  func(*workflowFacts)
		want workflowDecision
	}{
		{"maintenance holds degraded recovery", func(f *workflowFacts) {
			f.maintenanceHeld, f.healthy, f.successorInFlight, f.autoReplacementEligible = true, false, true, true
		}, waitForWorkflow(workflowHeld, maintenanceStepRequeue)},
		{"maintenance holds update drift and steady", func(f *workflowFacts) {
			f.maintenanceHeld, f.maintenanceDue = true, true
		}, waitForWorkflow(workflowHeld, maintenanceStepRequeue)},
		{"missing voting roster", func(f *workflowFacts) {
			f.quorumUnknown, f.rosterUnmeasured, f.successorInFlight = true, true, true
		}, held},
		{"unknown quorum", func(f *workflowFacts) {
			f.quorumUnknown, f.autoReplacementEligible = true, true
		}, heldSteady},
		{"unknown quorum behind drift", func(f *workflowFacts) {
			f.quorumUnknown, f.driftPending, f.autoReplacementEligible = true, true, true
		}, held},
		{"confirmed loss behind drift", func(f *workflowFacts) {
			f.quorumLost, f.driftPending, f.successorInFlight, f.autoReplacementEligible = true, true, true, true
		}, heldSteady},
		{"confirmed loss without drift", func(f *workflowFacts) {
			f.quorumLost, f.healthy, f.successorInFlight, f.autoReplacementEligible = true, false, true, true
		}, heldSteady},
		{"pending drift holds degraded replacement", func(f *workflowFacts) {
			f.driftPending, f.allReady, f.successorInFlight, f.autoReplacementEligible = true, false, true, true
		}, held},
		{"pending drift holds an unhealthy ready quorum", func(f *workflowFacts) {
			f.driftPending, f.healthy, f.autoReplacementEligible = true, false, true
		}, held},
		{"healthy quorum behind drift only checks return proof", func(f *workflowFacts) {
			f.driftPending, f.membershipHeld, f.maintenanceDue = true, true, true
		}, workflowDecision{state: workflowHeld, action: workflowResume, op: workflowOpDriftResolve, requeue: requeuePKI}},
		{"late release skips cleanup", func(f *workflowFacts) {
			f.membershipHeld, f.updateChecked, f.driftRollChecked, f.maintenanceDue = true, true, true, true
		}, held},
		{"membership change consumes the disruption", func(f *workflowFacts) {
			f.membershipChanged, f.autoReplacementEligible, f.maintenanceDue = true, true, true
		}, waitForWorkflow(workflowScaling, requeueSteady)},
		{"degraded successor precedes new replacement", func(f *workflowFacts) {
			f.healthy, f.successorInFlight, f.autoReplacementEligible = false, true, true
		}, workflowDecision{state: workflowUpdating, action: workflowResume, op: workflowOpDriveSuccessor, requeue: requeueSteady}},
		{"unready successor still drives", func(f *workflowFacts) {
			f.allReady, f.successorInFlight = false, true
		}, workflowDecision{state: workflowUpdating, action: workflowResume, op: workflowOpDriveSuccessor, requeue: requeuePKI}},
		{"degraded automatic replacement", func(f *workflowFacts) {
			f.allReady, f.autoReplacementEligible = false, true
		}, workflowDecision{state: workflowUpdating, action: workflowStart, op: workflowOpAutoReplacement, requeue: requeuePKI}},
		{"unhealthy without recovery", func(f *workflowFacts) { f.healthy = false }, heldSteady},
		{"healthy founder finishes restore", func(f *workflowFacts) {
			f.restorePending, f.bootstrapped = true, false
		}, workflowDecision{state: workflowRestoring, action: workflowResume, op: workflowOpFinishRestore, requeue: requeuePKI}},
		{"update precedes drift and maintenance", func(f *workflowFacts) {
			f.maintenanceDue = true
		}, workflowDecision{state: workflowUpdating, action: workflowStart, op: workflowOpUpdate}},
		{"drift precedes maintenance after a no-op update", func(f *workflowFacts) {
			f.updateChecked, f.maintenanceDue = true, true
		}, workflowDecision{state: workflowDriftRolling, action: workflowStart, op: workflowOpDrift}},
		{"due maintenance", func(f *workflowFacts) {
			f.updateChecked, f.driftRollChecked, f.maintenanceDue = true, true, true
		}, workflowDecision{state: workflowMaintaining, action: workflowSteadyPass, op: workflowOpSteady}},
		{"steady after no-op update and drift", func(f *workflowFacts) {
			f.updateChecked, f.driftRollChecked = true, true
		}, workflowDecision{state: workflowSteady, action: workflowSteadyPass, op: workflowOpSteady}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			facts := healthy
			tc.set(&facts)
			if got := decideWorkflow(facts); got != tc.want {
				t.Fatalf("decideWorkflow() = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestWorkflowDriftIntentHolds(t *testing.T) {
	for _, tc := range []struct{ name, raw, reason string }{
		{"valid", `{"dataPlane":"plane","namespace":"fleet","member":"m","memberUID":"id","podName":"p"}`, reasonDriftRolling},
		{"unreadable", "{", reasonDriftIntentInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := &etcdclusterv1alpha1.EtcdCluster{
				ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{driftIntentAnnotation: tc.raw}},
			}
			if held, reason := workflowDisruptionHeld(q); !held || reason != tc.reason {
				t.Fatalf("workflowDisruptionHeld() = %t, %q, want true, %q", held, reason, tc.reason)
			}
			facts := workflowFactsFor(q, workflowBeforeMembership)
			facts.driftChecked = true
			held := waitForWorkflow(workflowHeld, requeuePKI)
			if got := decideWorkflow(facts); got != held {
				t.Fatalf("membership decision = %+v, want %+v", got, held)
			}
			facts.stage, facts.bootstrapped, facts.probed = workflowAfterHealth, true, true
			facts.successorInFlight, facts.autoReplacementEligible = true, true
			if got := decideWorkflow(facts); got != held {
				t.Fatalf("degraded decision = %+v, want %+v", got, held)
			}
			facts.healthy, facts.allReady, facts.maintenanceDue = true, true, true
			if got := decideWorkflow(facts); got.op != workflowOpDriftResolve || got.action != workflowResume {
				t.Fatalf("healthy decision = %+v, want only drift resolution", got)
			}
		})
	}
}

// workflowReadOnlyClient leaves write methods unimplemented so any API
// mutation, including a status write, fails the observation test.
type workflowReadOnlyClient struct {
	client.Client
	reader client.Reader
}

func (c workflowReadOnlyClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return c.reader.Get(ctx, key, obj, opts...)
}

func (c workflowReadOnlyClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return c.reader.List(ctx, list, opts...)
}

func TestObserveHealthOnlyReads(t *testing.T) {
	for _, tc := range []struct {
		name      string
		successor bool
	}{{name: "dead member"}, {name: "dead predecessor with an in-flight successor", successor: true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			q := &etcdclusterv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{Name: "observed", Namespace: fixtureNamespace}}
			q.Spec.Members, q.Status.AppliedImage = 3, fixtureImage
			const clusterID = "test-hub"
			namespace := fleet.Identity(clusterID, q.Namespace, q.Name)
			scheme := runtime.NewScheme()
			if err := etcdclusterv1alpha1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			var planes, members []client.Object
			var placements []memberPlacement
			probe := &failProbe{statuses: map[string]*clientv3.StatusResponse{}}
			for i := 1; i <= 3; i++ {
				name := fmt.Sprintf("m%d", i)
				p := memberPlacement{DataPlane: name, Member: name, NodeIP: fmt.Sprintf("192.0.2.%d", i),
					ClientNodePort: 32379, PeerNodePort: 32380, Exists: true, Bootstrapped: true}
				placements = append(placements, p)
				planes = append(planes, &etcdclusterv1alpha1.Dataplane{ObjectMeta: metav1.ObjectMeta{Name: name},
					Spec: etcdclusterv1alpha1.DataplaneSpec{STS: etcdclusterv1alpha1.STSAuth{RoleARN: testRoleARN, ClusterName: name}}})
				m := &memberv1alpha1.Member{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}}
				m.Spec.Image = fixtureImage
				id := uint64(i)
				ep := memberEndpoint(p)
				if i != 1 {
					m.Status.Image = fixtureImage
					m.Status.Conditions = []metav1.Condition{{Type: "PodRunning", Status: metav1.ConditionTrue}}
					probe.statuses[ep] = &clientv3.StatusResponse{
						Header: &etcdserverpb.ResponseHeader{ClusterId: fakeClusterID, MemberId: id, Revision: 12},
						Leader: 2, RaftTerm: 3, RaftIndex: 15,
					}
				}
				members = append(members, m)
				probe.members = append(probe.members, &etcdserverpb.Member{Name: name, ID: id, ClientURLs: []string{ep},
					PeerURLs: []string{memberPeerURL(p)}})
			}
			if tc.successor {
				placements = append(placements, memberPlacement{DataPlane: placements[0].DataPlane,
					Member: "successor", SuccessorOf: placements[0].Member})
			}
			remote := workflowReadOnlyClient{reader: fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(members...).Build()}
			cache := newDataplaneCache(testAWSRegion, "")
			cache.buildSTS = func(context.Context, awssts.Config) (client.Client, string, error) {
				return remote, "", nil
			}
			management := fake.NewClientBuilder().WithScheme(scheme).WithObjects(append(planes, q)...).Build()
			reconciler := &EtcdClusterReconciler{Client: workflowReadOnlyClient{reader: management},
				ClusterID: clusterID, dataplane: cache}
			probes := 0
			reconciler.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
				probes++
				return probe, nil
			}
			before := q.DeepCopy()
			health := reconciler.observeHealth(ctx, q, placements)
			if !reflect.DeepEqual(q, before) {
				t.Fatalf("observation mutated the input EtcdCluster: %+v", q)
			}
			if health.probeErr != nil || health.snap == nil || health.allReady || health.snap.Healthy || probes != 1 {
				t.Fatalf("expected one degraded health observation: %+v, probes=%d", health, probes)
			}
			if health.verdict.Status != metav1.ConditionFalse {
				t.Fatalf("expected an intact quorum despite the dead member: %+v", health.verdict)
			}
			if len(health.status.MemberStatuses) != 3 || health.status.MemberStatuses[1].RaftIndex == nil {
				t.Fatalf("missing survivor telemetry: %+v", health.status.MemberStatuses)
			}
		})
	}
}
