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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
)

// observeHeldQuorum is the read-only observation a HELD pass still makes
// (#15): a pass the persisted defrag claim or its durable recovery hold
// ends at the top-of-pass gate, or a pass a pinned rollback's new delete
// ends while it waits for fresh evidence, reports what the quorum answers
// NOW — the #21 QuorumLost floor, the survivors' telemetry the runbook
// picks the recovery source from, and the withdrawal of a QuorumHealthy
// the answers contradict — instead of leaving the previous pass's verdict
// standing through a real loss or a recovery.
//
// The sources are exactly the health phase's, read-only:
//
//   - the placements resolvePlacements reads (Dataplanes and Members on
//     the planes; an unreadable plane is a degraded placement, an
//     unresolvable set falls back to none) — for the expected member count
//     (spec, plus in-flight successors), the members' current client
//     endpoints, and the unreachable members the report names;
//   - the client endpoints of the previous pass's member statuses, so a
//     member whose plane cannot be read is still probed at its last-known
//     endpoint, and — while a drift restart is pending — the restart's own
//     baseline (pendingDriftBaseline), exactly as the health phase builds it;
//   - one probeHealth snapshot through the health probe (healthProbeFor,
//     else the quorum client): MemberList and per-endpoint Status RPCs only.
//
// What it writes is status alone, through persistStatus: the existing
// member statuses' endpoint, health and telemetry (every member's previous
// telemetry is cleared first, so a silent member keeps none and an answering
// one carries this probe's), the QuorumLost condition (reportQuorumVerdict),
// and QuorumHealthy only when the answers withdraw it (lost, unknown, or
// not healthy) — a held pass never asserts health. Placement, endpoints,
// known members, the maintenance state and every other condition are left
// as the pass read them, and the status merge's single-owner rules keep a
// concurrent claim or hold (mergeMaintenance) and every field this pass did
// not change; a status write never touches metadata, so the in-place
// intent, the step record, the drift record, the generation and the UID
// are out of its reach.
//
// It calls nothing that acts: no projection, no PKI or re-advertise, no
// membership, update, drift, canary, backup, maintenance driver, failure
// response or auto-replacement — and no part of it is a precondition of the
// hold: the caller's result is returned whatever the observation finds,
// and an observation that cannot be made (no endpoint, no probe) writes
// nothing. A quorum that has not completed its first healthy pass is never
// judged (the #21 floor's own precondition).
func (r *EtcdClusterReconciler) observeHeldQuorum(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) {
	if q.Status.AppliedImage == "" {
		return
	}
	log := logf.FromContext(ctx)

	placements, err := r.resolvePlacements(ctx, q)
	if err != nil {
		log.V(1).Info("Fell back to the recorded endpoints for a held pass's observation", "error", err)
		placements = nil
	}

	status := q.Status.DeepCopy()
	current := make(map[string]string, len(placements))
	for _, p := range placements {
		if p.Unreachable || p.Retiring || !p.adopted() || p.ClientNodePort == 0 {
			continue
		}
		current[p.Member] = memberEndpoint(p)
	}
	for i := range status.MemberStatuses {
		ms := &status.MemberStatuses[i]
		if ep, ok := current[ms.Name]; ok {
			ms.ClientEndpoint = ep
		}
		// No telemetry outlives the probe that observed it.
		ms.RaftTerm, ms.RaftIndex, ms.Revision = nil, nil, nil
	}

	expected := expectedMemberCount(q, placements)
	endpoints := probeEndpointsFor(placementEndpoints(placements), status.MemberStatuses)
	var baseline *driftBaseline
	if driftRestartPending(q) {
		baseline = pendingDriftBaseline(q, placements)
		expected = baseline.count
		endpoints = appendUniqueEndpoints(endpoints, baseline.endpoints...)
	}
	if len(endpoints) == 0 {
		log.V(1).Info("Skipped a held pass's observation: no member endpoint is known")
		return
	}
	snap, err := r.probeHealth(ctx, q, expected, endpoints, baseline)
	if err != nil {
		log.V(1).Info("Skipped a held pass's observation: the quorum could not be probed", "error", err)
		return
	}

	applySnapshotTelemetry(status, snap)
	q.Status.MemberStatuses = status.MemberStatuses
	r.reportQuorumVerdict(ctx, q, status, observedQuorumCondition(status, snap, placements))

	switch {
	case snap.QuorumLost:
		setCondition(ctx, r, q, conditionQuorumHealthy, metav1.ConditionFalse, "QuorumLost",
			quorumLostMessage(status, snap, placements))
	case snap.QuorumUnknown && snap.RosterUnmeasured:
		setCondition(ctx, r, q, conditionQuorumHealthy, metav1.ConditionUnknown, reasonQuorumEvidenceIncomplete,
			quorumEvidenceIncompleteMessage)
	case snap.QuorumUnknown:
		setCondition(ctx, r, q, conditionQuorumHealthy, metav1.ConditionUnknown, reasonQuorumUnknown,
			quorumUnknownMessage(status, snap, placements))
	case snap.RosterObserved:
		setCondition(ctx, r, q, conditionQuorumHealthy, metav1.ConditionUnknown, reasonQuorumUnknown,
			rosterObservedHealthMessage(status, snap, placements))
	case !snap.Healthy:
		setCondition(ctx, r, q, conditionQuorumHealthy, metav1.ConditionFalse, "Unhealthy",
			fmt.Sprintf("memberCount=%d learners=%d unstarted=%d unhealthyEndpoints=%d leader=%v",
				snap.MemberCount, snap.Learners, snap.Unstarted, len(snap.Errors), snap.HasLeader))
	}
}
