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
	"errors"
	"testing"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
)

// healthEps are the three member client endpoints the #21 specs probe.
var healthEps = []string{
	"https://10.80.0.1:2379",
	"https://10.80.0.2:2379",
	"https://10.80.0.3:2379",
}

// survivorStatus is one answering survivor's local Status() answer.
func survivorStatus(leader uint64) *clientv3.StatusResponse {
	return &clientv3.StatusResponse{
		Header:    &etcdserverpb.ResponseHeader{Revision: 4242},
		Version:   fixtureVersion,
		Leader:    leader,
		RaftTerm:  12,
		RaftIndex: 777,
	}
}

// TestSnapshotOfSurvivesMemberListLoss pins the Defect B half of #21: a
// failed MemberList — the linearizable RPC that dies with the quorum — no
// longer aborts the snapshot. Every endpoint is still probed with a local
// Status(); the survivor's telemetry (raft term, raft index, store
// revision) is recorded, the silent endpoints land in Errors, and
// QuorumLost is decided from the per-endpoint answers alone.
func TestSnapshotOfSurvivesMemberListLoss(t *testing.T) {
	probe := &gateProbe{
		fakeCluster: &fakeCluster{listErr: errors.New("etcdserver: request timed out")},
		statuses: map[string]*clientv3.StatusResponse{
			// One of three answers, and it sees no leader.
			healthEps[1]: survivorStatus(0),
		},
	}

	snap := snapshotOf(context.Background(), probe, 3, healthEps, false)
	if snap.MemberListErr == nil {
		t.Fatal("the failed MemberList must be recorded, not swallowed")
	}
	if snap.MemberCount != 0 {
		t.Errorf("a failed MemberList leaves no member count, got %d", snap.MemberCount)
	}
	if snap.Answering != 1 {
		t.Errorf("Answering = %d, want the one surviving endpoint", snap.Answering)
	}
	if len(snap.Errors) != 2 || snap.Errors[healthEps[0]] == "" || snap.Errors[healthEps[2]] == "" {
		t.Errorf("the silent endpoints must be reported in Errors, got %v", snap.Errors)
	}
	if !snap.QuorumLost {
		t.Error("1 of 3 answering with no leader is a lost quorum")
	}
	if snap.Healthy {
		t.Error("a snapshot with a failed MemberList is never healthy")
	}
	d := snap.Details[healthEps[1]]
	if d == nil {
		t.Fatal("the survivor's Status() answer must be recorded")
	}
	if d.RaftTerm != 12 || d.RaftIndex != 777 || d.Revision != 4242 {
		t.Errorf("survivor telemetry = term %d index %d rev %d, want 12/777/4242",
			d.RaftTerm, d.RaftIndex, d.Revision)
	}
	if d.Version != fixtureVersion {
		t.Errorf("survivor version = %q, want %q", d.Version, fixtureVersion)
	}
}

// TestSnapshotOfTwoOfThreeHolds pins the other #21 edge: two answering
// survivors with a leader hold the quorum — QuorumLost stays False even
// though the member count no longer matches and the snapshot is not
// healthy.
func TestSnapshotOfTwoOfThreeHolds(t *testing.T) {
	probe := &gateProbe{
		fakeCluster: &fakeCluster{members: []*etcdserverpb.Member{
			{ID: 1, Name: "h1", PeerURLs: []string{"https://10.80.0.1:2380"}},
			{ID: 2, Name: "h2", PeerURLs: []string{"https://10.80.0.2:2380"}},
			{ID: 3, Name: "h3", PeerURLs: []string{"https://10.80.0.3:2380"}},
		}},
		statuses: map[string]*clientv3.StatusResponse{
			healthEps[1]: survivorStatus(2), // member 2 leads
			healthEps[2]: survivorStatus(2),
		},
	}

	snap := snapshotOf(context.Background(), probe, 3, healthEps, false)
	if snap.MemberListErr != nil {
		t.Fatalf("a listing quorum must not record a MemberList error: %v", snap.MemberListErr)
	}
	if snap.QuorumLost {
		t.Error("two answering survivors with a leader hold the quorum")
	}
	if snap.Healthy {
		t.Error("a dead member still makes the snapshot unhealthy")
	}
	if !snap.HasLeader {
		t.Error("the survivors' leader answer must be visible")
	}
}

// TestQuorumLostOf pins #21's verdict table against the per-endpoint
// answers.
func TestQuorumLostOf(t *testing.T) {
	snap := func(answering int, leader bool, mlFailed bool) *healthSnapshot {
		s := &healthSnapshot{Answering: answering}
		if leader {
			s.HasLeader = true
		}
		if mlFailed {
			s.MemberListErr = errors.New("listing members: down")
		}
		return s
	}
	cases := []struct {
		name     string
		expected int
		snap     *healthSnapshot
		want     bool
	}{
		{name: "three alive with a leader", expected: 3, snap: snap(3, true, false), want: false},
		{name: "two of three with a leader", expected: 3, snap: snap(2, true, false), want: false},
		{name: "member list lost, one survivor, no leader", expected: 3, snap: snap(1, false, true), want: true},
		{name: "member list lost, no survivor at all", expected: 3, snap: snap(0, false, true), want: true},
		{name: "all planes dead and even the list answers nothing", expected: 3, snap: snap(0, false, false), want: true},
		{name: "two answer but none sees a leader", expected: 3, snap: snap(2, false, false), want: true},
		{name: "two answer with a leader through a failed list", expected: 3, snap: snap(2, true, true), want: false},
		{name: "a lone voter answering", expected: 1, snap: snap(1, true, false), want: false},
		{name: "a lone voter that cannot answer", expected: 1, snap: snap(0, false, true), want: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := quorumLostOf(c.expected, c.snap); got != c.want {
				t.Errorf("quorumLostOf(expected %d, answering %d, leader %v, listFailed %v) = %v, want %v",
					c.expected, c.snap.Answering, c.snap.HasLeader, c.snap.MemberListErr != nil, got, c.want)
			}
		})
	}
}

// TestProbeEndpointsFor pins the #21 endpoint union: the observed
// endpoints plus the last-known client endpoints of members whose planes
// could not be read, without duplicates.
func TestProbeEndpointsFor(t *testing.T) {
	previous := []etcdclusterv1alpha1.MemberStatus{
		{Name: "a", ClientEndpoint: healthEps[0]},
		{Name: "b", ClientEndpoint: healthEps[1]},
		{Name: "gone", ClientEndpoint: "https://10.80.0.9:2379"},
	}
	observed := []string{healthEps[1], healthEps[2]}
	got := probeEndpointsFor(observed, previous)
	want := []string{healthEps[1], healthEps[2], healthEps[0], "https://10.80.0.9:2379"}
	if len(got) != len(want) {
		t.Fatalf("probeEndpointsFor = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("probeEndpointsFor = %v, want %v", got, want)
		}
	}
}

// TestApplySnapshotTelemetry pins the #21 member-status half: the health
// string on every entry, and the survivor telemetry only where the
// endpoint answered.
func TestApplySnapshotTelemetry(t *testing.T) {
	status := &etcdclusterv1alpha1.EtcdClusterStatus{
		MemberStatuses: []etcdclusterv1alpha1.MemberStatus{
			{Name: "a", DataPlane: "dp1", ClientEndpoint: healthEps[0]},
			{Name: "b", DataPlane: "dp2", ClientEndpoint: healthEps[1]},
			{Name: "c", DataPlane: "dp3", ClientEndpoint: healthEps[2]},
		},
	}
	snap := &healthSnapshot{
		Versions: map[string]string{healthEps[0]: fixtureVersion, healthEps[1]: fixtureVersion},
		Errors:   map[string]string{healthEps[2]: testHealthUnreachable},
		Details: map[string]*statusEpi{
			healthEps[0]: {Version: fixtureVersion, RaftTerm: 3, RaftIndex: 30, Revision: 300},
			healthEps[1]: {Version: fixtureVersion, RaftTerm: 3, RaftIndex: 31, Revision: 301},
		},
	}

	applySnapshotTelemetry(status, snap)
	if status.MemberStatuses[0].Health != testHealthHealthy ||
		status.MemberStatuses[1].Health != testHealthHealthy ||
		status.MemberStatuses[2].Health != "Unhealthy" {
		t.Errorf("health verdicts = %s/%s/%s, want Healthy/Healthy/Unhealthy",
			status.MemberStatuses[0].Health, status.MemberStatuses[1].Health, status.MemberStatuses[2].Health)
	}
	wantRev := []int64{300, 301, -1} // -1: the member did not answer, it keeps no telemetry
	wantIdx := []int64{30, 31, -1}
	for i := range wantRev {
		ms := status.MemberStatuses[i]
		if wantRev[i] < 0 {
			if ms.Revision != nil || ms.RaftIndex != nil {
				t.Errorf("member %d keeps telemetry it never answered for, revision %v raftIndex %v", i, ms.Revision, ms.RaftIndex)
			}
			continue
		}
		if ms.Revision == nil || *ms.Revision != wantRev[i] {
			t.Errorf("member %d revision = %v, want %d", i, ms.Revision, wantRev[i])
		}
		if ms.RaftIndex == nil || *ms.RaftIndex != wantIdx[i] {
			t.Errorf("member %d raftIndex = %v, want %d", i, ms.RaftIndex, wantIdx[i])
		}
	}
	var nilTerm *int64
	if status.MemberStatuses[2].RaftTerm != nilTerm {
		t.Errorf("a member that did not answer keeps its telemetry absent, got %v", status.MemberStatuses[2].RaftTerm)
	}
}
