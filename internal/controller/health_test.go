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
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
)

// healthEps are the three member client endpoints the #21 specs probe.
var healthEps = []string{
	"https://10.80.0.1:2379",
	"https://10.80.0.2:2379",
	"https://10.80.0.3:2379",
}

type voterBackendFake struct {
	voterClientBackend
	endpoints    []string
	statuses     map[string]*clientv3.StatusResponse
	learnerErr   error
	voterErr     error
	rpcCalls     []string
	setCalls     int
	statusMu     sync.Mutex
	statusCalls  []string
	statusProbe  func(context.Context, string) (*clientv3.StatusResponse, error)
	defragTarget string
}

func newVoterClientFake(endpoints []string) (*voterSafeClient, *voterBackendFake) {
	backend := &voterBackendFake{
		endpoints: slices.Clone(endpoints),
		statuses: map[string]*clientv3.StatusResponse{
			healthEps[0]: {IsLearner: true},
			healthEps[1]: {},
			healthEps[2]: {},
		},
		learnerErr: rpctypes.ErrGRPCNotSupportedForLearner,
	}
	return &voterSafeClient{voterClientBackend: backend, endpoints: slices.Clone(endpoints)}, backend
}

func (f *voterBackendFake) voterRPCError(method string) error {
	f.rpcCalls = append(f.rpcCalls, method)
	for _, ep := range f.endpoints {
		if st := f.statuses[ep]; st != nil && st.IsLearner {
			return f.learnerErr
		}
	}
	return f.voterErr
}

func (f *voterBackendFake) MemberList(ctx context.Context, _ ...clientv3.OpOption) (*clientv3.MemberListResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &clientv3.MemberListResponse{}, f.voterRPCError("MemberList")
}

func (f *voterBackendFake) MemberAdd(context.Context, []string) (*clientv3.MemberAddResponse, error) {
	return &clientv3.MemberAddResponse{}, f.voterRPCError("MemberAdd")
}

func (f *voterBackendFake) MemberAddAsLearner(context.Context, []string) (*clientv3.MemberAddResponse, error) {
	return &clientv3.MemberAddResponse{}, f.voterRPCError("MemberAddAsLearner")
}

func (f *voterBackendFake) MemberPromote(context.Context, uint64) (*clientv3.MemberPromoteResponse, error) {
	return &clientv3.MemberPromoteResponse{}, f.voterRPCError("MemberPromote")
}

func (f *voterBackendFake) MemberRemove(context.Context, uint64) (*clientv3.MemberRemoveResponse, error) {
	return &clientv3.MemberRemoveResponse{}, f.voterRPCError("MemberRemove")
}

func (f *voterBackendFake) MemberUpdate(context.Context, uint64, []string) (*clientv3.MemberUpdateResponse, error) {
	return &clientv3.MemberUpdateResponse{}, f.voterRPCError("MemberUpdate")
}

func (f *voterBackendFake) MoveLeader(context.Context, uint64) (*clientv3.MoveLeaderResponse, error) {
	return &clientv3.MoveLeaderResponse{}, f.voterRPCError("MoveLeader")
}

func (f *voterBackendFake) Status(ctx context.Context, endpoint string) (*clientv3.StatusResponse, error) {
	f.statusMu.Lock()
	f.statusCalls = append(f.statusCalls, endpoint)
	f.statusMu.Unlock()
	if f.statusProbe != nil {
		return f.statusProbe(ctx, endpoint)
	}
	if st, ok := f.statuses[endpoint]; ok {
		return st, nil
	}
	return nil, errors.New("endpoint unavailable")
}

func (f *voterBackendFake) Defragment(_ context.Context, endpoint string) (*clientv3.DefragmentResponse, error) {
	f.defragTarget = endpoint
	return &clientv3.DefragmentResponse{}, nil
}

func (f *voterBackendFake) SetEndpoints(endpoints ...string) {
	f.setCalls++
	f.endpoints = endpoints
}

func TestVoterSafeClientRetriesAgainstVoters(t *testing.T) {
	peerURLs := []string{"https://10.80.0.4:2380"}
	for _, tt := range []struct {
		name string
		call func(context.Context, *voterSafeClient) error
	}{
		{"MemberList", func(ctx context.Context, c *voterSafeClient) error {
			_, err := c.MemberList(ctx)
			return err
		}},
		{"MemberAdd", func(ctx context.Context, c *voterSafeClient) error {
			_, err := c.MemberAdd(ctx, peerURLs)
			return err
		}},
		{"MemberAddAsLearner", func(ctx context.Context, c *voterSafeClient) error {
			_, err := c.MemberAddAsLearner(ctx, peerURLs)
			return err
		}},
		{"MemberPromote", func(ctx context.Context, c *voterSafeClient) error {
			_, err := c.MemberPromote(ctx, 1)
			return err
		}},
		{"MemberRemove", func(ctx context.Context, c *voterSafeClient) error {
			_, err := c.MemberRemove(ctx, 1)
			return err
		}},
		{"MemberUpdate", func(ctx context.Context, c *voterSafeClient) error {
			_, err := c.MemberUpdate(ctx, 1, peerURLs)
			return err
		}},
		{"MoveLeader", func(ctx context.Context, c *voterSafeClient) error {
			_, err := c.MoveLeader(ctx, 2)
			return err
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cli, backend := newVoterClientFake(healthEps)
			if err := tt.call(t.Context(), cli); err != nil {
				t.Fatal(err)
			}
			slices.Sort(backend.statusCalls)
			if !slices.Equal(backend.statusCalls, healthEps) || backend.setCalls != 1 || !slices.Equal(backend.rpcCalls, []string{tt.name, tt.name}) {
				t.Fatalf("probed %v, reconfigured %d times, called %v", backend.statusCalls, backend.setCalls, backend.rpcCalls)
			}
			if got := cli.Endpoints(); !slices.Equal(got, healthEps[1:]) {
				t.Fatalf("endpoints = %v, want %v", got, healthEps[1:])
			}
			learner := healthEps[0]
			if st, err := cli.Status(t.Context(), learner); err != nil || st == nil || !st.IsLearner {
				t.Fatalf("explicit learner status = %v, %v", st, err)
			}
			if _, err := cli.Defragment(t.Context(), learner); err != nil || backend.defragTarget != learner {
				t.Fatalf("defragment targeted %q, want %q, error %v", backend.defragTarget, learner, err)
			}
		})
	}
}

func TestVoterSafeClientKeepsStalledVoter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		learner, stalled, reachable := healthEps[0], healthEps[1], healthEps[2]
		cli, backend := newVoterClientFake([]string{stalled, learner, reachable})
		stalledStarted := make(chan struct{})
		stalledDone := make(chan struct{})
		backend.statusProbe = func(ctx context.Context, endpoint string) (*clientv3.StatusResponse, error) {
			switch endpoint {
			case stalled:
				close(stalledStarted)
				<-ctx.Done()
				close(stalledDone)
				return nil, ctx.Err()
			case learner:
				<-stalledStarted
				select {
				case <-stalledDone:
					t.Error("learner probe ran after stalled voter's deadline")
				default:
				}
			}
			return backend.statuses[endpoint], nil
		}
		ctx, cancel := etcdCallCtx(t.Context())
		defer cancel()
		start := time.Now()
		if _, err := cli.MemberList(ctx); err != nil {
			t.Fatal(err)
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Errorf("retry completed after %s, want within 2s", elapsed)
		}
		if want := []string{stalled, reachable}; backend.setCalls != 1 || !slices.Equal(backend.endpoints, want) || len(backend.rpcCalls) != 2 {
			t.Fatalf("set endpoints to %v (%d updates), called %v, want %v and one retry", backend.endpoints, backend.setCalls, backend.rpcCalls, want)
		}
	})
}

func TestVoterSafeClientPinsSingleEndpoint(t *testing.T) {
	for _, name := range []string{"initial pin", "leadership pin"} {
		t.Run(name, func(t *testing.T) {
			learner := healthEps[:1]
			cli, backend := newVoterClientFake(learner)
			if name == "leadership pin" {
				cli, backend = newVoterClientFake(healthEps)
				pin := slices.Clone(learner)
				cli.SetEndpoints(pin...)
				pin[0] = healthEps[1]
				cli.Endpoints()[0] = healthEps[1]
			}
			setCalls := backend.setCalls
			if _, err := cli.MemberList(t.Context()); err != rpctypes.ErrGRPCNotSupportedForLearner {
				t.Fatalf("MemberList error = %v, want original learner rejection", err)
			}
			if len(backend.statusCalls) != 0 || backend.setCalls != setCalls || len(backend.rpcCalls) != 1 {
				t.Fatalf("probed %v, reconfigured %d times during RPC, called %v",
					backend.statusCalls, backend.setCalls-setCalls, backend.rpcCalls)
			}
		})
	}
}

func TestVoterSafeClientSkipsRetryWithoutUsableFilter(t *testing.T) {
	for _, tt := range []struct {
		name     string
		statuses map[string]*clientv3.StatusResponse
	}{
		{"no confirmed learners", map[string]*clientv3.StatusResponse{healthEps[0]: nil, healthEps[1]: {}}},
		{"all learners", map[string]*clientv3.StatusResponse{
			healthEps[0]: {IsLearner: true}, healthEps[1]: {IsLearner: true}, healthEps[2]: {IsLearner: true},
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cli, backend := newVoterClientFake(healthEps)
			backend.statuses = tt.statuses
			backend.learnerErr = fmt.Errorf("listing through learner: %w", rpctypes.ErrGRPCNotSupportedForLearner)
			backend.voterErr = backend.learnerErr
			if _, err := cli.MemberList(t.Context()); err != backend.learnerErr {
				t.Fatalf("MemberList error = %v, want %v", err, backend.learnerErr)
			}
			slices.Sort(backend.statusCalls)
			if !slices.Equal(backend.statusCalls, healthEps) || backend.setCalls != 0 || len(backend.rpcCalls) != 1 {
				t.Fatalf("probed %v, reconfigured %d times, called %v", backend.statusCalls, backend.setCalls, backend.rpcCalls)
			}
		})
	}
}

func TestVoterSafeClientRetriesOnlyOnce(t *testing.T) {
	cli, backend := newVoterClientFake(healthEps)
	backend.learnerErr = grpcstatus.Error(codes.Unavailable, "etcdserver: rpc not supported for learner")
	backend.voterErr = fmt.Errorf("retry: %w", backend.learnerErr)
	if _, err := cli.MemberList(t.Context()); err != backend.voterErr {
		t.Fatalf("MemberList error = %v, want retry error %v", err, backend.voterErr)
	}
	slices.Sort(backend.statusCalls)
	if !slices.Equal(backend.statusCalls, healthEps) || backend.setCalls != 1 || len(backend.rpcCalls) != 2 {
		t.Fatalf("probed %v, reconfigured %d times, called %v", backend.statusCalls, backend.setCalls, backend.rpcCalls)
	}
}

func TestVoterSafeClientConcurrency(t *testing.T) {
	cli, backend := newVoterClientFake(healthEps)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if _, err := cli.MemberList(t.Context()); err != nil {
				t.Error(err)
			}
			if got := cli.Endpoints(); !slices.Equal(got, healthEps[1:]) {
				t.Errorf("endpoints = %v, want %v", got, healthEps[1:])
			}
		})
	}
	wg.Wait()
	slices.Sort(backend.statusCalls)
	if backend.setCalls != 1 || !slices.Equal(backend.statusCalls, healthEps) {
		t.Fatalf("probed %v, reconfigured %d times", backend.statusCalls, backend.setCalls)
	}
}

func TestVoterPassEndpoints(t *testing.T) {
	joining := placement(fixtureDP1, "10.0.0.1", 31001, 32001)
	voter := placement(fixtureDP2, "10.0.0.2", 31002, 32002)
	missing := placement(fixtureDP3, "", 31003, 32003)
	retiring := placement("dp4", "10.0.0.4", 31004, 32004)
	retiring.Retiring = true
	placements := []memberPlacement{joining, voter, missing, retiring}
	q := &etcdclusterv1alpha1.EtcdCluster{}
	q.Status.Placement.Current = []etcdclusterv1alpha1.PlacementMember{
		{Name: voter.DataPlane, Member: voter.Member},
		{Name: missing.DataPlane, Member: missing.Member},
		{Name: retiring.DataPlane, Member: retiring.Member},
	}
	if got := voterPassEndpoints(q, placements); !slices.Equal(got, []string{memberEndpoint(voter)}) {
		t.Errorf("during the join, got %v, want only %s", got, memberEndpoint(voter))
	}
	q.Status.Placement.Current = q.Status.Placement.Current[1:]
	if got := voterPassEndpoints(q, placements); !slices.Equal(got, passEndpoints(placements)) {
		t.Errorf("with no usable current member, got %v, want %v", got, passEndpoints(placements))
	}
	q.Status.Placement.Current = nil
	if got := voterPassEndpoints(q, placements); !slices.Equal(got, passEndpoints(placements)) {
		t.Errorf("during bootstrap, got %v, want %v", got, passEndpoints(placements))
	}
}

// movedPortURL is the stale client URL of voter 1's moved NodePort: the
// alias through which the identity specs still reach the SAME voter
// behind its old port (#15 RC, #15 CY).
const movedPortURL = "https://10.1.0.1:31279"

// survivorStatus is one answering survivor's local Status() answer, as a
// real etcd serves it (#15 RC): the response header names the answering
// member, its cluster and the store revision.
func survivorStatus(id, leader uint64) *clientv3.StatusResponse {
	return &clientv3.StatusResponse{
		Header:    &etcdserverpb.ResponseHeader{MemberId: id, ClusterId: fixtureClusterID, Revision: 4242},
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
			healthEps[1]: survivorStatus(2, 0),
		},
	}

	snap := snapshotOf(context.Background(), probe, 3, healthEps)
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
			healthEps[1]: survivorStatus(2, 2), // member 2 leads
			healthEps[2]: survivorStatus(3, 2),
		},
	}

	snap := snapshotOf(context.Background(), probe, 3, healthEps)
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

// TestQuorumVerdictOf pins the three-way verdict table (#21, #15 CY)
// against the per-endpoint answers: an established loss keeps #21's
// semantics, ambiguous evidence reports Unknown — never a known loss and
// never permission to act — and a positively identified majority with a
// credible common leader is intact however the listing went.
func TestQuorumVerdictOf(t *testing.T) {
	mlFailed := func(s *healthSnapshot) *healthSnapshot {
		s.MemberListErr = errors.New("listing members: down")
		return s
	}
	cases := []struct {
		name     string
		expected int
		snap     *healthSnapshot
		want     quorumVerdict
	}{
		{
			name:     "three alive, attributed, one agreed leader",
			snap:     &healthSnapshot{Answering: 3, AnsweringVoters: 3, HasLeader: true, LeaderID: 3},
			expected: 3, want: quorumIntact,
		},
		{
			name:     "two of three answer, attributed, with a leader",
			snap:     &healthSnapshot{Answering: 2, AnsweringVoters: 2, HasLeader: true, LeaderID: 2},
			expected: 3, want: quorumIntact,
		},
		{
			name:     "member list lost, one survivor, no leader: no majority can answer",
			snap:     mlFailed(&healthSnapshot{Answering: 1, AnsweringVoters: 1}),
			expected: 3, want: quorumLost,
		},
		{
			name:     "member list lost, no survivor at all",
			snap:     mlFailed(&healthSnapshot{}),
			expected: 3, want: quorumLost,
		},
		{
			name:     "all planes dead and even the list answers nothing",
			snap:     &healthSnapshot{},
			expected: 3, want: quorumLost,
		},
		{
			// #21 / ADR-0052 D4: a majority answers, is attributed, and
			// none sees a leader — established loss, preserved.
			name: "two answer, attributed, but none sees a leader",
			snap: &healthSnapshot{Answering: 2, AnsweringVoters: 2,
				IdentityErr: errors.New("the answer names no leader")},
			expected: 3, want: quorumLost,
		},
		{
			// Nonzero answers through a failed listing are what the pipeline
			// actually produces: unattributable, because no roster vouches
			// for them (#15 CY).
			name: "two nonzero answers through a failed list are unattributable",
			snap: mlFailed(&healthSnapshot{Answering: 2, AnsweringVoters: 0, HasLeader: true,
				AttributionErr: errors.New("no roster of this quorum vouches for it"),
				IdentityErr:    errors.New("no roster of this quorum vouches for it")}),
			expected: 3, want: quorumUnknown,
		},
		{
			// The verdict holds that line on its own, even for a snapshot
			// that claims clean attribution: without a listing there is no
			// provenance a voter could be identified through, so a majority
			// is never affirmed (#15 CY).
			name:     "a failed listing alone never affirms a majority",
			snap:     mlFailed(&healthSnapshot{Answering: 2, AnsweringVoters: 2, HasLeader: true, LeaderID: 2}),
			expected: 3, want: quorumUnknown,
		},
		{
			// Ambiguous (#15 CY): a majority of endpoints answered but the
			// answers identify nothing — Unknown, not a known loss.
			name: "two answer but carry no member identity",
			snap: mlFailed(&healthSnapshot{Answering: 2, HasLeader: true,
				AttributionErr: errors.New("the answer carries no member identity"),
				IdentityErr:    errors.New("the answer carries no member identity")}),
			expected: 3, want: quorumUnknown,
		},
		{
			// Ambiguous (#15 CY): every endpoint answers and is attributed,
			// but they disagree on the current leader — a split-brain
			// signature is never intact and never a known loss.
			name: "three answer, attributed, disagreeing on the leader",
			snap: &healthSnapshot{Answering: 3, AnsweringVoters: 3, HasLeader: true, LeaderID: 1,
				IdentityErr: errors.New("the answers disagree on the current leader")},
			expected: 3, want: quorumUnknown,
		},
		{
			// A learner answers but never votes (#15 CY): the distinct
			// nonlearner voters fall short of the majority — and with no
			// leader visible either, the loss is established. (With the
			// membership verified and a credible common leader, the
			// linearizable list itself proves the serving majority.)
			name: "a learner-heavy majority with no leader is lost",
			snap: &healthSnapshot{Answering: 3, AnsweringVoters: 1,
				IdentityErr: errors.New("the answer names no leader")},
			expected: 3, want: quorumLost,
		},
		{
			// #15 CY: the answers NAME a leader — one the roster holds as
			// a learner, so no verified voter can be it. A contradiction
			// in the evidence is Unknown, never a known loss, however
			// many attributed voters answer.
			name: "answers naming a learner as leader are a contradiction, not a loss",
			snap: &healthSnapshot{Answering: 2, AnsweringVoters: 2, HasLeader: true,
				IdentityErr: errors.New("the answer names the learner 3 as leader")},
			expected: 3, want: quorumUnknown,
		},
		{
			// The verified-membership early exit (#21): a linearizable
			// MemberList cannot succeed without a serving majority, so a
			// listed membership with every answer attributed and one agreed
			// leader is intact even when the probed endpoints are silent —
			// a mid-roll's moved ports.
			name:     "a listed membership with a credible leader holds however many endpoints answered",
			snap:     &healthSnapshot{Answering: 1, AnsweringVoters: 1, HasLeader: true, LeaderID: 3},
			expected: 3, want: quorumIntact,
		},
		{
			name:     "a lone voter answering",
			snap:     &healthSnapshot{Answering: 1, AnsweringVoters: 1},
			expected: 1, want: quorumIntact,
		},
		{
			name:     "a lone voter that cannot answer",
			snap:     mlFailed(&healthSnapshot{}),
			expected: 1, want: quorumLost,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := quorumVerdictIntactOrLost(c.expected, c.snap); got != c.want {
				t.Errorf("quorumVerdictOf(expected %d, answering %d, voters %d, attributionErr %v, identityErr %v) = %v, want %v",
					c.expected, c.snap.Answering, c.snap.AnsweringVoters, c.snap.AttributionErr, c.snap.IdentityErr, got, c.want)
			}
			lost, unknown := quorumVerdictOf(c.expected, c.snap)
			if lost != (c.want == quorumLost) || unknown != (c.want == quorumUnknown) {
				t.Errorf("quorumVerdictOf bools = (lost %v, unknown %v), want (%v, %v)",
					lost, unknown, c.want == quorumLost, c.want == quorumUnknown)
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

// TestIdentityOf pins the endpoint-identity verdict (#15 RC): every answer
// is attributed through its response header against the live membership,
// a different URL returning the same voter is one voter — never two — and
// an answer that cannot be attributed or contradicts the others rejects
// the whole verdict.
func TestIdentityOf(t *testing.T) {
	ep := func(i int) string { return fmt.Sprintf("https://10.1.0.%d:2379", i) }
	members := []*etcdserverpb.Member{
		{ID: 1, Name: "m1", ClientURLs: []string{ep(1)}},
		{ID: 2, Name: "m2", ClientURLs: []string{ep(2)}},
		{ID: 3, Name: "m3", ClientURLs: []string{ep(3)}},
	}
	answer := func(member, cluster, leader uint64) *statusEpi {
		return &statusEpi{Version: fixtureVersion, Leader: leader, MemberID: member, ClusterID: cluster}
	}
	const c = fixtureClusterID

	// membersOf builds a fresh membership with the given learner flags, so
	// a case never mutates another case's members.
	membersOf := func(learner ...bool) []*etcdserverpb.Member {
		out := make([]*etcdserverpb.Member, 0, len(members))
		for i, m := range members {
			fresh := &etcdserverpb.Member{
				ID: m.ID, Name: m.Name, ClientURLs: m.ClientURLs, PeerURLs: m.PeerURLs,
			}
			if i < len(learner) {
				fresh.IsLearner = learner[i]
			}
			out = append(out, fresh)
		}
		return out
	}

	cases := []struct {
		name       string
		details    map[string]*statusEpi
		members    []*etcdserverpb.Member
		wantVoters int
		wantErr    string
		// wantAttribution: whether the attribution verdict is expected to
		// carry the violation (leader-only violations leave it nil, #15 CY).
		wantAttribution bool
	}{
		{
			name: "every answer attributed and consistent",
			details: map[string]*statusEpi{
				ep(1): answer(1, c, 3), ep(2): answer(2, c, 3), ep(3): answer(3, c, 3),
			},
			members:    members,
			wantVoters: 3,
		},
		{
			// A learner's answer is attributed but never counts toward a
			// voting majority (#15 CY): the raft entry says which is which.
			name: "a learner's answer never counts as a voting voter",
			details: map[string]*statusEpi{
				ep(1): answer(1, c, 3), ep(2): answer(2, c, 3),
			},
			members:    membersOf(false, true, false),
			wantVoters: 1,
		},
		{
			// The StatusResponse's own IsLearner discriminates the same way
			// (#15 CY): an answer that reports itself a learner never counts
			// toward a voting majority, whatever the roster holds — the
			// moment an in-progress promotion flips between the listing and
			// the status call is discriminated, never counted.
			name: "an answer that reports itself a learner never counts",
			details: map[string]*statusEpi{
				ep(1): {Version: fixtureVersion, Leader: 3, MemberID: 1, ClusterID: c, IsLearner: true},
				ep(2): answer(2, c, 3),
				ep(3): answer(3, c, 3),
			},
			members:    members,
			wantVoters: 2,
		},
		{
			// A moved port and its stale predecessor both answer as voter 1:
			// one voter, never two — and no violation, the answer names a
			// listed member.
			name: "a different URL returning the same voter is one voter",
			details: map[string]*statusEpi{
				ep(1):        answer(1, c, 3),
				movedPortURL: answer(1, c, 3),
			},
			members:    members,
			wantVoters: 1,
		},
		{
			name: "one voter's URL answering as another voter",
			details: map[string]*statusEpi{
				ep(1): answer(1, c, 3), ep(2): answer(1, c, 3),
			},
			members:         members,
			wantVoters:      1,
			wantErr:         "the endpoint of voter 2 answered as raft member 1",
			wantAttribution: true,
		},
		{
			name: "an answer naming a member the membership does not hold",
			details: map[string]*statusEpi{
				ep(1): answer(9, c, 3),
			},
			members:         members,
			wantVoters:      0,
			wantErr:         "which the listed membership does not hold",
			wantAttribution: true,
		},
		{
			name:            "an answer carrying no member identity",
			details:         map[string]*statusEpi{ep(1): answer(0, c, 3)},
			members:         members,
			wantVoters:      0,
			wantErr:         "carries no member identity",
			wantAttribution: true,
		},
		{
			name: "an answer carrying no cluster identity",
			details: map[string]*statusEpi{
				ep(1): answer(1, 0, 3),
			},
			members: members,
			// An answer that proves no cluster is not positively identified:
			// it never counts as a voter (#15 RC).
			wantVoters:      0,
			wantErr:         "carries no cluster identity",
			wantAttribution: true,
		},
		{
			name: "answers disagreeing on the cluster",
			details: map[string]*statusEpi{
				ep(1): answer(1, c, 3), ep(2): answer(2, 0xdeadbeef, 3),
			},
			members: members,
			// Only the answer agreeing on the cluster the roster's own
			// header names counts; the foreign one is a violation and never
			// a voter (#15 RC, #15 CY).
			wantVoters:      1,
			wantErr:         "not this quorum's",
			wantAttribution: true,
		},
		{
			// The independent test's shape, pinned (#15 CY): voters 1 and
			// 2 both name member 3 as leader while the roster holds 3 as a
			// LEARNER — a learner serves reads but never votes, so it is
			// never the credible common leader, however many answers name
			// it. The verdict rejects the leader and records the
			// contradiction; the answers themselves stay attributed.
			name: "a learner named leader by every answer is no credible leader",
			details: map[string]*statusEpi{
				ep(1): answer(1, c, 3), ep(2): answer(2, c, 3),
			},
			members:         membersOf(false, false, true),
			wantVoters:      2,
			wantErr:         "names the learner 3 as leader",
			wantAttribution: false,
		},
		{
			// The StatusResponse's own IsLearner discriminates the leader
			// the same way it discriminates the answering member (#15 CY):
			// an answer that calls itself a learner never leads.
			name: "an answer naming itself — a learner by its own answer — as leader",
			details: map[string]*statusEpi{
				ep(1): {Version: fixtureVersion, Leader: 1, MemberID: 1, ClusterID: c, IsLearner: true},
			},
			members:         members,
			wantVoters:      0,
			wantErr:         "names itself — a learner by its own answer — as leader",
			wantAttribution: false,
		},
		{
			// The roster's own response header is the cluster identity the
			// answers are bound to (#15 CY): an answer naming another
			// cluster is an attribution failure however many endpoints
			// agree with each other against it.
			name: "answers from a cluster the roster's header does not name",
			details: map[string]*statusEpi{
				ep(1): answer(1, c+13, 3), ep(2): answer(2, c+13, 3),
			},
			members:         members,
			wantVoters:      0,
			wantErr:         "not this quorum's",
			wantAttribution: true,
		},
		{
			// A leader-only violation (#15 CY): the answer is positively
			// attributed — the attribution verdict stays clean, and the
			// identity verdict carries the leader disagreement.
			name:            "an answer naming no leader",
			details:         map[string]*statusEpi{ep(1): answer(1, c, 0)},
			members:         members,
			wantVoters:      1,
			wantErr:         "names no leader among the listed voters",
			wantAttribution: false,
		},
		{
			name:            "an answer naming a leader outside the membership",
			details:         map[string]*statusEpi{ep(1): answer(1, c, 9)},
			members:         members,
			wantVoters:      1,
			wantErr:         "names no leader among the listed voters",
			wantAttribution: false,
		},
		{
			name: "answers disagreeing on the current leader",
			details: map[string]*statusEpi{
				ep(1): answer(1, c, 1), ep(2): answer(2, c, 3),
			},
			members:         members,
			wantVoters:      2,
			wantErr:         "disagree on the current leader",
			wantAttribution: false,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			v := identityOf(c.details, c.members, true, fixtureClusterID)
			if c.wantErr == "" {
				if v.IdentityErr != nil {
					t.Fatalf("identityOf() error = %v, want none", v.IdentityErr)
				}
				if v.ClusterID != fixtureClusterID {
					t.Errorf("clusterID = %x, want the roster header's %x", v.ClusterID, fixtureClusterID)
				}
				if v.LeaderID != 3 {
					t.Errorf("leader = %x, want 3", v.LeaderID)
				}
			} else if v.IdentityErr == nil || !strings.Contains(v.IdentityErr.Error(), c.wantErr) {
				t.Fatalf("identityOf() error = %v, want it to contain %q", v.IdentityErr, c.wantErr)
			}
			if (v.AttributionErr != nil) != c.wantAttribution {
				t.Errorf("attribution error = %v, want present %v", v.AttributionErr, c.wantAttribution)
			}
			if v.Voters != c.wantVoters {
				t.Errorf("voters = %d, want %d", v.Voters, c.wantVoters)
			}
		})
	}

	// A listing whose response header carries no cluster identity vouches
	// for nothing (#15 CY): no cluster is bound, no leader binds, and no
	// verified roster or answering voter exists — the answers are
	// attribution failures exactly as they are under a failed listing.
	t.Run("with a headerless listing", func(t *testing.T) {
		v := identityOf(map[string]*statusEpi{ep(1): answer(1, c, 3)}, members, true, 0)
		if v.AttributionErr == nil || !strings.Contains(v.AttributionErr.Error(), "carries no cluster identity") {
			t.Fatalf("attribution error = %v, want the headerless-roster verdict", v.AttributionErr)
		}
		if v.IdentityErr == nil {
			t.Error("a headerless listing is an identity violation too")
		}
		if v.LeaderID != 0 || v.ClusterID != 0 {
			t.Errorf("leader=%x cluster=%x, want zero: nothing binds without the roster's identity", v.LeaderID, v.ClusterID)
		}
		if v.Voters != 0 || len(v.VoterIDs) != 0 || len(v.RosterIDs) != 0 {
			t.Errorf("voters=%d answering=%v roster=%v, want nothing verified", v.Voters, v.VoterIDs, v.RosterIDs)
		}
	})

	// Without a listed membership (#15 CY) — a degraded majority, a slow or
	// dead listing — there is no roster, so NO answer is positively
	// attributed: a responding node whose member and cluster IDs are
	// nonzero has proven only that it serves, never that it is a voter of
	// this quorum, and the IsLearner an answer carries is honored only to
	// exclude. Every case is an attribution failure whose voters count is
	// zero: the quorum verdict reads this evidence as Unknown, never as
	// affirmative proof of a voting majority.
	t.Run("without a listed membership", func(t *testing.T) {
		const wantNoRoster = "could not be listed"
		cases := []struct {
			name       string
			details    map[string]*statusEpi
			wantVoters int
			wantErr    string
		}{
			{
				name: "two aliases of one member are never a voter",
				details: map[string]*statusEpi{
					ep(1):        answer(1, c, 3),
					movedPortURL: answer(1, c, 3),
				},
				wantVoters: 0,
				wantErr:    wantNoRoster,
			},
			{
				name: "distinct nonzero answers are never voters",
				details: map[string]*statusEpi{
					ep(1): answer(1, c, 3), ep(2): answer(2, c, 3),
				},
				wantVoters: 0,
				wantErr:    wantNoRoster,
			},
			{
				name:       "an answer carrying no member identity never counts",
				details:    map[string]*statusEpi{ep(1): answer(0, c, 3)},
				wantVoters: 0,
				wantErr:    "carries no member identity",
			},
			{
				// The cluster disagreement is still a violation, but the
				// roster violation fires first for any nonzero answer — the
				// first error of each kind is the one reported.
				name: "an answer from another cluster is never a voter either",
				details: map[string]*statusEpi{
					ep(1): answer(1, c, 3), ep(2): answer(2, 0xdeadbeef, 3),
				},
				wantVoters: 0,
				wantErr:    wantNoRoster,
			},
			{
				// The one self-identifying signal honored without a roster,
				// and only to exclude (#15 CY): a learner answering mid-
				// promotion is discriminated, never counted.
				name: "a learner's answer names itself and never counts",
				details: map[string]*statusEpi{
					ep(1): {Version: fixtureVersion, Leader: 3, MemberID: 1, ClusterID: c, IsLearner: true},
					ep(2): answer(2, c, 3),
				},
				wantVoters: 0,
				wantErr:    wantNoRoster,
			},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				v := identityOf(c.details, nil, false, 0)
				if v.IdentityErr == nil || !strings.Contains(v.IdentityErr.Error(), c.wantErr) {
					t.Fatalf("identityOf() error = %v, want it to contain %q", v.IdentityErr, c.wantErr)
				}
				if v.AttributionErr == nil {
					t.Error("without a roster every answer is an attribution failure")
				}
				if v.LeaderID != 0 {
					t.Errorf("leader = %x, want zero: the leader binds to the roster", v.LeaderID)
				}
				if v.ClusterID != 0 {
					t.Errorf("cluster = %x, want zero: the first answering endpoint is never the authority", v.ClusterID)
				}
				if v.Voters != c.wantVoters {
					t.Errorf("voters = %d, want %d", v.Voters, c.wantVoters)
				}
			})
		}
	})
}

// TestSnapshotOfIdentityVerdicts pins the snapshot-level enforcement
// (#15 RC): a healthy verdict requires every answer attributed — an
// endpoint answering as another member's voter is never healthy — while a
// voter reachable through a moved port its membership no longer advertises
// still counts once, and the quorum stays healthy through the port move.
func TestSnapshotOfIdentityVerdicts(t *testing.T) {
	members := func(urls ...string) []*etcdserverpb.Member {
		out := make([]*etcdserverpb.Member, 0, len(urls))
		for i, u := range urls {
			out = append(out, &etcdserverpb.Member{
				ID: uint64(i + 1), Name: fmt.Sprintf("m%d", i+1),
				PeerURLs: []string{fmt.Sprintf("https://10.1.0.%d:2380", i+1)}, ClientURLs: []string{u},
			})
		}
		return out
	}
	ep := func(i int) string { return fmt.Sprintf("https://10.1.0.%d:2379", i) }
	eps := []string{ep(1), ep(2), ep(3)}

	t.Run("consistent answers are healthy", func(t *testing.T) {
		probe := &gateProbe{
			fakeCluster: &fakeCluster{members: members(eps...)},
			statuses: map[string]*clientv3.StatusResponse{
				ep(1): voterStatus(1, 3), ep(2): voterStatus(2, 3), ep(3): voterStatus(3, 3),
			},
		}
		snap := snapshotOf(context.Background(), probe, 3, eps)
		if !snap.Healthy {
			t.Fatalf("a fully attributed consistent quorum is healthy, identity error: %v", snap.IdentityErr)
		}
		if snap.ClusterID != fixtureClusterID || snap.LeaderID != 3 || snap.AnsweringVoters != 3 {
			t.Errorf("cluster=%x leader=%x voters=%d, want %x/3/3", snap.ClusterID, snap.LeaderID, snap.AnsweringVoters, fixtureClusterID)
		}
	})

	t.Run("an endpoint answering as another voter is never healthy", func(t *testing.T) {
		probe := &gateProbe{
			fakeCluster: &fakeCluster{members: members(eps...)},
			statuses: map[string]*clientv3.StatusResponse{
				ep(1): voterStatus(1, 3), ep(2): voterStatus(1, 3), ep(3): voterStatus(3, 3),
			},
		}
		snap := snapshotOf(context.Background(), probe, 3, eps)
		if snap.Healthy {
			t.Fatal("a shadowed voter must never be healthy")
		}
		if snap.IdentityErr == nil || !strings.Contains(snap.IdentityErr.Error(), "answered as raft member 1") {
			t.Fatalf("identity error = %v, want the shadowed-voter verdict", snap.IdentityErr)
		}
	})

	t.Run("a moved port still answering as its voter keeps the quorum healthy", func(t *testing.T) {
		// The raft membership advertises the NEW ports; the probed
		// endpoints are the old ones, which still route. Every answer names
		// a listed voter, the distinct voters still cover the membership,
		// and the quorum is healthy through the move.
		moved := []string{"https://10.2.0.1:2379", "https://10.2.0.2:2379", "https://10.2.0.3:2379"}
		probe := &gateProbe{
			fakeCluster: &fakeCluster{members: members(moved...)},
			statuses: map[string]*clientv3.StatusResponse{
				ep(1): voterStatus(1, 3), ep(2): voterStatus(2, 3), ep(3): voterStatus(3, 3),
			},
		}
		snap := snapshotOf(context.Background(), probe, 3, eps) // probed through the OLD endpoints
		if !snap.Healthy {
			t.Fatalf("a port move is not an identity conflict, error: %v", snap.IdentityErr)
		}
		if snap.AnsweringVoters != 3 {
			t.Errorf("voters = %d, want 3 distinct voters", snap.AnsweringVoters)
		}
	})

	t.Run("an unattributed partial answer is never healthy", func(t *testing.T) {
		probe := &gateProbe{
			fakeCluster: &fakeCluster{members: members(eps...)},
			statuses: map[string]*clientv3.StatusResponse{
				ep(1): voterStatus(1, 3), ep(2): voterStatus(2, 3), ep(3): {Version: fixtureVersion, Leader: 3},
			},
		}
		snap := snapshotOf(context.Background(), probe, 3, eps)
		if snap.Healthy {
			t.Fatal("an answer without identity must never be healthy")
		}
	})
}

// TestSnapshotOfLearnerTransitionRoster pins the roster rule (#15 CY) from
// real snapshot-building: the NORMAL learner transition — a joiner
// registered as a learner, catching up, then promoted — is discriminated
// through the VERIFIED listing, so a healthy promotion is never deadlocked;
// the SAME answers under an UNAVAILABLE listing are never affirmative
// proof of a voting majority; and the valid control, the promotion
// complete, stays intact and healthy.
func TestSnapshotOfLearnerTransitionRoster(t *testing.T) {
	ep := func(i int) string { return fmt.Sprintf("https://10.1.0.%d:2379", i) }
	eps := []string{ep(1), ep(2), ep(3)}

	// The growth shape: two started voters and a joiner that registered as
	// a learner and came up answering. roster renders the listing before
	// and after etcd accepts the promotion.
	roster := func(learner bool) []*etcdserverpb.Member {
		return []*etcdserverpb.Member{
			{ID: 1, Name: "m1", PeerURLs: []string{"https://10.1.0.1:2380"}, ClientURLs: []string{ep(1)}},
			{ID: 2, Name: "m2", PeerURLs: []string{"https://10.1.0.2:2380"}, ClientURLs: []string{ep(2)}},
			{ID: 3, Name: "m3", PeerURLs: []string{"https://10.1.0.3:2380"}, ClientURLs: []string{ep(3)}, IsLearner: learner},
		}
	}
	// The joiner's own Status() answer carries IsLearner the way etcd serves
	// it — the one self-identifying signal honored without a roster, and
	// only to exclude. Built fresh per phase: a protobuf message is never
	// copied (vet: it embeds a lock).
	joinerAnswer := func(learner bool) *clientv3.StatusResponse {
		return &clientv3.StatusResponse{
			Header:  &etcdserverpb.ResponseHeader{MemberId: 3, ClusterId: fixtureClusterID, Revision: 90},
			Version: fixtureVersion, Leader: 1, RaftTerm: 5, RaftIndex: 100, IsLearner: learner,
		}
	}
	statuses := func(joiner *clientv3.StatusResponse) map[string]*clientv3.StatusResponse {
		return map[string]*clientv3.StatusResponse{
			ep(1): voterStatus(1, 1), ep(2): voterStatus(2, 1), ep(3): joiner,
		}
	}

	t.Run("the verified listing discriminates the learner and the promotion completes", func(t *testing.T) {
		probe := &gateProbe{fakeCluster: &fakeCluster{members: roster(true)}, statuses: statuses(joinerAnswer(true))}
		snap := snapshotOf(context.Background(), probe, 3, eps)
		if snap.QuorumLost || snap.QuorumUnknown {
			t.Fatalf("a verified listing with a credible leader holds the quorum through the transition, lost=%v unknown=%v (%v)",
				snap.QuorumLost, snap.QuorumUnknown, snap.AttributionErr)
		}
		if snap.AnsweringVoters != 2 {
			t.Errorf("voters = %d, want the two voters: the learner's answer never counts", snap.AnsweringVoters)
		}
		if snap.Learners != 1 {
			t.Errorf("learners = %d, want the one in-progress learner", snap.Learners)
		}
		if d := snap.Details[ep(3)]; d == nil || !d.IsLearner {
			t.Error("the StatusResponse's IsLearner must be preserved in the snapshot")
		}
		if snap.Healthy {
			t.Error("a quorum still holding a learner is not healthy yet")
		}

		// The normal transition completes: etcd promotes the learner, and
		// both the roster and the member's own answer flip.
		probe.members = roster(false)
		probe.statuses = statuses(joinerAnswer(false))
		snap = snapshotOf(context.Background(), probe, 3, eps)
		if !snap.Healthy {
			t.Fatalf("the completed promotion is healthy, attribution: %v, identity: %v", snap.AttributionErr, snap.IdentityErr)
		}
		if snap.AnsweringVoters != 3 {
			t.Errorf("voters = %d, want the promoted member counted", snap.AnsweringVoters)
		}
	})

	t.Run("the same answers without a listing are never affirmative proof", func(t *testing.T) {
		probe := &gateProbe{
			fakeCluster: &fakeCluster{members: roster(false), listErr: errors.New("etcdserver: request timed out")},
			statuses:    statuses(joinerAnswer(false)),
		}
		snap := snapshotOf(context.Background(), probe, 3, eps)
		if !snap.QuorumUnknown || snap.QuorumLost {
			t.Fatalf("without a roster the answers are Unknown and never a known loss, lost=%v unknown=%v (%v)",
				snap.QuorumLost, snap.QuorumUnknown, snap.AttributionErr)
		}
		if snap.AttributionErr == nil || !strings.Contains(snap.AttributionErr.Error(), "could not be listed") {
			t.Errorf("attribution error = %v, want the missing-roster verdict", snap.AttributionErr)
		}
		if snap.AnsweringVoters != 0 {
			t.Errorf("voters = %d, want zero: no roster vouches for any answer", snap.AnsweringVoters)
		}
		if snap.LeaderID != 0 {
			t.Errorf("leader = %x, want zero: the leader binds to the roster", snap.LeaderID)
		}
		if snap.Healthy {
			t.Error("a snapshot without a listing is never healthy")
		}
	})
}

// TestQuorumVerdictOfDistinctVoters pins the majority basis (#15 RC,
// #15 CY): a majority counts DISTINCT, positively identified NONLEARNER
// voters — never the raw answering count — and positive identification
// exists only through a VERIFIED listing. A voter duplicated through a
// moved port and its stale URL is one voter, never a manufactured
// majority; a failed listing never affirms one, however many nonzero
// answers arrived; and answers that identify nothing are ambiguity —
// never a manufactured majority and never a known loss.
func TestQuorumVerdictOfDistinctVoters(t *testing.T) {
	snap := &healthSnapshot{
		Answering:       2, // two URLs answered...
		AnsweringVoters: 1, // ...but both as the same voter
	}
	if got := quorumVerdictIntactOrLost(3, snap); got != quorumLost {
		t.Errorf("one voter answering twice is not a majority of three, verdict %v", got)
	}
	snap = &healthSnapshot{Answering: 2, AnsweringVoters: 2, HasLeader: true, LeaderID: 2}
	if got := quorumVerdictIntactOrLost(3, snap); got != quorumIntact {
		t.Errorf("two distinct voters with a visible leader hold the quorum, verdict %v", got)
	}

	t.Run("a failed listing never affirms a majority from nonzero answers", func(t *testing.T) {
		// The authenticated MemberList failed and two URL aliases of ONE
		// voter answered: the old raw-count fallback counted both and masked
		// the loss. Without a roster nothing is attributed (#15 CY): the
		// verdict is Unknown — never a majority, and never a known loss.
		snap := &healthSnapshot{
			MemberListErr:   errors.New("etcdserver: request timed out"),
			Answering:       2,
			AnsweringVoters: 0,
			HasLeader:       true,
			AttributionErr:  errors.New("no roster of this quorum vouches for it"),
			IdentityErr:     errors.New("no roster of this quorum vouches for it"),
		}
		if got := quorumVerdictIntactOrLost(3, snap); got != quorumUnknown {
			t.Errorf("one voter answering twice through a failed listing is never a majority or a known loss, verdict %v", got)
		}
	})

	t.Run("a failed listing never affirms a majority, however clean the answers claim to be", func(t *testing.T) {
		// Defense in depth: even a snapshot that arrived with clean
		// attribution fields is never intact without the listing — the
		// verified listing is the only provenance a voter is identified
		// through (#15 CY).
		snap := &healthSnapshot{
			MemberListErr:   errors.New("etcdserver: request timed out"),
			Answering:       2,
			AnsweringVoters: 2,
			HasLeader:       true,
			LeaderID:        2,
		}
		if got := quorumVerdictIntactOrLost(3, snap); got != quorumUnknown {
			t.Errorf("a failed listing never affirms a voting majority, verdict %v", got)
		}
	})

	t.Run("answers that identify nothing are ambiguity, never a known loss", func(t *testing.T) {
		// Endpoints answer but carry no member identity: the evidence is
		// unknown (#15 CY) — it never holds a majority, and it is never
		// reported as a lost quorum either: the pass reports Unknown and
		// waits for evidence that decides.
		snap := &healthSnapshot{
			MemberListErr:   errors.New("etcdserver: request timed out"),
			Answering:       2,
			AnsweringVoters: 0,
			HasLeader:       true,
			AttributionErr:  errors.New("the answer carries no member identity"),
			IdentityErr:     errors.New("the answer carries no member identity"),
		}
		if got := quorumVerdictIntactOrLost(3, snap); got != quorumUnknown {
			t.Errorf("unidentified answers are an unknown verdict, got %v", got)
		}
	})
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

// voterRoster renders the membership a verified listing answers with: the
// named voters carrying the client URLs they advertise, and — where a case
// marks one — a learner.
func voterRoster(learner bool, urls ...string) []*etcdserverpb.Member {
	out := make([]*etcdserverpb.Member, 0, len(urls))
	for i, u := range urls {
		m := &etcdserverpb.Member{
			ID:   uint64(i + 1),
			Name: fmt.Sprintf("m%d", i+1),
		}
		m.PeerURLs = []string{fmt.Sprintf("https://10.1.0.%d:2380", i+1)}
		m.ClientURLs = []string{u}
		m.IsLearner = learner && i == len(urls)-1
		out = append(out, m)
	}
	return out
}

// TestSnapshotOfLearnerNamedLeader pins the #15 CY quorum-voter proof at
// the snapshot level: the roster lists member 3 as a LEARNER, and the
// voters that answer both name it as leader — the exact shape the
// independent test failed on. A learner serves reads but never votes, so
// no credible common leader exists: the snapshot binds none, records the
// contradiction, reports Unknown (never a known loss), and proves no
// mutation evidence — whether or not the learner is the departing member.
func TestSnapshotOfLearnerNamedLeader(t *testing.T) {
	ep := func(i int) string { return fmt.Sprintf("https://10.1.0.%d:2379", i) }
	eps := []string{ep(1), ep(2), ep(3)}
	probe := &gateProbe{
		fakeCluster: &fakeCluster{members: voterRoster(true, eps...)},
		statuses: map[string]*clientv3.StatusResponse{
			ep(1): voterStatus(1, 3), // voter 1 names the learner as leader
			ep(2): voterStatus(2, 3), // voter 2 names the learner as leader
		},
	}

	snap := snapshotOf(context.Background(), probe, 3, eps)
	if snap.LeaderID != 0 {
		t.Errorf("leader = %x, want zero: a learner is never the credible common leader", snap.LeaderID)
	}
	if snap.IdentityErr == nil || !strings.Contains(snap.IdentityErr.Error(), "names the learner 3 as leader") {
		t.Fatalf("identity error = %v, want the learner-leader contradiction", snap.IdentityErr)
	}
	if snap.AttributionErr != nil {
		t.Errorf("attribution error = %v, want none: the answers are attributed, their leader is not credible", snap.AttributionErr)
	}
	if !snap.QuorumUnknown || snap.QuorumLost {
		t.Fatalf("verdict = (lost %v, unknown %v), want the contradiction reported Unknown, never a known loss",
			snap.QuorumLost, snap.QuorumUnknown)
	}
	if snap.AnsweringVoters != 2 {
		t.Errorf("voters = %d, want the two voters", snap.AnsweringVoters)
	}
	if snap.Healthy {
		t.Error("a snapshot without a credible leader is never healthy")
	}
	if err := mutationEvidenceOf(snap, 0, nil); err == nil {
		t.Error("a learner named leader is never mutation evidence for a replacement")
	}
	if err := mutationEvidenceOf(snap, 3, nil); err == nil {
		t.Error("a learner named leader is never mutation evidence, even removing the learner itself")
	}
}

// TestSnapshotOfForeignClusterAnswers pins the roster-header binding
// (#15 CY): the listing's own response header names the cluster, and every
// answer is bound to it — never the reverse. Answers carrying another
// cluster are attribution failures however many endpoints agree with each
// other: the snapshot reports the roster's identity, the verdict is
// Unknown (never intact, never a loss), and no mutation evidence exists.
func TestSnapshotOfForeignClusterAnswers(t *testing.T) {
	ep := func(i int) string { return fmt.Sprintf("https://10.1.0.%d:2379", i) }
	eps := []string{ep(1), ep(2), ep(3)}
	foreign := func(id uint64) *clientv3.StatusResponse {
		return &clientv3.StatusResponse{
			Header:  &etcdserverpb.ResponseHeader{MemberId: id, ClusterId: fixtureClusterID + 13},
			Version: fixtureVersion, Leader: 1, RaftTerm: 12, RaftIndex: 777,
		}
	}
	probe := &gateProbe{
		fakeCluster: &fakeCluster{members: voterRoster(false, eps...)},
		statuses: map[string]*clientv3.StatusResponse{
			ep(1): foreign(1), ep(2): foreign(2), ep(3): foreign(3),
		},
	}

	snap := snapshotOf(context.Background(), probe, 3, eps)
	if snap.ClusterID != fixtureClusterID {
		t.Errorf("cluster = %x, want the roster header's %x: the first answering endpoint is never the authority",
			snap.ClusterID, fixtureClusterID)
	}
	if snap.AttributionErr == nil || !strings.Contains(snap.AttributionErr.Error(), "not this quorum's") {
		t.Fatalf("attribution error = %v, want the foreign-cluster verdict", snap.AttributionErr)
	}
	if !snap.QuorumUnknown || snap.QuorumLost {
		t.Fatalf("verdict = (lost %v, unknown %v), want Unknown, never a known loss", snap.QuorumLost, snap.QuorumUnknown)
	}
	if snap.AnsweringVoters != 0 {
		t.Errorf("voters = %d, want zero: a foreign cluster's answer is never this quorum's voter", snap.AnsweringVoters)
	}
	if snap.Healthy {
		t.Error("foreign answers are never healthy")
	}
	if err := mutationEvidenceOf(snap, 0, nil); err == nil {
		t.Error("foreign answers are never mutation evidence")
	}
}

// TestSnapshotOfMutationEvidence pins the mutation gate through real
// snapshot-building (#15 CY): a verified roster, distinct answering voters
// forming the surviving majority, and one credible common leader are
// sufficient — for a replacement dispatch and for a removal that excludes
// its own departing member — while one voter behind two endpoints, however
// many URLs answer, is one voter short and holds the mutation without
// mislabeling the quorum lost. The threshold is the CURRENT voting roster,
// never the desired replica count, so a healthy 1 -> 3 growth is never
// deadlocked.
func TestSnapshotOfMutationEvidence(t *testing.T) {
	ep := func(i int) string { return fmt.Sprintf("https://10.1.0.%d:2379", i) }
	eps := []string{ep(1), ep(2), ep(3)}

	t.Run("a distinct answering majority with a credible leader is sufficient", func(t *testing.T) {
		probe := &gateProbe{
			fakeCluster: &fakeCluster{members: voterRoster(false, eps...)},
			statuses: map[string]*clientv3.StatusResponse{
				ep(1): voterStatus(1, 1), ep(2): voterStatus(2, 1), ep(3): voterStatus(3, 1),
			},
		}
		snap := snapshotOf(context.Background(), probe, 3, eps)
		if !snap.Healthy {
			t.Fatalf("the valid control is healthy, identity error: %v", snap.IdentityErr)
		}
		if err := mutationEvidenceOf(snap, 0, nil); err != nil {
			t.Fatalf("a replacement's evidence is sufficient: %v", err)
		}
		if err := mutationEvidenceOf(snap, 1, nil); err != nil {
			t.Fatalf("removing a voter the survivors outweigh is sufficient: %v", err)
		}
	})

	t.Run("one voter behind two endpoints holds the mutation without mislabeling the quorum", func(t *testing.T) {
		moved := movedPortURL // the voter's port moved; the stale URL still routes
		probe := &gateProbe{
			fakeCluster: &fakeCluster{members: voterRoster(false, eps...)},
			statuses: map[string]*clientv3.StatusResponse{
				ep(1): voterStatus(1, 1),
				moved: voterStatus(1, 1), // the SAME voter behind its stale URL
			},
		}
		snap := snapshotOf(context.Background(), probe, 3, []string{ep(1), moved})
		if snap.QuorumLost || snap.QuorumUnknown {
			t.Fatalf("verdict = (lost %v, unknown %v), want intact: the listing is verified and the answers attributed",
				snap.QuorumLost, snap.QuorumUnknown)
		}
		if snap.AnsweringVoters != 1 {
			t.Errorf("voters = %d, want one: a duplicated voter is one voter", snap.AnsweringVoters)
		}
		if err := mutationEvidenceOf(snap, 0, nil); err == nil {
			t.Error("one voter answering twice is not a majority of three")
		}
		if err := mutationEvidenceOf(snap, 2, nil); err == nil {
			t.Error("one voter answering twice does not outweigh the two it would leave")
		}
	})

	t.Run("the current roster sets the threshold, never the desired count", func(t *testing.T) {
		// A quorum still growing 1 -> 3: the roster holds ONE voter, the
		// spec wants three. The voter answers naming itself leader — its
		// own majority of the roster it HAS — so growth is never
		// deadlocked by a threshold stolen from the desired replicas.
		probe := &gateProbe{
			fakeCluster: &fakeCluster{members: voterRoster(false, ep(1))},
			statuses: map[string]*clientv3.StatusResponse{
				ep(1): voterStatus(1, 1),
			},
		}
		snap := snapshotOf(context.Background(), probe, 3, []string{ep(1)})
		if snap.QuorumLost || snap.QuorumUnknown {
			t.Fatalf("verdict = (lost %v, unknown %v), want intact: the founding voter is its own majority",
				snap.QuorumLost, snap.QuorumUnknown)
		}
		if err := mutationEvidenceOf(snap, 0, nil); err != nil {
			t.Fatalf("the current roster's majority is enough, never the desired count: %v", err)
		}
	})
}

// TestSnapshotOfTermDisagreement pins the raft-term half of the mutation
// gate (#15 CY) through real snapshot building: two attributed survivors
// answering with the SAME credible leader but different positive raft
// terms are a leadership change caught mid-flight — a disruption is never
// authorized on evidence in transition, and the disagreement is never a
// known quorum loss (the verdict stays intact; only the mutation holds).
// Aligned terms authorize exactly as before.
func TestSnapshotOfTermDisagreement(t *testing.T) {
	ep := func(i int) string { return fmt.Sprintf("https://10.1.0.%d:2379", i) }
	eps := []string{ep(1), ep(2), ep(3)}
	withTerm := func(id, leader, term uint64) *clientv3.StatusResponse {
		return &clientv3.StatusResponse{
			Header:  &etcdserverpb.ResponseHeader{MemberId: id, ClusterId: fixtureClusterID},
			Version: fixtureVersion, Leader: leader, RaftTerm: term,
		}
	}
	probe := &gateProbe{
		fakeCluster: &fakeCluster{members: voterRoster(false, eps...)},
		statuses: map[string]*clientv3.StatusResponse{
			ep(1): withTerm(1, 2, 12),
			ep(2): withTerm(2, 2, 13), // the disagreement, mid-flight
			ep(3): withTerm(3, 2, 12),
		},
	}

	snap := snapshotOf(context.Background(), probe, 3, eps)
	if snap.QuorumLost || snap.QuorumUnknown {
		t.Fatalf("verdict = (lost %v, unknown %v), want intact: a term skew is never a loss",
			snap.QuorumLost, snap.QuorumUnknown)
	}
	if snap.LeaderID != 2 {
		t.Fatalf("leader = %x, want 2: the answers agree on the leader", snap.LeaderID)
	}
	if !snap.Healthy {
		t.Fatalf("a term skew holds mutations, not the quorum verdict: healthy = %v, identity error: %v",
			snap.Healthy, snap.IdentityErr)
	}
	err := mutationEvidenceOf(snap, 1, []uint64{2, 3})
	if err == nil || !strings.Contains(err.Error(), "raft term") {
		t.Fatalf("mutationEvidenceOf() = %v, want the term-disagreement hold", err)
	}
	if err := mutationEvidenceOf(snap, 1, nil); err == nil {
		t.Fatal("the pre-selection gate holds on a term disagreement too")
	}

	// Fresh evidence, terms aligned: the same quorum authorizes the
	// mutation — the hold was for evidence in transition, never a verdict.
	probe.statuses[ep(2)] = withTerm(2, 2, 12)
	snap = snapshotOf(context.Background(), probe, 3, eps)
	if !snap.Healthy {
		t.Fatalf("the aligned quorum is healthy, identity error: %v", snap.IdentityErr)
	}
	if err := mutationEvidenceOf(snap, 1, []uint64{2, 3}); err != nil {
		t.Fatalf("aligned terms authorize the removal: %v", err)
	}
}

// TestMutationEvidenceOf pins the mutation gate itself (#15 CY): consensus
// — a valid linearizable listing — is not mutation evidence, and each
// missing proof holds the mutation with the why named, never as a loss.
func TestMutationEvidenceOf(t *testing.T) {
	roster3 := []uint64{1, 2, 3}
	// wantDistinct is the shared substring of every count-short hold — a
	// local constant keeps goconst quiet without weakening the assertion.
	const wantDistinct = "answered distinctly"
	cases := []struct {
		name      string
		snap      *healthSnapshot
		departing uint64
		survivors []uint64 // nil: every answering voter may carry the proof
		want      string   // "" means the evidence is sufficient
	}{
		{
			name: "no snapshot at all",
			snap: nil,
			want: "no health snapshot",
		},
		{
			name: "a failed listing leaves no verified roster",
			snap: &healthSnapshot{MemberListErr: errors.New("listing members: down"), Answering: 2},
			want: "could not be listed",
		},
		{
			name: "unattributable answers",
			snap: &healthSnapshot{AttributionErr: errors.New("no roster of this quorum vouches for it")},
			want: "cannot be attributed",
		},
		{
			name: "no verified roster",
			snap: &healthSnapshot{},
			want: "no verified voting roster",
		},
		{
			name: "no credible common leader",
			snap: &healthSnapshot{VotingRoster: roster3, AnsweringVoterIDs: []uint64{1, 2}},
			want: "no credible common leader",
		},
		{
			name: "answers naming a learner as leader",
			snap: &healthSnapshot{VotingRoster: roster3, AnsweringVoterIDs: []uint64{1, 2}, HasLeader: true,
				IdentityErr: errors.New("the answer names the learner 3 as leader")},
			want: "not consistent",
		},
		{
			name: "answers disagreeing on the leader",
			snap: &healthSnapshot{VotingRoster: roster3, AnsweringVoterIDs: []uint64{1, 2}, LeaderID: 1,
				IdentityErr: errors.New("the answers disagree on the current leader")},
			want: "not consistent",
		},
		{
			name: "one voter answering twice is not a majority",
			snap: &healthSnapshot{VotingRoster: roster3, AnsweringVoterIDs: []uint64{2}, LeaderID: 2},
			want: wantDistinct,
		},
		{
			name:      "the departing target's own answer never carries the proof",
			snap:      &healthSnapshot{VotingRoster: roster3, AnsweringVoterIDs: []uint64{1}, LeaderID: 1},
			departing: 1,
			want:      wantDistinct,
		},
		{
			// The sufficient control: two distinct voters answer, the
			// departing third is excluded from the threshold, so the two
			// ARE the surviving majority.
			name:      "the departing target is excluded from the threshold",
			snap:      &healthSnapshot{VotingRoster: roster3, AnsweringVoterIDs: []uint64{2, 3}, LeaderID: 2},
			departing: 1,
		},
		{
			name: "a full distinct majority with a credible leader",
			snap: &healthSnapshot{VotingRoster: roster3, AnsweringVoterIDs: []uint64{1, 2, 3}, LeaderID: 2},
		},
		{
			// The roster holds only the departing member: removing it
			// leaves no voter at all, and an empty voter set is never a
			// valid quorum to mutate — not even a lone voter leading
			// itself (#15 CY, ADR-0050's stranded one-voter quorum).
			name:      "the roster holding only the departing member is never a quorum to mutate",
			snap:      &healthSnapshot{VotingRoster: []uint64{1}, AnsweringVoterIDs: []uint64{1}, LeaderID: 1},
			departing: 1,
			want:      "empty voter set",
		},
		{
			// Voter 3 answers but the step expects only voter 2 to
			// remain: an answering voter the step does not expect counts
			// in the threshold but never carries the proof (#15 CY).
			name:      "an answering voter the step does not expect never carries the proof",
			snap:      &healthSnapshot{VotingRoster: roster3, AnsweringVoterIDs: []uint64{2, 3}, LeaderID: 2},
			departing: 1,
			survivors: []uint64{2},
			want:      wantDistinct,
		},
		{
			// The control of the case above: both expected survivors
			// answer, and their distinct answers ARE the majority.
			name:      "the expected survivors' distinct answers carry the proof",
			snap:      &healthSnapshot{VotingRoster: roster3, AnsweringVoterIDs: []uint64{2, 3}, LeaderID: 2},
			departing: 1,
			survivors: []uint64{2, 3},
		},
		{
			// Two attributed survivors answer with the SAME credible
			// leader but different positive raft terms: a leadership
			// change caught mid-flight never jointly authorizes a
			// disruption (#15 CY) — held for fresh evidence, never a
			// loss.
			name: "answers disagreeing on the raft term never jointly authorize",
			snap: &healthSnapshot{
				VotingRoster: roster3, AnsweringVoterIDs: []uint64{2, 3}, LeaderID: 2,
				Details: map[string]*statusEpi{
					"https://10.1.0.2:2379": {MemberID: 2, RaftTerm: 12},
					"https://10.1.0.3:2379": {MemberID: 3, RaftTerm: 13},
				},
			},
			departing: 1,
			survivors: []uint64{2, 3},
			want:      "raft term",
		},
		{
			// The control of the case above: the same answers with the
			// terms aligned — and an answer carrying no term at all keeps
			// the contract it always had, it never conflicts.
			name: "aligned terms and term-less answers authorize as before",
			snap: &healthSnapshot{
				VotingRoster: roster3, AnsweringVoterIDs: []uint64{1, 2, 3}, LeaderID: 2,
				Details: map[string]*statusEpi{
					"https://10.1.0.1:2379": {MemberID: 1},
					"https://10.1.0.2:2379": {MemberID: 2, RaftTerm: 12},
					"https://10.1.0.3:2379": {MemberID: 3, RaftTerm: 12},
				},
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := mutationEvidenceOf(c.snap, c.departing, c.survivors)
			if c.want == "" {
				if err != nil {
					t.Errorf("mutationEvidenceOf() = %v, want sufficient", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("mutationEvidenceOf() = %v, want it to contain %q", err, c.want)
			}
		})
	}
}

// TestMutationEvidenceFor pins the single-listing contract of the removal
// gate (#15 CY): ONE authoritative listing drives the target revalidation,
// the placement binding and the snapshot, the intended target must be IN
// it — a member that left between the caller's classification and the
// gate is a stale instruction, held for the requeue to re-classify — and
// a target with no raft identity is never read as "no departing member".
// A listed out-of-band, unnamed seat still leaves on the verified
// survivors' evidence: the cleanup the gate must never block.
func TestMutationEvidenceFor(t *testing.T) {
	ep := func(i int) string { return fmt.Sprintf("https://10.1.0.%d:2379", i) }
	eps := []string{ep(1), ep(2), ep(3)}
	roster := voterRoster(false, eps...)
	statuses := map[string]*clientv3.StatusResponse{}
	for i := 1; i <= 3; i++ {
		statuses[ep(i)] = voterStatus(uint64(i), 2)
	}
	probe := &gateProbe{fakeCluster: &fakeCluster{members: roster}, statuses: statuses}
	peers := []memberPlacement{{Member: "m2"}, {Member: "m3"}}

	t.Run("a consistent listing authorizes the removal", func(t *testing.T) {
		if err := mutationEvidenceFor(context.Background(), probe, roster[0], peers); err != nil {
			t.Fatalf("the verified survivors' evidence is sufficient: %v", err)
		}
	})

	t.Run("a target that left the verified listing is held", func(t *testing.T) {
		gone := &etcdserverpb.Member{ID: 99, Name: "m1"}
		err := mutationEvidenceFor(context.Background(), probe, gone, peers)
		if err == nil || !strings.Contains(err.Error(), "not in the listing") {
			t.Fatalf("mutationEvidenceFor() = %v, want the stale-target hold", err)
		}
	})

	t.Run("a zero raft identity is rejected, never read as no departing member", func(t *testing.T) {
		err := mutationEvidenceFor(context.Background(), probe, &etcdserverpb.Member{ID: 0, Name: "m1"}, peers)
		if err == nil || !strings.Contains(err.Error(), "no raft identity") {
			t.Fatalf("mutationEvidenceFor() = %v, want the indeterminate-target hold", err)
		}
	})

	t.Run("an out-of-band unnamed seat leaves on the survivors' evidence", func(t *testing.T) {
		orphan := &etcdserverpb.Member{ID: 9, PeerURLs: []string{"https://10.1.0.9:2380"}}
		kept := append([]*etcdserverpb.Member{}, roster...)
		kept = append(kept, orphan)
		withStray := &gateProbe{fakeCluster: &fakeCluster{members: kept}, statuses: statuses}
		all := []memberPlacement{{Member: "m1"}, {Member: "m2"}, {Member: "m3"}}
		if err := mutationEvidenceFor(context.Background(), withStray, orphan, all); err != nil {
			t.Fatalf("the unnamed seat leaves on the verified survivors' evidence: %v", err)
		}
	})
}
