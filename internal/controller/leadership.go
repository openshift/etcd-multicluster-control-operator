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
	"time"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// Raft leadership (#42, ADR-0040): one lookup and one transfer, shared by
// the membership engine (a leader is never removed) and the update engine
// (a member is never replaced while it leads). The leader is identified
// by the ID its peers report, never by matching endpoint strings — an
// endpoint read before a roll moved a NodePort names a port that no
// longer exists.

// leadershipRetryInterval spaces transfer attempts (tests shrink it).
var leadershipRetryInterval = time.Second

// errNoTransferee means no voter is eligible to receive the leadership.
var errNoTransferee = errors.New("no eligible voter to transfer the leadership to")

// leaderMover is the transfer surface of *clientv3.Client. Test probes
// that do not implement it carry no leadership: a transfer through them
// is a no-op.
type leaderMover interface {
	MoveLeader(ctx context.Context, transfereeID uint64) (*clientv3.MoveLeaderResponse, error)
}

// endpointPinner is the endpoint surface of *clientv3.Client: etcd serves
// MoveLeader only on the leader, so a transfer pins the client to the
// leader's own client URL for its duration.
type endpointPinner interface {
	Endpoints() []string
	SetEndpoints(...string)
}

// leaderOf returns the raft member that currently leads: the leader ID
// the first answering member reports, matched against the member list.
// nil (and no error) when no member answers with a leader; an error only
// when the member list cannot be read.
func leaderOf(ctx context.Context, cli quorumProbe) (*etcdserverpb.Member, error) {
	cctx, cancel := etcdCallCtx(ctx)
	ml, err := cli.MemberList(cctx)
	cancel()
	if err != nil {
		return nil, fmt.Errorf("listing members: %w", err)
	}
	for _, ep := range memberListEndpoints(ml) {
		cctx, cancel := etcdCallCtx(ctx)
		st, err := cli.Status(cctx, ep)
		cancel()
		if err != nil || st.Leader == 0 {
			continue
		}
		if m := findMemberByID(ml.Members, st.Leader); m != nil {
			return m, nil
		}
	}
	return nil, nil
}

// leaderName is leaderOf rendered as the member name ("" when no leader
// answers, or the member list cannot be read — callers then proceed in
// placement order, which is safe).
func leaderName(ctx context.Context, cli quorumProbe) string {
	if m, err := leaderOf(ctx, cli); err == nil && m != nil {
		return m.Name
	}
	return ""
}

// transferLeadership moves the raft leadership to the first started voter
// that eligible accepts and returns it. etcd serves MoveLeader only on the
// leader, and clientv3 balances RPCs across the client's endpoints — which
// need not include the leader at all: the quorum client dials this pass's
// settled members, and the member losing the leadership is often the one
// being retired (observed live: an evacuation answered "not leader" on
// every attempt, because the retiring leader was in no endpoint list). The
// client is therefore pinned to the leader's own client URL for the
// transfer and restored after it; three attempts, leadershipRetryInterval
// apart, cover a leadership that changes underneath. errNoTransferee when
// no voter qualifies; nil, nil through a probe without leadership.
func transferLeadership(ctx context.Context, cli quorumProbe,
	eligible func(*etcdserverpb.Member) bool) (*etcdserverpb.Member, error) {

	mover, ok := cli.(leaderMover)
	if !ok {
		return nil, nil
	}
	cctx, cancel := etcdCallCtx(ctx)
	ml, err := cli.MemberList(cctx)
	cancel()
	if err != nil {
		return nil, fmt.Errorf("listing members: %w", err)
	}
	var transferee *etcdserverpb.Member
	for _, m := range ml.Members {
		if !m.IsLearner && m.Name != "" && eligible(m) {
			transferee = m
			break
		}
	}
	if transferee == nil {
		return nil, errNoTransferee
	}
	if pinner, ok := cli.(endpointPinner); ok {
		if lm, err := leaderOf(ctx, cli); err == nil && lm != nil && len(lm.ClientURLs) > 0 {
			restore := pinner.Endpoints()
			pinner.SetEndpoints(lm.ClientURLs...)
			defer pinner.SetEndpoints(restore...)
		}
	}
	for attempt := range 3 {
		if attempt > 0 {
			time.Sleep(leadershipRetryInterval)
		}
		mctx, mcancel := etcdCallCtx(ctx)
		_, err = mover.MoveLeader(mctx, transferee.ID)
		mcancel()
		if err == nil {
			return transferee, nil
		}
	}
	return nil, err
}
