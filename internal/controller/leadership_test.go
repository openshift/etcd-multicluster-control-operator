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
	"testing"
	"time"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// moverProbe is a gateProbe that also transfers leadership: the first
// failures transfers answer "not leader" (the multi-endpoint balancer
// reached a follower), then they succeed.
type moverProbe struct {
	*gateProbe
	failures  int
	attempts  int
	movedTo   uint64
	alwaysErr error
}

func (m *moverProbe) MoveLeader(_ context.Context, id uint64) (*clientv3.MoveLeaderResponse, error) {
	m.attempts++
	if m.alwaysErr != nil {
		return nil, m.alwaysErr
	}
	if m.attempts <= m.failures {
		return nil, errors.New("etcdserver: not leader")
	}
	m.movedTo = id
	return &clientv3.MoveLeaderResponse{}, nil
}

// pinnedMoverProbe answers MoveLeader the way etcd does: only when the
// client is pinned to the leader's client URL.
type pinnedMoverProbe struct {
	*gateProbe
	leaderURL string
	endpoints []string
	pinnedAt  []string // the endpoints at each MoveLeader
	movedTo   uint64
}

func (m *pinnedMoverProbe) Endpoints() []string        { return append([]string{}, m.endpoints...) }
func (m *pinnedMoverProbe) SetEndpoints(eps ...string) { m.endpoints = append([]string{}, eps...) }

func (m *pinnedMoverProbe) MoveLeader(_ context.Context, id uint64) (*clientv3.MoveLeaderResponse, error) {
	m.pinnedAt = append(m.pinnedAt, m.endpoints...)
	if len(m.endpoints) != 1 || m.endpoints[0] != m.leaderURL {
		return nil, errors.New("etcdserver: not leader")
	}
	m.movedTo = id
	return &clientv3.MoveLeaderResponse{}, nil
}

// leadershipProbe answers three members on their own client URLs, each
// reporting the given leader ID.
func leadershipProbe(leader uint64) *gateProbe {
	g := &gateProbe{fakeCluster: &fakeCluster{}, statuses: map[string]*clientv3.StatusResponse{}}
	for i := uint64(1); i <= 3; i++ {
		m := voter(i, fmt.Sprintf("m%d", i), fmt.Sprintf("https://10.0.0.%d:2380", i))
		m.ClientURLs = []string{fmt.Sprintf("https://10.0.0.%d:2379", i)}
		g.members = append(g.members, m)
		g.statuses[m.ClientURLs[0]] = &clientv3.StatusResponse{Leader: leader}
	}
	return g
}

func TestLeaderOf(t *testing.T) {
	ctx := context.Background()

	lm, err := leaderOf(ctx, leadershipProbe(2))
	if err != nil || lm == nil || lm.Name != "m2" {
		t.Fatalf("leaderOf() = %v, %v; want m2", lm, err)
	}

	// The leader is identified by ID: an endpoint that does not answer is
	// skipped, any answering member names the leader.
	g := leadershipProbe(3)
	delete(g.statuses, "https://10.0.0.1:2379")
	if got := leaderName(ctx, g); got != "m3" {
		t.Errorf("leaderName() with one endpoint down = %q, want m3", got)
	}

	if got := leaderName(ctx, leadershipProbe(0)); got != "" {
		t.Errorf("leaderName() with no leader reported = %q, want \"\"", got)
	}
}

func TestTransferLeadership(t *testing.T) {
	ctx := context.Background()
	defer func(d time.Duration) { leadershipRetryInterval = d }(leadershipRetryInterval)
	leadershipRetryInterval = time.Millisecond
	notM1 := func(m *etcdserverpb.Member) bool { return m.Name != "m1" }

	t.Run("a follower's not-leader answer is retried, not failed", func(t *testing.T) {
		p := &moverProbe{gateProbe: leadershipProbe(1), failures: 2}
		to, err := transferLeadership(ctx, p, notM1)
		if err != nil || to == nil || to.Name != "m2" {
			t.Fatalf("transferLeadership() = %v, %v; want m2", to, err)
		}
		if p.attempts != 3 || p.movedTo != 2 {
			t.Errorf("attempts=%d movedTo=%d, want 3 attempts moving to 2", p.attempts, p.movedTo)
		}
	})

	t.Run("the client is pinned to the leader for the transfer, even one it does not dial", func(t *testing.T) {
		// The retiring leader m1 is in no endpoint the client dials (the
		// quorum client dials settled members only): unpinned, every
		// attempt reaches a follower.
		p := &pinnedMoverProbe{gateProbe: leadershipProbe(1), leaderURL: "https://10.0.0.1:2379",
			endpoints: []string{"https://10.0.0.2:2379", "https://10.0.0.3:2379"}}
		to, err := transferLeadership(ctx, p, notM1)
		if err != nil || to == nil || p.movedTo != 2 {
			t.Fatalf("transferLeadership() = %v, %v (movedTo %d); want m2", to, err, p.movedTo)
		}
		if len(p.pinnedAt) != 1 || p.pinnedAt[0] != p.leaderURL {
			t.Errorf("MoveLeader reached %v, want only the leader's URL", p.pinnedAt)
		}
		if len(p.endpoints) != 2 || p.endpoints[0] != "https://10.0.0.2:2379" {
			t.Errorf("endpoints after the transfer = %v, want the client's own restored", p.endpoints)
		}
	})

	t.Run("three failures fail the transfer", func(t *testing.T) {
		p := &moverProbe{gateProbe: leadershipProbe(1), alwaysErr: errors.New("etcdserver: not leader")}
		if _, err := transferLeadership(ctx, p, notM1); err == nil || p.attempts != 3 {
			t.Errorf("transferLeadership() err=%v attempts=%d, want an error after 3 attempts", err, p.attempts)
		}
	})

	t.Run("learners and unstarted members never receive it", func(t *testing.T) {
		g := leadershipProbe(1)
		g.members[1].IsLearner = true
		g.members[2].Name = ""
		p := &moverProbe{gateProbe: g}
		if _, err := transferLeadership(ctx, p, notM1); !errors.Is(err, errNoTransferee) {
			t.Errorf("transferLeadership() err=%v, want errNoTransferee", err)
		}
		if p.attempts != 0 {
			t.Errorf("attempts=%d, want none without a transferee", p.attempts)
		}
	})

	t.Run("a probe without leadership is a no-op", func(t *testing.T) {
		to, err := transferLeadership(ctx, leadershipProbe(1), notM1)
		if err != nil || to != nil {
			t.Errorf("transferLeadership() = %v, %v; want nil, nil", to, err)
		}
	})

	t.Run("the real client satisfies the transfer surface", func(t *testing.T) {
		var cli any = (*clientv3.Client)(nil)
		if _, ok := cli.(leaderMover); !ok {
			t.Error("*clientv3.Client must implement leaderMover, or every transfer is silently skipped")
		}
		if _, ok := cli.(endpointPinner); !ok {
			t.Error("*clientv3.Client must implement endpointPinner, or a transfer cannot reach a leader it does not dial")
		}
	})
}
