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
	"strings"
	"sync"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
)

// errMembershipBackoff marks a membership mutation an unhealthy cluster
// refused (#31): the pass must not error out (the resulting retry storm
// wrote Scaling True/False alternately and re-enqueued past the workqueue's
// own rate limit) but reschedule through the per-quorum exponential backoff
// with Scaling held True/AwaitingHealthyQuorum.
var errMembershipBackoff = errors.New("membership change deferred until the quorum recovers")

// reasonAwaitingHealthyQuorum is the Scaling condition's hold reason while
// the membership backoff of #31 waits out an unhealthy-cluster refusal.
const reasonAwaitingHealthyQuorum = "AwaitingHealthyQuorum"

// membershipBackoffLadder is the retry schedule of #31: exponential from
// 2s, capped at 30s — fast enough to complete promptly once the quorum is
// healthy, slow enough that a sustained outage costs one attempt per window
// instead of a tight loop of etcdserver: unhealthy cluster errors.
var membershipBackoffLadder = []time.Duration{
	2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second,
}

// isRetryableMembershipError reports whether an etcd membership error is a
// cluster-health refusal the backoff of #31 paces: etcd refuses membership
// mutations (etcdserver: unhealthy cluster) while a voting member is down
// or a leader is absent, and a leader change or call deadline races the
// same window. These are the errors a retry can succeed at; everything else
// (a bad peer URL, an unsatisfiable request) is reported at once.
func isRetryableMembershipError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, rpctypes.ErrGRPCUnhealthy) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	msg := strings.ToLower(err.Error())
	for _, marker := range []string{"unhealthy cluster", "no leader", "leader changed"} {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}

// wrapMembershipError marks a cluster-health refusal with errMembershipBackoff,
// leaving every other error alone.
func wrapMembershipError(err error) error {
	if isRetryableMembershipError(err) {
		return fmt.Errorf("%w: %w", errMembershipBackoff, err)
	}
	return err
}

// membershipBackoff tracks, per quorum (namespace/name), when the next
// membership mutation may run (#31, ADR-0052): each consecutive failure
// pushes the next attempt out along the bounded exponential ladder, a
// success resets the ladder, and the tracker holds nothing but the in-flight
// state an operator restart rebuilds from scratch. Thread-safe: the
// reconciler's workers share one tracker. The zero value works — the state
// map is created lazily and the clock defaults to time.Now (tests inject
// fakes through now and schedule).
type membershipBackoff struct {
	mu     sync.Mutex
	state  map[string]membershipBackoffState
	now    func() time.Time
	ladder []time.Duration
}

// membershipBackoffState is one quorum's place on the ladder.
type membershipBackoffState struct {
	attempts    int
	nextAllowed time.Time
}

// clockLocked reads the clock seam without relocking.
func (b *membershipBackoff) clockLocked() time.Time {
	if b.now != nil {
		return b.now()
	}
	return time.Now()
}

// rungs resolves the effective ladder; the zero value uses the package
// default.
func (b *membershipBackoff) rungs() []time.Duration {
	if len(b.ladder) > 0 {
		return b.ladder
	}
	return membershipBackoffLadder
}

// remaining reports how much longer the quorum's next membership mutation
// must wait (0 when none is scheduled): the caller requeues for exactly
// that long instead of dialing an unhealthy quorum again.
func (b *membershipBackoff) remaining(key string) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	st, ok := b.state[key]
	if !ok {
		return 0
	}
	if rem := st.nextAllowed.Sub(b.clockLocked()); rem > 0 {
		return rem
	}
	return 0
}

// recordFailure records one unsuccessful mutation and returns the delay
// until the next attempt: one step up the ladder per consecutive failure,
// capped at the last rung.
func (b *membershipBackoff) recordFailure(key string) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == nil {
		b.state = map[string]membershipBackoffState{}
	}
	st := b.state[key]
	delay := b.rungs()[min(st.attempts, len(b.rungs())-1)]
	st.attempts++
	st.nextAllowed = b.clockLocked().Add(delay)
	b.state[key] = st
	return delay
}

// reset clears the ladder after a successful mutation (#31): the next
// failure starts from the first rung again. A quorum no longer in the
// fleet leaves its entry behind harmlessly; the map is rebuilt on restart.
func (b *membershipBackoff) reset(key string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.state, key)
}
