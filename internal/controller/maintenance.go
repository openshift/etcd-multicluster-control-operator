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
	"math"
	"slices"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/tuning"
)

// The hub-coordinated defrag maintenance of #15. HyperShift runs an elected
// defrag controller next to the quorum; this operator coordinates the same
// outcome from the hub: every ten minutes a healthy steady HA quorum's
// voters are checked against two thresholds — an on-disk backend of at
// least 100 MiB and a fragmentation, rounded to two decimals, of at least
// 45 percent — and the voters past both are defragmented one per pass,
// followers first and the Raft leader last, each behind the full health
// gate and each followed by a bounded recovery confirmation of EVERY
// voter. The capacity and fragmentation answers come straight from the
// etcd maintenance Status RPC with the quorum's own client certificate —
// no monitor, no metric store, no extra operand image, no per-plane cron
// and no Lease: none of the three constants is a knob. Every answer is
// attributed through its response header (#15 RC): the membership
// listing's own header names the cluster every answer is bound to, the
// header's member ID must be the raft entry the dialed URL belongs to, and
// all answers must carry that cluster, one current leader among the voters
// and one nonzero raft term — a duplicate roster entry or an inconsistent,
// zero or partial answer rejects the whole probe before anything is
// dispatched. Single-voter quorums,
// learners, unknown leaders, unhealthy or degraded quorums, moves,
// restores and active or unfinished backup Jobs are all skipped, and
// every skip is reported with its own reason — never as an unhealthy
// quorum.
//
// The cycle is durable. The check's candidates, the in-flight intent
// (persisted BEFORE the defragment RPC is dispatched, with a deadline the
// RPC's own budget derives from), the durable recovery hold of an
// uncertain outcome and its cool-down all live in status.maintenance, so a
// control-operator restart cannot lose, duplicate or overlap an action: a
// pass that finds an intent waits out its deadline and a due backup held
// by an intent waits minutes at most — it never starves. The maintenance
// state has a single owner (#15 RC): the claim is a compare-and-set against
// the live object — its UID, its empty action, its live mode and its live
// cool-down — and a conflicted status retry never re-applies a stale
// maintenance write over another owner's transition (mergeMaintenance).
// The claim's own outcome is fenced the same way (#15): a persisted claim
// is not completion, so the dispatcher re-verifies the LIVE claim after its
// dispatch window and lands its outcome through a compare-and-set against
// the exact claim — a paused old owner neither issues the RPC once
// superseded nor clears a newer owner's claim.
//
// An uncertain outcome is a durable RECOVERY PHASE, not a cool-down (#15):
// an expired claim, an ambiguous RPC result or a failed post-action health
// check transitions atomically — the phase persisted before the prior lock
// is removed — into a hold carrying the claim's exact voter lineage. The
// cool-down that lands with it paces only the maintenance's own next
// check; the hold itself is released ONLY by a fresh, fully attributed
// probe of the voting membership answering, the affected voter included,
// and survives restarts and maintenance OFF→ON/OFF flips: the top-of-pass
// gate consumes the evidence, and the backup, update and maintenance
// entrypoints hold it in their own right, so a defragment that may still
// be executing never interleaves a snapshot, a roll or a second
// maintenance RPC. A verified release strands nothing: the due backup and
// roll behind the hold proceed at once, cool-down or not. One action per
// pass keeps the worker free; every RPC is bounded.

const (
	// maintenanceCheckInterval is the cadence of the periodic threshold
	// check (#15): every ten minutes, a healthy steady HA quorum's voters
	// are checked against the two thresholds. Fixed like the thresholds
	// themselves: none of the three is a knob.
	maintenanceCheckInterval = 10 * time.Minute

	// maintenanceMinDBSize is the size threshold (#15): a voter's on-disk
	// backend must be at least 100 MiB before its fragmentation is worth
	// reclaiming.
	maintenanceMinDBSize = int64(100 << 20)

	// maintenanceMinFragmentation is the fragmentation threshold (#15),
	// in percent of the on-disk backend size: a voter is defragmented when
	// the share of its backend the logically used data no longer reaches
	// — rounded to two decimals — is at least 45 percent. Not 100 MB of
	// reclaimable space, and never unconditional.
	maintenanceMinFragmentation = 45.0

	// maintenanceActionTimeout bounds one defragment RPC and the deadline
	// its persisted intent carries (#15): an action that cannot finish in
	// five minutes is ambiguous, never hung.
	maintenanceActionTimeout = 5 * time.Minute

	// maintenanceCooldown bounds the wait after an uncertain defrag
	// outcome (#15): a timed-out or failed RPC, or an in-flight intent
	// whose deadline passed with no recorded outcome, holds the quorum's
	// maintenance for ten minutes. Fail closed — no second maintenance
	// RPC runs against the quorum until a fresh check re-evaluates.
	maintenanceCooldown = 10 * time.Minute

	// maintenanceStepRequeue is the gap between two defragments of one
	// cycle (#15): the next pass re-runs the full health gate — every
	// voter answering, a leader present — before the next action, so the
	// gap is a recovery check, never a blind sleep.
	maintenanceStepRequeue = 30 * time.Second

	// maintenanceActionFloor is the least of the persisted deadline that
	// must remain for a defragment to dispatch at all (#15 RC): the claim's
	// conflict retries can consume the budget, and an RPC that could
	// outlive the record bounding it is never sent — below the floor the
	// claim resolves like an unobserved dispatch instead, and a fresh check
	// re-evaluates after the cool-down.
	maintenanceActionFloor = 5 * time.Second
)

// maintenanceConfirmTimeout and maintenanceConfirmInterval bound the
// health confirmation after a defragment returned (#15, #15 RC): EVERY
// voter must answer its status probe again, each answer attributed through
// its response header, before the cycle may continue. Package vars so
// tests shrink them; bounded so a worker never blocks forever.
var (
	maintenanceConfirmTimeout  = 10 * time.Second
	maintenanceConfirmInterval = time.Second
)

// The MaintenanceDefrag reasons (#15): True while a cycle works or waits,
// False for each hold, skip or failure. Every skip names its own reason —
// a quorum that is skipped by policy is never reported as unhealthy.
const (
	reasonMaintenanceDefragmenting = "Defragmenting"
	reasonMaintenanceIdle          = "Idle"
	reasonMaintenanceSingleVoter   = "SingleVoter"
	reasonMaintenanceBackup        = "BackupInFlight"
	reasonMaintenanceNoLeader      = "NoKnownLeader"
	reasonMaintenanceUnsettled     = "QuorumUnsettled"
	reasonMaintenanceProbe         = "ProbeError"
	reasonMaintenanceRestoring     = "RestoreInProgress"
	reasonMaintenanceMoving        = "MoveInFlight"
	// reasonMaintenanceRoll is the hold of an unresolved, blocked or
	// partially applied configuration change (#15 RC): the defrag never
	// interleaves one, whichever phase's gate last reported it.
	reasonMaintenanceRoll      = "RollInFlight"
	reasonMaintenanceCooldown  = "CoolingDown"
	reasonMaintenanceAmbiguous = "DefragAmbiguous"
	reasonMaintenanceFailed    = "DefragFailed"
	// reasonMaintenanceConflict is reported when another owner already
	// holds the quorum's defrag claim: the compare-and-set refused, no
	// second RPC is dispatched, and the in-flight gate holds the next pass.
	reasonMaintenanceConflict = "DefragClaimConflict"
	// reasonMaintenanceIdentity is reported when the voters' answers do not
	// agree on who answered (#15 RC): an endpoint answering as another
	// member, a missing or foreign cluster identity, or a leader the other
	// voters contradict. The check refuses to act on such answers — they
	// are never credited to any voter.
	reasonMaintenanceIdentity = "VoterIdentityConflict"
	// reasonMaintenanceModeChanged is reported when the live spec's
	// maintenance mode changed away from Automatic between the pass's read
	// and the claim: the dispatch is refused and the next pass reads the
	// live policy.
	reasonMaintenanceModeChanged = "ModeChanged"
	// reasonMaintenanceStaleCycle is reported when the live defrag cycle is
	// no longer the one the pass read (#15 RC): another owner drove a step,
	// completed the cycle or started a newer one, so a stale pass paused
	// before its claim reclaims nothing — no voter is defragmented twice.
	reasonMaintenanceStaleCycle = "DefragCycleMovedOn"
	// reasonMaintenanceSuperseded is reported when the defrag claim a pass
	// holds is no longer the live one (#15): the pass paused — the claim's
	// conflict retries, a restart — and another owner resolved its claim or
	// started a newer one while it was gone. No RPC is dispatched from the
	// paused pass and no state transition of its lands over the live
	// owner's: a persisted claim is not completion, and a superseded one is
	// nobody's to finish.
	reasonMaintenanceSuperseded = "DefragClaimSuperseded"
	// reasonMaintenanceHolding is reported while the durable recovery hold of
	// an uncertain defrag outcome stands (#15): the affected voter has not
	// answered a fresh, fully attributed probe of the voting membership yet,
	// so no backup, roll or further maintenance may act on the quorum — the
	// hold is released by that evidence, never by elapsed time alone.
	reasonMaintenanceHolding = "DefragRecoveryHolding"
	// reasonMaintenanceRecovered is the event recorded when a durable
	// recovery hold was released on fresh, fully attributed evidence of the
	// voting membership answering, the affected voter included (#15).
	reasonMaintenanceRecovered = "DefragRecovered"
	// reasonMaintenanceDriftRestart is the hold of a pending drift restart
	// (#68): a defragment is a second disruption beside a restart whose
	// member's return is unproven, so none is dispatched until the record
	// is released.
	reasonMaintenanceDriftRestart = "DriftRestartPending"
)

// errMaintenanceClaimed marks a compare-and-set that found another owner's
// intent already on the quorum: the claim is theirs, never a race to win.
var errMaintenanceClaimed = errors.New("another owner holds the quorum's defrag intent")

// errMaintenanceIdentity marks answers the check refuses to attribute
// (#15 RC): an endpoint that answered as another member, carried no member
// or cluster identity, or disagreed with the other voters on the cluster,
// the leader or the raft term.
var errMaintenanceIdentity = errors.New("the voters' answers are not consistent")

// errMaintenanceNoLeader marks a probe where no voter names a leader among
// the voters (#15): the check never acts without a known leader.
var errMaintenanceNoLeader = errors.New("no voter names a leader among the voters")

// errMaintenanceModeChanged marks a claim refused because the LIVE spec's
// maintenance mode is no longer Automatic (#15 RC): the dispatch is gated
// on the live policy, never the pass's possibly-stale copy of it.
var errMaintenanceModeChanged = errors.New("the live maintenance mode is not automatic")

// errMaintenanceCooling marks a claim refused because the LIVE quorum is
// still behind a cool-down another pass recorded (#15 RC): an uncertain
// outcome's hold is never bypassed by a stale copy that never saw it.
var errMaintenanceCooling = errors.New("the quorum is behind a defrag cool-down")

// errMaintenanceRecovering marks a claim refused because the LIVE quorum
// carries a durable recovery hold (#15): a pass whose copy predates the
// hold, or whose release attempt lost to another owner's newer hold, never
// dispatches a defragment past an outcome nobody has recovered yet.
var errMaintenanceRecovering = errors.New("the quorum is behind an unrecovered defrag outcome")

// errMaintenanceRecoveryIncomplete marks a recovery hold that is held but
// not Complete (#15): it lacks a field the API requires, so no evidence can
// be bound to the lineage it should carry. It fails closed — it holds, and
// nothing in this operator ever releases it.
var errMaintenanceRecoveryIncomplete = errors.New(
	"the recovery hold record is incomplete: it lacks a field the API requires, so no evidence can be bound to it and it is never released automatically")

// recoveryStartedAt renders a recovery hold's dispatch instant for a
// message (#15), never dereferencing a missing one.
func recoveryStartedAt(rec etcdclusterv1alpha1.MaintenanceRecovery) string {
	if rec.StartedAt == nil {
		return "an unrecorded time"
	}
	return rec.StartedAt.UTC().Format(time.RFC3339)
}

// errMaintenanceStaleCycle marks a claim refused because the LIVE defrag
// cycle is no longer the one the pass read (#15 RC): the live cycle's
// check time or its still-pending voter selection moved on — another owner
// drove a step, completed the cycle or started a newer one — so a stale
// owner paused before its compare-and-set reclaims nothing, and a
// completed action is never followed by a second dispatch.
var errMaintenanceStaleCycle = errors.New("the quorum's defrag cycle moved on")

// maintenanceCycleIdentical reports whether two cycle check times name the
// same defrag cycle (#15 RC): nil equals only nil, and a time equals
// itself across the API server's round trip.
func maintenanceCycleIdentical(a, b *metav1.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Time.Equal(b.Time)
}

// maintenanceDriver is the etcd surface the maintenance phase drives
// (#15): the membership, each voter's local status — the capacity and
// fragmentation answers, read directly from the etcd maintenance API with
// no monitor in between — and the defragment RPC itself, always against
// the identified voter's own client URL, never the VIP. *clientv3.Client
// satisfies it through the consumer client certificate the health probe
// already uses; tests inject a fake so the whole cycle runs without a live
// quorum.
type maintenanceDriver interface {
	MemberList(ctx context.Context, opts ...clientv3.OpOption) (*clientv3.MemberListResponse, error)
	Status(ctx context.Context, endpoint string) (*clientv3.StatusResponse, error)
	Defragment(ctx context.Context, endpoint string) (*clientv3.DefragmentResponse, error)
	Close() error
}

var _ maintenanceDriver = (*clientv3.Client)(nil)

// maintenanceNow is the maintenance phase's clock (#15): the injected
// MaintenanceNow when a test set one, else time.Now.
func (r *EtcdClusterReconciler) maintenanceNow() time.Time {
	if r.MaintenanceNow != nil {
		return r.MaintenanceNow()
	}
	return time.Now()
}

// maintenanceDriverFor resolves the maintenance phase's endpoint driver
// (#15): the injected one when set, else a clientv3 client pinned to this
// pass's settled member endpoints — the same consumer client certificate
// and CA the health probe reads, so the defrag speaks mTLS to the
// identified voter. A caller with no placements — the top-of-pass recovery
// probe (#15) — falls back to the quorum's persisted endpoints: the hold
// itself prevents the rolls that would move them, so they are the best
// available observation of where the voters serve.
func (r *EtcdClusterReconciler) maintenanceDriverFor(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement) (maintenanceDriver, error) {

	if r.buildMaintenanceDriver != nil {
		return r.buildMaintenanceDriver(ctx, q, placements)
	}
	endpoints := passEndpoints(placements)
	if len(endpoints) == 0 {
		endpoints = q.Status.Endpoints
	}
	cli, err := r.quorumClientFor(ctx, q, endpoints)
	if err != nil {
		return nil, fmt.Errorf("building the maintenance driver of %s: %w", clusterKey(q), err)
	}
	return cli, nil
}

// fragmentationPercent renders one voter's fragmentation (#15): the share
// of its on-disk backend size the logically used data no longer reaches,
// as a percentage rounded to two decimals. Zero when the on-disk size is
// unknown or the in-use estimate reaches it — never negative, never a
// division by zero.
func fragmentationPercent(dbSize, dbSizeInUse int64) float64 {
	if dbSize <= 0 || dbSizeInUse >= dbSize {
		return 0
	}
	frag := float64(dbSize-dbSizeInUse) / float64(dbSize) * 100
	return math.Round(frag*100) / 100
}

// defragDue is the pure threshold predicate of the periodic check (#15):
// a voter is defragmented only when its on-disk backend is at least
// 100 MiB AND its fragmentation, rounded to two decimals, reaches 45
// percent.
func defragDue(dbSize, dbSizeInUse int64) bool {
	return dbSize >= maintenanceMinDBSize &&
		fragmentationPercent(dbSize, dbSizeInUse) >= maintenanceMinFragmentation
}

// maintenanceCheckDue reports whether the periodic check's cadence elapsed
// (#15): ten minutes since the last check, or immediately when none ever
// ran.
func maintenanceCheckDue(last *metav1.Time, now time.Time) bool {
	if last == nil {
		return true
	}
	return !now.Before(last.Add(maintenanceCheckInterval))
}

// maintenanceStatePresent reports whether any maintenance state is
// recorded: a check time, a pending list, an in-flight intent, a durable
// recovery hold or a cool-down.
func maintenanceStatePresent(m etcdclusterv1alpha1.MaintenanceStatus) bool {
	return m.LastCheckTime != nil || len(m.PendingMembers) > 0 ||
		m.Action.Configured() || m.Recovery.Held() || m.CooldownUntil != nil
}

// errMaintenanceUnsettled marks a membership the check must not act on:
// it holds a learner or an unstarted member (#15).
var errMaintenanceUnsettled = errors.New("unsettled membership")

// maintenanceVoter is one voter's maintenance answer (#15): its raft
// identity, its own client URL, the on-disk and in-use sizes its status
// reports, and the leader its raft group names.
type maintenanceVoter struct {
	ID          uint64
	Name        string
	Endpoint    string
	DBSize      int64
	DBSizeInUse int64
	Leader      uint64
	// RaftIndex is the committed index the voter reported; RaftAppliedIndex
	// the index its apply loop reached. The recovery release compares the
	// affected voter's applied index against the leader's earlier commit.
	RaftIndex        uint64
	RaftAppliedIndex uint64
}

// maintenanceProbe is one fully attributed observation of the voting
// membership (#15): the voters' answers, the leader and raft term they all
// agree on, and the cluster identity the membership listing's own response
// header named — the identity every answer was bound to. Two probes are
// comparable only through these fields: a raft member ID alone is not a
// global identity.
type maintenanceProbe struct {
	Voters    []maintenanceVoter
	Leader    uint64
	Term      uint64
	ClusterID uint64
}

// maintenanceRosterEqual reports whether two probes observed the same
// voting roster (#15): the same raft member IDs under the same names at
// the same client URLs, whatever order each listing returned them in. A
// roster that changed
// between two probes — a member removed, replaced or re-advertised — makes
// the pair evidence in transition, never evidence.
func maintenanceRosterEqual(a, b maintenanceProbe) bool {
	if len(a.Voters) != len(b.Voters) {
		return false
	}
	key := func(v maintenanceVoter) string { return fmt.Sprintf("%x/%s/%s", v.ID, v.Name, v.Endpoint) }
	as := make([]string, 0, len(a.Voters))
	bs := make([]string, 0, len(b.Voters))
	for i := range a.Voters {
		as = append(as, key(a.Voters[i]))
		bs = append(bs, key(b.Voters[i]))
	}
	slices.Sort(as)
	slices.Sort(bs)
	return slices.Equal(as, bs)
}

// maintenanceVotersOf gathers the voters' maintenance answers (#15, #15
// RC): the membership first — a learner or an unstarted member
// disqualifies the whole check — then every voting member's local status,
// each against the voter's own client URL, with a bounded deadline.
//
// The listing is the roster the answers are attributed through (#15 CY,
// the contract identityOf holds for the health gate): its own response
// header must name a nonzero cluster and a member the listing holds, and
// that cluster — never the first answering endpoint — is the identity every
// answer is bound to (clusterBindingOf). A listing that names one raft ID,
// one member name or one client URL twice is not a roster anything can be
// attributed through: one URL would answer for two voters, and one voter
// would count twice. Every answer is attributed through its own response
// header: the header's member ID must be the raft entry the dialed URL
// belongs to, so a different URL returning the same voter is never credited
// to the voter it shadows; all answers must carry the listing's cluster,
// name one current leader among the listed voters, and report one nonzero
// raft term. An inconsistent, zero or partial answer rejects the whole
// probe — the phase never dispatches, and a recovery hold never releases,
// on answers it cannot attribute.
func maintenanceVotersOf(ctx context.Context, drv maintenanceDriver) (maintenanceProbe, error) {
	cctx, cancel := etcdCallCtx(ctx)
	ml, err := drv.MemberList(cctx)
	cancel()
	if err != nil {
		return maintenanceProbe{}, fmt.Errorf("listing members: %w", err)
	}
	voters, ids, rosterID, err := maintenanceRosterOf(ml)
	if err != nil {
		return maintenanceProbe{}, err
	}
	var leader, term uint64
	for i := range voters {
		cctx, cancel := etcdCallCtx(ctx)
		st, err := drv.Status(cctx, voters[i].Endpoint)
		cancel()
		if err != nil {
			return maintenanceProbe{}, fmt.Errorf("probing voter %s at %s: %w", voters[i].Name, voters[i].Endpoint, err)
		}
		// The identity of the answer (#15 RC): the header must name the
		// voter its URL belongs to — the MemberList entry this pass dialed
		// — and the cluster the listing named.
		if st.Header == nil || st.Header.MemberId == 0 {
			return maintenanceProbe{}, fmt.Errorf("probing voter %s at %s: the answer carries no member identity: %w",
				voters[i].Name, voters[i].Endpoint, errMaintenanceIdentity)
		}
		if st.Header.MemberId != voters[i].ID {
			return maintenanceProbe{}, fmt.Errorf(
				"the endpoint of voter %s answered as raft member %x, not %x: %w",
				voters[i].Name, st.Header.MemberId, voters[i].ID, errMaintenanceIdentity)
		}
		answer := &statusEpi{MemberID: st.Header.MemberId, ClusterID: st.Header.ClusterId}
		if ok, berr := clusterBindingOf(answer, voters[i].Endpoint, true, rosterID, rosterID); !ok {
			if answer.ClusterID == 0 {
				return maintenanceProbe{}, fmt.Errorf("probing voter %s: %v: %w", voters[i].Name, berr, errMaintenanceIdentity)
			}
			return maintenanceProbe{}, fmt.Errorf("the voters disagree on the cluster the listing named: %v: %w",
				berr, errMaintenanceIdentity)
		}
		// The leader (#15): every voter must name the same current leader,
		// and it must be one of the listed voters — an unknown leader is
		// no leader, and the phase never acts without one.
		if st.Leader == 0 || !ids[st.Leader] {
			return maintenanceProbe{}, fmt.Errorf("voter %s names no leader among the voters: %w",
				voters[i].Name, errMaintenanceNoLeader)
		}
		if leader == 0 {
			leader = st.Leader
		} else if leader != st.Leader {
			return maintenanceProbe{}, fmt.Errorf("the voters disagree on the current leader, %x and %x: %w",
				leader, st.Leader, errMaintenanceIdentity)
		}
		// The raft term (#15 RC): every started member reports one, and
		// voters that disagree on it are mid-election or partitioned —
		// exactly when no defragment may interleave. A missing term is
		// missing evidence, never a wildcard.
		if st.RaftTerm == 0 {
			return maintenanceProbe{}, fmt.Errorf("voter %s reports no raft term: %w", voters[i].Name, errMaintenanceIdentity)
		}
		if term == 0 {
			term = st.RaftTerm
		} else if term != st.RaftTerm {
			return maintenanceProbe{}, fmt.Errorf("the voters disagree on the raft term, %d and %d: %w",
				term, st.RaftTerm, errMaintenanceIdentity)
		}
		voters[i].DBSize, voters[i].DBSizeInUse, voters[i].Leader = st.DbSize, st.DbSizeInUse, st.Leader
		voters[i].RaftIndex, voters[i].RaftAppliedIndex = st.RaftIndex, st.RaftAppliedIndex
	}
	if leader == 0 {
		return maintenanceProbe{}, fmt.Errorf("no voter names a leader among the voters: %w", errMaintenanceNoLeader)
	}
	return maintenanceProbe{Voters: voters, Leader: leader, Term: term, ClusterID: rosterID}, nil
}

// maintenanceRosterOf validates one membership listing as the roster a
// probe attributes its answers through (#15): every member a started voter
// — a learner or an unstarted member is errMaintenanceUnsettled — no raft
// ID, member name or client URL named twice, and the listing's own response
// header naming a nonzero cluster, served by a member the listing holds. It
// returns the voters in listing order, their raft IDs and the cluster
// identity every answer is then bound to.
func maintenanceRosterOf(ml *clientv3.MemberListResponse) ([]maintenanceVoter, map[uint64]bool, uint64, error) {
	voters := make([]maintenanceVoter, 0, len(ml.Members))
	ids := make(map[uint64]bool, len(ml.Members))
	names := make(map[string]bool, len(ml.Members))
	urls := make(map[string]bool, len(ml.Members))
	for _, m := range ml.Members {
		if m.IsLearner || m.Name == "" || len(m.ClientURLs) == 0 {
			return nil, nil, 0, fmt.Errorf("the membership holds a learner or an unstarted member: %w", errMaintenanceUnsettled)
		}
		if ids[m.ID] || names[m.Name] {
			return nil, nil, 0, fmt.Errorf(
				"the listed membership names raft member %x or member %s twice: %w", m.ID, m.Name, errMaintenanceIdentity)
		}
		ids[m.ID], names[m.Name] = true, true
		for _, u := range m.ClientURLs {
			if urls[u] {
				return nil, nil, 0, fmt.Errorf(
					"the listed membership advertises the client URL %s for two members: %w", u, errMaintenanceIdentity)
			}
			urls[u] = true
		}
		voters = append(voters, maintenanceVoter{ID: m.ID, Name: m.Name, Endpoint: m.ClientURLs[0]})
	}
	// The roster's own identity (#15 CY): the cluster the linearizable
	// listing verified, served by a member it holds. A listing whose header
	// carries neither vouches for nothing.
	if ml.Header == nil || ml.Header.ClusterId == 0 {
		return nil, nil, 0, fmt.Errorf(
			"the listed membership carries no cluster identity in its response header: %w", errMaintenanceIdentity)
	}
	if ml.Header.MemberId == 0 || !ids[ml.Header.MemberId] {
		return nil, nil, 0, fmt.Errorf(
			"the membership listing was served by raft member %x, which the listing does not hold: %w",
			ml.Header.MemberId, errMaintenanceIdentity)
	}
	return voters, ids, ml.Header.ClusterId, nil
}

// maintenanceCandidates renders the voters past both thresholds as the
// cycle's pending list (#15): followers first, the Raft leader last — the
// quorum's most important member defragments only after every other
// candidate returned healthy — in a stable name order that survives
// passes. A leader that is not a candidate changes nothing; an empty
// answer is nil, never an empty list.
func maintenanceCandidates(voters []maintenanceVoter, leader uint64) []etcdclusterv1alpha1.MaintenancePendingMember {
	leaderID := fmt.Sprintf("%x", leader)
	out := make([]etcdclusterv1alpha1.MaintenancePendingMember, 0, len(voters))
	for _, v := range voters {
		if !defragDue(v.DBSize, v.DBSizeInUse) {
			continue
		}
		out = append(out, etcdclusterv1alpha1.MaintenancePendingMember{
			MemberID: fmt.Sprintf("%x", v.ID), Name: v.Name, Endpoint: v.Endpoint,
		})
	}
	slices.SortFunc(out, func(a, b etcdclusterv1alpha1.MaintenancePendingMember) int {
		if leadA, leadB := a.MemberID == leaderID, b.MemberID == leaderID; leadA != leadB {
			if leadA {
				return 1 // the leader sorts last
			}
			return -1
		}
		return strings.Compare(a.Name, b.Name)
	})
	if len(out) == 0 {
		return nil
	}
	return out
}

// maintenanceIntersect narrows a cycle's pending list to the fresh
// candidates (#15): a voter that left the quorum, lost its endpoint or
// fell back under the thresholds leaves the list without a defragment,
// and the fresh order — leadership changes included — re-seats the leader
// last. An empty answer is nil, never an empty list.
func maintenanceIntersect(pending, candidates []etcdclusterv1alpha1.MaintenancePendingMember) []etcdclusterv1alpha1.MaintenancePendingMember {
	owed := make(map[string]bool, len(pending))
	for _, p := range pending {
		owed[p.MemberID] = true
	}
	kept := make([]etcdclusterv1alpha1.MaintenancePendingMember, 0, len(pending))
	for _, c := range candidates {
		if owed[c.MemberID] {
			kept = append(kept, c)
		}
	}
	if len(kept) == 0 {
		return nil
	}
	return kept
}

// pendingEqual reports whether two pending lists carry the same voters in
// the same order.
func pendingEqual(a, b []etcdclusterv1alpha1.MaintenancePendingMember) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// voterByID returns the voter a pending entry names, when the fresh probe
// still lists it.
func voterByID(voters []maintenanceVoter, memberID string) *maintenanceVoter {
	for i := range voters {
		if fmt.Sprintf("%x", voters[i].ID) == memberID {
			return &voters[i]
		}
	}
	return nil
}

// restoreSettled reports whether the quorum's creation-time restore, when
// one is configured, has completed (#6, #15): the SnapshotRestored
// condition reads True. An unconfigured restore is always settled.
func restoreSettled(q *etcdclusterv1alpha1.EtcdCluster) bool {
	if q.Spec.Restore.URL == "" {
		return true
	}
	c := meta.FindStatusCondition(q.Status.Conditions, etcdclusterv1alpha1.ConditionSnapshotRestored)
	return c != nil && c.Status == metav1.ConditionTrue
}

// maintenancePlacementSettled reports whether the quorum's placement is
// steady (#15): current and target name the same planes and members, and
// no current plane is a gap. A move in flight — a gap the selector is
// converging through — owns the quorum, and the maintenance waits it out.
func (r *EtcdClusterReconciler) maintenancePlacementSettled(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster) bool {

	var dps etcdclusterv1alpha1.DataplaneList
	if err := r.List(ctx, &dps); err != nil {
		return false // unreadable planes are not a steady quorum
	}
	return placementSettled(q, dps.Items)
}

// persistMaintenanceIntent claims the quorum's defrag intent through a
// genuine compare-and-set (#15 RC): the live object is read fresh, its UID
// must be the quorum this pass holds, its maintenance action must be
// EMPTY — a concurrent owner's intent is never overwritten, not even by a
// conflict retry, which re-reads and re-verifies instead of blind-merging —
// and the LIVE policy and holds are checked, not the pass's possibly-stale
// copy: the live maintenance mode must still be Automatic, and a cool-down
// another pass recorded must not have appeared. The claim is bound to the
// CYCLE the pass read (#15 RC): the live cycle's check time must be the
// one this pass derived its work from, and the live pending list must
// still be the voters this pass selected — head first. A stale owner that
// paused before its CAS — one whose cycle another owner has since driven
// a step, completed or re-run — finds the live state moved on and claims
// nothing, so a completed action is never reclaimed and no voter is
// defragmented twice. Only on that proof does the write land, with the
// server's optimistic-concurrency check enforcing it. The claimed state
// becomes the pass's status base, so the outcome write that clears the
// action merges against what the claim actually wrote.
func (r *EtcdClusterReconciler) persistMaintenanceIntent(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, pending []etcdclusterv1alpha1.MaintenancePendingMember,
	rest []etcdclusterv1alpha1.MaintenancePendingMember,
	action etcdclusterv1alpha1.MaintenanceAction) error {

	if len(pending) == 0 || pending[0].MemberID != action.MemberID {
		return fmt.Errorf(
			"claiming the defrag intent of %s: the action's voter %s is not the head of the pending list this pass read",
			clusterKey(q), action.MemberID)
	}
	for range 5 {
		var live etcdclusterv1alpha1.EtcdCluster
		if err := r.freshReader().Get(ctx, client.ObjectKeyFromObject(q), &live); err != nil {
			return fmt.Errorf("reading %s fresh for the defrag claim: %w", clusterKey(q), err)
		}
		if live.UID != q.UID {
			return fmt.Errorf("the quorum %s was replaced while claiming its defrag intent", clusterKey(q))
		}
		if live.Status.Maintenance.Action.Configured() {
			return errMaintenanceClaimed
		}
		if live.Status.Maintenance.Recovery.Held() {
			return errMaintenanceRecovering
		}
		if tuning.MaintenanceOf(&live) != etcdclusterv1alpha1.MaintenanceAutomatic {
			return errMaintenanceModeChanged
		}
		if until := live.Status.Maintenance.CooldownUntil; until != nil && r.maintenanceNow().Before(until.Time) {
			return errMaintenanceCooling
		}
		if !maintenanceCycleIdentical(live.Status.Maintenance.LastCheckTime, q.Status.Maintenance.LastCheckTime) ||
			!pendingEqual(live.Status.Maintenance.PendingMembers, pending) {
			return fmt.Errorf("%w: the live defrag cycle of %s is not the one this pass read",
				errMaintenanceStaleCycle, clusterKey(q))
		}
		live.Status.Maintenance.PendingMembers = rest
		live.Status.Maintenance.Action = action
		if err := r.Status().Update(ctx, &live); err != nil {
			if apierrors.IsConflict(err) {
				continue // re-read and re-verify: never a blind merge
			}
			return fmt.Errorf("writing the defrag intent of %s: %w", clusterKey(q), err)
		}
		// The claim is ours: sync the pass's view of the maintenance state
		// and the object's version, leaving every other status field this
		// pass holds untouched, and remember the claimed state as the base
		// the pass's next status write merges against (#15 RC): the outcome
		// write clears an action the server provably holds.
		q.ResourceVersion = live.ResourceVersion
		q.Status.Maintenance = live.Status.Maintenance
		r.bases.remember(q)
		return nil
	}
	return fmt.Errorf("the defrag intent of %s could not be claimed after repeated conflicts", clusterKey(q))
}

// maintenanceClaimIdentical reports whether two recorded maintenance actions
// name the SAME claim (#15): the same voter, at the same endpoint, dispatched
// at the same instant under the same deadline — the identity a claim's
// outcome is fenced against. Time pointers compare by value; nil equals only
// nil, the way the API server round-trips them.
func maintenanceClaimIdentical(a, b etcdclusterv1alpha1.MaintenanceAction) bool {
	return equality.Semantic.DeepEqual(a, b)
}

// maintenanceClaimHeld re-verifies the LIVE defrag claim after the dispatch
// window (#15): a pass paused between its claim and its RPC — the claim's
// conflict retries, a whole operator restart — must not issue the RPC once
// another owner has resolved or replaced the claim while it was gone. held
// is true only when the live object is still this quorum and still carries
// EXACTLY the claim this pass wrote; the check reads the live object, never
// the pass's possibly-stale copy.
func (r *EtcdClusterReconciler) maintenanceClaimHeld(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, claimed etcdclusterv1alpha1.MaintenanceAction) (bool, error) {

	var live etcdclusterv1alpha1.EtcdCluster
	if err := r.freshReader().Get(ctx, client.ObjectKeyFromObject(q), &live); err != nil {
		return false, fmt.Errorf("reading %s fresh to verify its defrag claim: %w", clusterKey(q), err)
	}
	if live.UID != q.UID {
		return false, nil // the quorum was replaced: the claim died with it
	}
	return maintenanceClaimIdentical(live.Status.Maintenance.Action, claimed), nil
}

// resolveMaintenanceAction lands a defrag claim's outcome through a genuine
// compare-and-set (#15): the live object is read fresh, its UID must be the
// quorum this pass holds, and its maintenance action must still be EXACTLY
// the claim this pass dispatched — the same voter, endpoint, instant and
// deadline — before the transition apply() describes lands. A persisted
// claim is not completion, and a paused owner that resumes after another
// owner resolved its claim — or started a newer one — finds the live action
// moved on and writes NOTHING over theirs: resolved=false, their transition
// stands. On conflict the write re-reads and re-verifies, never
// blind-merges. The landed state becomes the pass's status base, so the
// verdict written after it merges against what actually landed.
func (r *EtcdClusterReconciler) resolveMaintenanceAction(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, claimed etcdclusterv1alpha1.MaintenanceAction,
	apply func(*etcdclusterv1alpha1.MaintenanceStatus)) (bool, error) {

	return r.casMaintenanceState(ctx, q, func(live etcdclusterv1alpha1.MaintenanceStatus) bool {
		return maintenanceClaimIdentical(live.Action, claimed)
	}, apply)
}

// clearMaintenanceRecovery releases a durable recovery hold through the same
// compare-and-set (#15): only the EXACT recovery phase this pass read — the
// same claim lineage — may be cleared, so a stale completion can never
// cancel another claim's hold, and a hold another owner already released
// costs nothing. Only a Complete record is ever cleared: an incomplete one
// is refused here too, never released. The cool-down is deliberately kept:
// it paces the next maintenance check only, never a backup or a roll.
func (r *EtcdClusterReconciler) clearMaintenanceRecovery(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, rec etcdclusterv1alpha1.MaintenanceRecovery) (bool, error) {

	if !rec.Complete() {
		return false, fmt.Errorf("the recovery hold of %s is incomplete and is never released by evidence", clusterKey(q))
	}
	return r.casMaintenanceState(ctx, q, func(live etcdclusterv1alpha1.MaintenanceStatus) bool {
		return equality.Semantic.DeepEqual(live.Recovery, rec)
	}, func(m *etcdclusterv1alpha1.MaintenanceStatus) {
		m.Recovery = etcdclusterv1alpha1.MaintenanceRecovery{}
	})
}

// casMaintenanceState is the single compare-and-set every maintenance-state
// transition goes through (#15): the live object is read fresh, its UID must
// be the quorum this pass holds, and ours() must recognize the live state as
// this pass's — the exact claim, or the exact recovery phase — before
// apply()'s transition lands. A state another owner moved on is theirs:
// landed=false and nothing of this pass is written over it, not even by a
// conflict retry, which re-reads and re-verifies. The landed state becomes
// the pass's status base, so the verdict written after it merges against
// what actually landed.
func (r *EtcdClusterReconciler) casMaintenanceState(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster,
	ours func(live etcdclusterv1alpha1.MaintenanceStatus) bool,
	apply func(*etcdclusterv1alpha1.MaintenanceStatus)) (bool, error) {

	for range 5 {
		var live etcdclusterv1alpha1.EtcdCluster
		if err := r.freshReader().Get(ctx, client.ObjectKeyFromObject(q), &live); err != nil {
			return false, fmt.Errorf("reading %s fresh to resolve its maintenance state: %w", clusterKey(q), err)
		}
		if live.UID != q.UID {
			return false, fmt.Errorf("the quorum %s was replaced while resolving its maintenance state", clusterKey(q))
		}
		if !ours(live.Status.Maintenance) {
			return false, nil // the state is another owner's now: their transition stands
		}
		apply(&live.Status.Maintenance)
		if err := r.Status().Update(ctx, &live); err != nil {
			if apierrors.IsConflict(err) {
				continue // re-read and re-verify: never a blind merge
			}
			return false, fmt.Errorf("writing the maintenance state of %s: %w", clusterKey(q), err)
		}
		// The transition is ours: sync the pass's view of the maintenance
		// state and the object's version, and remember the landed state as
		// the base the pass's next status write merges against.
		q.ResourceVersion = live.ResourceVersion
		q.Status.Maintenance = live.Status.Maintenance
		r.bases.remember(q)
		return true, nil
	}
	return false, fmt.Errorf("the maintenance state of %s could not be recorded after repeated conflicts", clusterKey(q))
}

// recoveryFromAction renders the durable recovery phase of an uncertain
// claim (#15): the exact lineage — voter, endpoint, cluster, dispatch
// instant and deadline — the release is bound to, so a stale completion can
// never cancel another claim's hold because it never matches it. The
// cluster identity is copied exactly as the claim recorded it: a claim
// recorded before the identity was carries none, and none is invented for
// it here.
func recoveryFromAction(a etcdclusterv1alpha1.MaintenanceAction) etcdclusterv1alpha1.MaintenanceRecovery {
	return etcdclusterv1alpha1.MaintenanceRecovery(a)
}

// backupJobActive reports whether one of the quorum's backup Jobs is in
// flight (#6, #15): a Job that has not reached a terminal condition —
// including one created moments ago that Status.Active does not count
// yet. The query is FRESH and independent of the current spec (#15 RC):
// a backup policy removed while its Job still runs is still a Job in
// flight, matched to this quorum's owner UID — an old incarnation's Job
// of the same name never holds this one.
func (r *EtcdClusterReconciler) backupJobActive(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster) (bool, error) {

	var list batchv1.JobList
	if err := r.freshReader().List(ctx, &list,
		client.InNamespace(q.Namespace), client.MatchingLabels{backupQuorumLabel: q.Name}); err != nil {
		return false, fmt.Errorf("listing the backup Jobs of %s: %w", clusterKey(q), err)
	}
	for i := range list.Items {
		job := &list.Items[i]
		if !jobOwnedByQuorum(job, q) {
			continue // another quorum incarnation's Job, or one without our owner reference
		}
		if jobActive(job) {
			return true, nil
		}
	}
	return false, nil
}

// jobOwnedByQuorum matches a backup Job's controller reference to this
// quorum's UID (#15 RC): the backup phase owns every Job through
// SetControllerReference, so a Job of a same-named predecessor quorum —
// or one nobody owns — is never this quorum's in-flight backup.
func jobOwnedByQuorum(job *batchv1.Job, q *etcdclusterv1alpha1.EtcdCluster) bool {
	for _, ref := range job.OwnerReferences {
		if ref.Controller != nil && *ref.Controller && ref.UID == q.UID {
			return true
		}
	}
	return false
}

// reportMaintenance records the pass's MaintenanceDefrag verdict and
// persists it together with whatever state the pass changed. Repeated
// identical verdicts are no-ops on the server, so the steady cadence
// costs one cheap round trip at most. A persist error is reported, not
// failed: the verdict is an observation, and the next pass rewrites it.
func (r *EtcdClusterReconciler) reportMaintenance(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, verdict metav1.ConditionStatus, reason, message string) {

	meta.SetStatusCondition(&q.Status.Conditions, metav1.Condition{
		Type: etcdclusterv1alpha1.ConditionMaintenanceDefrag, Status: verdict,
		Reason: reason, Message: message, ObservedGeneration: q.Generation,
	})
	if err := r.persistStatus(ctx, q); err != nil {
		logf.FromContext(ctx).Error(err, "Failed to record the MaintenanceDefrag condition", "reason", reason)
	}
}

// reconcileMaintenanceGate holds the whole pass behind a persisted defrag
// intent (#15 RC): while a defragment may still be running — the intent's
// deadline has not passed — nothing else may act disruptively on the
// quorum: not membership, not scale, not in-place recovery, not drift, not
// updates, not backup. It runs before every one of those phases, whatever
// the effective maintenance mode is — disabling the maintenance must not
// prematurely forget an action that may still be running.
//
// Past the deadline the outcome is uncertain, and uncertainty is a durable
// RECOVERY PHASE, not a cool-down (#15): the expired claim transitions
// atomically — one compare-and-set against the exact live claim — into a
// recovery hold carrying the claim's exact voter lineage, and the cool-down
// that lands with it paces only the maintenance's own next check. The hold
// is released ONLY by fresh positive evidence of the affected voter itself
// and the voting membership (maintenanceRecoveryEvidence states the
// criterion and its limits) — never by a timer, never by the affected
// voter's absence from the membership, and never by the maintenance mode:
// it survives restarts and OFF→ON/OFF flips. While it stands unproven the
// pass is held and requeues at a paced cadence; the backup, update and
// maintenance entrypoints hold it again in their own right.
//
// The gate runs before every phase that could let a held voter return: a
// voter whose PVC-backed pod was rescheduled onto another node needs the
// re-advertise path (a reissued serving certificate, a MemberUpdate of its
// peer URL, the new address projected) before its peers can reach it, and
// that path runs after this gate. Such a voter keeps the hold until it is
// brought back by other means; the gate does not open a repair path of its
// own (#15).
//
// The pass's quorum copy comes from the informer cache, which can trail a
// claim or hold another pass just wrote. A copy that shows neither is
// therefore confirmed against the live object before the pass may go on:
// a hold the cache has not caught up with holds the pass all the same.
func (r *EtcdClusterReconciler) reconcileMaintenanceGate(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster) (ctrl.Result, bool) {

	if !maintenanceDisruptionHeld(q) {
		return r.confirmMaintenanceClear(ctx, q)
	}

	a := q.Status.Maintenance.Action
	if a.Configured() {
		now := r.maintenanceNow()
		if now.Before(a.Deadline.Time) {
			msg := fmt.Sprintf(
				"The defragment of voter %s dispatched at %s has not reported an outcome; holding every other operation until its deadline %s so nothing races a defragment that may still be running",
				a.Name, a.StartedAt.UTC().Format(time.RFC3339), a.Deadline.UTC().Format(time.RFC3339))
			setCondition(ctx, r, q, etcdclusterv1alpha1.ConditionMaintenanceDefrag,
				metav1.ConditionTrue, reasonMaintenanceDefragmenting, msg)
			return ctrl.Result{RequeueAfter: a.Deadline.Sub(now)}, true
		}
		// Past the deadline the outcome is uncertain: stop the cycle, cool
		// the quorum's maintenance down, and leave the durable recovery hold
		// — all in ONE compare-and-set against the exact claim on the LIVE
		// object, so the phase is persisted before the prior lock is removed
		// and a concurrent owner that already resolved the claim keeps its
		// transition, never the reverse.
		until := metav1.Time{Time: now.Add(maintenanceCooldown)}
		recovery := recoveryFromAction(a)
		resolved, err := r.resolveMaintenanceAction(ctx, q, a, func(m *etcdclusterv1alpha1.MaintenanceStatus) {
			m.Action = etcdclusterv1alpha1.MaintenanceAction{}
			m.PendingMembers = nil
			m.Recovery = recovery
			m.CooldownUntil = &until
		})
		if err != nil {
			logf.FromContext(ctx).Error(err, "Failed to resolve the expired defrag intent; retrying")
			return ctrl.Result{RequeueAfter: requeueSteady}, true
		}
		if !resolved {
			// Another owner owns the claim's transition: nothing of this pass
			// lands, and the next pass reads what theirs left.
			return ctrl.Result{RequeueAfter: maintenanceStepRequeue}, true
		}
		msg := fmt.Sprintf(
			"The defragment of voter %s dispatched at %s reported no outcome by its deadline %s; the outcome is uncertain, the cycle stopped, the quorum's maintenance cools down until %s and the recovery hold stands until the voter answers a fresh probe",
			a.Name, a.StartedAt.UTC().Format(time.RFC3339), a.Deadline.UTC().Format(time.RFC3339), until.UTC().Format(time.RFC3339))
		r.record(q, "Warning", reasonMaintenanceAmbiguous, msg)
		setCondition(ctx, r, q, etcdclusterv1alpha1.ConditionMaintenanceDefrag,
			metav1.ConditionFalse, reasonMaintenanceAmbiguous, msg)
		// The same pass attempts the release: a quorum that is already
		// answering proves its own recovery and never waits out the hold.
	}
	if rec := q.Status.Maintenance.Recovery; rec.Held() {
		return r.recoverMaintenanceHold(ctx, q, rec)
	}
	return ctrl.Result{}, false
}

// confirmMaintenanceClear checks for a claim or hold newer than the cached object.
func (r *EtcdClusterReconciler) confirmMaintenanceClear(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster) (ctrl.Result, bool) {

	var live etcdclusterv1alpha1.EtcdCluster
	if err := r.freshReader().Get(ctx, client.ObjectKeyFromObject(q), &live); err != nil {
		logf.FromContext(ctx).Error(err, "Failed to confirm the live defrag state; holding the pass")
		return ctrl.Result{RequeueAfter: requeueSteady}, true
	}
	if live.UID == q.UID && maintenanceDisruptionHeld(&live) {
		return ctrl.Result{RequeueAfter: maintenanceStepRequeue}, true
	}
	return ctrl.Result{}, false
}

// recoverMaintenanceHold attempts the release of a durable recovery hold
// (#15) against maintenanceRecoveryEvidence. Evidence releases ONLY the
// matching phase (clearMaintenanceRecovery): a stale completion cannot
// cancel another claim's hold, and a release that finds the live state
// moved on — another owner's newer hold, or a hold already released — holds
// this pass anyway, so the next one judges what is actually live rather
// than continuing on a copy that may be missing a newer hold. Without
// evidence the pass is held — the hold survives restarts and maintenance
// mode changes — and requeues at a paced cadence, never blocking a worker:
// the probes are bounded, and the hold's verdict is reported so the state
// stays observable. The probe runs here, in the gate itself, so the hold
// can never starve its own release. A record that is held but not Complete
// — one the API server would never have admitted — holds without a probe:
// no evidence can be bound to a lineage it does not carry.
func (r *EtcdClusterReconciler) recoverMaintenanceHold(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, rec etcdclusterv1alpha1.MaintenanceRecovery) (ctrl.Result, bool) {

	hold := func(msg string) (ctrl.Result, bool) {
		setCondition(ctx, r, q, etcdclusterv1alpha1.ConditionMaintenanceDefrag,
			metav1.ConditionFalse, reasonMaintenanceHolding, msg)
		return ctrl.Result{RequeueAfter: maintenanceStepRequeue}, true
	}
	if !rec.Complete() {
		return hold(errMaintenanceRecoveryIncomplete.Error())
	}
	drv, err := r.maintenanceDriverFor(ctx, q, nil)
	if err != nil {
		return hold(fmt.Sprintf(
			"The recovery hold of the defragment dispatched at %s stands: no probe of the quorum could be built (%v)",
			recoveryStartedAt(rec), err))
	}
	defer func() { _ = drv.Close() }()
	if err := maintenanceRecoveryEvidence(ctx, drv, rec); err != nil {
		return hold(fmt.Sprintf("The recovery hold of the defragment dispatched at %s stands: %v",
			recoveryStartedAt(rec), err))
	}
	cleared, err := r.clearMaintenanceRecovery(ctx, q, rec)
	if err != nil {
		logf.FromContext(ctx).Error(err, "Failed to release the defrag recovery hold; retrying")
		return ctrl.Result{RequeueAfter: requeueSteady}, true
	}
	if !cleared {
		// The live state is not the hold this pass read: another owner's
		// newer hold, or one already released. Nothing of this pass lands —
		// not even a condition, which would be written from this stale copy
		// — and the pass holds so the next one judges the live state.
		return ctrl.Result{RequeueAfter: maintenanceStepRequeue}, true
	}
	r.recordRecoveryReleased(q, rec)
	return ctrl.Result{}, false
}

// maintenanceRecoveryEvidence is the one release criterion of a durable
// recovery hold (#15), shared by the gate and the maintenance phase. nil
// means the hold may be released; any error keeps it. It is operator-side
// evidence only, stated with its limits:
//
//   - two consecutive probes of the full voting membership, each through
//     maintenanceVotersOf — the listing's response header naming the
//     cluster, every voter answering its own Status RPC with a response
//     header naming it and that cluster, one agreed leader and one nonzero
//     raft term;
//   - the two probes agreeing on the cluster identity, the leader, the raft
//     term and the voting roster (IDs, names and client URLs): a change
//     between them is evidence in transition — an election, a process
//     restart that cost the leadership, a member replaced or re-advertised
//     — and the hold stands for the next attempt to observe a settled pair;
//   - the affected voter being the held LINEAGE in both: the recorded raft
//     member ID, listed under the recorded member name, in the recorded
//     cluster when the record carries one. A raft member ID alone is never
//     treated as a global identity: a rebuilt cluster can reissue the same
//     ID for the same peer URLs, so a record carrying a cluster identity
//     releases only on evidence from that cluster;
//   - the affected voter's apply loop reaching the commit index the leader
//     reported in the first probe: its reported applied index in the second
//     probe is at least that commit index.
//
// A record without a cluster identity — an intent recorded before the
// identity was — releases on the same evidence bound to the raft member ID
// and name only; recordRecoveryReleased says so in a Warning event, and the
// identity is never filled in after the fact.
//
// The affected voter's ABSENCE never releases the hold, however many
// listings omit it: a listing that no longer names it proves nothing about a
// defragment that may still be running on its process. The hold also holds
// the automatic replacement of that very voter; releasing it for a voter
// removed out of band is a separate administrative decision this criterion
// does not make (#15).
//
// A successful member list alone is never evidence. The probes run after
// the claim's deadline, and the defragment RPC was always bounded by that
// deadline on the client side — but that bound is CLIENT-SIDE ONLY:
// cancelling the RPC context stops this operator waiting, and nothing here
// asserts what the server does with a defragment already underway, whether
// a defragmenting member keeps answering Status, or whether its apply loop
// stalls. The criterion therefore does not claim to detect a defragment
// still executing; it requires positive, attributable progress of the
// affected voter after the deadline. On an ACTIVE quorum the commit index
// advances and the affected voter must have applied at least what the
// leader had committed at the first probe; on an IDLE quorum nothing is
// committed between the probes and the apply check is satisfied by a voter
// that is simply caught up. A process restart of the affected voter that
// keeps its identity and leaves the term alone is indistinguishable here
// from no restart; it is credited only once the restarted process has
// replayed to the leader's earlier commit. Proving the server-side
// behaviour is a live-fleet obligation, not this function's.
//
// Only a Complete record is judged at all: a held but incomplete one
// carries no lineage evidence can be bound to, and is refused before any
// probe (errMaintenanceRecoveryIncomplete).
func maintenanceRecoveryEvidence(ctx context.Context, drv maintenanceDriver,
	rec etcdclusterv1alpha1.MaintenanceRecovery) error {

	if !rec.Complete() {
		return errMaintenanceRecoveryIncomplete
	}
	first, err := maintenanceVotersOf(ctx, drv)
	if err != nil {
		return fmt.Errorf("the voting membership could not be freshly and credibly observed (%w)", err)
	}
	if err := maintenanceLineageAnswered(first, rec); err != nil {
		return err
	}
	lead := voterByID(first.Voters, fmt.Sprintf("%x", first.Leader))
	if lead == nil {
		return fmt.Errorf("the leader %x the voters named did not answer the probe", first.Leader)
	}
	committed := lead.RaftIndex
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(maintenanceConfirmInterval):
	}
	second, err := maintenanceVotersOf(ctx, drv)
	if err != nil {
		return fmt.Errorf("the second probe of the voting membership was not credible (%w)", err)
	}
	switch {
	case second.ClusterID != first.ClusterID:
		return fmt.Errorf("the cluster identity changed from %x to %x between the two probes: %w",
			first.ClusterID, second.ClusterID, errMaintenanceIdentity)
	case second.Leader != first.Leader:
		return fmt.Errorf("the leader moved from %x to %x between the two probes", first.Leader, second.Leader)
	case second.Term != first.Term:
		return fmt.Errorf("the raft term moved from %d to %d between the two probes", first.Term, second.Term)
	case !maintenanceRosterEqual(first, second):
		return fmt.Errorf("the voting roster changed between the two probes: %w", errMaintenanceIdentity)
	}
	if err := maintenanceLineageAnswered(second, rec); err != nil {
		return err
	}
	affected := voterByID(second.Voters, rec.MemberID)
	if affected.RaftAppliedIndex < committed {
		return fmt.Errorf("the affected voter %s has applied index %d, behind the %d the leader had committed at the first probe",
			rec.Name, affected.RaftAppliedIndex, committed)
	}
	return nil
}

// maintenanceLineageAnswered checks that one probe holds the held LINEAGE
// (#15): the recorded cluster when the record carries one, and the recorded
// raft member ID among the answering voters under the recorded name. A
// mismatch is an identity conflict and an absence is missing evidence;
// neither is ever credited to the held voter.
func maintenanceLineageAnswered(p maintenanceProbe, rec etcdclusterv1alpha1.MaintenanceRecovery) error {
	if rec.ClusterID != "" && rec.ClusterID != fmt.Sprintf("%x", p.ClusterID) {
		return fmt.Errorf(
			"the answering quorum is cluster %x, not the cluster %s the held defragment of voter %s was dispatched against: %w",
			p.ClusterID, rec.ClusterID, rec.Name, errMaintenanceIdentity)
	}
	v := voterByID(p.Voters, rec.MemberID)
	if v == nil {
		return fmt.Errorf(
			"the affected voter %s (raft member %s) is not in the voting membership; its absence is not evidence that the defragment ended, so the hold stands until that voter itself answers, and releasing the hold of a voter removed out of band is a separate administrative decision",
			rec.Name, rec.MemberID)
	}
	if v.Name != rec.Name {
		return fmt.Errorf("the voting membership lists raft member %s as %s, not the held voter %s: %w",
			rec.MemberID, v.Name, rec.Name, errMaintenanceIdentity)
	}
	return nil
}

// recordRecoveryReleased records the event of a released recovery hold
// (#15). A record that carried no cluster identity was released on
// evidence bound to the raft member ID and name only, and the event says
// so as a Warning: the weaker binding is reported, never silent.
func (r *EtcdClusterReconciler) recordRecoveryReleased(q *etcdclusterv1alpha1.EtcdCluster,
	rec etcdclusterv1alpha1.MaintenanceRecovery) {

	kind := "Normal"
	if rec.ClusterID == "" {
		kind = "Warning"
	}
	r.record(q, kind, reasonMaintenanceRecovered, recoveryReleasedMessage(rec))
}

// recoveryReleasedMessage renders the event of a released recovery hold
// (#15), naming the evidence that released it and the identity it was
// bound to.
func recoveryReleasedMessage(rec etcdclusterv1alpha1.MaintenanceRecovery) string {
	msg := fmt.Sprintf(
		"Released the recovery hold of the defragment of voter %s dispatched at %s: the voter and the voting membership answered two fresh, attributed probes that agreed on the cluster, leader, term and roster, and the voter applied what the leader had committed",
		rec.Name, recoveryStartedAt(rec))
	if rec.ClusterID == "" {
		return msg + "; the hold was recorded before its cluster identity was, so the release is bound to the voter's raft member ID and name only"
	}
	return msg + fmt.Sprintf("; the evidence came from the recorded cluster %s", rec.ClusterID)
}

// reconcileMaintenance runs one pass of the hub-coordinated defrag
// maintenance (#15). It runs after the backup phase on a pass whose quorum
// is healthy, steady and HA — the same health gate every roll runs behind;
// scale, recovery, restore, version, drift and in-place work all end the
// pass before it — and it never acts otherwise. At most one defragment is
// dispatched per pass, against the voter's own endpoint, followers first
// and the leader last, persisted as an intent before the RPC and cleared
// by its recorded outcome. The requeue it returns (a step's recovery gap,
// an intent wait or a cool-down) overrides the steady-state cadence; 0
// keeps it.
func (r *EtcdClusterReconciler) reconcileMaintenance(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement) (time.Duration, error) {

	now := r.maintenanceNow()

	// The mode is policy, off (#15): no verdict is reported — a disabled
	// quorum is not unhealthy — and any state a previous cycle left is
	// dropped, an in-flight intent included: its deadline already bounds
	// whatever it was doing, and a disabled quorum dispatches nothing.
	if tuning.MaintenanceOf(q) != etcdclusterv1alpha1.MaintenanceAutomatic {
		return r.maintenanceOff(ctx, q)
	}

	// A single voter never defragments under either mode (#15): there is
	// no quorum to keep healthy through the action.
	if q.Spec.Members < 3 {
		r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceSingleVoter,
			"A single-voter quorum is never defragmented: the maintenance applies only to a healthy HA quorum")
		return 0, nil
	}

	// A creation-time restore still in progress owns the quorum (#6).
	if !restoreSettled(q) {
		r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceRestoring,
			"The creation-time snapshot restore has not completed; the defrag check waits for it")
		return 0, nil
	}

	// A placement move owns the quorum: a gap in flight is not a steady
	// quorum, however healthy its raft group reads this pass.
	if !r.maintenancePlacementSettled(ctx, q) {
		r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceMoving,
			"The placement is converging through a move; the defrag check waits for it to settle")
		return 0, nil
	}

	// An unresolved, blocked or partially applied configuration change
	// owns the quorum (#15 RC): a defragment never interleaves one. The
	// pass's earlier phases end before the maintenance whenever a change
	// is due; this holds the direct paths to the same standard.
	if rollInProgress(q, placements) {
		r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceRoll,
			"An image or tuning change is unresolved, blocked or partially applied; the defrag check waits for it to settle")
		return maintenanceStepRequeue, nil
	}

	// A pending drift restart owns the quorum (#68): the drift phase ends
	// the pass before this one while its record stands, and this holds the
	// direct paths to the same standard — no voter is probed, claimed or
	// defragmented beside a restart whose member's return is unproven. The
	// first pass after the proof releases the record runs the check afresh.
	if driftRestartPending(q) {
		r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceDriftRestart,
			"A drift restart is pending; the defrag check waits until its member's return is proven")
		return maintenanceStepRequeue, nil
	}

	// An in-flight intent a previous pass left behind (#15): wait out its
	// deadline, then cool down. Never a second RPC.
	if wait, handled, err := r.maintenanceIntentInFlight(ctx, q, now); handled {
		return wait, err
	}

	// A cool-down holds every action and every new check (#15).
	if until := q.Status.Maintenance.CooldownUntil; until != nil && now.Before(until.Time) {
		r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceCooldown,
			fmt.Sprintf("A defragment outcome that was uncertain or failed holds the quorum's maintenance until %s",
				until.UTC().Format(time.RFC3339)))
		return until.Sub(now), nil
	}

	// The cadence gate: nothing pending and no check due — the steady
	// cadence returns, and this pass probes no voter at all.
	pending := q.Status.Maintenance.PendingMembers
	if len(pending) == 0 && !maintenanceCheckDue(q.Status.Maintenance.LastCheckTime, now) {
		return 0, nil
	}

	// A backup Job in flight — including one the backup phase created
	// moments ago in this same pass, read fresh for exactly that reason —
	// holds the maintenance (#15): a defragment and a snapshot never
	// overlap on one quorum.
	active, err := r.backupJobActive(ctx, q)
	if err != nil {
		return 0, err
	}
	if active {
		r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceBackup,
			"A backup Job is in flight; the defrag check waits for it to finish")
		return backupActiveRequeue, nil
	}

	drv, err := r.maintenanceDriverFor(ctx, q, placements)
	if err != nil {
		return 0, err
	}
	defer func() { _ = drv.Close() }()

	// Fresh answers, straight from the etcd maintenance API: membership
	// first — a learner or an unstarted member disqualifies the whole
	// check — then every voter's status, each answer attributed through
	// its response header, all of them agreeing on the cluster, the leader
	// and the raft term (#15 RC).
	probe, err := maintenanceVotersOf(ctx, drv)
	voters, leader := probe.Voters, probe.Leader
	if err != nil {
		// The health gate probed this quorum healthy moments ago; a probe
		// that disagrees now is transient. Report and let the steady
		// cadence retry — never act on a partial answer.
		reason := reasonMaintenanceProbe
		switch {
		case errors.Is(err, errMaintenanceUnsettled):
			reason = reasonMaintenanceUnsettled
		case errors.Is(err, errMaintenanceNoLeader):
			reason = reasonMaintenanceNoLeader
		case errors.Is(err, errMaintenanceIdentity):
			reason = reasonMaintenanceIdentity
		}
		r.reportMaintenance(ctx, q, metav1.ConditionFalse, reason, err.Error())
		return 0, nil
	}
	if len(voters) != expectedMemberCount(q, placements) {
		r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceUnsettled,
			fmt.Sprintf("The live membership holds %d voter(s), not the %d the quorum converges on; the defrag check waits for it to settle",
				len(voters), expectedMemberCount(q, placements)))
		return 0, nil
	}
	if leader == 0 {
		r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceNoLeader,
			"No voter names a leader among the voters; the defrag check never acts without a known leader")
		return 0, nil
	}

	// The durable recovery hold, consumed here too (#15), against the one
	// release criterion the gate applies (maintenanceRecoveryEvidence):
	// without it nothing dispatches and the hold stands — the top-of-pass
	// gate holds the disruptive phases in the meantime. Only the matching
	// phase is ever released, and a release that finds the live state moved
	// on dispatches nothing from this pass either.
	if rec := q.Status.Maintenance.Recovery; rec.Held() {
		if err := maintenanceRecoveryEvidence(ctx, drv, rec); err != nil {
			r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceHolding,
				fmt.Sprintf("The recovery hold of the defragment of voter %s stands: %v", rec.Name, err))
			return maintenanceStepRequeue, nil
		}
		cleared, err := r.clearMaintenanceRecovery(ctx, q, rec)
		if err != nil {
			return 0, err
		}
		if !cleared {
			return maintenanceStepRequeue, nil // the live state is another owner's: judge it next pass
		}
		r.recordRecoveryReleased(q, rec)
	}

	// The cycle: start one when the check is due, continue the one in
	// progress otherwise. A continuation re-derives everything from the
	// fresh answers — a voter that left or fell back under the thresholds
	// leaves the list, and a leadership change re-seats the leader last.
	pending, acted, err := r.maintenanceCycle(ctx, q, pending, voters, leader, now)
	if err != nil {
		return 0, err
	}
	if len(pending) == 0 {
		return 0, nil // the check recorded its verdict; nothing is due
	}

	// One action per pass (#15): the first pending voter — a follower,
	// unless only the leader remains — behind the health gate this pass
	// already cleared.
	if acted {
		r.reportMaintenance(ctx, q, metav1.ConditionTrue, reasonMaintenanceDefragmenting,
			fmt.Sprintf("The check cycle is defragmenting the quorum's voters one at a time, followers first and the leader last; %d voter(s) past both thresholds",
				len(pending)))
	}
	return r.maintenanceDefragment(ctx, q, drv, probe, pending, now)
}

// maintenanceOff clears the maintenance state a disabled mode leaves
// behind (#15): the mode is policy — a quorum whose maintenance is off is
// not unhealthy, so no verdict is reported and an existing one disappears
// with the state. An in-flight action is NOT forgotten by the mode (#15
// RC): the gate at the top of the pass holds the quorum behind it until
// its deadline resolves it; the disabled mode clears only what remains
// afterwards. The cool-down of an uncertain outcome is carried across the
// mode change too (#15 RC), and so is the durable recovery hold (#15): a
// mode flip must never bypass the hold that keeps a backup, a roll or a
// second maintenance RPC away from an unobserved defragment — the gate
// releases it only on fresh, fully attributed evidence, whatever the mode.
// Those two are the pieces of state a disabled mode keeps.
func (r *EtcdClusterReconciler) maintenanceOff(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster) (time.Duration, error) {

	if q.Status.Maintenance.Action.Configured() {
		return 0, nil // the in-flight gate owns the action, whatever the mode
	}
	cond := meta.FindStatusCondition(q.Status.Conditions, etcdclusterv1alpha1.ConditionMaintenanceDefrag)
	if cond == nil && !maintenanceStatePresent(q.Status.Maintenance) {
		return 0, nil
	}
	cooldown := q.Status.Maintenance.CooldownUntil
	recovery := q.Status.Maintenance.Recovery
	if maintenanceStatePresent(q.Status.Maintenance) {
		msg := "Maintenance disabled; the defrag state is cleared"
		switch {
		case recovery.Held() && cooldown != nil:
			msg = fmt.Sprintf(
				"Maintenance disabled; the defrag state is cleared, the recovery hold of an unobserved defragment stands until its voter answers a fresh probe, and the cool-down holds until %s",
				cooldown.UTC().Format(time.RFC3339))
		case recovery.Held():
			msg = "Maintenance disabled; the defrag state is cleared, and the recovery hold of an unobserved defragment stands until its voter answers a fresh probe"
		case cooldown != nil:
			msg = fmt.Sprintf(
				"Maintenance disabled; the defrag state is cleared, and the cool-down of an uncertain outcome holds until %s",
				cooldown.UTC().Format(time.RFC3339))
		}
		r.record(q, "Normal", "MaintenanceDisabled", msg)
	}
	q.Status.Maintenance = etcdclusterv1alpha1.MaintenanceStatus{CooldownUntil: cooldown, Recovery: recovery}
	meta.RemoveStatusCondition(&q.Status.Conditions, etcdclusterv1alpha1.ConditionMaintenanceDefrag)
	if err := r.persistStatus(ctx, q); err != nil {
		return 0, fmt.Errorf("clearing the maintenance state of %s: %w", clusterKey(q), err)
	}
	return 0, nil
}

// maintenanceIntentInFlight resolves an in-flight intent a previous pass
// left behind (#15): a pass that crashed between the dispatch and the
// recorded outcome. Before the deadline the action may still be running —
// nothing else may act on the quorum, not a backup Job, not a second
// defragment — so the pass waits; after it the outcome is uncertain, and
// the transition is the durable recovery phase: the cycle stops, the
// cool-down paces the next check, and the hold — the claim's exact
// lineage — stands until the affected voter answers a fresh, fully
// attributed probe (the top-of-pass gate consumes that evidence). Fail
// closed: no second maintenance RPC. handled=true carries the pass's wait.
func (r *EtcdClusterReconciler) maintenanceIntentInFlight(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, now time.Time) (time.Duration, bool, error) {

	a := q.Status.Maintenance.Action
	if !a.Configured() {
		return 0, false, nil
	}
	if now.Before(a.Deadline.Time) {
		r.reportMaintenance(ctx, q, metav1.ConditionTrue, reasonMaintenanceDefragmenting,
			fmt.Sprintf("The defragment of voter %s dispatched at %s has not reported an outcome; waiting until its deadline %s before deciding",
				a.Name, a.StartedAt.UTC().Format(time.RFC3339), a.Deadline.UTC().Format(time.RFC3339)))
		return a.Deadline.Sub(now), true, nil
	}
	until := metav1.Time{Time: now.Add(maintenanceCooldown)}
	recovery := recoveryFromAction(a)
	resolved, err := r.resolveMaintenanceAction(ctx, q, a, func(m *etcdclusterv1alpha1.MaintenanceStatus) {
		m.Action = etcdclusterv1alpha1.MaintenanceAction{}
		m.PendingMembers = nil
		m.Recovery = recovery
		m.CooldownUntil = &until
	})
	if err != nil {
		return 0, true, fmt.Errorf("recording the uncertain defrag outcome of %s: %w", clusterKey(q), err)
	}
	if !resolved {
		// Another owner resolved the claim while this pass held its stale
		// copy: their transition stands, and the next pass reads it.
		return maintenanceStepRequeue, true, nil
	}
	msg := fmt.Sprintf("The defragment of voter %s dispatched at %s reported no outcome by its deadline %s; the outcome is uncertain, the cycle stopped, the quorum's maintenance cools down until %s and the recovery hold stands until the voter answers a fresh probe",
		a.Name, a.StartedAt.UTC().Format(time.RFC3339), a.Deadline.UTC().Format(time.RFC3339), until.UTC().Format(time.RFC3339))
	r.record(q, "Warning", reasonMaintenanceAmbiguous, msg)
	r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceAmbiguous, msg)
	return until.Sub(now), true, nil
}

// maintenanceCycle starts or continues the quorum's check cycle (#15) and
// returns the pending list to act on. A start — the cadence elapsed with
// no cycle in progress — records the check time and the fresh candidates;
// a continuation narrows the persisted list to the voters that still
// qualify, re-ordered against the current leadership. acted reports
// whether this pass started a cycle that found candidates.
func (r *EtcdClusterReconciler) maintenanceCycle(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	pending []etcdclusterv1alpha1.MaintenancePendingMember, voters []maintenanceVoter,
	leader uint64, now time.Time) ([]etcdclusterv1alpha1.MaintenancePendingMember, bool, error) {

	candidates := maintenanceCandidates(voters, leader)
	if len(pending) == 0 {
		// The check (#15): record the cycle and its verdict.
		q.Status.Maintenance.LastCheckTime = &metav1.Time{Time: now}
		q.Status.Maintenance.PendingMembers = candidates
		if err := r.persistStatus(ctx, q); err != nil {
			return nil, false, fmt.Errorf("recording the defrag check of %s: %w", clusterKey(q), err)
		}
		if len(candidates) == 0 {
			r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceIdle,
				fmt.Sprintf("The check at %s found no voter past both thresholds: an on-disk backend of at least 100 MiB and a fragmentation of at least 45 percent",
					now.UTC().Format(time.RFC3339)))
			return nil, false, nil
		}
		return candidates, true, nil
	}
	kept := maintenanceIntersect(pending, candidates)
	if !pendingEqual(pending, kept) {
		q.Status.Maintenance.PendingMembers = kept
		if err := r.persistStatus(ctx, q); err != nil {
			return nil, false, fmt.Errorf("updating the defrag cycle of %s: %w", clusterKey(q), err)
		}
	}
	if len(kept) == 0 {
		r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceIdle,
			"The cycle's voters left the quorum or fell back under the thresholds; nothing is left to defragment")
	}
	return kept, false, nil
}

// maintenanceDefragment dispatches one voter's defragment (#15, #15 RC):
// the intent is persisted BEFORE the RPC — a crash between the write and
// the outcome leaves a durable record with a deadline — and both the
// deadline and the RPC's budget are bounded from the actual dispatch, so
// the call can never outlive the record that bounds it. The RPC runs
// against the voter's own endpoint, and the outcome is confirmed by a
// bounded recovery poll of EVERY voter — with each answer attributed
// through its response header — before the cycle may continue. An error,
// a timeout or any uncertain transport failure stops the cycle and cools
// the quorum down from the observed outcome: no second maintenance RPC
// follows an unobserved one.
func (r *EtcdClusterReconciler) maintenanceDefragment(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, drv maintenanceDriver, probe maintenanceProbe,
	pending []etcdclusterv1alpha1.MaintenancePendingMember, now time.Time) (time.Duration, error) {

	voters := probe.Voters
	next := pending[0]
	rest := []etcdclusterv1alpha1.MaintenancePendingMember(nil)
	if len(pending) > 1 {
		rest = slices.Clone(pending[1:])
	}

	// The voter is resolved from the FRESH answers (#15 RC): a voter that
	// left the membership, or whose endpoint moved, is never defragmented
	// through a stale pending entry — the fresh endpoint is the one dialed,
	// and a voter that is gone leaves the cycle to the next check.
	voter := voterByID(voters, next.MemberID)
	if voter == nil {
		q.Status.Maintenance.PendingMembers = rest
		if err := r.persistStatus(ctx, q); err != nil {
			return 0, fmt.Errorf("dropping the departed voter of %s: %w", clusterKey(q), err)
		}
		r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceIdle,
			fmt.Sprintf("Voter %s left the membership before its defragment; the cycle continues without it", next.Name))
		return maintenanceStepRequeue, nil
	}

	// The intent, claimed through a genuine compare-and-set BEFORE the
	// dispatch (#15 RC): the write requires the quorum's maintenance
	// action to be empty on the server and the object to be this one, so
	// a concurrent owner's intent can never be overwritten by a conflict
	// retry — a claimed quorum dispatches nothing here. The deadline is
	// bounded from the moment of the claim — the closest point to the
	// actual dispatch that can still be persisted first — and the voter
	// leaves the pending list with the claim, so a crashed action is never
	// re-defragged by this cycle even before its outcome is known. The
	// claim records the cluster identity the probe bound the voter's answer
	// to (#15): a recovery hold it leaves is released only by evidence from
	// that same cluster.
	dispatch := r.maintenanceNow()
	action := etcdclusterv1alpha1.MaintenanceAction{
		MemberID: next.MemberID, Name: voter.Name, Endpoint: voter.Endpoint,
		StartedAt: &metav1.Time{Time: dispatch}, Deadline: &metav1.Time{Time: dispatch.Add(maintenanceActionTimeout)},
		ClusterID: fmt.Sprintf("%x", probe.ClusterID),
	}
	if err := r.persistMaintenanceIntent(ctx, q, pending, rest, action); err != nil {
		if errors.Is(err, errMaintenanceClaimed) {
			msg := fmt.Sprintf(
				"Another owner holds the defrag intent of %s; no defragment is dispatched from this pass", clusterKey(q))
			r.record(q, "Warning", reasonMaintenanceConflict, msg)
			r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceConflict, msg)
			return maintenanceStepRequeue, nil
		}
		if errors.Is(err, errMaintenanceStaleCycle) {
			msg := fmt.Sprintf(
				"The live defrag cycle of %s moved on since this pass read it — another owner drove a step, completed the cycle or started a newer one; no defragment is dispatched from this pass",
				clusterKey(q))
			r.record(q, "Warning", reasonMaintenanceStaleCycle, msg)
			r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceStaleCycle, msg)
			return maintenanceStepRequeue, nil
		}
		if errors.Is(err, errMaintenanceModeChanged) {
			r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceModeChanged,
				"The live maintenance mode is no longer automatic; no defragment is dispatched from this pass")
			return maintenanceStepRequeue, nil
		}
		if errors.Is(err, errMaintenanceCooling) {
			r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceCooldown,
				"A cool-down recorded after this pass read the quorum holds its maintenance; no defragment is dispatched from this pass")
			return maintenanceStepRequeue, nil
		}
		if errors.Is(err, errMaintenanceRecovering) {
			r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceHolding,
				"A recovery hold this pass did not read stands on the live quorum; no defragment is dispatched from this pass")
			return maintenanceStepRequeue, nil
		}
		return 0, fmt.Errorf("claiming the defrag intent of %s: %w", clusterKey(q), err)
	}
	r.record(q, "Normal", "DefragStarted", fmt.Sprintf(
		"Defragmenting voter %s at %s, followers first and the leader last", voter.Name, voter.Endpoint))

	// The claim synced the server's own encoding of the action back into
	// the quorum's status (#15 CY): metav1.Time survives the API server's
	// JSON round trip at whole-second precision, so the PERSISTED record
	// that bounds the RPC can sit up to a second earlier than the local
	// prediction made at claim time. The budget derives from the persisted
	// deadline — the same absolute expiry the in-flight gate and every
	// other pass read — so the call always ends with the record that
	// bounds it, never after it, whatever the claim's retries or a
	// dispatcher's pause consumed.
	claimed := q.Status.Maintenance.Action
	// The window between the claim and the dispatch (#15 CY): the claim's
	// conflict retries can consume budget, and a test seam can simulate a
	// dispatcher that paused here across a restart. Production runs
	// nothing in this window.
	if r.afterMaintenanceClaim != nil {
		r.afterMaintenanceClaim(ctx, q)
	}
	// The LIVE claim, re-verified after the pause (#15): a claim another
	// owner resolved or replaced while this pass was parked here is theirs
	// — no RPC is dispatched from this pass, and no state transition of
	// its lands over theirs. A persisted claim is not completion; a
	// superseded one is nobody's to finish.
	held, err := r.maintenanceClaimHeld(ctx, q, claimed)
	if err != nil {
		return 0, err
	}
	if !held {
		msg := fmt.Sprintf(
			"The defrag claim of %s is no longer the live one; the defragment is not dispatched from this pass and its outcome is not recorded over the live owner's state",
			clusterKey(q))
		r.record(q, "Warning", reasonMaintenanceSuperseded, msg)
		r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceSuperseded, msg)
		return maintenanceStepRequeue, nil
	}

	// The RPC's budget is what remains of the PERSISTED deadline (#15 RC):
	// an absolute cutoff, never a re-startable relative budget — whatever
	// the claim's retries consumed, the call ends with the record that
	// bounds it, never after it. Too little of the budget remaining
	// dispatches NOTHING (#15 RC): an RPC that could outlive its bounding
	// record is never sent; the claim resolves like an unobserved dispatch
	// — the cycle stops, the quorum cools down, and a fresh check
	// re-evaluates.
	budget := claimed.Deadline.Sub(r.maintenanceNow())
	if budget < maintenanceActionFloor {
		until := metav1.Time{Time: r.maintenanceNow().Add(maintenanceCooldown)}
		recovery := recoveryFromAction(claimed)
		resolved, err := r.resolveMaintenanceAction(ctx, q, claimed, func(m *etcdclusterv1alpha1.MaintenanceStatus) {
			m.Action = etcdclusterv1alpha1.MaintenanceAction{}
			m.PendingMembers = nil
			m.Recovery = recovery
			m.CooldownUntil = &until
		})
		if err != nil {
			return 0, fmt.Errorf("resolving the undispatched defrag of %s: %w", clusterKey(q), err)
		}
		if !resolved {
			return maintenanceStepRequeue, nil // another owner owns the claim's transition
		}
		msg := fmt.Sprintf(
			"The defragment of voter %s was not dispatched: only %s remained of its intent's deadline %s, too little to bound the call; the cycle stopped, the quorum's maintenance cools down until %s and the recovery hold stands until the voter answers a fresh probe",
			next.Name, budget, claimed.Deadline.UTC().Format(time.RFC3339), until.UTC().Format(time.RFC3339))
		r.record(q, "Warning", reasonMaintenanceAmbiguous, msg)
		r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceAmbiguous, msg)
		return until.Sub(r.maintenanceNow()), nil
	}
	// The RPC's context is bounded by the PERSISTED deadline at the moment
	// of the call (#15): the budget is the absolute cutoff's remaining
	// share, so a pause after budgeting cannot stretch the dispatch past
	// the record that bounds it. The bound is client-side only: when it
	// fires this operator stops waiting, and nothing here assumes the
	// server stopped too — which is why an ambiguous return leaves the
	// durable recovery hold rather than a cool-down alone.
	actx, acancel := context.WithTimeout(ctx, budget)
	_, err = drv.Defragment(actx, voter.Endpoint)
	acancel()

	if err != nil {
		// Fail closed (#15): the cycle stops and the quorum cools down;
		// a fresh check after the cool-down re-evaluates every voter. The
		// cool-down starts from the OBSERVED outcome — the moment the call
		// returned — never the pre-probe time the pass opened with. The
		// outcome write is fenced against the exact claim on the LIVE
		// object (#15): a claim another owner resolved while this pass
		// waited out its RPC is not this pass's to clear. An AMBIGUOUS
		// result — anything but a genuine etcdserver rejection, server
		// timeouts included (defragAmbiguous) — leaves the durable recovery
		// hold; only a rejection the server answered before running the
		// call cools down without one.
		ambiguous := defragAmbiguous(err)
		until := metav1.Time{Time: r.maintenanceNow().Add(maintenanceCooldown)}
		recovery := recoveryFromAction(claimed)
		resolved, rerr := r.resolveMaintenanceAction(ctx, q, claimed, func(m *etcdclusterv1alpha1.MaintenanceStatus) {
			m.Action = etcdclusterv1alpha1.MaintenanceAction{}
			m.PendingMembers = nil
			if ambiguous {
				m.Recovery = recovery
			}
			m.CooldownUntil = &until
		})
		if rerr != nil {
			return 0, fmt.Errorf("recording the failed defrag of %s: %w", clusterKey(q), rerr)
		}
		if !resolved {
			return maintenanceStepRequeue, nil // another owner owns the claim's transition
		}
		reason := reasonMaintenanceFailed
		if ambiguous {
			reason = reasonMaintenanceAmbiguous
		}
		msg := fmt.Sprintf("The defragment of voter %s did not complete (%v); the cycle stopped and the quorum's maintenance cools down until %s",
			next.Name, err, until.UTC().Format(time.RFC3339))
		if ambiguous {
			msg += "; the recovery hold stands until the voter answers a fresh probe"
		}
		r.record(q, "Warning", reason, msg)
		r.reportMaintenance(ctx, q, metav1.ConditionFalse, reason, msg)
		return until.Sub(r.maintenanceNow()), nil
	}

	// Confirm health and identity of ALL voters after the action (#15 RC):
	// a bounded poll of the full probe — every voter answering again, each
	// answer attributed through its response header, one agreed leader —
	// never a blind sleep on the one endpoint that was defragmented. The
	// defragmented voter's fresh size doubles as the reclaimed report.
	dbSize, confirmed := r.maintenanceConfirmAll(ctx, drv, *voter, probe.ClusterID)
	reclaimed := int64(0)
	if voter.DBSize > dbSize {
		reclaimed = voter.DBSize - dbSize
	}
	// The outcome write is fenced against the exact claim on the LIVE
	// object (#15): only the claim this pass dispatched may be cleared,
	// never a newer one recorded while the confirmation ran. A failed
	// post-action health check transitions into the durable recovery hold
	// (#15): the cool-down paces the next check, and the hold — released
	// only by the fresh, fully attributed evidence the top-of-pass gate
	// consumes — keeps a second maintenance RPC, a backup and a roll away
	// from a voter whose health nobody proved. A CONFIRMED outcome sets
	// no hold: its cool-down paces the maintenance alone and never blocks
	// a backup or a roll.
	resolved, rerr := r.resolveMaintenanceAction(ctx, q, claimed, func(m *etcdclusterv1alpha1.MaintenanceStatus) {
		m.Action = etcdclusterv1alpha1.MaintenanceAction{}
		if !confirmed {
			until := metav1.Time{Time: r.maintenanceNow().Add(maintenanceCooldown)}
			m.CooldownUntil = &until
			m.Recovery = recoveryFromAction(claimed)
		}
	})
	if rerr != nil {
		return 0, fmt.Errorf("clearing the defrag intent of %s: %w", clusterKey(q), rerr)
	}
	if !resolved {
		return maintenanceStepRequeue, nil // another owner owns the claim's transition
	}

	if confirmed {
		r.record(q, "Normal", "DefragSucceeded", fmt.Sprintf(
			"Defragmented voter %s and reclaimed %s; every voter answers its health probe again",
			next.Name, resource.NewQuantity(reclaimed, resource.BinarySI)))
	}
	if len(rest) == 0 {
		r.reportMaintenance(ctx, q, metav1.ConditionFalse, reasonMaintenanceIdle,
			fmt.Sprintf("The check cycle completed at %s; the next check runs ten minutes after the last one",
				now.UTC().Format(time.RFC3339)))
		return maintenanceStepRequeue, nil
	}
	msg := fmt.Sprintf("Defragmented voter %s; %d voter(s) remain in the cycle, the leader last", next.Name, len(rest))
	if !confirmed {
		msg += "; the voters have not answered their health probes again yet, and the cycle continues only once the quorum is healthy again"
	}
	r.reportMaintenance(ctx, q, metav1.ConditionTrue, reasonMaintenanceDefragmenting, msg)
	return maintenanceStepRequeue, nil
}

// defragAmbiguous reports whether a failed defragment leaves the outcome
// uncertain (#15 RC): only a genuine, affirmative etcdserver rejection —
// one that proves the server refused the call before running it — may
// release the outcome from the recovery hold. Everything else is unknown,
// and unknown keeps the hold.
//
// The classification follows what the vendored client actually returns
// (go.etcd.io/etcd/client/v3, maintenance.Defragment → ContextError →
// rpctypes.Error): a gRPC status whose message is one of the etcd server's
// own error strings becomes an rpctypes.EtcdError carrying that error's gRPC
// code; any other status — including an arbitrary message that merely
// starts with "etcdserver:" — stays a plain status error; and a deadline or
// cancellation of the caller's context becomes the context error. So:
//
//   - a context deadline or cancellation is ambiguous: the client stopped
//     waiting, nothing says the server did;
//   - an error that is not an EtcdError is ambiguous: it is not an answer
//     the etcd server's error table recognizes — a transport failure, an
//     unknown server failure (codes.Unknown, which is how a defragment that
//     failed partway reports), a status the client did not map (the
//     applied-index wait timeout is one), or arbitrary text;
//   - an EtcdError is a definite rejection ONLY when its code says the
//     server refused before acting: InvalidArgument, FailedPrecondition,
//     PermissionDenied or Unauthenticated — authentication, authorization,
//     learner, capability and request-validation refusals. Every other code
//     is ambiguous, most importantly Unavailable, which carries the server's
//     own timeouts ("request timed out", "leader changed", "no leader",
//     "server stopped", "unhealthy cluster"): the request may already have
//     reached the defragment when the answer was lost.
//
// Wrapping never changes the verdict: the EtcdError and the context errors
// are found anywhere in the chain.
func defragAmbiguous(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	ee, ok := errors.AsType[rpctypes.EtcdError](err)
	if !ok {
		return true // not an answer the etcd server's error table recognizes
	}
	switch ee.Code() {
	case codes.InvalidArgument, codes.FailedPrecondition, codes.PermissionDenied, codes.Unauthenticated:
		return false // the server refused the call before running it
	default:
		return true // a server answer that does not prove the defragment never ran
	}
}

// maintenanceConfirmAll waits for the quorum to answer its health probes
// again after a defragment (#15 RC): a bounded poll of the full probe —
// membership, every voter's status with its response header attributed, a
// leader they agree on — so the cycle continues only on positive health
// and identity of ALL voters. The confirmation is bound to the identity the
// dispatch was (#15): the probe's listing must name the same cluster the
// pre-dispatch probe did, and the defragmented voter must answer under the
// same raft member ID and name — anything else confirms nothing. The bound
// is REAL elapsed time, not the pass's injected clock: a frozen test clock
// never wedges the worker. dbSize is the defragmented voter's fresh on-disk
// size; 0 and confirmed=false when the quorum did not answer in time, the
// cluster identity changed, or the voter left the membership — the
// outcome then leaves the durable recovery hold.
func (r *EtcdClusterReconciler) maintenanceConfirmAll(ctx context.Context,
	drv maintenanceDriver, voter maintenanceVoter, clusterID uint64) (dbSize int64, confirmed bool) {

	deadline := time.Now().Add(maintenanceConfirmTimeout)
	for {
		probe, err := maintenanceVotersOf(ctx, drv)
		if err == nil {
			if probe.ClusterID != clusterID {
				return 0, false // another cluster answers: nothing about this dispatch is confirmed
			}
			for i := range probe.Voters {
				if probe.Voters[i].ID == voter.ID {
					if probe.Voters[i].Name != voter.Name {
						return 0, false // the raft ID answers under another name: not this voter
					}
					return probe.Voters[i].DBSize, true
				}
			}
			return 0, false // the defragmented voter left the membership
		}
		if time.Now().After(deadline) {
			return 0, false
		}
		time.Sleep(maintenanceConfirmInterval)
	}
}
