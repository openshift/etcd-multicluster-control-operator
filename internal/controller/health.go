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
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// healthSnapshot is the quorum state as probed with the client
// certificate (clientv3, pinned to the 3.5 line — it speaks to both 3.5
// and 3.6 servers during mixed-version windows).
type healthSnapshot struct {
	Healthy     bool
	HasLeader   bool
	MemberCount int
	Learners    int
	Unstarted   int

	// Answering counts the endpoints whose local Status() answered — the
	// survivors of #21: a member that cannot answer is counted in Errors
	// instead. QuorumLost is decided against it.
	Answering int

	// QuorumLost is the #21 verdict: a majority of the quorum can no
	// longer answer together. It is computed from the per-endpoint
	// answers (see quorumVerdictOf), so it holds even when the
	// linearizable MemberList died with the quorum.
	QuorumLost bool

	// RosterUnmeasured reports why QuorumUnknown is set when a drift
	// restart is pending on a record that never measured its voting roster
	// (a legacy record, or one adopted while the membership did not
	// answer) and the membership does not answer for the expected cluster
	// now (#68): with no roster to count a majority over, neither loss nor
	// recovery can be judged. QuorumUnknown is true and QuorumLost false
	// whenever it is set; the callers report it as QuorumEvidenceIncomplete
	// rather than the attribution ambiguity of #15 CY.
	RosterUnmeasured bool

	// RosterObserved reports that the intact verdict (QuorumLost and
	// QuorumUnknown both false) was read, while a drift restart is pending
	// on a record that measured its voting roster and the linearizable
	// listing did not answer for the recorded cluster, from the recorded
	// roster alone (#68, rosterMajorityObserved): a majority of distinct
	// recorded nonlearner voters answering for the recorded cluster, each on
	// its own recorded endpoint, agreeing on one recorded voter as leader,
	// with no answer the roster rejected. It is an OBSERVATION for the
	// QuorumLost report only: MemberListErr stays set, so Healthy stays
	// false, no listing-bound field (ClusterID, LeaderID, VotingRoster,
	// AnsweringVoterIDs, RosterMembers) is filled, and no mutation gate or
	// hold release reads it.
	RosterObserved bool

	// MemberListErr carries a failed MemberList (#21, Defect B): a lost
	// quorum takes the linearizable RPC down with it, and the snapshot
	// keeps probing per-endpoint status instead of aborting.
	MemberListErr error

	// AttributionErr carries an endpoint-attribution failure of the
	// answers (#15 CY): an answer whose response header names no member,
	// a member the listed membership does not hold, a foreign or absent
	// cluster ID, an endpoint answering as another member than the one
	// advertising it — or ANY answer at all when the membership could not
	// be listed, because no roster exists to vouch for it. nil when every
	// answer is positively attributable to a voter of this quorum. The
	// quorum verdict treats a non-nil value as ambiguity: evidence that
	// cannot identify itself is neither a proven loss nor permission to
	// act.
	AttributionErr error

	// IdentityErr carries an endpoint-identity disagreement of the answers
	// (#15 RC): every attribution failure, or a leader another answer
	// contradicts or none names. nil when every answer is trustworthy and
	// they agree. Healthy requires it nil: a gate never dispatches on
	// answers it cannot attribute.
	IdentityErr error

	// QuorumUnknown reports that the quorum's state cannot be decided
	// from the evidence (#15 CY): a majority of endpoints answered, but
	// the answers cannot be positively attributed, or they disagree on
	// the current leader — or, while a drift restart is pending, no
	// measured roster and no listing exist to count over (#68,
	// RosterUnmeasured). Never treated as a known loss — and never as
	// permission to act: the pass reports Unknown and holds. QuorumLost
	// is false whenever it is set.
	QuorumUnknown bool

	// ClusterID is the cluster identity the verified roster's own response
	// header names (#15 CY): the listing is bound to it and every answer
	// with it, so the first answering endpoint is never the authority and
	// the K8s fleet UUID is never this ID. Zero when the listing failed or
	// carried no cluster identity in its header.
	ClusterID uint64

	// LeaderID is the one agreed nonzero leader the answering endpoints
	// name among the VERIFIED VOTERS of the roster (#15 RC, #15 CY): a
	// listed learner is never a credible leader — it serves reads but
	// never votes. Zero when none answered, they disagreed, no answer
	// names a verified voter, or the membership could not be listed — the
	// leader binds to the roster that vouches for it, never to the answers
	// alone. Stricter than HasLeader, which any single nonzero answer
	// sets.
	LeaderID uint64

	// AnsweringVoters is the number of DISTINCT voters that answered
	// (#15 RC): two endpoints answering as the same raft member — a voter
	// reachable through a moved port and its stale predecessor — are one
	// voter, never two, and a learner's answer never counts (#15 CY).
	// Zero when no answer carried a member identity or when the membership
	// could not be listed: without a roster no answer is attributed.
	AnsweringVoters int

	// VotingRoster is the authoritative voting roster the verified listing
	// named (#15 CY): the ID of every listed nonlearner member — the
	// threshold basis of the mutation evidence gate, never the desired
	// replica count. Nil when the listing failed or carried no cluster
	// identity: a roster nothing is bound to vouches for nothing.
	VotingRoster []uint64

	// AnsweringVoterIDs are the DISTINCT verified voters that answered
	// (#15 CY): the evidence the mutation gate counts, so one voter behind
	// two endpoints appears once and a learner never appears. Nil when no
	// answer was positively attributed.
	AnsweringVoterIDs []uint64

	// RosterMembers is the verified listing itself (#15 CY): the members
	// the authoritative MemberList named, names and peer URLs included, so
	// a caller can bind a placement to the listed raft member it is — the
	// one provenance a voter of this quorum is positively identified
	// through, never an answering endpoint alone. Nil when the listing
	// failed or carried no cluster identity: a roster nothing is bound to
	// vouches for nothing.
	RosterMembers []*etcdserverpb.Member

	Versions map[string]string     // endpoint -> server version
	Errors   map[string]string     // endpoint -> probe error
	Details  map[string]*statusEpi // endpoint -> local Status() answer
}

// statusEpi is one answering endpoint's local Status() answer — the
// survivor telemetry of #21 the quorum-loss runbook picks the recovery
// source from: the raft term and index the member reached, the store
// revision its data holds, and the endpoint identity of #15 RC the verdicts
// are attributed through: the raft member and cluster the response header
// names, and the IsLearner the response itself carries (#15 CY) — the one
// self-identifying signal an answer may honor WITHOUT a roster, and only
// to exclude: a learner serves reads but never votes.
type statusEpi struct {
	Version   string
	Leader    uint64
	RaftTerm  uint64
	RaftIndex uint64
	Revision  int64
	MemberID  uint64
	ClusterID uint64
	IsLearner bool
}

// etcdCallCtx bounds a single etcd RPC: membership changes can leave
// endpoints dead mid-flight, and clientv3 calls carry no deadline of
// their own — an unbounded call would wedge the reconcile worker.
func etcdCallCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, 5*time.Second)
}

type voterClientBackend interface {
	quorumProbe
	leaderMover
	Defragment(ctx context.Context, endpoint string) (*clientv3.DefragmentResponse, error)
	SetEndpoints(...string)
}

// voterSafeClient is per-pass and should not be shared across goroutines.
// It retries voter-only RPCs after removing confirmed learners. Status and
// Defragment still dial the explicit endpoint supplied by the caller.
type voterSafeClient struct {
	voterClientBackend
	mu        sync.Mutex
	endpoints []string
}

var (
	_ quorumProbe       = (*voterSafeClient)(nil)
	_ maintenanceDriver = (*voterSafeClient)(nil)
	_ endpointPinner    = (*voterSafeClient)(nil)
)

func (c *voterSafeClient) Endpoints() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.endpoints)
}

func (c *voterSafeClient) SetEndpoints(endpoints ...string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.endpoints = slices.Clone(endpoints)
	c.voterClientBackend.SetEndpoints(c.endpoints...)
}

func isLearnerUnsupportedErr(err error) bool {
	return err != nil && (errors.Is(err, rpctypes.ErrGRPCNotSupportedForLearner) ||
		strings.Contains(err.Error(), "rpc not supported for learner"))
}

func withVoterRetry[T any](ctx context.Context, c *voterSafeClient, call func() (T, error)) (T, error) {
	// Keep endpoint selection, discovery and retry together so a concurrent
	// endpoint update cannot invalidate a pin or replace the discovered voters.
	c.mu.Lock()
	defer c.mu.Unlock()
	resp, err := call()
	if len(c.endpoints) <= 1 || !isLearnerUnsupportedErr(err) {
		return resp, err
	}
	learners := make([]bool, len(c.endpoints))
	var probes sync.WaitGroup
	for i, ep := range c.endpoints {
		probes.Go(func() {
			probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			st, statusErr := c.Status(probeCtx, ep)
			learners[i] = statusErr == nil && st != nil && st.IsLearner
		})
	}
	probes.Wait()
	remaining := make([]string, 0, len(c.endpoints))
	for i, ep := range c.endpoints {
		if !learners[i] {
			remaining = append(remaining, ep)
		}
	}
	if len(remaining) == 0 || len(remaining) == len(c.endpoints) {
		return resp, err
	}
	c.voterClientBackend.SetEndpoints(remaining...)
	c.endpoints = remaining
	// etcd rejects an unsupported learner RPC before it reaches Raft.
	return call()
}

func (c *voterSafeClient) MemberList(ctx context.Context, opts ...clientv3.OpOption) (*clientv3.MemberListResponse, error) {
	return withVoterRetry(ctx, c, func() (*clientv3.MemberListResponse, error) {
		return c.voterClientBackend.MemberList(ctx, opts...)
	})
}

func (c *voterSafeClient) MemberAdd(ctx context.Context, peerAddrs []string) (*clientv3.MemberAddResponse, error) {
	return withVoterRetry(ctx, c, func() (*clientv3.MemberAddResponse, error) {
		return c.voterClientBackend.MemberAdd(ctx, peerAddrs)
	})
}

func (c *voterSafeClient) MemberAddAsLearner(ctx context.Context, peerAddrs []string) (*clientv3.MemberAddResponse, error) {
	return withVoterRetry(ctx, c, func() (*clientv3.MemberAddResponse, error) {
		return c.voterClientBackend.MemberAddAsLearner(ctx, peerAddrs)
	})
}

func (c *voterSafeClient) MemberPromote(ctx context.Context, id uint64) (*clientv3.MemberPromoteResponse, error) {
	return withVoterRetry(ctx, c, func() (*clientv3.MemberPromoteResponse, error) {
		return c.voterClientBackend.MemberPromote(ctx, id)
	})
}

func (c *voterSafeClient) MemberRemove(ctx context.Context, id uint64) (*clientv3.MemberRemoveResponse, error) {
	return withVoterRetry(ctx, c, func() (*clientv3.MemberRemoveResponse, error) {
		return c.voterClientBackend.MemberRemove(ctx, id)
	})
}

func (c *voterSafeClient) MemberUpdate(ctx context.Context, id uint64, peerAddrs []string) (*clientv3.MemberUpdateResponse, error) {
	return withVoterRetry(ctx, c, func() (*clientv3.MemberUpdateResponse, error) {
		return c.voterClientBackend.MemberUpdate(ctx, id, peerAddrs)
	})
}

func (c *voterSafeClient) MoveLeader(ctx context.Context, transfereeID uint64) (*clientv3.MoveLeaderResponse, error) {
	return withVoterRetry(ctx, c, func() (*clientv3.MoveLeaderResponse, error) {
		return c.voterClientBackend.MoveLeader(ctx, transfereeID)
	})
}

// quorumClient builds a clientv3 connection to the quorum using the
// consumer client certificate, preferring current members' endpoints
// resolved in this pass. The persisted status.endpoints are output only — for
// consumers and the VIP watch: a pass that has re-resolved its
// placements never dials the previous pass's view of them, which an
// in-place roll (every NodePort moved) or a failed gate (status not
// persisted) leaves naming dead ports.
func (r *EtcdClusterReconciler) quorumClient(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement) (*voterSafeClient, error) {
	return r.quorumClientFor(ctx, q, voterPassEndpoints(q, placements))
}

// voterPassEndpoints prefers settled members already in current, since a
// new placement in target may still be joining as a learner.
func voterPassEndpoints(q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement) []string {
	if names := currentMemberNames(q); len(names) > 0 {
		current := make([]memberPlacement, 0, len(names))
		for _, p := range placements {
			if slices.Contains(names, p.Member) {
				current = append(current, p)
			}
		}
		if endpoints := passEndpoints(current); len(endpoints) > 0 {
			return endpoints
		}
	}
	return passEndpoints(placements)
}

// passEndpoints is the one definition of "the endpoints of this pass":
// the client endpoint of every settled member — adopted, published, and
// neither retiring nor an in-flight successor — read from the Member
// objects this pass resolved. An unadopted member has no endpoint yet
// (memberEndpoint would render https://:0), a retiree's is going away,
// an in-flight successor may still be a learner, which refuses the
// linearizable reads the callers make, and an unreachable member's plane
// (Defect A) will not answer one either — the member is still probed
// through the raft member list's own client URLs for the survivor
// telemetry of #21.
func passEndpoints(placements []memberPlacement) []string {
	settled := make([]memberPlacement, 0, len(placements))
	for _, p := range placements {
		if p.Unreachable {
			continue
		}
		settled = append(settled, p)
	}
	return placementEndpoints(settledPlacements(settled))
}

// placementEndpoints is the client endpoint of every non-retiring
// placement that is adopted and has published its client NodePort, read
// from the Member objects this pass resolved (G12: placements carry each
// Member's live status ports every pass). An in-flight successor is in the
// set: the replacement engine and the drift roll probe through it exactly
// as they did when each read the Member objects again. The update engine
// builds its probes from it, so no roll ever dials the previous pass's
// view of the members.
func placementEndpoints(placements []memberPlacement) []string {
	eps := make([]string, 0, len(placements))
	for _, p := range placements {
		if !p.adopted() || p.ClientNodePort == 0 || p.Retiring {
			continue
		}
		eps = append(eps, memberEndpoint(p))
	}
	return eps
}

// quorumClientFor starts with the given endpoints and narrows multi-endpoint
// clients to responsive voters after a learner rejects a voter-only RPC.
func (r *EtcdClusterReconciler) quorumClientFor(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	endpoints []string) (*voterSafeClient, error) {

	secret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: q.Namespace, Name: clientSecretName(q.Name)}, secret); err != nil {
		return nil, fmt.Errorf("reading client secret: %w", err)
	}
	cert, err := tls.X509KeyPair(secret.Data["tls.crt"], secret.Data["tls.key"])
	if err != nil {
		return nil, fmt.Errorf("loading client keypair: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(secret.Data["ca.crt"]) {
		return nil, fmt.Errorf("parsing client CA bundle")
	}
	if len(endpoints) == 0 {
		return nil, fmt.Errorf("no member endpoints")
	}
	endpoints = slices.Clone(endpoints)
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 5 * time.Second,
		TLS: &tls.Config{
			Certificates: []tls.Certificate{cert},
			RootCAs:      pool,
			MinVersion:   tls.VersionTLS12,
		},
	})
	if err != nil {
		return nil, err
	}
	return &voterSafeClient{voterClientBackend: cli, endpoints: endpoints}, nil
}

// probeHealth connects to every member endpoint with the quorum client
// certificate and reports membership + per-endpoint health. Healthy means:
// exactly the expected voters, no learners, no unstarted members, every
// endpoint answering, and a leader present. The probe is
// r.buildQuorumProbe when a test injects one, else the clientv3 client
// from the quorum's client Secret — configured with exactly endpoints,
// so a pending drift restart's recorded voters (#68) are dialed from the
// first listing on. A non-nil baseline evaluates the quorum-loss floor
// against the actual voting roster instead of the desired member set —
// see snapshotWith.
func (r *EtcdClusterReconciler) probeHealth(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	expectedMembers int, endpoints []string, baseline *driftBaseline) (*healthSnapshot, error) {

	var cli quorumProbe
	var err error
	if r.healthProbeFor != nil {
		cli, err = r.healthProbeFor(ctx, q, endpoints)
	} else if r.buildQuorumProbe != nil {
		cli, err = r.buildQuorumProbe(ctx, q)
	} else {
		cli, err = r.quorumClientFor(ctx, q, endpoints)
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = cli.Close() }()
	return snapshotWith(ctx, cli, expectedMembers, endpoints, baseline), nil
}

// driftBaseline is the voting baseline the quorum-loss floor judges
// against while a drift restart is pending (#68): the cluster answers
// must be attributed to, the voters the restart was committed against,
// how many of them the majority is counted over, and every endpoint they
// may answer on — known before the first listing, so the client is
// configured with them rather than discovering them from a list that
// may not answer. measured reports that the record carries its voting
// roster; optional marks endpoints rediscovered from remembered members,
// which can add evidence but whose silence proves nothing.
type driftBaseline struct {
	clusterID uint64
	voters    map[uint64]bool
	count     int
	endpoints []string
	measured  bool
	optional  map[string]bool
	// owners maps each recorded voter's client URL to that voter: an
	// answer on a recorded endpoint naming another member is one voter
	// answering through another's URL, never two voters.
	owners map[string]uint64
}

// pendingDriftBaseline derives the pending restart's baseline (#68). The
// endpoints are every adopted placement's — retiring members included,
// the voters a queued scale-down has not removed yet — and the recorded
// voters' client URLs, which survive intervening passes and controller
// restarts on the intent itself. The count is the recorded roster's size.
// A record from before the roster was recorded, one adopted while the
// membership did not answer, or one that cannot be decoded is not
// measured: its count is only a placeholder, because the placements a
// queued scale-down and a controller restart leave behind can be as few
// as the silent target — such a baseline yields no loss verdict without
// a live listing (snapshotWith).
func pendingDriftBaseline(q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement) *driftBaseline {
	b := &driftBaseline{voters: map[uint64]bool{}, count: len(placements), optional: map[string]bool{},
		owners: map[string]uint64{}}
	for _, p := range placements {
		if p.SuccessorOf != "" || !p.adopted() || p.ClientNodePort == 0 {
			continue
		}
		b.endpoints = appendUniqueEndpoints(b.endpoints, memberEndpoint(p))
	}
	intent, _, err := parseDriftIntent(q)
	if err != nil || intent == nil {
		return b
	}
	b.clusterID = intent.ClusterID
	if len(intent.Voters) > 0 {
		b.measured = true
		b.count = len(intent.Voters)
		for _, v := range intent.Voters {
			b.voters[v.ID] = true
			b.endpoints = appendUniqueEndpoints(b.endpoints, v.ClientURLs...)
			for _, u := range v.ClientURLs {
				b.owners[u] = v.ID
			}
		}
	}
	return b
}

// rememberedMemberEndpoints rediscovers, while a drift restart is pending
// (#68), the client endpoints of members the quorum has placed before but
// whose placement this pass no longer carries — the retirees a queued
// scale-down dropped from status.placement.current, invisible to a
// restarted controller otherwise. The candidates are status.knownMembers
// (the bounded, persisted placement history: name and Dataplane, never
// derived from spec); each endpoint is read fresh from the member's own
// Member status on its remembered plane, so a member that moved is found
// where it is now, and one whose plane or Member is gone contributes
// nothing. Nothing here is identity: an answer on these endpoints counts
// only when it names the expected cluster and a voter of the roster
// (snapshotWith). At most maxDriftVoters endpoints are returned.
func (r *EtcdClusterReconciler) rememberedMemberEndpoints(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement) []string {

	placed := make(map[string]bool, len(placements))
	for _, p := range placements {
		placed[p.Member] = true
	}
	ns := r.fleetNamespace(ctx, q)
	eps := make([]string, 0, maxDriftVoters)
	for _, km := range q.Status.KnownMembers {
		if len(eps) == maxDriftVoters {
			break
		}
		if km.MemberName == "" || km.DataPlane == "" || placed[km.MemberName] {
			continue
		}
		placed[km.MemberName] = true
		remote, err := r.dataplaneClient(ctx, km.DataPlane)
		if err != nil {
			continue
		}
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: ns, Name: km.MemberName}, &qm); err != nil {
			continue
		}
		if ep, ok := sanitizeDriftURL(memberClientEndpoint(&qm)); ok {
			eps = appendUniqueEndpoints(eps, ep)
		}
	}
	return eps
}

// appendUniqueEndpoints appends every non-empty endpoint dst does not
// carry yet, in order.
func appendUniqueEndpoints(dst []string, eps ...string) []string {
	for _, ep := range eps {
		if ep != "" && !slices.Contains(dst, ep) {
			dst = append(dst, ep)
		}
	}
	return dst
}

// probeEndpointsFor is the endpoint set #21 probes: every endpoint this
// pass observed (the settled members whose planes are readable), plus the
// last-known client endpoint of each member whose plane was not (the
// previous pass's member statuses) — a two-of-three outage still probes
// the survivor for its telemetry and reports each dead member by name.
// Duplicates are collapsed; an endpoint that already left the placement
// (a finished replacement's predecessor) enters only through the
// previous statuses while it is still remembered.
func probeEndpointsFor(observed []string, previous []etcdclusterv1alpha1.MemberStatus) []string {
	eps := make([]string, 0, len(observed)+len(previous))
	seen := make(map[string]bool, len(observed)+len(previous))
	for _, ep := range observed {
		if ep != "" && !seen[ep] {
			seen[ep] = true
			eps = append(eps, ep)
		}
	}
	for _, ms := range previous {
		if ms.ClientEndpoint != "" && !seen[ms.ClientEndpoint] {
			seen[ms.ClientEndpoint] = true
			eps = append(eps, ms.ClientEndpoint)
		}
	}
	return eps
}

// applySnapshotTelemetry writes the probe's verdicts into the member
// statuses under construction (#21): the health string, and — for each
// answering endpoint — the survivor telemetry (raft term, raft index,
// store revision) the runbook reads to pick the recovery source. A
// member that did not answer keeps all three absent.
func applySnapshotTelemetry(status *etcdclusterv1alpha1.EtcdClusterStatus, snap *healthSnapshot) {
	for i := range status.MemberStatuses {
		ms := &status.MemberStatuses[i]
		ms.Health = snap.healthFor(ms.ClientEndpoint)
		ep, ok := snap.Details[ms.ClientEndpoint]
		if !ok {
			continue
		}
		ms.RaftTerm = new(int64(ep.RaftTerm))
		ms.RaftIndex = new(int64(ep.RaftIndex))
		ms.Revision = new(ep.Revision)
	}
}

// snapshotOf gathers the quorum snapshot through an explicit probe:
// membership plus every endpoint's local status and server version.
// Split from probeHealth so the update engine can probe through its own
// client (and tests through a fake).
//
// A failed MemberList does not end the snapshot (#21, Defect B): the
// linearizable RPC dies with the quorum, but each member's local Status()
// still answers with its raft term, raft index and store revision — the
// survivor telemetry the runbook picks the recovery source from — so
// every endpoint is always probed, MemberListErr records the failed
// listing, and QuorumLost is decided from the per-endpoint answers alone.
//
// It is the ordinary snapshot — no pending-drift baseline; the health
// phase passes a pending restart's own through snapshotWith (#68).
func snapshotOf(ctx context.Context, cli quorumProbe, expectedMembers int, endpoints []string) *healthSnapshot {
	return snapshotWith(ctx, cli, expectedMembers, endpoints, nil)
}

// snapshotWith is snapshotOf with an explicit pending-drift baseline
// (#68). A nil baseline is the ordinary snapshot. A non-nil one evaluates
// disruption against the actual voting roster, never the smaller desired
// set a queued scale-down converges on, and counts only answers it can
// attribute to that roster:
//
//   - the linearizable list is used only when it names the baseline's
//     cluster (when one is recorded); a list from another cluster is a
//     failed listing. A list that is used adds its own advertised
//     endpoints to the probe set and its voters to the roster, and its
//     voter count becomes the majority's baseline — a list that answers
//     is itself proof a majority serves;
//   - a local Status answer counts toward the survivors and the leader
//     only when it names the cluster and a voter of the roster, and each
//     voter counts once however many endpoints answer as it (a member
//     that moved, or is published twice); an answer naming another
//     cluster or an unknown member is recorded as an error, never as
//     health, and a leader outside the roster is no leader.
//
// When the list does not answer, the baseline's recorded count decides,
// and a true majority loss is still reported.
//
// The attributed answers are then judged exactly as the ordinary snapshot
// judges them (#15 CY, snapshotOfListing): the identity verdicts bind every
// remaining answer to the one listing this snapshot took, so a list that
// failed leaves no listed roster to attribute through. The one exception is
// the QuorumLost observation of a record that MEASURED its roster (#68,
// rosterMajorityObserved): a majority of distinct recorded voters of the
// recorded cluster agreeing on a recorded leader reads intact
// (RosterObserved) — never Healthy, never a listing-bound identity, so
// no gate, mutation or hold release relaxes on it; anything less
// unambiguous is judged as before.
func snapshotWith(ctx context.Context, cli quorumProbe, expectedMembers int, endpoints []string,
	baseline *driftBaseline) *healthSnapshot {

	cctx, cancel := etcdCallCtx(ctx)
	ml, err := cli.MemberList(cctx)
	cancel()
	if err != nil {
		return snapshotOfListingWith(ctx, cli, expectedMembers, nil, endpoints,
			fmt.Errorf("listing members: %w", err), baseline)
	}
	return snapshotOfListingWith(ctx, cli, expectedMembers, ml, endpoints, nil, baseline)
}

// snapshotOfListing builds the snapshot against ONE listing the caller
// already holds (#15 CY): ml is the single authoritative roster the
// identity verdicts, the bound cluster identity and RosterMembers all read
// from, so a gate that classifies drift, binds placements and decides a
// mutation runs its whole decision over one roster — two listings fetched
// around a membership change can disagree, and evidence assembled across
// them is not evidence. A nil ml carries a failed listing (listErr): the
// per-endpoint answers are still gathered, exactly as snapshotOf always
// did (#21, Defect B).
func snapshotOfListing(ctx context.Context, cli quorumProbe, expectedMembers int,
	ml *clientv3.MemberListResponse, endpoints []string, listErr error) *healthSnapshot {

	return snapshotOfListingWith(ctx, cli, expectedMembers, ml, endpoints, listErr, nil)
}

// snapshotOfListingWith is the one snapshot builder (#15 CY, #68): the
// listing the caller holds, then — under a pending drift restart's
// baseline — the restart's attribution (snapshotWith): a listing that
// does not name the restart's cluster is a failed one; a listing that is
// used adds its advertised endpoints and voters, and its voter count
// becomes the majority's basis. Every endpoint's local Status is read
// next, the attributable answers kept and the rest recorded as errors
// (never for an optional, remembered endpoint). The order is fixed: the
// listing is bound BEFORE any answer is read, and every verdict is
// decided only after every answer is in, from that same listing.
func snapshotOfListingWith(ctx context.Context, cli quorumProbe, expectedMembers int,
	ml *clientv3.MemberListResponse, endpoints []string, listErr error, baseline *driftBaseline) *healthSnapshot {

	snap := &healthSnapshot{Versions: map[string]string{}, Errors: map[string]string{}, Details: map[string]*statusEpi{}}

	att := newRosterAttribution(baseline)
	if att != nil {
		endpoints = append([]string(nil), endpoints...)
	}
	ml, listErr = att.bindListing(ml, listErr)
	snap.MemberListErr = listErr
	if ml != nil {
		voters := snap.readMembership(ml, att)
		if att != nil {
			listed := memberListEndpoints(ml)
			endpoints = appendUniqueEndpoints(endpoints, listed...)
			for _, ep := range listed {
				delete(att.optional, ep) // a listed voter's silence is evidence
			}
			expectedMembers = voters
		}
	}
	snap.readStatuses(ctx, cli, endpoints, att)
	snap.judge(expectedMembers, ml, att)
	return snap
}

// judge decides the snapshot's verdicts once every answer is in (#15 CY,
// #68): the identity verdicts against the one listing (nil when it
// failed), the quorum verdict, and health. While a drift restart is
// pending on a record that measured no roster, a failed listing leaves
// nothing to count a majority over — the placements left behind are no
// substitute (#68) — so the verdict is Unknown (RosterUnmeasured): missing
// history proves neither loss nor recovery. Health is the strict
// conjunction: a listing, the expected member count, no learner and no
// unstarted member, every endpoint answering, one credible agreed leader
// and every expected voter answering distinctly.
func (s *healthSnapshot) judge(expectedMembers int, ml *clientv3.MemberListResponse, att *rosterAttribution) {
	var members []*etcdserverpb.Member
	listed := false
	// The roster's own response header names the cluster the listing
	// verified (#15 CY): the identity every answer is bound to, and the
	// only trusted prior — the K8s fleet UUID is not this ID, and the
	// first answering endpoint is never the authority. A listing whose
	// header carries no cluster identity vouches for nothing.
	var rosterID uint64
	if ml != nil {
		members = ml.Members
		listed = true
		if ml.Header != nil {
			rosterID = ml.Header.ClusterId
		}
	}
	v := identityOf(s.Details, members, listed, rosterID)
	s.ClusterID, s.LeaderID, s.AnsweringVoters = v.ClusterID, v.LeaderID, v.Voters
	s.VotingRoster, s.AnsweringVoterIDs = v.RosterIDs, v.VoterIDs
	if v.ClusterID != 0 {
		// The verified listing itself, for the callers that bind a
		// placement to the listed raft member it is (#15 CY). Cloned so a
		// probe mutating its member set underneath cannot rewrite history.
		s.RosterMembers = slices.Clone(members)
	}
	s.AttributionErr, s.IdentityErr = v.AttributionErr, v.IdentityErr
	switch {
	case att != nil && !att.measured && ml == nil:
		s.QuorumUnknown, s.RosterUnmeasured = true, true
	case att != nil && ml == nil && att.rosterMajorityObserved(s.Details, expectedMembers):
		// #68: the measured roster itself attributes the answers when the
		// listing does not — intact for the QuorumLost observation only.
		// Healthy stays false below (MemberListErr is set) and nothing
		// listing-bound is filled, so no gate reads this as permission.
		s.RosterObserved = true
	default:
		s.QuorumLost, s.QuorumUnknown = quorumVerdictOf(expectedMembers, s)
	}
	s.Healthy = s.MemberListErr == nil &&
		s.MemberCount == expectedMembers &&
		s.Learners == 0 && s.Unstarted == 0 &&
		len(s.Errors) == 0 && s.HasLeader &&
		s.IdentityErr == nil && s.LeaderID != 0 &&
		s.AnsweringVoters == expectedMembers
}

// rosterAttribution is the state snapshotWith attributes answers with
// while a drift restart is pending (#68): the cluster they must name, the
// voters they may name — recorded, then joined by a list that names the
// cluster — and the voters already counted. nil is the ordinary snapshot,
// which counts every answer as given; its methods are nil-safe.
type rosterAttribution struct {
	clusterID uint64
	roster    map[uint64]bool
	counted   map[uint64]bool
	measured  bool
	optional  map[string]bool
	// owners maps each recorded voter's client URL to that voter.
	owners map[string]uint64
	// rejected counts the answers on non-optional endpoints the roster
	// could not attribute (another cluster, a member outside the roster).
	rejected int
}

func newRosterAttribution(baseline *driftBaseline) *rosterAttribution {
	if baseline == nil {
		return nil
	}
	a := &rosterAttribution{
		clusterID: baseline.clusterID, roster: map[uint64]bool{}, counted: map[uint64]bool{},
		measured: baseline.measured, optional: map[string]bool{}, owners: map[string]uint64{},
	}
	for id := range baseline.voters {
		a.roster[id] = true
	}
	for ep := range baseline.optional {
		a.optional[ep] = true
	}
	maps.Copy(a.owners, baseline.owners)
	return a
}

// rosterMajorityObserved reports whether, with no usable listing, the
// pending drift restart's MEASURED roster alone shows a serving majority
// (#68): the recorded cluster is known; every attributed answer names a
// recorded voter of that cluster, is not a learner by its own answer, and
// answers on its own recorded endpoint when the endpoint is a recorded
// one; every answer names the same leader, and that leader is a recorded
// voter; no answer on a non-optional endpoint was rejected by the roster;
// and the distinct answering voters are a majority of the recorded count.
// Anything less is not this observation — the ordinary verdict decides,
// which never reads ambiguous answers as intact or as a known loss. The
// result feeds only the QuorumLost observation (RosterObserved).
func (a *rosterAttribution) rosterMajorityObserved(details map[string]*statusEpi, expected int) bool {
	if a == nil || !a.measured || a.clusterID == 0 || len(a.roster) == 0 || a.rejected > 0 || expected <= 1 {
		return false
	}
	eps := make([]string, 0, len(details))
	for ep := range details {
		eps = append(eps, ep)
	}
	slices.Sort(eps)
	voters := map[uint64]bool{}
	leader := uint64(0)
	for _, ep := range eps {
		d := details[ep]
		switch {
		case d == nil || d.MemberID == 0 || d.ClusterID != a.clusterID || !a.roster[d.MemberID]:
			return false
		case d.IsLearner:
			return false
		case d.Leader == 0 || !a.roster[d.Leader]:
			return false
		case leader != 0 && d.Leader != leader:
			return false
		}
		if owner, ok := a.owners[ep]; ok && owner != d.MemberID {
			return false
		}
		leader = d.Leader
		voters[d.MemberID] = true
	}
	return leader != 0 && len(voters) >= expected/2+1
}

// isOptional reports whether an endpoint was only rediscovered from the
// remembered placement history: its silence, or an answer that cannot be
// attributed, is no evidence about the quorum and is not an error.
func (a *rosterAttribution) isOptional(ep string) bool {
	return a != nil && a.optional[ep]
}

// unattributed names why an answer cannot be counted, "" when it can.
func (a *rosterAttribution) unattributed(st *clientv3.StatusResponse) string {
	if a == nil {
		return ""
	}
	return unattributedAnswer(st, a.clusterID, a.roster)
}

// countOnce reports whether the answer is the first from its voter: a
// member answering on a second endpoint (it moved, or is published twice)
// is one survivor, not two.
func (a *rosterAttribution) countOnce(st *clientv3.StatusResponse) bool {
	if a == nil || st.Header == nil || st.Header.MemberId == 0 {
		return true
	}
	if a.counted[st.Header.MemberId] {
		return false
	}
	a.counted[st.Header.MemberId] = true
	return true
}

// knowsLeader reports whether a reported leader belongs to the roster: a
// leader outside it is no leader of the configuration the restart holds.
func (a *rosterAttribution) knowsLeader(id uint64) bool {
	return a == nil || len(a.roster) == 0 || a.roster[id]
}

// bindListing applies the pending drift restart's cluster to the listing
// the snapshot holds (#68): a listing that does not name the restart's
// recorded cluster is a failed listing — nil, with the reason — and never
// supplies a roster, so no answer is attributed through it. Nil-safe: the
// ordinary snapshot keeps the listing as given.
func (a *rosterAttribution) bindListing(ml *clientv3.MemberListResponse,
	listErr error) (*clientv3.MemberListResponse, error) {

	if a == nil || ml == nil || a.clusterID == 0 {
		return ml, listErr
	}
	if ml.Header == nil || ml.Header.ClusterId != a.clusterID {
		return nil, fmt.Errorf(
			"listing members: the membership does not name the pending drift restart's cluster %d", a.clusterID)
	}
	return ml, listErr
}

// readMembership takes the snapshot's linearizable listing: the member
// count, learners and unstarted members, and the voter count. Under
// attribution a list that is used adds its voters to the roster and names
// the cluster when none was recorded (bindListing already refused one that
// names another).
func (s *healthSnapshot) readMembership(ml *clientv3.MemberListResponse, att *rosterAttribution) (voters int) {
	s.MemberCount = len(ml.Members)
	for _, m := range ml.Members {
		if m.IsLearner {
			s.Learners++
		} else {
			voters++
			if att != nil {
				att.roster[m.ID] = true
			}
		}
		if m.Name == "" {
			s.Unstarted++
		}
	}
	if att != nil && att.clusterID == 0 && ml.Header != nil {
		att.clusterID = ml.Header.ClusterId
	}
	return voters
}

// readStatuses probes every endpoint's local Status: the survivor
// telemetry of each attributable answer — with the endpoint identity of
// #15 RC the verdicts attribute it through — the errors of the rest, and
// the survivor and leader counts the quorum-loss floor decides on.
func (s *healthSnapshot) readStatuses(ctx context.Context, cli quorumProbe, endpoints []string,
	att *rosterAttribution) {

	for _, ep := range endpoints {
		cctx, cancel := etcdCallCtx(ctx)
		st, err := cli.Status(cctx, ep)
		cancel()
		if err != nil {
			if !att.isOptional(ep) {
				s.Errors[ep] = err.Error()
			}
			continue
		}
		if why := att.unattributed(st); why != "" {
			if !att.isOptional(ep) {
				s.Errors[ep] = why
				att.rejected++ // non-nil: only an attribution names a why
			}
			continue
		}
		s.Versions[ep] = st.Version
		detail := &statusEpi{
			Version: st.Version, Leader: st.Leader,
			RaftTerm: st.RaftTerm, RaftIndex: st.RaftIndex,
			IsLearner: st.IsLearner, // preserved from the StatusResponse (#15 CY)
		}
		if st.Header != nil {
			detail.Revision = st.Header.Revision
			detail.MemberID = st.Header.MemberId
			detail.ClusterID = st.Header.ClusterId
		}
		s.Details[ep] = detail
		if !att.countOnce(st) {
			continue
		}
		s.Answering++
		if st.Leader != 0 && att.knowsLeader(st.Leader) {
			s.HasLeader = true
		}
	}
}

// unattributedAnswer names why a local Status answer cannot be counted
// for a pending drift restart's roster (#68), or "" when it can: a known
// cluster — recorded on the intent or named by the list — must match,
// and a known roster must hold the answering member. With neither known
// (an adopted record that measured nothing, and a list that did not
// answer) the answer stands as given, as it did before the roster was
// recorded.
func unattributedAnswer(st *clientv3.StatusResponse, clusterID uint64, roster map[uint64]bool) string {
	if st == nil {
		return "the endpoint returned no status"
	}
	if clusterID != 0 && (st.Header == nil || st.Header.ClusterId != clusterID) {
		return fmt.Sprintf("the endpoint answered for another cluster than the pending drift restart's %d", clusterID)
	}
	if len(roster) > 0 && (st.Header == nil || !roster[st.Header.MemberId]) {
		return "the endpoint answered as a member outside the pending drift restart's voting roster"
	}
	return ""
}

// identityVerdict is what identityOf concluded about the collected
// answers (#15 CY): the bound cluster identity, the one credible common
// leader, the distinct verified voters that answered and the verified
// voting roster itself, plus the two error verdicts.
type identityVerdict struct {
	ClusterID      uint64
	LeaderID       uint64
	Voters         int
	VoterIDs       []uint64
	RosterIDs      []uint64
	AttributionErr error
	IdentityErr    error
}

// identityOf evaluates the endpoint-identity agreement of the collected
// answers against the live membership (#15 RC, #15 CY). The listed
// membership is the ONE provenance a voter of this quorum is attributed
// through: a successful linearizable MemberList positively names every
// member — voter and learner — that may answer, and its own response
// header names the cluster that listing verified — the identity every
// answer is then bound to, so the first answering endpoint is never the
// authority and a listing whose header carries no cluster identity
// vouches for nothing. Every answering endpoint must carry a response
// header naming one of those listed members — the member that advertises
// the endpoint when the membership advertises it, so one voter never
// answers through another's URL — and the cluster the roster's header
// names. Every answer must name the same leader, and a leader must be a
// VERIFIED VOTER of the roster, never a mere listed ID (#15 CY): a
// learner serves reads but never votes, so no answer may name one as the
// credible common leader — neither the raft entry's word nor the
// IsLearner the answer itself carries may be contradicted. Distinct
// voters are counted by the member ID an answer carries: a different URL
// returning the same voter is not a separate voter.
//
// A LEARNER's answer never counts toward a voting majority (#15 CY): a
// learner serves reads but holds no vote. TWO sources discriminate one —
// the raft entry's IsLearner, and the IsLearner the StatusResponse itself
// carries — so an answer is excluded whenever either says learner,
// including the moment an in-progress promotion flips between the listing
// and the status call.
//
// When the membership could NOT be listed there is no roster, and no answer
// is ever positively attributed (#15 CY): a responding node whose member
// and cluster IDs are nonzero has proven only that it serves — an
// in-progress learner, a removed member still running, and a stale endpoint
// alias answer exactly the same way — so every answer is an attribution
// failure the quorum verdict reads as Unknown, never as affirmative proof
// of a voting majority. No expectation is manufactured from the first
// answer, the desired member count, a projected shell, or an unverified
// status: the roster of the expected cluster is either the listing this
// pass verified, or it does not exist.
//
// Two verdicts come back (#15 CY): attribution, the error of answers that
// cannot be positively attributed to a voter of this quorum, and identity,
// the union of attribution failures and leader disagreements — nil means
// every answer is trustworthy and consistent. The quorum verdict reads the
// split: attribution failures are ambiguity, a leader disagreement is
// ambiguity, and neither is a proven loss. Every answer is examined even
// after a violation, so the voter count stays complete; the first
// violation of each kind is reported. The leader, the answering voter IDs
// and the voting roster bind to the verified listing the same way the
// member IDs do: without a listing bound to a cluster identity, none is
// returned.
func identityOf(details map[string]*statusEpi, members []*etcdserverpb.Member, listed bool, rosterID uint64) identityVerdict {
	var v identityVerdict
	advertised := make(map[string]uint64, len(members))
	ids := make(map[uint64]bool, len(members))
	learners := make(map[uint64]bool, len(members))
	for _, m := range members {
		ids[m.ID] = true
		learners[m.ID] = m.IsLearner
		for _, ep := range m.ClientURLs {
			advertised[ep] = m.ID
		}
		if !m.IsLearner {
			v.RosterIDs = append(v.RosterIDs, m.ID)
		}
	}
	// The verified roster's own response header is the cluster's identity
	// (#15 CY): the answers are bound to it, never the reverse — the first
	// answering endpoint is never the authority, and a listing that
	// carries no cluster identity vouches for nothing.
	verified := listed && rosterID != 0
	if verified {
		v.ClusterID = rosterID
		slices.Sort(v.RosterIDs)
	} else {
		v.RosterIDs = nil
	}
	violation := func(e error) {
		if v.IdentityErr == nil {
			v.IdentityErr = e
		}
	}
	attributed := func(e error) {
		if v.AttributionErr == nil {
			v.AttributionErr = e
		}
		violation(e)
	}
	if listed && rosterID == 0 {
		attributed(errors.New("the listed membership carries no cluster identity in its response header"))
	}
	seen := make(map[uint64]bool, len(details))
	eps := make([]string, 0, len(details))
	for ep := range details {
		eps = append(eps, ep)
	}
	slices.Sort(eps)   // a stable first error, never map-order flakiness
	named := uint64(0) // the first credible leader an answer names, for the agreement check
	for _, ep := range eps {
		d := details[ep]
		identified := false
		if d.MemberID == 0 {
			attributed(fmt.Errorf("the answer of %s carries no member identity in its response header", ep))
		} else if !listed {
			// No roster vouches for the answering member (#15 CY): the IDs an
			// answer carries prove it serves, never that it is a voter of
			// this quorum.
			attributed(fmt.Errorf(
				"the answer of %s names raft member %x, but the membership could not be listed, so no roster of this quorum vouches for it", ep, d.MemberID))
		} else if !ids[d.MemberID] {
			attributed(fmt.Errorf(
				"the endpoint %s answered as raft member %x, which the listed membership does not hold", ep, d.MemberID))
		} else {
			identified = true // the roster vouches: the answer names a member it holds
		}
		if ok, err := clusterBindingOf(d, ep, listed, rosterID, v.ClusterID); !ok {
			attributed(err)
			identified = false // a foreign cluster's answer is never this quorum's voter
		}
		// A learner answers but never votes (#15 CY) — whichever of the two
		// sources says it, the raft entry or the StatusResponse itself.
		if identified && !learners[d.MemberID] && !d.IsLearner {
			seen[d.MemberID] = true
		}
		if listed {
			if owner, ok := advertised[ep]; ok && owner != d.MemberID {
				attributed(fmt.Errorf("the endpoint of voter %x answered as raft member %x", owner, d.MemberID))
			}
		}
		// A leader must be a verified voter, never a mere listed ID (#15
		// CY): a learner serves reads but never votes, so no answer may
		// name one as the credible common leader.
		var claimErr error
		named, claimErr = credibleLeaderOf(d, ep, ids, learners, verified, named)
		if claimErr != nil {
			violation(claimErr)
		}
	}
	if verified {
		v.LeaderID = named // the leader binds to the verified roster that vouches for it
		for id := range seen {
			v.VoterIDs = append(v.VoterIDs, id)
		}
		slices.Sort(v.VoterIDs)
	}
	v.Voters = len(seen)
	return v
}

// clusterBindingOf binds one answer's cluster claim to the identity the
// verified roster's own response header named (#15 CY): the answers are
// bound to that identity, never the reverse — the first answering
// endpoint is never the authority, and a listing that carries no cluster
// identity cannot bind an answer to this quorum's cluster at all. ok
// reports the claim positively identified with this cluster; err is the
// violation that rejects it.
func clusterBindingOf(d *statusEpi, ep string, listed bool, rosterID, bound uint64) (bool, error) {
	switch {
	case d.ClusterID == 0:
		return false, fmt.Errorf("the answer of %s carries no cluster identity in its response header", ep)
	case listed && rosterID == 0:
		// The roster itself is bound to no cluster, so it cannot bind this
		// answer to one either (#15 CY).
		return false, fmt.Errorf(
			"the answer of %s names cluster %x, but the listed membership carries no cluster identity to bind it to", ep, d.ClusterID)
	case bound != 0 && d.ClusterID != bound:
		return false, fmt.Errorf(
			"the answer of %s names cluster %x, not this quorum's %x", ep, d.ClusterID, bound)
	}
	return true, nil
}

// credibleLeaderOf evaluates one answer's leader claim against the
// verified roster (#15 CY): a leader must be a verified voter, never a
// mere listed ID — a learner in the raft entry never leads, and neither
// does a member its own answer calls a learner. named carries the first
// credible leader seen so far; the returned named updates it once the
// claim is credible, and err is the violation that rejects the claim — a
// later answer disagreeing with the first credible leader included.
func credibleLeaderOf(d *statusEpi, ep string, ids, learners map[uint64]bool, verified bool, named uint64) (uint64, error) {
	switch {
	case d.Leader == 0:
		return named, fmt.Errorf("the answer of %s names no leader among the listed voters", ep)
	case !verified:
		// No verified roster exists to vouch for the named leader: the
		// binding the leader verdict needs does not exist.
		return named, fmt.Errorf(
			"the answer of %s names leader %x, but no verified roster of this quorum vouches for it", ep, d.Leader)
	case !ids[d.Leader]:
		return named, fmt.Errorf("the answer of %s names no leader among the listed voters", ep)
	case learners[d.Leader]:
		return named, fmt.Errorf(
			"the answer of %s names the learner %x as leader: a learner serves reads but never votes", ep, d.Leader)
	case d.IsLearner && d.Leader == d.MemberID:
		return named, fmt.Errorf(
			"the answer of %s names itself — a learner by its own answer — as leader", ep)
	}
	if named == 0 {
		return d.Leader, nil
	}
	if named != d.Leader {
		return named, fmt.Errorf("the answers disagree on the current leader: %x and %x", named, d.Leader)
	}
	return named, nil
}

// quorumVerdict is the three-way verdict of the #21 floor (#15 CY): the
// pass reports and acts on a proven state, and holds on an ambiguous one.
type quorumVerdict int

const (
	// quorumIntact: a majority of distinct, positively identified nonlearner
	// voters of the expected cluster answers, agreeing on a credible common
	// leader — or the membership itself is verified by a linearizable
	// listing with a credible common leader. The verified listing is the
	// only provenance positive identification exists through (#15 CY).
	quorumIntact quorumVerdict = iota
	// quorumLost: a genuinely established loss (#21, ADR-0052 D4) — fewer
	// than a majority of the probed endpoints answer at all, or a majority
	// answers, is positively attributed, and still no leader is visible
	// among them.
	quorumLost
	// quorumUnknown: the evidence is ambiguous — a majority of endpoints
	// answered, but the answers cannot be attributed, or they disagree on
	// the current leader. Neither a known loss nor permission to act: the
	// pass reports Unknown and holds.
	quorumUnknown
)

// quorumVerdictOf decides the #21 floor from the per-endpoint answers
// (#15 CY). Established loss is preserved exactly as the runbook states
// it: a BOOTSTRAPPED quorum is lost when no majority of its probed
// endpoints answer at all — the silent endpoints are observably down — or
// when a majority answers, is positively attributed through the VERIFIED
// membership to distinct nonlearner voters, and none of them sees a
// leader (ADR-0052 D4). Everything the evidence cannot decide is Unknown,
// never a guess in either direction: a majority of endpoints that answer
// but cannot be attributed — no member or cluster identity, a foreign
// cluster, one voter answering through another's URL, or a listing that
// failed and left no roster to attribute anything through — or attributed
// answers that disagree on the current leader, or name a leader no
// verified voter could be (a learner): a contradiction in the evidence is
// never a known loss either (#15 CY). A positively identified
// majority with a credible common leader is intact — and positive
// identification exists only through a verified listing: an authoritative
// linearizable list establishes the cluster's consensus, but the
// per-endpoint answers, bound to that roster, are what establish which
// voter endpoints responded. A lone voter (expectedMembers <= 1) is lost
// exactly when it cannot answer at all: its own answer IS the quorum. The
// expected count is the count the caller's health gate expects
// (spec.members plus a same-plane replacement's in-flight successor), so
// a mid-replacement overlap is judged against the quorum it is converging
// on, never the smaller set it is leaving. The two booleans it returns
// feed the snapshot's QuorumLost and QuorumUnknown.
func quorumVerdictOf(expectedMembers int, snap *healthSnapshot) (lost, unknown bool) {
	verdict := quorumVerdictIntactOrLost(expectedMembers, snap)
	return verdict == quorumLost, verdict == quorumUnknown
}

// quorumVerdictIntactOrLost is quorumVerdictOf's verdict as one value, for
// the callers that report the reason and the callers that gate on it.
func quorumVerdictIntactOrLost(expectedMembers int, snap *healthSnapshot) quorumVerdict {
	if expectedMembers <= 1 {
		if snap.Answering == 0 {
			return quorumLost
		}
		return quorumIntact // a lone voter's own answer IS the quorum
	}
	// A VERIFIED membership with a credible common leader holds the
	// quorum (#21): a linearizable MemberList cannot succeed without a
	// serving majority, whatever the per-endpoint answers say — a
	// mid-roll's moved ports leave endpoints silent while the quorum
	// commits fine. Credible means every answer positively attributed and
	// one agreed leader: answers that cannot be attributed, or that
	// disagree on the leader, fall through to the evidence below and are
	// never treated as permission (#15 CY).
	if snap.MemberListErr == nil && snap.AttributionErr == nil &&
		snap.LeaderID != 0 && snap.IdentityErr == nil {
		return quorumIntact
	}
	majority := expectedMembers/2 + 1
	// Fewer than a majority of the probed endpoints answered at all: the
	// silent ones are observably down, so no majority can exist — a
	// genuinely established loss (#21).
	if snap.Answering < majority {
		return quorumLost
	}
	// A majority of endpoints answered, but the answers cannot be
	// positively attributed to voters of this quorum: the evidence is
	// ambiguous — never a known loss, never permission to act (#15 CY).
	if snap.AttributionErr != nil {
		return quorumUnknown
	}
	// The listing itself failed: no roster exists, so no answer below can
	// be positively identified — the distinct-voter count and the bound
	// leader are meaningless without one. Nonzero answers are never
	// affirmative proof of a voting majority (#15 CY); they are not a
	// proven loss either — the pass reports Unknown and holds.
	if snap.MemberListErr != nil {
		return quorumUnknown
	}
	// A majority of distinct, positively identified nonlearner voters is
	// required: duplicates and learner answers never manufacture one, and
	// the silent endpoints are observably down.
	if snap.AnsweringVoters < majority {
		return quorumLost
	}
	// #21 / ADR-0052 D4: no leader among those answering — the quorum
	// cannot commit. The attribution is clean here, so this is
	// established, not ambiguous. One exception (#15 CY): an answer that
	// NAMES a leader no verified voter could be — a learner, a member the
	// roster does not hold as a voter — is a contradiction in the
	// evidence, not a leaderless quorum: the verdict is Unknown, never a
	// known loss.
	if snap.LeaderID == 0 {
		if snap.HasLeader && snap.IdentityErr != nil {
			return quorumUnknown
		}
		return quorumLost
	}
	// The attribution is clean and a leader is visible; a leader the
	// answers DISAGREE on (identity error with a nonzero LeaderID) is a
	// split-brain signature, not a healthy quorum and not a known loss.
	if snap.IdentityErr != nil {
		return quorumUnknown
	}
	return quorumIntact
}

// mutationEvidenceOf decides whether the snapshot carries SUFFICIENT
// evidence for a disruptive membership mutation of this quorum (#15 CY):
// removing an existing voter, or dispatching an automatic replacement. A
// valid linearizable MemberList proves consensus — the quorum served a
// majority to commit it — but consensus is not mutation evidence: the gate
// additionally requires DISTINCT, independently responding, verified voting
// endpoints of this quorum — a learner's answer never counts, one voter
// behind two endpoints is one, and the departing member the concrete
// operation names never carries the proof, neither do its aliases — and
// one credible common leader among them. The threshold is the CURRENT
// authoritative voting roster the verified listing names, minus the
// departing target, never the desired replica count: a quorum still
// growing into its target is judged by the voters it has, so a healthy
// 1 -> 3 growth is never deadlocked. survivors names the DISTINCT listed
// nonlearner raft IDs the step's expected surviving placements hold
// (stepSurvivorIDsOf): when non-nil it is the only evidence the gate may
// count — a listed voter no surviving placement holds (a stale roster
// entry, an out-of-band addition) counts in the threshold but never
// supplies the proof. A roster that holds no voter but the departing
// member is never a quorum to mutate: an empty voter set is not a majority
// waiting to be proven, it is a quorum about to be destroyed. The answers
// that would authorize the mutation must also AGREE on the raft term: two
// attributed survivors naming the same credible leader but different
// positive terms are a leadership change caught mid-flight — evidence in
// transition, never proof of a majority, and never a known loss; the gate
// holds for the requeue to gather fresh evidence. An answer that carries
// no term (zero — a field the answerer does not report) keeps the
// contract it always had: it never triggers the check. Missing proof is
// not a proven loss: the gate returns the why and the caller holds the
// mutation and requeues.
func mutationEvidenceOf(snap *healthSnapshot, departing uint64, survivors []uint64) error {
	if snap == nil {
		return errors.New("no health snapshot was taken")
	}
	if snap.MemberListErr != nil {
		return fmt.Errorf(
			"the membership could not be listed, so no verified roster of this quorum vouches for the evidence: %w", snap.MemberListErr)
	}
	if snap.AttributionErr != nil {
		return fmt.Errorf(
			"the answering endpoints cannot be attributed to a voter of this quorum: %w", snap.AttributionErr)
	}
	if len(snap.VotingRoster) == 0 {
		return errors.New("no verified voting roster of this quorum exists")
	}
	if snap.IdentityErr != nil {
		return fmt.Errorf("the quorum's endpoint answers are not consistent: %w", snap.IdentityErr)
	}
	if snap.LeaderID == 0 {
		return errors.New("no credible common leader is visible")
	}
	// The threshold: a majority of the actual current voting roster the
	// verified listing names, minus the actual departing target, never the
	// desired replica count.
	remaining := make([]uint64, 0, len(snap.VotingRoster))
	for _, id := range snap.VotingRoster {
		if id != departing {
			remaining = append(remaining, id)
		}
	}
	answering := make([]uint64, 0, len(snap.AnsweringVoterIDs))
	for _, id := range snap.AnsweringVoterIDs {
		if id != departing {
			answering = append(answering, id)
		}
	}
	// The evidence a mutation may count is only the step's expected
	// survivors: an answering voter the step does not expect never carries
	// the proof (#15 CY).
	if survivors != nil {
		expected := make([]uint64, 0, len(answering))
		for _, id := range answering {
			if slices.Contains(survivors, id) {
				expected = append(expected, id)
			}
		}
		answering = expected
	}
	if len(remaining) == 0 {
		return errors.New("the verified roster holds no voter but the departing member: an empty voter set is never a valid quorum")
	}
	if majority := len(remaining)/2 + 1; len(answering) < majority {
		return fmt.Errorf(
			"only %d of the %d surviving voters answered distinctly, and a majority is %d",
			len(answering), len(remaining), majority)
	}
	// The term agreement of the answers that would authorize the mutation
	// (#15 CY): the count above is necessary, not sufficient — a majority
	// assembled from answers spanning a leadership change proves nothing
	// about the quorum the mutation would leave. Only the answers that
	// count (attributed, nonlearner, expected survivors, not the departing
	// member) are examined, in a stable endpoint order; an answer carrying
	// no term never conflicts.
	counts := make(map[uint64]bool, len(answering))
	for _, id := range answering {
		counts[id] = true
	}
	eps := make([]string, 0, len(snap.Details))
	for ep := range snap.Details {
		eps = append(eps, ep)
	}
	slices.Sort(eps)
	var term uint64
	for _, ep := range eps {
		d := snap.Details[ep]
		if d == nil || d.RaftTerm == 0 || d.MemberID == 0 || !counts[d.MemberID] {
			continue
		}
		if term == 0 {
			term = d.RaftTerm
			continue
		}
		if d.RaftTerm != term {
			return fmt.Errorf("the answers disagree on the raft term: %d and %d", term, d.RaftTerm)
		}
	}
	return nil
}

// mutationEvidenceFor gathers the evidence a disruptive membership mutation
// requires (#15 CY) through the probe that would mutate: ONE fresh listing
// — whose response header binds the verified cluster identity — plus every
// advertised endpoint's local answer, judged by mutationEvidenceOf against
// the member the concrete operation departs and the placements that remain
// for its step (survivors — stepSurvivorsOf computes them). The single
// listing is the whole point: the target revalidation, the placement
// binding, the roster, the cluster identity and the leader all read from
// one roster, so membership that changes underneath cannot split the
// evidence across two disagreeing listings. The departing target must be
// IN that listing — a member that left between the caller's
// classification and this gate is a stale instruction, held for the
// requeue to re-classify — and a target with no raft identity is never
// read as "no departing member": departing 0 means no exclusion, which
// is a different gate's question, never this one's. A listed out-of-band
// or unnamed seat is removed exactly as before once the verified
// survivors answer. A held mutation is returned as an error for the
// caller to requeue.
func mutationEvidenceFor(ctx context.Context, cli quorumProbe,
	departing *etcdserverpb.Member, survivors []memberPlacement) error {

	if departing == nil || departing.ID == 0 {
		return errors.New("the member to remove carries no raft identity")
	}
	cctx, cancel := etcdCallCtx(ctx)
	ml, err := cli.MemberList(cctx)
	cancel()
	if err != nil {
		return fmt.Errorf("listing members: %w", err)
	}
	if findMemberByID(ml.Members, departing.ID) == nil {
		return fmt.Errorf("the member %x to remove is not in the listing the gate verified", departing.ID)
	}
	voters := 0
	for _, m := range ml.Members {
		if !m.IsLearner {
			voters++
		}
	}
	snap := snapshotOfListing(ctx, cli, voters, ml, memberListEndpoints(ml), nil)
	return mutationEvidenceOf(snap, departing.ID, stepSurvivorIDsOf(ml.Members, survivors, departing.ID))
}

// rosterIDOfPlacement uniquely binds one placement to the listed nonlearner
// raft member it is (#15 CY): by name first — the identity the projected
// Member carries — or by peer URL, the identity that survives a move
// (ADR-0036), the same contracts classifyMembership holds. The binding is
// unique or it does not exist: no listed member at all, two members of one
// name, or a name and a peer URL that name two different members are each
// indeterminate, and a listed learner never votes — indeterminate identity
// never dispatches a mutation, it holds one. The raft ID is never inferred
// from an answering endpoint: an answer proves a member serves, only the
// verified listing proves which member this placement is.
func rosterIDOfPlacement(p memberPlacement, members []*etcdserverpb.Member) (uint64, error) {
	targets := map[string]bool{}
	for _, u := range []string{memberPeerURL(p), memberTargetPeerURL(p)} {
		if u != "" {
			targets[u] = true
		}
	}
	var byName, byURL *etcdserverpb.Member
	for _, m := range members {
		if m.Name != "" && m.Name == p.Member {
			if byName != nil {
				return 0, fmt.Errorf("the listed membership holds two members named %s", p.Member)
			}
			byName = m
		}
		for _, u := range m.PeerURLs {
			if !targets[u] {
				continue
			}
			if byURL != nil && byURL.ID != m.ID {
				return 0, fmt.Errorf("the peer URLs of %s match two listed members, %x and %x", p.Member, byURL.ID, m.ID)
			}
			byURL = m
		}
	}
	bound := byName
	if byURL != nil && byURL != byName {
		if byName != nil {
			return 0, fmt.Errorf("the name and the peer URLs of %s match two different listed members, %x and %x",
				p.Member, byName.ID, byURL.ID)
		}
		bound = byURL
	}
	if bound == nil {
		return 0, fmt.Errorf("no listed member of this quorum matches %s by name or peer URL", p.Member)
	}
	if bound.IsLearner {
		return 0, fmt.Errorf("the listed member bound to %s is a learner", p.Member)
	}
	if bound.ID == 0 {
		// A bound member with no raft ID is indeterminate, never "no
		// departing member": departing 0 means no exclusion, a different
		// gate's question (#15 CY).
		return 0, fmt.Errorf("the listed member bound to %s carries no raft identity", p.Member)
	}
	return bound.ID, nil
}

// stepSurvivorIDsOf returns the DISTINCT listed nonlearner raft IDs the
// step's expected surviving placements hold (#15 CY) — the only IDs whose
// answers a disruptive mutation may count as evidence. survivors is what
// remains for THIS step, never the final desired set: a one-seat-at-a-time
// shrink's later targets are still voters now, so a retiring placement the
// current step keeps legitimately counts. Each ID must be associated
// UNAMBIGUOUSLY with exactly one surviving placement: a placement no listed
// member matches, a listed learner, an ambiguous binding, or an ID two
// placements share contributes nothing — evidence that cannot identify
// itself never proves a majority, the gate holds rather than guesses. A
// listed voter no surviving placement holds is unexpected: it counts in the
// threshold mutationEvidenceOf judges against, but it never supplies
// evidence. departing never contributes: neither the member being removed
// nor its aliases answer for the quorum it leaves.
func stepSurvivorIDsOf(members []*etcdserverpb.Member, survivors []memberPlacement, departing uint64) []uint64 {
	bound := make(map[uint64]int, len(survivors))
	for _, p := range survivors {
		id, err := rosterIDOfPlacement(p, members)
		if err != nil || id == departing {
			continue
		}
		bound[id]++
	}
	ids := make([]uint64, 0, len(bound))
	for id, heldBy := range bound {
		if heldBy == 1 {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

// healthOf returns the health string for the member whose client endpoint
// matches, for status reporting.
func (s *healthSnapshot) healthFor(endpoint string) string {
	if _, ok := s.Errors[endpoint]; ok {
		return "Unhealthy"
	}
	if _, ok := s.Versions[endpoint]; ok {
		return "Healthy"
	}
	return "Unknown"
}

// versionOfMember returns the server version the snapshot observed for a
// raft member, across its advertised client URLs ("" when none answered).
func (s *healthSnapshot) versionOfMember(m *etcdserverpb.Member) string {
	for _, ep := range m.ClientURLs {
		if v, ok := s.Versions[ep]; ok {
			return v
		}
	}
	return ""
}

// memberListEndpoints renders the client URLs etcd itself advertises for
// its members — fresh truth, unlike status endpoints, which a replaced
// member's recreated Service may have already moved (ADR-0030).
func memberListEndpoints(ml *clientv3.MemberListResponse) []string {
	seen := map[string]bool{}
	eps := make([]string, 0, len(ml.Members))
	for _, m := range ml.Members {
		for _, u := range m.ClientURLs {
			if seen[u] {
				continue
			}
			seen[u] = true
			eps = append(eps, u)
		}
	}
	return eps
}
