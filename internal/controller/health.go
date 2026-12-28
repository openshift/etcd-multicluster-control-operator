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
	"fmt"
	"slices"
	"time"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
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
	// answers alone (see quorumLostOf), so it holds even when the
	// linearizable MemberList died with the quorum.
	QuorumLost bool

	// QuorumUnknown replaces the #21 verdict while a drift restart is
	// pending on a record that never measured its voting roster (a legacy
	// record, or one adopted while the membership did not answer) and the
	// membership does not answer for the expected cluster now (#68): with
	// no roster to count a majority over, neither loss nor recovery can be
	// judged. QuorumLost is false whenever it is set.
	QuorumUnknown bool

	// MemberListErr carries a failed MemberList (#21, Defect B): a lost
	// quorum takes the linearizable RPC down with it, and the snapshot
	// keeps probing per-endpoint status instead of aborting.
	MemberListErr error

	Versions map[string]string     // endpoint -> server version
	Errors   map[string]string     // endpoint -> probe error
	Details  map[string]*statusEpi // endpoint -> local Status() answer
}

// statusEpi is one answering endpoint's local Status() answer — the
// survivor telemetry of #21 the quorum-loss runbook picks the recovery
// source from: the raft term and index the member reached and the store
// revision its data holds.
type statusEpi struct {
	Version   string
	Leader    uint64
	RaftTerm  uint64
	RaftIndex uint64
	Revision  int64
}

// etcdCallCtx bounds a single etcd RPC: membership changes can leave
// endpoints dead mid-flight, and clientv3 calls carry no deadline of
// their own — an unbounded call would wedge the reconcile worker.
func etcdCallCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, 5*time.Second)
}

// quorumClient builds a clientv3 connection to the quorum using the
// consumer client certificate, pinned to this pass's endpoints
// (passEndpoints). The persisted status.endpoints are output only — for
// consumers and the VIP watch: a pass that has re-resolved its
// placements never dials the previous pass's view of them, which an
// in-place roll (every NodePort moved) or a failed gate (status not
// persisted) leaves naming dead ports.
func (r *EtcdClusterReconciler) quorumClient(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement) (*clientv3.Client, error) {
	return r.quorumClientFor(ctx, q, passEndpoints(placements))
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

// quorumClientFor builds a clientv3 connection pinned to the given
// endpoints — callers with fresh placement data pass those; stale
// status endpoints can include members that no longer exist.
func (r *EtcdClusterReconciler) quorumClientFor(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	endpoints []string) (*clientv3.Client, error) {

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
	return clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 5 * time.Second,
		TLS: &tls.Config{
			Certificates: []tls.Certificate{cert},
			RootCAs:      pool,
			MinVersion:   tls.VersionTLS12,
		},
	})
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
	b := &driftBaseline{voters: map[uint64]bool{}, count: len(placements), optional: map[string]bool{}}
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
// pendingDrift (#68) evaluates disruption against the actual roster
// while a drift restart is pending — see snapshotWith, which it calls
// with an empty baseline; the health phase passes the restart's own.
func snapshotOf(ctx context.Context, cli quorumProbe, expectedMembers int, endpoints []string,
	pendingDrift bool) *healthSnapshot {

	var baseline *driftBaseline
	if pendingDrift {
		baseline = &driftBaseline{voters: map[uint64]bool{}}
	}
	return snapshotWith(ctx, cli, expectedMembers, endpoints, baseline)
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
func snapshotWith(ctx context.Context, cli quorumProbe, expectedMembers int, endpoints []string,
	baseline *driftBaseline) *healthSnapshot {

	snap := &healthSnapshot{Versions: map[string]string{}, Errors: map[string]string{}, Details: map[string]*statusEpi{}}

	att := newRosterAttribution(baseline)
	if att != nil {
		endpoints = append([]string(nil), endpoints...)
	}
	voters, listed, listedOK := snap.readMembership(ctx, cli, att)
	if listedOK && att != nil {
		endpoints = appendUniqueEndpoints(endpoints, listed...)
		for _, ep := range listed {
			delete(att.optional, ep) // a listed voter's silence is evidence
		}
		expectedMembers = voters
	}
	snap.readStatuses(ctx, cli, endpoints, att)

	if att != nil && !att.measured && !listedOK {
		// No recorded roster and no listing from the expected cluster:
		// there is nothing to count a majority over, and the placements
		// left behind are no substitute (#68). Missing history proves
		// neither loss nor recovery.
		snap.QuorumUnknown = true
	} else {
		snap.QuorumLost = quorumLostOf(expectedMembers, snap)
	}
	snap.Healthy = snap.MemberListErr == nil &&
		snap.MemberCount == expectedMembers &&
		snap.Learners == 0 && snap.Unstarted == 0 &&
		len(snap.Errors) == 0 && snap.HasLeader
	return snap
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
}

func newRosterAttribution(baseline *driftBaseline) *rosterAttribution {
	if baseline == nil {
		return nil
	}
	a := &rosterAttribution{
		clusterID: baseline.clusterID, roster: map[uint64]bool{}, counted: map[uint64]bool{},
		measured: baseline.measured, optional: map[string]bool{},
	}
	for id := range baseline.voters {
		a.roster[id] = true
	}
	for ep := range baseline.optional {
		a.optional[ep] = true
	}
	return a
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

// readMembership takes the snapshot's linearizable listing: the member
// count, learners and unstarted members, and — when ok — the voter count
// and the endpoints etcd advertises. Under attribution a list that does
// not name the known cluster is a failed listing, and a list that is used
// adds its voters to the roster and names the cluster when none was
// recorded.
func (s *healthSnapshot) readMembership(ctx context.Context, cli quorumProbe,
	att *rosterAttribution) (voters int, listed []string, ok bool) {

	cctx, cancel := etcdCallCtx(ctx)
	ml, err := cli.MemberList(cctx)
	cancel()
	if err != nil {
		s.MemberListErr = fmt.Errorf("listing members: %w", err)
		return 0, nil, false
	}
	if att != nil && att.clusterID != 0 && (ml.Header == nil || ml.Header.ClusterId != att.clusterID) {
		s.MemberListErr = fmt.Errorf(
			"listing members: the membership does not name the pending drift restart's cluster %d", att.clusterID)
		return 0, nil, false
	}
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
	return voters, memberListEndpoints(ml), true
}

// readStatuses probes every endpoint's local Status: the survivor
// telemetry of each attributable answer, the errors of the rest, and the
// survivor and leader counts the quorum-loss floor decides on.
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
			}
			continue
		}
		s.Versions[ep] = st.Version
		detail := &statusEpi{Version: st.Version, Leader: st.Leader, RaftTerm: st.RaftTerm, RaftIndex: st.RaftIndex}
		if st.Header != nil {
			detail.Revision = st.Header.Revision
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

// quorumLostOf decides #21's verdict from the per-endpoint answers, in
// the order the runbook states it: quorum is lost when the membership
// could not be listed or no leader is visible, AND fewer than a majority
// answer — or answers exist but none of them sees a leader. A lone voter
// (expectedMembers <= 1) is lost exactly when it cannot answer at all:
// its own answer IS the quorum, leader or not. The expected count is the
// count the caller's health gate expects (spec.members plus a same-plane
// replacement's in-flight successor), so a mid-replacement overlap is
// judged against the quorum it is converging on, never the smaller set
// it is leaving — except while a drift restart is pending (#68), when
// the caller passes the actual-roster baseline instead (see snapshotWith):
// the still-serving voters of a roster a queued change has not shrunk
// yet are not a loss.
func quorumLostOf(expectedMembers int, snap *healthSnapshot) bool {
	if expectedMembers <= 1 {
		return snap.Answering == 0
	}
	if snap.MemberListErr == nil && snap.HasLeader {
		return false // a listed membership with a visible leader holds a majority
	}
	majority := expectedMembers/2 + 1
	if snap.Answering < majority {
		return true
	}
	// A majority answers but no answering endpoint sees a leader: the
	// quorum cannot commit (leader election has not concluded, or the
	// leader is among the dead).
	return !snap.HasLeader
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
