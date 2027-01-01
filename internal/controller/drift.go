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
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// The coordinated drift roll (#48, ADR-0042 §6.7 part 2 / M9). The member
// operator no longer restarts a pod whose template drifted — it REPORTS
// the drift (the PodTemplateStale condition on the Member) and keeps the
// pod serving. This sequencer resolves the report: the stale members of
// ONE quorum restart one at a time, non-leaders first and the leader
// last, behind the same health gate every roll runs behind. A restart is
// a pod deletion through the plane client — the member operator's
// existing pod-missing reconcile recreates the pod from the template it
// currently renders, which is how the new template lands — and it keeps
// the SAME Member: raft id, claim, Service and NodePorts are unchanged,
// so nothing is re-adopted and no membership write is needed. The two
// controllers never fight: control touches only the pod, and a missing
// pod is the member operator's ordinary create-from-template path, never
// drift and never an error.
//
// #68: a restart is COMMITTED, not attempted. Its exact target — the
// member, the pod identity it deletes, and the freshly measured raft
// cluster and voter ID the deleted pod held — is persisted on the
// EtcdCluster (the drift-restart intent) through a compare-and-swap that
// never overwrites or clears a different standing record and never
// touches a same-name recreated cluster's, BEFORE the deletion; the
// deletion carries a UID precondition, so a same-name replacement pod
// can never be deleted by a stale reconcile, a restarted controller, or
// a delete whose response was lost. A membership that cannot be measured
// holds the restart — the zero-ID fallback never deletes. The roll waits
// out the committed restart until the member is PROVEN back: a different
// pod — different UID, not terminating, Ready and Running — owned by the
// same Member, read under the identity the restart recorded, and shown by
// a separate mTLS client pinned to the returning member's endpoint ALONE
// to serve as the expected etcd voter: the pinned client's default
// linearizable MemberList can be answered only by that member, never
// silently switched to another voter the way the fleet-wide probe's can,
// and its answers must agree on the cluster, name the recorded raft
// member and report a leader the membership knows. Until that proof the
// quorum runs one disruption at a time: the standing record gates every
// disruptive phase — no second drift restart, no membership shrink or
// grow, no version roll or rollback, no auto-replacement, no driving an
// in-flight successor — whatever the desired placements, allReady, the
// desired member count or a queued scale-down say, while the
// non-destructive phases keep observing, repairing addresses and
// reporting an established quorum loss. The Member's Ready and
// PodTemplateStale conditions alone are never that proof — they can
// describe the pod the restart deleted — and neither is a changed owner,
// a removed desired placement or a record that cannot be decoded: the
// unreadable record holds with a warning until a human clears it.
//
// Drift is not an emergency. An unhealthy quorum is never restarted out
// of (a restart can only worsen it) — the hold is reported and the pass
// waits. A version roll in flight coalesces the drift roll: a roll
// restarts or replaces members anyway, which resolves drift, so the two
// never double-restart. Quorums are independent: each sequences its own
// drift roll, in parallel with every other quorum's; within one quorum,
// strictly serial — one restart per pass, and no second while one is
// pending (the passes between hold at MembersStarting until the member
// operator has recreated the pod).

const (
	// conditionPodTemplateStale is the Member condition the member
	// operator's drift reporting sets (#48, M1): the rendered pod template
	// differs from the running pod. The string is the cross-repo contract
	// with the member operator (its conditionPodTemplateStale); control
	// reads it through the vendored Member API, the same way memberReady
	// reads PodRunning.
	conditionPodTemplateStale = "PodTemplateStale"

	// The DriftRolling reasons (#48): DriftRolling while the sequencer
	// works or waits, and the False reasons — Completed when every member
	// runs the rendered template again, VersionRollInFlight while a
	// version roll coalesces the drift roll, QuorumUnhealthy while the
	// health gate holds it.
	reasonDriftRolling       = "DriftRolling"
	reasonDriftHeldForRoll   = "VersionRollInFlight"
	reasonQuorumUnhealthy    = "QuorumUnhealthy"
	reasonDriftRestartBacked = "DriftRestartBackoff"

	// reasonDriftIntentInvalid, reasonDriftPodNotOwned and
	// reasonDriftTargetGone are the #68 fail-closed warnings: an intent
	// that cannot be decoded is held — never discarded as implicit consent
	// to proceed — a pod under a member's name that the Member does not own
	// is never deleted and never counted as the member's return, and a
	// Member that is gone or was replaced onto another UID is not the
	// restart's target returning.
	reasonDriftIntentInvalid = "DriftIntentInvalid"
	reasonDriftPodNotOwned   = "DriftPodNotOwned"
	reasonDriftTargetGone    = "DriftTargetGone"

	// reasonDriftTargetUnobservable is the #68 hold on a restart whose
	// target cannot be READ this pass: its Dataplane cannot be resolved, or
	// the plane does not answer for the Member or the pod. A failed read is
	// neither the member's return nor its loss — the record stands exactly
	// as committed, every disruptive phase keeps waiting behind it, and the
	// pass goes on observing what does answer; the next pass reads again.
	reasonDriftTargetUnobservable = "DriftTargetUnobservable"

	// driftIntentAnnotation carries, on the EtcdCluster, the drift
	// restart that is between its commit and its member's proven return
	// (#68): the JSON of a driftIntent. reconcileDrift writes it before
	// the pod deletion and clears it once the member is proven back, so
	// the pending gate survives a controller restart and a lost delete
	// response; every read error preserves it.
	driftIntentAnnotation = "etcd-multicluster.managed.openshift.io/drift-restart"

	// maxDriftVoters bounds the voting roster a drift-restart intent
	// records (#68) — etcd's own recommended ceiling. A larger voting
	// configuration holds the restart; it is never truncated into a
	// smaller baseline.
	maxDriftVoters = 7
	// maxDriftVoterURLs and maxDriftURLLength bound each recorded voter's
	// client URLs, so the annotation stays small: URLs past the count, or
	// longer than the length, are not recorded.
	maxDriftVoterURLs = 4
	maxDriftURLLength = 256
)

// driftVoter is one voter of the voting configuration a drift restart
// was committed against (#68): the raft ID an answer must name to be
// attributed to it, and the client URLs etcd advertised for it, reduced
// to scheme and host — no user info, path, query or fragment is ever
// recorded, so no connection credential reaches the annotation.
type driftVoter struct {
	ID         uint64   `json:"id"`
	ClientURLs []string `json:"clientURLs,omitempty"`
}

// driftIntent is the committed drift restart (#68): which Member, which
// of its pods the deletion targets, and which raft cluster and voter
// seat that pod held. The pod identity is what makes the restart safe to
// retry and the return safe to prove: a same-UID retry deletes the same
// pod and nothing else, and only a pod with a DIFFERENT UID can ever
// count as the member's return. ClusterID and RaftID are captured from
// the live membership at commit time — both required nonzero for an
// initiated restart, so the deletion never runs on an unmeasured seat;
// they are the "expected etcd voter" the return proof matches. The
// already-disappearing pod's observation may carry zeros (a lone voter's
// membership is unreachable while its pod is down): its return proof
// then validates the pinned answers' internal consistency alone, and
// nothing is ever deleted on it.
//
// Voters is the voting configuration measured with ClusterID — the
// baseline the quorum-loss floor judges against, and the endpoints it
// dials, while the restart is pending, whatever a queued scale-down has
// done to the observed set since (pendingDriftBaseline). A record written
// before the field existed decodes with none: it keeps the
// placement-derived baseline, which never shrinks below the members the
// placement still carries. The deletion itself never trusts it — every
// attempt re-measures the live roster (driftDisruptionPreflight).
type driftIntent struct {
	DataPlane string       `json:"dataPlane"`
	Namespace string       `json:"namespace"`
	Member    string       `json:"member"`
	MemberUID string       `json:"memberUID"`
	PodName   string       `json:"podName"`
	PodUID    string       `json:"podUID"`
	ClusterID uint64       `json:"clusterID"`
	RaftID    uint64       `json:"raftID"`
	Voters    []driftVoter `json:"voters,omitempty"`
}

// sanitizeDriftURL reduces an advertised client URL to the scheme and
// host the drift restart records and dials (#68). Only an https URL
// with a host qualifies; one carrying user info, a query, a fragment or
// a path is refused rather than rewritten, so a credential can never be
// persisted or echoed.
func sanitizeDriftURL(raw string) (string, bool) {
	if raw == "" || len(raw) > maxDriftURLLength {
		return "", false
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.Opaque != "" ||
		u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return "", false
	}
	return "https://" + u.Host, true
}

// driftVotersOf renders the voting configuration of a membership list as
// the bounded, deduplicated roster a drift-restart intent records (#68):
// every non-learner member — an unstarted voter included, it counts in
// the raft majority while it cannot answer — with its sanitized client
// URLs. A configuration with more voters than maxDriftVoters, or a voter
// without an ID, is an error: the restart holds instead of recording a
// truncated baseline.
func driftVotersOf(ml *clientv3.MemberListResponse) ([]driftVoter, error) {
	voters := make([]driftVoter, 0, len(ml.Members))
	seen := make(map[uint64]bool, len(ml.Members))
	for _, m := range ml.Members {
		if m.IsLearner {
			continue
		}
		if m.ID == 0 {
			return nil, fmt.Errorf("a voter of the membership has no raft ID")
		}
		if seen[m.ID] {
			continue
		}
		seen[m.ID] = true
		v := driftVoter{ID: m.ID}
		for _, raw := range m.ClientURLs {
			if len(v.ClientURLs) == maxDriftVoterURLs {
				break
			}
			if u, ok := sanitizeDriftURL(raw); ok && !slices.Contains(v.ClientURLs, u) {
				v.ClientURLs = append(v.ClientURLs, u)
			}
		}
		voters = append(voters, v)
	}
	if len(voters) > maxDriftVoters {
		return nil, fmt.Errorf("the voting configuration has %d voters, more than the %d a drift restart records",
			len(voters), maxDriftVoters)
	}
	return voters, nil
}

// validateDriftVoters checks a decoded intent's recorded roster against
// the bounds the writer keeps (#68): at most maxDriftVoters distinct
// nonzero IDs measured under a nonzero cluster, each with at most
// maxDriftVoterURLs distinct URLs already in their sanitized form. A
// roster outside them makes the whole record unreadable — it holds, and
// is never trimmed into a different baseline.
func validateDriftVoters(intent *driftIntent) error {
	if len(intent.Voters) == 0 {
		return nil
	}
	if len(intent.Voters) > maxDriftVoters {
		return fmt.Errorf("the %s annotation records %d voters, more than %d",
			driftIntentAnnotation, len(intent.Voters), maxDriftVoters)
	}
	if intent.ClusterID == 0 {
		return fmt.Errorf("the %s annotation records voters without their cluster ID", driftIntentAnnotation)
	}
	seen := make(map[uint64]bool, len(intent.Voters))
	for _, v := range intent.Voters {
		if v.ID == 0 || seen[v.ID] {
			return fmt.Errorf("the %s annotation records a zero or duplicate voter ID", driftIntentAnnotation)
		}
		seen[v.ID] = true
		if len(v.ClientURLs) > maxDriftVoterURLs {
			return fmt.Errorf("the %s annotation records more than %d client URLs for voter %d",
				driftIntentAnnotation, maxDriftVoterURLs, v.ID)
		}
		for i, raw := range v.ClientURLs {
			if u, ok := sanitizeDriftURL(raw); !ok || u != raw || slices.Contains(v.ClientURLs[:i], raw) {
				return fmt.Errorf("the %s annotation records an invalid or duplicate client URL for voter %d",
					driftIntentAnnotation, v.ID)
			}
		}
	}
	return nil
}

// parseDriftIntent reads the quorum's drift-restart intent; ok is false
// when none is recorded. An intent that cannot be decoded, or that lacks
// its identity fields, is an error: every phase treats it as pending — a
// hold is always safer than a leapfrog onto an unresolved restart — and
// it is never discarded as implicit consent to proceed.
func parseDriftIntent(q *etcdclusterv1alpha1.EtcdCluster) (*driftIntent, bool, error) {
	raw, ok := q.Annotations[driftIntentAnnotation]
	if !ok {
		return nil, false, nil
	}
	var intent driftIntent
	if err := json.Unmarshal([]byte(raw), &intent); err != nil {
		return nil, true, fmt.Errorf("decoding the %s annotation: %w", driftIntentAnnotation, err)
	}
	if intent.DataPlane == "" || intent.Namespace == "" || intent.Member == "" ||
		intent.MemberUID == "" || intent.PodName == "" {
		return nil, true, fmt.Errorf("the %s annotation is incomplete: dataPlane, namespace, member, "+
			"memberUID and podName are all required", driftIntentAnnotation)
	}
	if err := validateDriftVoters(&intent); err != nil {
		return nil, true, err
	}
	return &intent, true, nil
}

// errDriftRestartPending refuses a destructive write at its own delete
// site while the quorum carries a drift-restart record (#68), readable or
// not.
var errDriftRestartPending = errors.New(
	"a drift restart is pending: its member's return must be proven before another disruption")

// driftRestartPending reports whether the quorum carries an unresolved
// drift-restart intent (#68): a restart whose member's return has not
// been proven, so no other disruption may start. An intent that cannot
// be decoded counts as pending for every caller — the record is never
// removed as implicit consent to proceed.
func driftRestartPending(q *etcdclusterv1alpha1.EtcdCluster) bool {
	_, ok, _ := parseDriftIntent(q)
	return ok
}

// driftRestartEvent is the MemberDriftRestart record (#48), shared by the
// commit and the crash-retry paths: its wording is the harness's
// count-and-order contract (the T1 witness greps "Deleted the pod of
// member" lines from the operator log), one line per committed restart
// that actually deleted. A Conflict or NotFound delete is never a
// success and never records one.
func driftRestartEvent(member, dataPlane string) string {
	return fmt.Sprintf(
		"Deleted the pod of member %s on Dataplane %s to land the current pod template; the member operator recreates it from the template it renders",
		member, dataPlane)
}

// equalDriftIntents reports whether two intents name the same committed
// restart — every identity field and the recorded roster compared, so a
// record that changed underneath the pass is never treated as the one it
// read.
func equalDriftIntents(a, b *driftIntent) bool {
	return a.DataPlane == b.DataPlane && a.Namespace == b.Namespace && a.Member == b.Member &&
		a.MemberUID == b.MemberUID && a.PodName == b.PodName && a.PodUID == b.PodUID &&
		a.ClusterID == b.ClusterID && a.RaftID == b.RaftID &&
		slices.EqualFunc(a.Voters, b.Voters, func(x, y driftVoter) bool {
			return x.ID == y.ID && slices.Equal(x.ClientURLs, y.ClientURLs)
		})
}

// swapDriftIntent is the durable CAS of the drift-restart intent (#68): it
// writes set (non-nil) or removes the annotation (nil) only when the
// server holds intent, or no intent at all — a DIFFERENT standing intent
// is never overwritten or cleared; it wins, and ok reports false. The
// server's object must also be the one this pass works on: a same-name
// recreated EtcdCluster is not the old one, and its record is never
// touched. The write is an Update of a freshly read object, so the
// resourceVersion it carries is an optimistic-concurrency precondition:
// a concurrent writer cannot interleave (a conflict re-reads and
// re-decides against fresh state), and a stale pass cannot clobber the
// record a newer one left. Every read error aborts with the record
// untouched.
func (r *EtcdClusterReconciler) swapDriftIntent(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	intent, set *driftIntent) (bool, error) {

	value := (*string)(nil)
	if set != nil {
		raw, err := json.Marshal(set)
		if err != nil {
			return false, fmt.Errorf("encoding the drift-restart intent for Member %s: %w", set.Member, err)
		}
		encoded := string(raw)
		value = &encoded
	}
	ok := false
	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		var live etcdclusterv1alpha1.EtcdCluster
		if err := r.freshReader().Get(ctx, client.ObjectKeyFromObject(q), &live); err != nil {
			return fmt.Errorf("reading EtcdCluster %s/%s for the drift-restart intent: %w",
				q.Namespace, q.Name, err)
		}
		if live.UID != q.UID {
			// A same-name recreated EtcdCluster is not the one this pass
			// works for (#68): its record — present or absent — is never
			// touched, and this pass claims nothing.
			ok = false
			return nil
		}
		standing, present, perr := parseDriftIntent(&live)
		switch {
		case perr != nil:
			// A record that cannot be decoded still gates: it is never
			// overwritten or cleared here.
			ok = false
			return nil
		case present && !equalDriftIntents(standing, intent):
			ok = false // a different restart's record wins
			return nil
		case present && set != nil, !present && set == nil:
			ok = true // already committed / already gone: nothing to write
			return nil
		}
		if value == nil {
			delete(live.Annotations, driftIntentAnnotation)
		} else {
			if live.Annotations == nil {
				live.Annotations = map[string]string{}
			}
			live.Annotations[driftIntentAnnotation] = *value
		}
		if err := r.Update(ctx, &live); err != nil {
			return err // a conflict re-runs this loop against fresh state
		}
		ok = true
		r.mirrorQuorumMetadata(q, &live, driftIntentAnnotation, value)
		return nil
	})
	if err != nil {
		return false, err
	}
	return ok, nil
}

// commitDriftIntent CAS-writes the committed restart on the quorum before
// its first destructive write (#68); ok is false when a different
// restart's record stands — it wins, nothing may be deleted, and the pass
// waits behind it. Committing the very same intent again is idempotent.
func (r *EtcdClusterReconciler) commitDriftIntent(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	intent *driftIntent) (bool, error) {

	return r.swapDriftIntent(ctx, q, intent, intent)
}

// releaseDriftIntent CAS-removes the intent the pass resolved (#68); ok is
// false when the record changed underneath — the next pass re-reads it.
func (r *EtcdClusterReconciler) releaseDriftIntent(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	intent *driftIntent) (bool, error) {

	return r.swapDriftIntent(ctx, q, intent, nil)
}

// driftTracker is the in-memory state of the drift rolls: the per-member
// still-stale backoff (#48) and the same-pass hold on a member that just
// returned from its restart still stale (#68). The restart a quorum is
// waiting on is NOT here — it lives in the drift-restart intent on the
// EtcdCluster (#68), so it survives a controller restart; the backoff
// streaks do not (one extra restart per stale member on a restart, the
// pre-existing tradeoff). Nil-safe: a nil tracker disables the backoff —
// the one-restart-per-pass discipline and the durable pending gate still
// bound the roll.
type driftTracker struct {
	mu sync.Mutex
	// notBefore is the per-member still-stale backoff: member key →
	// earliest next restart.
	notBefore map[string]time.Time
	// freshReturn marks a member whose drift restart was PROVEN resolved
	// still stale in the pass that released it (#68): its Member's stale
	// report can still describe the pod the restart deleted (the member
	// operator has not re-measured yet), and the backoff's first step is
	// shorter than the tail of one pass, so the marker — not the clock —
	// is what holds it out of that pass's own choice. The check that
	// consults it spends it, so a later pass retries under the backoff
	// alone.
	freshReturn map[string]bool
	// limiter is the backoff curve (controller-runtime's own).
	limiter workqueue.TypedRateLimiter[string]
}

func newDriftTracker() *driftTracker {
	return &driftTracker{
		notBefore:   map[string]time.Time{},
		freshReturn: map[string]bool{},
		// The same curve controller-runtime backs its own reconcile
		// retries with: 5ms doubling to a 1000s ceiling, reset by success.
		limiter: workqueue.NewTypedItemExponentialFailureRateLimiter[string](
			5*time.Millisecond, 1000*time.Second),
	}
}

// deferMember backs a member off that returned from a drift restart
// STILL stale (#48): the plane's operator build changed between the
// delete and the recreate, and looping restarts would chase it. The
// backoff grows per consecutive still-stale return; a later pass retries.
// The return also holds the member out of the REST of the pass that
// proved it (#68): a still-stale report naming the deleted pod must not
// delete the replacement in the same breath.
func (t *driftTracker) deferMember(q *etcdclusterv1alpha1.EtcdCluster, member string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	key := clusterKey(q) + "/" + member
	t.notBefore[key] = time.Now().Add(t.limiter.When(key))
	t.freshReturn[key] = true
}

// forgetMember spends a member's still-stale streak: it runs the rendered
// template again, so any earlier backoff is over.
func (t *driftTracker) forgetMember(q *etcdclusterv1alpha1.EtcdCluster, member string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	key := clusterKey(q) + "/" + member
	delete(t.notBefore, key)
	delete(t.freshReturn, key)
	t.limiter.Forget(key)
}

// eligible reports whether a member's still-stale backoff has elapsed and
// its return was not proven within this pass (#68): the check itself
// spends the same-pass hold, so the member is skipped exactly where the
// roll would have re-restarted it, and a later pass retries it under the
// backoff alone.
func (t *driftTracker) eligible(q *etcdclusterv1alpha1.EtcdCluster, member string) bool {
	if t == nil {
		return true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	key := clusterKey(q) + "/" + member
	if t.freshReturn[key] {
		delete(t.freshReturn, key)
		return false
	}
	return !time.Now().Before(t.notBefore[key])
}

// podTemplateStale reads the Member condition the member operator's drift
// reporting sets (#48): True means the rendered pod template differs from
// the running pod, which keeps serving until this operator's coordinated
// drift roll restarts it.
func podTemplateStale(qm *memberv1alpha1.Member) bool {
	c := meta.FindStatusCondition(qm.Status.Conditions, conditionPodTemplateStale)
	return c != nil && c.Status == metav1.ConditionTrue
}

// podReady reports the pod-level fact of a member's return (#68): phase
// Running with a True Ready condition. The Member's PodRunning condition
// is never read for this — it can still describe the pod the restart
// deleted.
func podReady(pod *corev1.Pod) bool {
	if pod.Status.Phase != corev1.PodRunning {
		return false
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// podOwnedByMember reports whether the pod is the Member's own: its
// controller owner reference names that exact Member UID (#68). The
// member operator sets the reference on every pod it creates, so a pod
// under the member's name that fails this is neither deleted nor counted
// as the member's return.
func podOwnedByMember(pod *corev1.Pod, memberUID types.UID) bool {
	for _, ref := range pod.OwnerReferences {
		if ref.Controller == nil || !*ref.Controller {
			continue
		}
		return ref.UID == memberUID
	}
	return false
}

// memberClientEndpoint is the member's advertised client URL read from
// its live status: the node IP and the client NodePort its Service
// publishes — the ONE endpoint the drift restart's serving proof pins
// its client to (#68).
func memberClientEndpoint(qm *memberv1alpha1.Member) string {
	if qm.Status.NodeIP == "" || qm.Status.ClientNodePort == 0 {
		return ""
	}
	return fmt.Sprintf("https://%s:%d", qm.Status.NodeIP, qm.Status.ClientNodePort)
}

// memberServingAs is the fresh, identity-bound proof that the member a
// drift restart awaits serves as the expected etcd voter (#68). The
// probe it takes is pinned to the member's endpoint ALONE — a separate
// mTLS client whose only endpoint is the one the member's live status
// renders, the quorum's own client certificate and no permission beyond
// it — so its default linearizable MemberList can be answered only by
// that member and its local Status never silently switches to another
// voter. The proof requires: a membership that names a nonzero cluster —
// the recorded one, when the restart captured it — holding the member's
// raft entry as a STARTED VOTER with the recorded ID (when the restart
// captured one) advertising the dialed endpoint; and a local Status whose
// header names that very raft member and that very cluster, reporting a
// leader the membership knows — a zero or unknown leader is not a serving
// proof, and neither is a learner, in the membership or claimed by the
// local Status against a voting list, a wrong identity or a failed call.
// A failed call is a missing proof, never an error: the caller holds and
// looks again next pass. why names the first unmet half.
func memberServingAs(ctx context.Context, pinned quorumProbe, intent *driftIntent,
	qm *memberv1alpha1.Member) (bool, string) {

	ep := memberClientEndpoint(qm)
	if ep == "" {
		return false, "the member has no client endpoint"
	}
	cctx, cancel := etcdCallCtx(ctx)
	ml, err := pinned.MemberList(cctx)
	cancel()
	if err != nil {
		return false, fmt.Sprintf("the member's own endpoint does not answer the linearizable member list: %v", err)
	}
	if ml.Header == nil || ml.Header.ClusterId == 0 {
		return false, "the member's own endpoint does not name its cluster"
	}
	if intent.ClusterID != 0 && ml.Header.ClusterId != intent.ClusterID {
		return false, fmt.Sprintf("the member's cluster is ID %d, not the recorded %d",
			ml.Header.ClusterId, intent.ClusterID)
	}
	raft := memberByName(ml.Members, intent.Member)
	if raft == nil {
		return false, whyMemberNotInRaftList
	}
	if intent.RaftID != 0 && raft.ID != intent.RaftID {
		return false, fmt.Sprintf("the member's raft entry is ID %d, not the recorded %d", raft.ID, intent.RaftID)
	}
	if raft.ID == 0 {
		return false, "the member's raft entry has no ID"
	}
	if raft.IsLearner {
		return false, whyMemberStillLearner
	}
	if raft.Name == "" {
		return false, "the member's raft entry is unstarted"
	}
	if !slices.Contains(raft.ClientURLs, ep) {
		return false, "the member's raft entry does not advertise its client endpoint"
	}
	cctx, cancel = etcdCallCtx(ctx)
	st, err := pinned.Status(cctx, ep)
	cancel()
	if err != nil {
		return false, fmt.Sprintf("the member's own endpoint does not answer: %v", err)
	}
	if st.Header == nil || st.Header.MemberId != raft.ID {
		return false, "the endpoint's answer names another raft member"
	}
	if st.Header.ClusterId != ml.Header.ClusterId {
		return false, "the endpoint's answer names another cluster"
	}
	if st.IsLearner {
		return false, "the endpoint's answer names a learner while the membership lists a voter"
	}
	if st.Leader == 0 {
		return false, "the endpoint's answer reports no leader"
	}
	if lm := findMemberByID(ml.Members, st.Leader); lm == nil || lm.IsLearner {
		return false, fmt.Sprintf("the endpoint's answer reports a leader (%d) the membership does not know", st.Leader)
	}
	return true, ""
}

// pinnedProbeFor builds the drift restart's return probe (#68): a normal
// mTLS client of the quorum whose ONLY endpoint is the one it is given —
// the returning member's own — so its default linearizable MemberList
// can be served by that member alone and never silently switches to
// another voter. The certificate is the quorum's own client certificate:
// no tenant key is read and no permission is expanded. Tests inject a
// fake through buildPinnedProbe; nil builds the clientv3 client from the
// quorum's client Secret.
func (r *EtcdClusterReconciler) pinnedProbeFor(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	endpoint string) (quorumProbe, error) {

	if r.buildPinnedProbe != nil {
		return r.buildPinnedProbe(ctx, q, endpoint)
	}
	if endpoint == "" {
		return nil, fmt.Errorf("no endpoint to pin the drift-restart probe to")
	}
	return r.quorumClientFor(ctx, q, []string{endpoint})
}

// driftRoster is the live voting configuration a drift restart is
// measured against (#68): the raft cluster, the target's own voter ID and
// every voter of the configuration.
type driftRoster struct {
	clusterID uint64
	raftID    uint64
	voters    []driftVoter
}

// measureDriftRoster reads the live membership for the member a drift
// restart targets (#68): the raft cluster, the member's own raft entry
// and the voting configuration, freshly measured through the given
// probe. ok is false when the membership cannot be read, or the member is
// missing from it, unstarted, a learner, or its IDs are zero, or the
// configuration exceeds the recorded bound — the restart never deletes in
// that case; why names the refusal. The listing names the configuration
// only: a linearizable answer the target itself helped serve proves
// nothing about the majority left while it is away, which
// driftPeersAvailable establishes separately.
func measureDriftRoster(ctx context.Context, cli quorumProbe, member string) (driftRoster, bool, string) {
	cctx, cancel := etcdCallCtx(ctx)
	ml, err := cli.MemberList(cctx)
	cancel()
	if err != nil {
		return driftRoster{}, false, fmt.Sprintf("the quorum's members are not listable: %v", err)
	}
	if ml.Header == nil || ml.Header.ClusterId == 0 {
		return driftRoster{}, false, "the membership does not name its cluster"
	}
	raft := memberByName(ml.Members, member)
	if raft == nil || raft.ID == 0 {
		return driftRoster{}, false, whyMemberNotInRaftList
	}
	if raft.IsLearner {
		return driftRoster{}, false, whyMemberStillLearner
	}
	if raft.Name == "" {
		return driftRoster{}, false, "the member's raft entry is unstarted"
	}
	voters, err := driftVotersOf(ml)
	if err != nil {
		return driftRoster{}, false, err.Error()
	}
	return driftRoster{clusterID: ml.Header.ClusterId, raftID: raft.ID, voters: voters}, true, ""
}

// driftPeersAvailable is the majority half of the drift restart's
// disruption precondition (#68): enough DISTINCT other voters of the
// unchanged voting configuration must answer positively — each on its
// own advertised client URL, under the measured cluster, as its own raft
// ID, as a voter, reporting a leader the configuration knows — to keep
// the configuration's raft majority while the target is away. The
// target is never counted, and neither is an answer naming another
// member, another cluster, a learner role or no leader. The one
// exception is explicit and measured: a configuration whose only voter
// is the target (the single-member quorum, whose restart is the outage
// its size accepts). It is never a fallback for peers that cannot be
// judged — a multi-voter configuration with indeterminate peers holds.
// The calls stop as soon as the majority is proven, and each is bounded.
func driftPeersAvailable(ctx context.Context, cli quorumProbe, roster driftRoster) (bool, string) {
	if len(roster.voters) == 1 && roster.voters[0].ID == roster.raftID {
		return true, ""
	}
	known := make(map[uint64]bool, len(roster.voters))
	for _, v := range roster.voters {
		known[v.ID] = true
	}
	if !known[roster.raftID] {
		return false, "the member is not a voter of the measured configuration"
	}
	need := len(roster.voters)/2 + 1
	available := 0
	for _, v := range roster.voters {
		if v.ID == roster.raftID || !driftPeerServes(ctx, cli, roster.clusterID, v, known) {
			continue
		}
		available++
		if available >= need {
			return true, ""
		}
	}
	return false, fmt.Sprintf(
		"%d other voting peer(s) answer as themselves, but %d of the %d-voter configuration must stay available while the member is away",
		available, need, len(roster.voters))
}

// driftPeerServes reports whether one voter answers positively on any of
// its advertised client URLs: the local Status names the measured cluster
// and that voter's own raft ID, claims no learner role, and reports a
// leader the configuration knows.
func driftPeerServes(ctx context.Context, cli quorumProbe, clusterID uint64, v driftVoter, known map[uint64]bool) bool {
	for _, ep := range v.ClientURLs {
		cctx, cancel := etcdCallCtx(ctx)
		st, err := cli.Status(cctx, ep)
		cancel()
		if err != nil || st == nil || st.Header == nil {
			continue
		}
		if st.Header.ClusterId == clusterID && st.Header.MemberId == v.ID && !st.IsLearner &&
			st.Leader != 0 && known[st.Leader] {
			return true
		}
	}
	return false
}

// driftDisruptionPreflight is the one disruption precondition every
// drift-restart deletion passes immediately before its UID-preconditioned
// delete (#68) — the initiated restart's first attempt and every retry
// against the same still-live pod alike. On each attempt it re-reads and
// re-verifies, in order: the Member under the recorded name still carries
// the recorded UID; the pod under the recorded name still carries the
// recorded UID, is not terminating and is controlled by that Member; the
// live membership names the recorded cluster and the recorded voter seat;
// a majority of the unchanged voting configuration stays available
// without the target (driftPeersAvailable); and the leadership is off the
// target — transferred when it leads, held when unknown
// (leadershipOffMember). ok is false with why naming the first unmet
// condition; nothing is deleted then, and the committed intent stands for
// the next attempt. err carries a plane read that failed for a reason
// other than the object's absence.
func (r *EtcdClusterReconciler) driftDisruptionPreflight(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	remote client.Client, cli quorumProbe, intent *driftIntent) (bool, string, error) {

	var qm memberv1alpha1.Member
	switch err := remote.Get(ctx, client.ObjectKey{Namespace: intent.Namespace, Name: intent.Member}, &qm); {
	case apierrors.IsNotFound(err):
		return false, "the Member the restart committed is gone", nil
	case err != nil:
		return false, "", fmt.Errorf("re-reading Member %s before its drift restart: %w", intent.Member, err)
	case string(qm.UID) != intent.MemberUID:
		return false, "the Member under the restart's name is not the one it committed", nil
	}
	var pod corev1.Pod
	switch err := remote.Get(ctx, client.ObjectKey{Namespace: intent.Namespace, Name: intent.PodName}, &pod); {
	case apierrors.IsNotFound(err):
		return false, "the pod the restart committed is gone", nil
	case err != nil:
		return false, "", fmt.Errorf("re-reading the pod of Member %s before its drift restart: %w", intent.Member, err)
	case intent.PodUID == "" || pod.UID != types.UID(intent.PodUID):
		return false, "the pod under the member's name is not the one the restart committed", nil
	case !pod.DeletionTimestamp.IsZero():
		return false, "the pod the restart committed is already terminating", nil
	case !podOwnedByMember(&pod, qm.UID):
		return false, "the pod is no longer controlled by the Member the restart committed", nil
	}
	if intent.ClusterID == 0 || intent.RaftID == 0 {
		return false, "the restart's voter seat was never measured", nil
	}
	roster, ok, why := measureDriftRoster(ctx, cli, intent.Member)
	switch {
	case !ok:
		return false, why, nil
	case roster.clusterID != intent.ClusterID:
		return false, fmt.Sprintf("the membership is cluster %d, not the recorded %d", roster.clusterID, intent.ClusterID), nil
	case roster.raftID != intent.RaftID:
		return false, fmt.Sprintf("the member's raft entry is ID %d, not the recorded %d", roster.raftID, intent.RaftID), nil
	}
	if ok, why := driftPeersAvailable(ctx, cli, roster); !ok {
		return false, why, nil
	}
	if ok, why := r.leadershipOffMember(ctx, q, cli, intent.Member); !ok {
		return false, why, nil
	}
	return true, "", nil
}

// driftQuorumProbeFor builds the quorum client a committed restart's
// retry re-measures through (#68): the voters' recorded client URLs, the
// target's live endpoint and the quorum's last-known endpoints, rather
// than the single-endpoint client pinned to the target that the return
// proof uses. Whatever the client lists, the majority without the target
// is proven only by each peer's own answer (driftPeersAvailable). Tests
// inject a fake through buildQuorumProbe.
func (r *EtcdClusterReconciler) driftQuorumProbeFor(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	intent *driftIntent, qm *memberv1alpha1.Member) (quorumProbe, error) {

	endpoints := make([]string, 0, len(intent.Voters)+1+len(q.Status.MemberStatuses))
	for _, v := range intent.Voters {
		endpoints = appendUniqueEndpoints(endpoints, v.ClientURLs...)
	}
	endpoints = appendUniqueEndpoints(endpoints, memberClientEndpoint(qm))
	endpoints = appendUniqueEndpoints(endpoints, probeEndpointsFor(q.Status.Endpoints, q.Status.MemberStatuses)...)
	return r.updateProbeFor(ctx, q, endpoints)
}

// leadershipOffMember rechecks the quorum's leadership before a drift
// restart's pod deletion (#68): the delete is held while no leader
// answers — an unknown leadership is never deleted under — and the
// leadership is moved off the member when it leads, the same machinery a
// replacement uses (#42, ND8). A single-voter quorum counts as moved (no
// other voter to receive it). why names the hold when ok is false.
func (r *EtcdClusterReconciler) leadershipOffMember(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	cli quorumProbe, member string) (bool, string) {

	lm, err := leaderOf(ctx, cli)
	switch {
	case err != nil:
		return false, fmt.Sprintf("the leadership is unknown: %v", err)
	case lm == nil:
		return false, "the leadership is unknown: no voter reports a leader"
	case lm.Name != member:
		return true, ""
	}
	if !r.moveLeadershipOff(ctx, q, cli, member, "drift restart", func(error) {}) {
		return false, fmt.Sprintf("moving the leadership off member %s failed; retrying on a later pass", member)
	}
	return true, ""
}

// reconcileDrift runs one pass of the quorum's coordinated drift roll
// (#48). It runs after the update phase on a pass whose quorum is healthy
// and all-ready — the same health gate every roll runs behind — and never
// alongside a version roll: a roll due or in flight coalesces the drift
// roll here (and the caller never reaches this phase while one requeues).
// One member restarts per pass; the passes between hold — at MembersStarting
// or at the intent's own wait — until the member operator has recreated
// the pod and the member is proven back (#68), so the roll is strictly
// serial within the quorum. A non-zero requeue result is returned for the
// caller to hand back unchanged.
func (r *EtcdClusterReconciler) reconcileDrift(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, status *etcdclusterv1alpha1.EtcdClusterStatus) (ctrl.Result, error) {

	// Conditions this phase persists directly mid-pass are mirrored into
	// the status under construction — the caller's wholesale status
	// assignment must not drop them (the update phase mirrors its own the
	// same way).
	defer mirrorCondition(q, status, conditionDriftRolling)
	set := func(conditionStatus metav1.ConditionStatus, reason, message string) {
		setCondition(ctx, r, q, conditionDriftRolling, conditionStatus, reason, message)
	}

	// The restart this quorum waits on (#68) is resolved from its recorded
	// location — never through the desired placements — and never a second
	// while one is pending. The intent is durable, so a controller restart
	// or a lost delete response neither strands the wait nor doubles the
	// restart. A record that cannot be decoded holds with a warning — it
	// is never discarded as implicit consent to proceed.
	intent, pending, perr := parseDriftIntent(q)
	if pending && perr != nil {
		r.record(q, "Warning", reasonDriftIntentInvalid, fmt.Sprintf(
			"Holding behind an unreadable drift-restart intent: %v", perr))
		set(metav1.ConditionTrue, reasonDriftIntentInvalid,
			"Waiting: the drift-restart intent cannot be read; a human must clear it before another restart may run")
		return ctrl.Result{RequeueAfter: requeuePKI}, nil
	}
	if pending {
		resolved, err := r.resolveDriftRestart(ctx, q, intent, set, true)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !resolved {
			return ctrl.Result{RequeueAfter: requeuePKI}, nil
		}
	}

	// Every settled member, read once: the stale collection below reads
	// the same Members.
	settled := settledPlacements(placements)
	members := make(map[string]*memberv1alpha1.Member, len(settled))
	for _, p := range settled {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("resolving the client of Dataplane %s for the drift roll: %w", p.DataPlane, err)
		}
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: p.Member}, &qm); err != nil {
			return ctrl.Result{}, fmt.Errorf("reading Member %s for the drift roll: %w", p.Member, err)
		}
		members[p.Member] = &qm
	}

	// Collect the stale members. A member whose pod is not running is not
	// the drift roll's — the member operator is already recreating it; a
	// member running the rendered template again spends any still-stale
	// streak it had.
	stale := make(map[string]bool, len(members))
	for name, qm := range members {
		switch {
		case memberReady(qm) == metav1.ConditionTrue && podTemplateStale(qm):
			stale[name] = true
		case memberReady(qm) == metav1.ConditionTrue:
			r.drift.forgetMember(q, name)
		}
	}
	if len(stale) == 0 {
		// Nothing stale: complete the condition this quorum ever reported
		// one (a hold recoveries into this branch too).
		if c := meta.FindStatusCondition(q.Status.Conditions, conditionDriftRolling); c != nil {
			set(metav1.ConditionFalse, "Completed", "Every member runs the pod template its data plane renders")
		}
		return ctrl.Result{}, nil
	}

	// The coalescing gate: a version or tuning roll in flight restarts or
	// replaces members anyway, which resolves drift — hold, never
	// double-restart. An unresolvable tuning policy holds the drift too:
	// the update phase will report it.
	target, targetErr := effectiveTargetOf(q)
	rollInFlight := targetErr != nil ||
		updateInFlight(observedOf(q, status), declaredOf(q, target)) || successorInFlight(placements)
	if rollInFlight {
		set(metav1.ConditionFalse, reasonDriftHeldForRoll, fmt.Sprintf(
			"%d member(s) report a stale pod template; the version roll in flight resolves the drift, so no drift restart runs",
			len(stale)))
		return ctrl.Result{}, nil
	}

	// The quorum probe is built once, lazily: a pass with nothing to
	// restart never dials etcd.
	var cli quorumProbe
	probe := func() (quorumProbe, error) {
		if cli == nil {
			var err error
			if cli, err = r.updateProbeFor(ctx, q, placementEndpoints(placements)); err != nil {
				return nil, err
			}
		}
		return cli, nil
	}
	defer func() {
		if cli != nil {
			_ = cli.Close()
		}
	}()

	// Roll order, leader last — the version roll's landed machinery
	// (update.go), reused verbatim: the leader restarts only after the
	// leadership moved off it, and a quorum with no leader found keeps
	// the placement order (the restart's own recheck holds on an unknown
	// leadership).
	c, err := probe()
	if err != nil {
		return ctrl.Result{}, err
	}
	leader := leaderName(ctx, c)
	order := orderLeaderLast(settled, leader)
	var choice *memberPlacement
	for i := range order {
		if !stale[order[i].Member] {
			continue
		}
		if !r.drift.eligible(q, order[i].Member) {
			continue // still in its still-stale backoff, or held out of the pass that proved its still-stale return
		}
		choice = &order[i]
		break
	}
	if choice == nil {
		// Every stale member is in its still-stale backoff: wait out the
		// shortest one on a later pass.
		set(metav1.ConditionTrue, reasonDriftRolling, fmt.Sprintf(
			"%d stale member(s) are in their still-stale backoff; retrying on a later pass", len(stale)))
		return ctrl.Result{}, nil
	}

	// The restart (#68): the pod is read fresh, its exact identity, its
	// owning Member and its measured raft seat are persisted BEFORE the
	// deletion, and the deletion carries a UID precondition — so the
	// committed delete can be retried after a crash without ever touching
	// a same-name replacement. The Member, its claim, its Service and its
	// NodePorts stay; the member operator recreates the missing pod from
	// the template it renders, and the restarted etcd rejoins on its
	// retained data.
	return r.restartDriftMember(ctx, q, choice, members[choice.Member], c, set)
}

// reportSettledDrift withdraws a standing drift verdict after observation on
// a pass that cannot start another disruption.
func (r *EtcdClusterReconciler) reportSettledDrift(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, status *etcdclusterv1alpha1.EtcdClusterStatus) {

	if meta.FindStatusCondition(q.Status.Conditions, conditionDriftRolling) == nil {
		return
	}
	for _, p := range settledPlacements(placements) {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return
		}
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: p.Member}, &qm); err != nil {
			return
		}
		if podTemplateStale(&qm) {
			return
		}
	}
	setCondition(ctx, r, q, conditionDriftRolling, metav1.ConditionFalse, "Completed",
		"Every member runs the pod template its data plane renders")
	mirrorCondition(q, status, conditionDriftRolling)
}

// restartDriftMember dispatches the one restart the pass chose (#68).
// The pod is read fresh; a pod under the member's name that the Member
// does not own is never deleted. A pod that is present and live is the
// initiated restart — measured, committed and deleted below. A pod that
// is already gone or terminating is a disruption already under way (a
// committed delete whose response was lost, or the member operator's own
// recreation): it is adopted into the durable intent so the roll holds
// until the member is proven back, and nothing is deleted.
func (r *EtcdClusterReconciler) restartDriftMember(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	choice *memberPlacement, qm *memberv1alpha1.Member, cli quorumProbe,
	set func(metav1.ConditionStatus, string, string)) (ctrl.Result, error) {

	remote, err := r.dataplaneClient(ctx, choice.DataPlane)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("resolving the client of Dataplane %s for the drift roll: %w", choice.DataPlane, err)
	}
	if qm.Status.PodName == "" {
		return ctrl.Result{}, fmt.Errorf("member %s reports no pod to restart for the drift roll", choice.Member)
	}
	ns := r.fleetNamespace(ctx, q)
	var pod corev1.Pod
	podErr := remote.Get(ctx, client.ObjectKey{Namespace: ns, Name: qm.Status.PodName}, &pod)
	switch {
	case podErr != nil && !apierrors.IsNotFound(podErr):
		return ctrl.Result{}, fmt.Errorf("reading the pod of Member %s for the drift roll: %w", choice.Member, podErr)
	case podErr == nil && !podOwnedByMember(&pod, qm.UID):
		// Fail closed: a pod under the member's name that the Member does
		// not own is never deleted (#68).
		r.record(q, "Warning", reasonDriftPodNotOwned, fmt.Sprintf(
			"The pod of member %s on Dataplane %s is not owned by the Member; refusing to restart it",
			choice.Member, choice.DataPlane))
		set(metav1.ConditionTrue, reasonDriftRolling, fmt.Sprintf(
			"Waiting: the pod under member %s's name on Dataplane %s is not the Member's own",
			choice.Member, choice.DataPlane))
		return ctrl.Result{RequeueAfter: requeuePKI}, nil
	case podErr == nil && pod.DeletionTimestamp.IsZero():
		return r.commitDriftRestart(ctx, q, remote, ns, choice, qm, &pod, cli, set)
	default:
		return r.observeDriftRestart(ctx, q, ns, choice, qm, &pod, cli, set)
	}
}

// commitDriftRestart runs the initiated restart (#68): the membership is
// measured afresh — a nonzero raft cluster and voter ID are REQUIRED, the
// zero-ID fallback never deletes — and a restart whose majority could not
// survive the target's absence is never committed at all
// (driftPeersAvailable). The exact identity the restart commits, with the
// voting configuration it was measured against, is persisted on the
// quorum BEFORE the deletion, through the CAS that refuses to touch a
// different standing record. The shared disruption precondition then
// runs immediately before the delete (driftDisruptionPreflight): identity
// and owner, cluster and seat, the surviving majority, and the
// leadership — held when no leader answers, moved off the target when it
// leads (a single-voter quorum counts as moved). A precondition that
// fails after the commit holds with the intent standing, and the next
// pass retries the same pod through the same precondition. The deletion
// carries a UID precondition, so the committed delete can be retried
// after a crash without ever touching a same-name replacement; a
// Conflict or NotFound delete is never claimed as a success.
func (r *EtcdClusterReconciler) commitDriftRestart(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	remote client.Client, ns string, choice *memberPlacement, qm *memberv1alpha1.Member,
	pod *corev1.Pod, cli quorumProbe, set func(metav1.ConditionStatus, string, string)) (ctrl.Result, error) {

	hold := func(why string) ctrl.Result {
		set(metav1.ConditionTrue, reasonDriftRolling, fmt.Sprintf(
			"Restarting stale members one at a time, leader last: %s", why))
		return ctrl.Result{RequeueAfter: requeuePKI}
	}
	roster, ok, why := measureDriftRoster(ctx, cli, choice.Member)
	if !ok {
		return hold("the restart is held: " + why), nil
	}
	if ok, why := driftPeersAvailable(ctx, cli, roster); !ok {
		return hold("the restart is held: " + why), nil
	}
	intent := &driftIntent{
		DataPlane: choice.DataPlane, Namespace: ns, Member: choice.Member,
		MemberUID: string(qm.UID), PodName: pod.Name, PodUID: string(pod.UID),
		ClusterID: roster.clusterID, RaftID: roster.raftID, Voters: roster.voters,
	}
	committed, err := r.commitDriftIntent(ctx, q, intent)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !committed {
		// A different restart's record stands: it wins, nothing is
		// deleted, and this pass waits behind it.
		set(metav1.ConditionTrue, reasonDriftRolling, fmt.Sprintf(
			"Restarting stale members one at a time, leader last: waiting behind the drift restart already committed for member %s",
			intent.Member))
		return ctrl.Result{RequeueAfter: requeuePKI}, nil
	}
	ok, why, err = r.driftDisruptionPreflight(ctx, q, remote, cli, intent)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !ok {
		return hold("the committed restart is held before its delete: " + why), nil
	}
	err = remote.Delete(ctx, pod, client.Preconditions{UID: &pod.UID})
	switch {
	case err == nil:
		r.record(q, "Normal", "MemberDriftRestart", driftRestartEvent(choice.Member, choice.DataPlane))
	case apierrors.IsNotFound(err), apierrors.IsConflict(err):
		// The pod vanished or was replaced between the read and the
		// delete: no success is claimed. The intent stands; the next pass
		// re-reads the pod.
	default:
		// The intent stands: a later pass retries the same-UID delete or
		// proves the member's return.
		return ctrl.Result{}, fmt.Errorf("deleting the pod of Member %s for the drift roll: %w", choice.Member, err)
	}
	set(metav1.ConditionTrue, reasonDriftRolling, fmt.Sprintf(
		"Restarting stale members one at a time, leader last: waiting for member %s to return", choice.Member))
	return ctrl.Result{RequeueAfter: requeuePKI}, nil
}

// observeDriftRestart adopts a disruption that is already under way
// (#68): the chosen member's pod is gone or terminating with no standing
// intent — a committed delete whose response was lost, or the member
// operator's own recreation. The observation is committed to the durable
// intent — the membership measured best-effort, zeros when nothing could
// be read — so the roll holds until the member's return is PROVEN and no
// second disruption is authorized on the back of an unproven one. Nothing
// is deleted here.
func (r *EtcdClusterReconciler) observeDriftRestart(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	ns string, choice *memberPlacement, qm *memberv1alpha1.Member, pod *corev1.Pod,
	cli quorumProbe, set func(metav1.ConditionStatus, string, string)) (ctrl.Result, error) {

	clusterID, raftID := uint64(0), uint64(0)
	var voters []driftVoter
	cctx, cancel := etcdCallCtx(ctx)
	if ml, err := cli.MemberList(cctx); err == nil && ml.Header != nil {
		clusterID = ml.Header.ClusterId
		if m := memberByName(ml.Members, choice.Member); m != nil {
			raftID = m.ID
		}
		// The voting configuration is recorded only under a named cluster:
		// a roster nothing can attribute answers to is no baseline.
		if clusterID != 0 {
			if v, err := driftVotersOf(ml); err == nil {
				voters = v
			}
		}
	}
	cancel()
	intent := &driftIntent{
		DataPlane: choice.DataPlane, Namespace: ns, Member: choice.Member,
		MemberUID: string(qm.UID), PodName: qm.Status.PodName, PodUID: string(pod.UID),
		ClusterID: clusterID, RaftID: raftID, Voters: voters,
	}
	committed, err := r.commitDriftIntent(ctx, q, intent)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !committed {
		set(metav1.ConditionTrue, reasonDriftRolling, fmt.Sprintf(
			"Restarting stale members one at a time, leader last: waiting behind the drift restart already committed for member %s",
			intent.Member))
		return ctrl.Result{RequeueAfter: requeuePKI}, nil
	}
	set(metav1.ConditionTrue, reasonDriftRolling, fmt.Sprintf(
		"Restarting stale members one at a time, leader last: waiting for member %s to return", choice.Member))
	return ctrl.Result{RequeueAfter: requeuePKI}, nil
}

// retryCommittedDelete re-issues the committed delete on the pod that
// still carries the recorded UID (#68): idempotent — the precondition
// names this exact pod — and safe — a same-name replacement has another
// UID and can never match. A Conflict is a pod replaced between the read
// and the delete, and a NotFound one already gone: neither is ever
// claimed as the restart's success. The intent stands; the next pass
// re-reads the pod.
func (r *EtcdClusterReconciler) retryCommittedDelete(ctx context.Context, remote client.Client,
	q *etcdclusterv1alpha1.EtcdCluster, intent *driftIntent, pod *corev1.Pod) error {

	switch err := remote.Delete(ctx, pod, client.Preconditions{UID: &pod.UID}); {
	case err == nil:
		r.record(q, "Normal", "MemberDriftRestart", driftRestartEvent(intent.Member, intent.DataPlane))
	case apierrors.IsNotFound(err), apierrors.IsConflict(err):
	default:
		return fmt.Errorf("deleting the pod of Member %s for the drift roll: %w", intent.Member, err)
	}
	return nil
}

// resolveDriftRestart resolves the drift restart the quorum carries on
// its drift-restart intent (#68) and reports whether it is over. The
// member is read at the RECORDED location — never through the desired
// placements: a scale-down queued behind the restart removes the member
// from the desired set, and neither that nor a changed owner nor a
// removed desired placement is the member's return. The return is
// proven, never assumed, and every read is bound to the recorded
// identity: the Member must still carry the recorded UID, the pod
// examined is the one the restart COMMITTED (the intent's pod name — a
// Member status that names another pod is held, never adopted), and the
// member's return must be a DIFFERENT pod — different UID, not
// terminating, Ready and Running — owned by the same Member, shown by a
// separate mTLS client pinned to the returning member's endpoint ALONE
// to serve as the expected etcd voter (memberServingAs). Until then the
// roll holds: no second drift restart, and the standing record gates
// every other disruptive phase. A pod that still carries the recorded
// UID is the committed delete that never landed (a crash or a lost
// response before it): the same-UID retry passes the shared disruption
// precondition afresh (driftDisruptionPreflight) — identity and owner,
// cluster and seat, a majority that survives without the target, and the
// leadership, transferred off the member when it leads and held when
// unknown — and is idempotent and safe; it waits while the precondition
// fails and resumes once it holds. Every read error preserves the intent —
// across controller restarts too, since it lives on the EtcdCluster and
// is only ever replaced or removed through the CAS that refuses to touch
// a different standing record.
//
// A read that FAILS — the Dataplane cannot be resolved, or the plane does
// not answer for the Member or the pod, including the re-reads the retried
// delete's precondition makes — is a hold, not an error
// (reasonDriftTargetUnobservable): nothing was written or deleted, the
// record stands exactly as committed, and the caller's pass goes on
// observing and reporting through the planes and voters that do answer
// while every disruptive phase keeps waiting behind the record. A failed
// read is never the member's return and never its loss, and a pod the
// read cannot see may still be mid-delete, so nothing is released on it.
// The errors that still end the pass are the ones about a write: the CAS
// on the record, and a retried delete whose outcome is unknown.
func (r *EtcdClusterReconciler) resolveDriftRestart(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	intent *driftIntent, set func(metav1.ConditionStatus, string, string), allowRetry bool) (bool, error) {

	hold := func(why string) bool {
		set(metav1.ConditionTrue, reasonDriftRolling, fmt.Sprintf(
			"Waiting for member %s to return from its drift restart before the next: %s", intent.Member, why))
		return false
	}
	unobservable := func(what string, err error) bool {
		msg := fmt.Sprintf(
			"Holding the committed drift restart of member %s on Dataplane %s: %s could not be read (%v); "+
				"the restart record is kept, no other disruption runs until the member's return is proven, "+
				"and the read is retried on the next pass", intent.Member, intent.DataPlane, what, err)
		r.warnOnTransition(q, conditionDriftRolling, metav1.ConditionTrue, reasonDriftTargetUnobservable,
			reasonDriftTargetUnobservable, msg)
		set(metav1.ConditionTrue, reasonDriftTargetUnobservable, msg)
		return false
	}
	remote, err := r.dataplaneClient(ctx, intent.DataPlane)
	if err != nil {
		return unobservable(fmt.Sprintf("the client of Dataplane %s", intent.DataPlane), err), nil
	}
	var qm memberv1alpha1.Member
	switch err := remote.Get(ctx, client.ObjectKey{Namespace: intent.Namespace, Name: intent.Member}, &qm); {
	case apierrors.IsNotFound(err):
		// The restart's target is gone. That is not the member's return —
		// nothing of this restart can be proven, so the record holds until
		// a human clears it.
		r.record(q, "Warning", reasonDriftTargetGone, fmt.Sprintf(
			"The Member %s the drift restart committed is gone; holding the roll until the intent is cleared",
			intent.Member))
		return hold("the Member the restart committed is gone"), nil
	case err != nil:
		return unobservable(fmt.Sprintf("Member %s", intent.Member), err), nil
	case string(qm.UID) != intent.MemberUID:
		r.record(q, "Warning", reasonDriftTargetGone, fmt.Sprintf(
			"The Member %s under the restart's name is not the one it committed (its UID changed); holding the roll",
			intent.Member))
		return hold("the Member under the restart's name is not the one it committed"), nil
	}
	if qm.Status.PodName != "" && qm.Status.PodName != intent.PodName {
		return hold("the member reports another pod than the restart committed"), nil
	}
	var pod corev1.Pod
	original := intent.PodUID != ""
	switch err := remote.Get(ctx, client.ObjectKey{Namespace: intent.Namespace, Name: intent.PodName}, &pod); {
	case err != nil && !apierrors.IsNotFound(err):
		return unobservable(fmt.Sprintf("the pod %s of Member %s", intent.PodName, intent.Member), err), nil
	case apierrors.IsNotFound(err):
		return hold("the pod is gone; the member operator recreates it"), nil
	case original && pod.UID == types.UID(intent.PodUID) && !pod.DeletionTimestamp.IsZero():
		return hold("the original pod is still terminating"), nil
	case original && pod.UID == types.UID(intent.PodUID):
		if !allowRetry {
			return false, nil
		}
		// The committed delete never landed: the retry passes the same
		// disruption precondition as the first attempt — identity and
		// owner, the recorded cluster and seat, a majority that survives
		// without the target, the leadership off it — re-evaluated now,
		// then the same-UID delete runs: idempotent (the precondition names
		// this exact pod) and safe (a same-name replacement has another
		// UID and can never match).
		if !podOwnedByMember(&pod, qm.UID) {
			r.record(q, "Warning", reasonDriftPodNotOwned, fmt.Sprintf(
				"The pod of member %s on Dataplane %s is not owned by the Member; waiting instead of retrying the committed delete",
				intent.Member, intent.DataPlane))
			return hold("the pod under the member's name is not the Member's own"), nil
		}
		cli, err := r.driftQuorumProbeFor(ctx, q, intent, &qm)
		if err != nil {
			return hold(fmt.Sprintf("the quorum cannot be probed: %v", err)), nil
		}
		defer func() { _ = cli.Close() }()
		ok, why, err := r.driftDisruptionPreflight(ctx, q, remote, cli, intent)
		if err != nil {
			// The precondition's own re-read of the Member or the pod
			// failed: nothing was deleted, and nothing is until a pass can
			// read both again.
			return unobservable("the restart's target before its retried delete", err), nil
		}
		if !ok {
			return hold("the committed restart is held before its retried delete: " + why), nil
		}
		if err := r.retryCommittedDelete(ctx, remote, q, intent, &pod); err != nil {
			return false, err
		}
		return hold("the committed restart was retried on the same pod"), nil
	case !podOwnedByMember(&pod, qm.UID):
		// Fail closed: a pod under the member's name that the Member does
		// not own is never treated as the member's return (#68).
		r.record(q, "Warning", reasonDriftPodNotOwned, fmt.Sprintf(
			"The pod of member %s on Dataplane %s is not owned by the Member; waiting instead of treating it as the member's return",
			intent.Member, intent.DataPlane))
		return hold("the pod under the member's name is not the Member's own"), nil
	case !pod.DeletionTimestamp.IsZero():
		return hold("the member's new pod is terminating"), nil
	case !podReady(&pod):
		return hold("the member's new pod is not Ready yet"), nil
	}

	// A different, non-terminating, Ready/Running pod of the intended
	// owner: prove it serving as the expected etcd voter through a client
	// pinned to its endpoint ALONE — never a cached QuorumHealthy, a
	// Member condition, or a reply another voter could have given.
	cli, err := r.pinnedProbeFor(ctx, q, memberClientEndpoint(&qm))
	if err != nil {
		return hold(fmt.Sprintf("the member's endpoint cannot be probed: %v", err)), nil
	}
	defer func() { _ = cli.Close() }()
	serving, why := memberServingAs(ctx, cli, intent, &qm)
	if !serving {
		return hold(why), nil
	}

	// Proven. The intent is spent; a member that returned STILL stale
	// backs off (the plane's operator build changed between the delete
	// and the recreate, #48) instead of being looped on. The rest of the
	// pass may roll another member.
	released, err := r.releaseDriftIntent(ctx, q, intent)
	if err != nil {
		return false, err
	}
	if !released {
		return hold("another drift restart is recorded"), nil
	}
	if podTemplateStale(&qm) {
		// The member came back STILL stale — its report can describe the
		// pod the restart deleted. It is held out of the rest of THIS pass
		// and backed off before another restart; both the event and the
		// condition name why, so a held roll reads as the backoff, never
		// as an unexplained wait.
		r.drift.deferMember(q, intent.Member)
		r.record(q, "Warning", reasonDriftRestartBacked, fmt.Sprintf(
			"Member %s returned from its drift restart still stale; backing off before another restart", intent.Member))
		set(metav1.ConditionTrue, reasonDriftRestartBacked, fmt.Sprintf(
			"Member %s returned from its drift restart still stale; it is held out of this pass and backed off before another restart",
			intent.Member))
	}
	return true, nil
}

// resolvePendingDriftRestart resolves the drift restart the quorum
// carries, EARLY in the pass — before any phase that could disrupt the
// fleet (#68) — so the resolution never depends on the desired
// placements, allReady, the desired member count or a queued scale-down:
// the member is read at the intent's recorded location whatever the pass
// is converging on. A resolution that holds does NOT end the pass: the
// non-destructive phases still observe, repair addresses and report an
// established quorum loss, while every destructive one reads the standing
// record (driftRestartPending) and waits. A target that cannot be read —
// its plane's API not answering — holds the same way
// (reasonDriftTargetUnobservable): the rest of the pass still observes the
// planes and voters that answer, so a reachable majority reads intact, a
// measured roster's silent majority reads lost and an unmeasured one
// unknown, each on its own evidence. A record that cannot be decoded
// holds with a clear reason — it is never discarded as implicit consent
// to proceed.
func (r *EtcdClusterReconciler) resolvePendingDriftRestart(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, allowRetry bool) error {

	intent, pending, err := parseDriftIntent(q)
	if !pending {
		return nil
	}
	if err != nil {
		r.record(q, "Warning", reasonDriftIntentInvalid, fmt.Sprintf(
			"Holding the fleet's mutations behind an unreadable drift-restart intent: %v", err))
		setCondition(ctx, r, q, conditionDriftRolling, metav1.ConditionTrue, reasonDriftIntentInvalid,
			"Waiting: the drift-restart intent cannot be read; a human must clear it before any disruption may run")
		return nil
	}
	set := func(conditionStatus metav1.ConditionStatus, reason, message string) {
		setCondition(ctx, r, q, conditionDriftRolling, conditionStatus, reason, message)
	}
	_, err = r.resolveDriftRestart(ctx, q, intent, set, allowRetry)
	return err
}

// reportHeldDrift reports the drift the health gate holds (#48): members
// may report a stale pod template, but an unhealthy quorum is never
// restarted out of — a restart can only worsen it. The condition lands in
// the status under construction; the caller's next condition write
// persists it. An unreachable plane's report is skipped, not fatal.
func (r *EtcdClusterReconciler) reportHeldDrift(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, status *etcdclusterv1alpha1.EtcdClusterStatus) {

	stale := 0
	for _, p := range settledPlacements(placements) {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			continue
		}
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: p.Member}, &qm); err != nil {
			continue
		}
		if memberReady(&qm) == metav1.ConditionTrue && podTemplateStale(&qm) {
			stale++
		}
	}
	if stale == 0 {
		return
	}
	msg := fmt.Sprintf("%d member(s) report a stale pod template; drift restarts are held while the quorum is unhealthy (a restart can only worsen it)", stale)
	r.record(q, "Warning", reasonQuorumUnhealthy, msg)
	meta.SetStatusCondition(&status.Conditions, metav1.Condition{
		Type: conditionDriftRolling, Status: metav1.ConditionFalse, Reason: reasonQuorumUnhealthy,
		Message: msg, ObservedGeneration: q.Generation,
	})
}
