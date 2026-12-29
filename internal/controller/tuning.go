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
	"slices"

	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/tuning"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-member-operator/pkg/effectiveconfig"
)

// The Updating=False reasons a tuning roll is blocked with (#15). Each
// names a distinct refusal: the requested policy is unsafe, the storage
// cannot prove room for it, or the plane lacks the class it names. A
// blocked roll touches no member; the spec or the plane must change, and
// the first settled pass after the change — the quorum running the
// declaration with nothing due — replaces the refusal with Completed
// (settleNoUpdate). A refusal that still applies is written again.
const (
	// reasonQuotaReductionRejected: the target quota is below what the
	// quorum's members run — including removing an override whose
	// baseline would be lower.
	reasonQuotaReductionRejected = "QuotaReductionRejected"
	// reasonTLSDowngradeRejected: the target TLS policy would lower
	// protections a member of the quorum already runs — a lower minimum
	// version, or the removal of an explicit cipher-suite requirement.
	reasonTLSDowngradeRejected = "TLSDowngradeRejected"
	// reasonCapacityUnverified: a member's data volume cannot prove the
	// headroom a quota raise needs — no bound claim the member itself
	// owns, or an unreadable claim.
	reasonCapacityUnverified = "CapacityUnverified"
	// reasonInsufficientCapacity: a member's bound data claim holds less
	// than twice the target quota.
	reasonInsufficientCapacity = "InsufficientCapacity"
	// reasonPriorityClassMissing: a plane hosting a member does not carry
	// the target priority class.
	reasonPriorityClassMissing = "PriorityClassMissing"
	// reasonTLSRequirementConflict: the explicit cipher-suite allowlists the
	// quorum's members run are disjoint — no single target can be at once
	// no broader than one and no broader than the other. Only a human can
	// align the policy; nothing is rolled until then (#15 RC).
	reasonTLSRequirementConflict = "TLSRequirementConflict"
	// reasonRollbackUnsafe: a stalled in-place step cannot be rolled back
	// — the applied state it would restore is weaker than the policy the
	// quorum already runs, or no longer supported — so the member freezes
	// on its target and the refusal names the remedy (#15 RC). The
	// condition is durable: nothing moves until the spec or the members
	// change.
	reasonRollbackUnsafe = "RollbackUnsafe"
)

// quorumNeverProjected reports whether a quorum carries no proof that any
// member was ever projected (#15): no applied image, no recorded member
// and no placement, current or targeted. This is the freshness test the
// tuning adoption discriminator builds on — durable state only, never an
// observation that could flip when peers disappear: a plane that cannot
// be read leaves KnownMembers and placement.current as they were.
func quorumNeverProjected(q *etcdclusterv1alpha1.EtcdCluster) bool {
	return q.Status.AppliedImage == "" &&
		len(q.Status.KnownMembers) == 0 &&
		len(q.Status.Placement.Current) == 0 &&
		len(q.Status.Placement.Target) == 0
}

// adoptTuning establishes the quorum's tuning adoption discriminator
// (#15), exactly once, before anything is placed or projected: Baseline
// for a quorum this operator takes from nothing, Legacy for a quorum that
// already carries members or an applied state — an old object with no
// usable proof of freshness is handled conservatively, as legacy. The
// stamp is durable: it lives in status.tuning.adoption, survives restarts
// and never flips, so adopted-vs-legacy is never inferred from a member
// count a transient outage could change. On a legacy quorum the members
// keep their legacy render byte for byte until spec.tuning explicitly
// adopts the new settings.
func (r *EtcdClusterReconciler) adoptTuning(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) error {
	if q.Status.Tuning.Adoption != "" {
		return nil
	}
	if quorumNeverProjected(q) {
		q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionBaseline
	} else {
		q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionLegacy
	}
	if err := r.persistStatus(ctx, q); err != nil {
		return fmt.Errorf("recording the tuning adoption of %s/%s: %w", q.Namespace, q.Name, err)
	}
	return nil
}

// effectiveTargetOf resolves the quorum's canonical effective target
// (#15): the fully resolved MemberEffectiveConfig every projected member
// converges on, or nil when the quorum's members carry no effective
// configuration — a legacy quorum nobody has adopted. One resolution feeds
// every path that creates or rolls a member (founder, joiner, restorer,
// successor, rollback), so they cannot disagree. A legacy quorum adopts by
// setting any spec.tuning field; a quorum without a stamp yet resolves
// like the stamp it is about to get, and only a never-projected quorum
// resolves to a configuration.
func effectiveTargetOf(q *etcdclusterv1alpha1.EtcdCluster) (*memberv1alpha1.MemberEffectiveConfig, error) {
	if !tuningSpecAdopted(q) {
		return nil, nil
	}
	return tuning.Resolve(q.Spec.Tuning)
}

// tuningSpecAdopted reports whether the quorum's members are projected
// with an effective configuration: the user set a WORKLOAD tuning field
// (explicit adoption — maintenance alone adopts nothing, its election is
// separate), the durable adoption stamp says Baseline, or an enrollment
// this operator began — a configuration it recorded as applied, or the
// pinned enrollment of a first adopted roll that has not completed yet
// (#15 RC). Both pins are durable, so clearing the workload fields —
// partway through an enrollment included — resolves the workload baseline
// instead of reverting the members to the legacy render: the nil
// fast-path and a policy removal never undo requirements voters already
// run. A stamped Legacy quorum with an empty spec and neither pin keeps
// its legacy render.
func tuningSpecAdopted(q *etcdclusterv1alpha1.EtcdCluster) bool {
	if q.Spec.Tuning.WorkloadConfigured() {
		return true
	}
	switch q.Status.Tuning.Adoption {
	case etcdclusterv1alpha1.TuningAdoptionBaseline:
		return true
	case etcdclusterv1alpha1.TuningAdoptionLegacy:
		// A legacy quorum that enrolled keeps the adoption even after the
		// workload fields are cleared: the applied configuration proves a
		// completed enrollment, and the pinned enrollment proves one that
		// has only begun — its first member under the adopted policy is
		// already dispatched.
		return q.Status.Tuning.AppliedConfig.Configured() || tuningEnrollmentPinned(q)
	}
	// No stamp yet: the pass that stamps decides; until then only a
	// never-projected quorum resolves a configuration, conservatively.
	return quorumNeverProjected(q)
}

// tuningEnrollmentPinned reports the durable record that a legacy quorum's
// workload enrollment began (#15 RC): its first member under the adopted
// policy was dispatched. The pin closes the window between the user
// adopting spec.tuning and the applied configuration recording the
// finished roll.
func tuningEnrollmentPinned(q *etcdclusterv1alpha1.EtcdCluster) bool {
	return q.Status.Tuning.Enrollment == etcdclusterv1alpha1.TuningEnrollmentPinned
}

// pinTuningEnrollment records, durably and exactly once, that a legacy
// quorum's workload enrollment began (#15 RC): the member this pass is
// about to create under the adopted policy is the first voter change of
// the enrollment, so the pin goes on BEFORE it — a spec that clears
// partway through the enrollment then keeps resolving the workload
// baseline instead of falling back to the legacy nil fast-path. A
// baseline-stamped quorum needs no pin: its adoption stamp already
// resolves the workload. Idempotent: a quorum that carries the pin, or
// that is not legacy, is left alone and writes nothing.
func (r *EtcdClusterReconciler) pinTuningEnrollment(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) error {
	if tuningEnrollmentPinned(q) || q.Status.Tuning.Adoption != etcdclusterv1alpha1.TuningAdoptionLegacy {
		return nil
	}
	q.Status.Tuning.Enrollment = etcdclusterv1alpha1.TuningEnrollmentPinned
	if err := r.persistStatus(ctx, q); err != nil {
		return fmt.Errorf("pinning the tuning enrollment of %s/%s: %w", q.Namespace, q.Name, err)
	}
	r.record(q, "Normal", "TuningEnrolled",
		fmt.Sprintf("The workload enrollment of %s/%s began; clearing spec.tuning now resolves the workload baseline, never the legacy render", q.Namespace, q.Name))
	return nil
}

// tlsFloor is the strongest TLS policy the quorum already runs (#15 RC):
// the highest minimum version and the intersection of every explicit
// cipher-suite allowlist the applied configuration and the live settled
// members require. A target weaker than this floor is never rolled —
// recovery, retargeting and partial-roll convergence all halt with a
// human-readable refusal instead.
//
// The suite semantics are subset semantics (#15 RC): a target whose list
// carries a suite outside the required intersection is BROADER than the
// policy the quorum runs — it would admit ciphers a member already
// forbids — and a target carrying none of them has an empty intersection
// with it. A target with a minimum of TLS 1.3 is valid whatever the floor
// requires: TLS 1.3 suites are governed by the protocol, so an explicit
// TLS 1.2 list carries over to a TLS 1.3/no-list target cleanly, while the
// reverse direction is a minimum-version lowering.
type tlsFloor struct {
	MinVersion           string
	CipherSuitesRequired bool
	// suites is the intersection of every explicit allowlist merged; nil
	// until the first one arrives.
	suites     []string
	haveSuites bool
}

// merge folds one observed policy into the floor: the highest minimum
// version wins, and every explicit suite list narrows the required
// intersection.
func (f *tlsFloor) merge(minVersion string, suites []string) {
	if tlsVersionRank(minVersion) > tlsVersionRank(f.MinVersion) {
		f.MinVersion = minVersion
	}
	if len(suites) == 0 {
		return
	}
	f.CipherSuitesRequired = true
	if !f.haveSuites {
		f.suites = slices.Clone(suites)
		f.haveSuites = true
		return
	}
	kept := f.suites[:0]
	for _, s := range f.suites {
		if slices.Contains(suites, s) {
			kept = append(kept, s)
		}
	}
	f.suites = kept
}

// inconsistent reports a floor whose required suite intersection is empty
// (#15 RC): members run disjoint explicit allowlists, so no single target
// — never broader than one and never narrower than the other — can exist.
// The only resolution is human: align the policy.
func (f tlsFloor) inconsistent() bool {
	return f.CipherSuitesRequired && f.haveSuites && len(f.suites) == 0
}

// loweredBy reports whether the target TLS policy is weaker than the
// floor: a lower minimum version, the removal of a suite requirement some
// member already runs (a TLS 1.2 target without an explicit list falls
// back to the Go runtime's defaults, which is broader than a required
// allowlist), or an explicit list broader than the required intersection.
// A floor that carries no explicit allowlist is UNRESTRICTED by an
// explicit list, not running the empty permissible set (#15 RC): a target
// that adds a first validated explicit list NARROWS the policy — the
// baseline→Act-B move — and is permitted; only a floor some member's
// explicit list built can reject a broader or removed one.
func (f tlsFloor) loweredBy(target *memberv1alpha1.MemberEffectiveConfig) bool {
	if target == nil {
		return false
	}
	if tlsVersionRank(target.TLSMinVersion) < tlsVersionRank(f.MinVersion) {
		return true
	}
	if tlsVersionRank(target.TLSMinVersion) >= tlsVersionRank(effectiveconfig.TLSMinVersion13) {
		// TLS 1.3 governs its own suites: an explicit TLS 1.2 allowlist the
		// floor requires carries over to a TLS 1.3 minimum cleanly (#15 RC).
		return false
	}
	if !f.haveSuites {
		return false // nothing requires an explicit allowlist: one can be added
	}
	if len(target.TLSCipherSuites) == 0 {
		return true // removing an explicit requirement some member already runs
	}
	for _, s := range target.TLSCipherSuites {
		if !slices.Contains(f.suites, s) {
			return true // broader than the required allowlist
		}
	}
	return false
}

// tlsVersionRank orders the supported TLS minimum versions; an unknown
// version (a legacy member carries none) ranks lowest and never raises
// the floor.
func tlsVersionRank(v string) int {
	switch v {
	case effectiveconfig.TLSMinVersion13:
		return 2
	case effectiveconfig.TLSMinVersion12:
		return 1
	}
	return 0
}

// liveTuningFloor reads every settled member and returns the strongest
// tuning the quorum already runs (#15 RC): the highest backend quota and
// the tightest TLS policy, aggregated over the applied configuration and
// the live members' own configurations. A member without an effective
// configuration runs the legacy binary default quota. The floor is what a
// reduction and a TLS lowering are checked against, so a partially
// rolled member's already-effective settings are never silently undone —
// not by a retarget, not by a recovery, not by a spec revert.
func (r *EtcdClusterReconciler) liveTuningFloor(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement) (quotaBytes int64, floor tlsFloor, err error) {

	quotaBytes = tuning.QuotaBytesOf(q.Status.Tuning.AppliedConfig)
	if q.Status.Tuning.AppliedConfig.Configured() {
		floor.merge(q.Status.Tuning.AppliedConfig.TLSMinVersion, q.Status.Tuning.AppliedConfig.TLSCipherSuites)
	}
	ns := r.fleetNamespace(ctx, q)
	for _, p := range settledPlacements(placements) {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return quotaBytes, floor, err
		}
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: ns, Name: p.Member}, &qm); err != nil {
			if apierrors.IsNotFound(err) {
				continue // not projected: nothing it runs counts
			}
			return quotaBytes, floor, fmt.Errorf("reading Member %s for the tuning floor: %w", p.Member, err)
		}
		if qm.Spec.EffectiveConfig == nil {
			quotaBytes = max(quotaBytes, tuning.LegacyQuotaBytes)
			continue
		}
		quotaBytes = max(quotaBytes, qm.Spec.EffectiveConfig.BackendQuotaBytes)
		floor.merge(qm.Spec.EffectiveConfig.TLSMinVersion, qm.Spec.EffectiveConfig.TLSCipherSuites)
	}
	return quotaBytes, floor, nil
}

// guardTuningRoll blocks a roll whose target effective configuration
// violates a safety rule (#15), before any member is disturbed:
//
//   - a quota reduction — including removing an override whose baseline
//     would be lower — is rejected against the strongest quota the
//     quorum runs: the APPLIED one and every live member's own, so a
//     partially rolled member's higher quota is never silently undone;
//   - a TLS lowering — a lower minimum version, the removal of an
//     explicit cipher-suite requirement, or an explicit allowlist broader
//     than the required intersection — is rejected the same way, and a
//     floor of disjoint required allowlists freezes the roll for human
//     remediation (#15 RC);
//   - a quota raise is a PER-VOTER requirement (#15 RC): every member
//     whose own quota the target exceeds — not only when the target
//     exceeds the quorum's strongest quota — must hold a bound data claim
//     the member itself owns of at least twice the target, so a
//     lower-quota voter with an undersized claim blocks the roll before
//     any member is disturbed. A hostPath member has no claim to read,
//     keeps its lab use and is never reported as verified;
//   - the target priority class must exist on every plane hosting a
//     member, on EVERY due roll — an image-only roll too, and one whose
//     class name did not change — so a class deleted after the last roll
//     never takes a voter down.
//
// A pass with nothing due — no roll, no configuration distance — passes
// without extra plane reads. blocked carries the refusal; the caller
// reports it and requeues, touching no member.
func (r *EtcdClusterReconciler) guardTuningRoll(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, target *memberv1alpha1.MemberEffectiveConfig,
	rollDue bool) (blocked bool, err error) {

	if target == nil {
		return false, nil // a legacy quorum's roll carries no configuration to guard
	}
	applied := q.Status.Tuning.AppliedConfig
	if !rollDue && tuning.Equal(applied, tuning.AppliedOf(target)) {
		return false, nil // nothing is in flight and nothing differs: nothing to guard
	}

	quotaFloor, tlsFl, err := r.liveTuningFloor(ctx, q, placements)
	if err != nil {
		return false, err
	}
	if target.BackendQuotaBytes < quotaFloor {
		msg := fmt.Sprintf(
			"the target backend quota %d bytes is below the %d bytes the quorum's members run; a quota reduction — including removing an override whose baseline would be lower, or a revert under a partially rolled member's higher quota — is rejected",
			target.BackendQuotaBytes, quotaFloor)
		r.record(q, "Warning", reasonQuotaReductionRejected, msg)
		setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, reasonQuotaReductionRejected, msg)
		return true, nil
	}
	if tlsFl.inconsistent() {
		msg := "the explicit cipher-suite allowlists the quorum's members run are disjoint: no target can be at once no broader than one and no broader than the other; align the members' TLS policies before any roll runs"
		r.record(q, "Warning", reasonTLSRequirementConflict, msg)
		setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, reasonTLSRequirementConflict, msg)
		return true, nil
	}
	if tlsFl.loweredBy(target) {
		msg := fmt.Sprintf(
			"the target TLS policy (minimum %s, explicit suites %q) would lower protections the quorum already runs (minimum %s, required suites %q); a TLS lowering is rejected — raise the policy or keep it",
			target.TLSMinVersion, target.TLSCipherSuites, tlsFl.MinVersion, tlsFl.suites)
		r.record(q, "Warning", reasonTLSDowngradeRejected, msg)
		setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, reasonTLSDowngradeRejected, msg)
		return true, nil
	}
	if blocked, err := r.verifyVoterCapacity(ctx, q, placements, nil, target); blocked || err != nil {
		return blocked, err
	}

	if target.PriorityClassName != "" {
		for _, p := range settledPlacements(placements) {
			remote, err := r.dataplaneClient(ctx, p.DataPlane)
			if err != nil {
				return false, err
			}
			var class schedulingv1.PriorityClass
			err = remote.Get(ctx, client.ObjectKey{Name: target.PriorityClassName}, &class)
			if apierrors.IsNotFound(err) {
				msg := fmt.Sprintf(
					"Dataplane %s, hosting member %s, does not carry the priority class %s; install the class before the roll so a missing class never takes a voter down",
					p.DataPlane, p.Member, target.PriorityClassName)
				r.record(q, "Warning", reasonPriorityClassMissing, msg)
				setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, reasonPriorityClassMissing, msg)
				return true, nil
			}
			if err != nil {
				return false, fmt.Errorf("reading the priority class %s on Dataplane %s: %w",
					target.PriorityClassName, p.DataPlane, err)
			}
		}
	}
	return false, nil
}

// verifyVoterCapacity checks, PER VOTER, that the quota raise the target
// asks of it can be served by the data volume it mounts (#15 RC): a member
// whose own quota the target exceeds must hold a bound data claim — the
// claim the member itself owns, never an orphan of the same name — of at
// least twice the target quota. The check is per voter, not against the
// quorum's strongest quota: a quorum holding one high-quota voter and one
// lower-quota voter with an undersized claim is blocked before the roll
// starts, even though the target does not exceed the maximum observed
// quota. Members already running the target quota are asked nothing —
// their existing exposure does not change. A member not projected yet has
// nothing to verify: the projection sizes its fresh claim to the target
// before it is created, and a claim whose template limit undercuts the
// request blocks the projection in advance (sizeDataClaim). A hostPath
// member has no claim to read at all: its existing lab use is permitted
// and its capacity is never reported as verified. admitting carries the
// placements about to join — a scale's learner admits only under a target
// every retained claim can serve. blocked carries the refusal.
func (r *EtcdClusterReconciler) verifyVoterCapacity(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements, admitting []memberPlacement, target *memberv1alpha1.MemberEffectiveConfig) (bool, error) {

	if target == nil {
		return false, nil // a legacy quorum's members carry no quota to raise
	}
	ns := r.fleetNamespace(ctx, q)
	need := resource.NewQuantity(2*target.BackendQuotaBytes, resource.BinarySI)
	check := func(p memberPlacement) (bool, error) {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return false, err
		}
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: ns, Name: p.Member}, &qm); err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil // not projected: the fresh claim is sized at projection
			}
			return false, fmt.Errorf("reading Member %s for its data capacity: %w", p.Member, err)
		}
		if len(qm.Spec.VolumeClaimTemplates) == 0 {
			// A hostPath member: no claim exists, its lab use is permitted,
			// and its capacity is never reported as verified (#15 RC). The
			// member's own spec decides this — never the existence of a
			// same-named claim — so a stray claim cannot pass a hostPath
			// member off as capacity-proven.
			return false, nil
		}
		if qm.Spec.EffectiveConfig != nil && qm.Spec.EffectiveConfig.BackendQuotaBytes >= target.BackendQuotaBytes {
			return false, nil // the target asks this voter no raise
		}
		var claim corev1.PersistentVolumeClaim
		if err := remote.Get(ctx, client.ObjectKey{Namespace: ns, Name: p.Member + "-data"}, &claim); err != nil {
			if apierrors.IsNotFound(err) {
				r.refuseCapacity(ctx, q, fmt.Sprintf(
					"the data volume of member %s cannot prove room for a %d byte backend quota (twice it, %s): no bound data claim the member itself owns is readable",
					p.Member, target.BackendQuotaBytes, need.String()), reasonCapacityUnverified)
				return true, nil
			}
			return false, fmt.Errorf("reading the data claim of member %s: %w", p.Member, err)
		}
		if claim.Status.Phase != corev1.ClaimBound || !metav1.IsControlledBy(&claim, &qm) {
			// The claim exists but is not the member's: an orphan of the
			// same name, or a predecessor's retained claim whose adoption
			// has not landed. Its capacity is not this member's proof.
			r.refuseCapacity(ctx, q, fmt.Sprintf(
				"the data volume of member %s cannot prove room for a %d byte backend quota (twice it, %s): no bound data claim the member itself owns is readable",
				p.Member, target.BackendQuotaBytes, need.String()), reasonCapacityUnverified)
			return true, nil
		}
		capacity, ok := claim.Status.Capacity[corev1.ResourceStorage]
		if !ok || capacity.IsZero() {
			r.refuseCapacity(ctx, q, fmt.Sprintf(
				"the data volume of member %s cannot prove room for a %d byte backend quota (twice it, %s): its bound data claim reports no capacity",
				p.Member, target.BackendQuotaBytes, need.String()), reasonCapacityUnverified)
			return true, nil
		}
		if capacity.Cmp(*need) < 0 {
			r.refuseCapacity(ctx, q, fmt.Sprintf(
				"the bound data claim of member %s holds %s, less than twice the target backend quota (%s); raise the claim or lower the quota",
				p.Member, capacity.String(), need.String()), reasonInsufficientCapacity)
			return true, nil
		}
		return false, nil
	}
	for _, p := range settledPlacements(placements) {
		if blocked, err := check(p); blocked || err != nil {
			return blocked, err
		}
	}
	for _, p := range admitting {
		if blocked, err := check(p); blocked || err != nil {
			return blocked, err
		}
	}
	return false, nil
}

// refuseCapacity reports one voter's capacity refusal (#15 RC): the member
// the target asks a quota raise of cannot prove a bound data claim of
// twice the target, or the claim it holds is smaller — the message names
// the member. Nothing is disturbed; the spec edit cannot be satisfied until
// the claim or the quota changes.
func (r *EtcdClusterReconciler) refuseCapacity(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	msg, reason string) {

	r.record(q, "Warning", reason, msg)
	setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, reason, msg)
}

// guardTuningAdmission blocks MEMBERSHIP work — a learner about to be
// added or promoted — when the resolved target violates a safety rule
// (#15 RC), before any new voter is admitted: an illegal quota reduction
// or TLS lowering is refused exactly like a roll's, the per-voter
// capacity the target's quota raise needs must be provable on every
// retained and prospective claim — the admitting voter's included —
// before the learner is registered, and the target priority class must
// exist on the plane about to host the new voter. blocked carries the
// refusal; the caller reports it and requeues.
func (r *EtcdClusterReconciler) guardTuningAdmission(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, target *memberv1alpha1.MemberEffectiveConfig,
	admitting []memberPlacement) (blocked bool, err error) {

	if target == nil || len(admitting) == 0 {
		return false, nil
	}
	quotaFloor, tlsFl, err := r.liveTuningFloor(ctx, q, placements)
	if err != nil {
		return false, err
	}
	if target.BackendQuotaBytes < quotaFloor {
		msg := fmt.Sprintf(
			"the target backend quota %d bytes is below the %d bytes the quorum's members run; a new voter is not admitted under a quota reduction",
			target.BackendQuotaBytes, quotaFloor)
		r.record(q, "Warning", reasonQuotaReductionRejected, msg)
		setCondition(ctx, r, q, conditionScaling, metav1.ConditionFalse, reasonQuotaReductionRejected, msg)
		return true, nil
	}
	if tlsFl.inconsistent() {
		msg := "the explicit cipher-suite allowlists the quorum's members run are disjoint: no target can be at once no broader than one and no broader than the other; align the members' TLS policies before a new voter is admitted"
		r.record(q, "Warning", reasonTLSRequirementConflict, msg)
		setCondition(ctx, r, q, conditionScaling, metav1.ConditionFalse, reasonTLSRequirementConflict, msg)
		return true, nil
	}
	if tlsFl.loweredBy(target) {
		msg := fmt.Sprintf(
			"the target TLS policy (minimum %s) would lower protections the quorum already runs (minimum %s); a new voter is not admitted under a TLS lowering",
			target.TLSMinVersion, tlsFl.MinVersion)
		r.record(q, "Warning", reasonTLSDowngradeRejected, msg)
		setCondition(ctx, r, q, conditionScaling, metav1.ConditionFalse, reasonTLSDowngradeRejected, msg)
		return true, nil
	}
	// A scale plus a raise (#15 RC): every retained claim the raise will
	// roll — the existing voters' — and every prospective one the
	// admitting voter already carries must prove room BEFORE the learner
	// is registered, so a spec edit that cannot be satisfied never
	// disturbs the quorum's membership.
	if blocked, err := r.verifyVoterCapacity(ctx, q, placements, admitting, target); blocked || err != nil {
		if blocked {
			// The capacity refusal reported under conditionUpdating by
			// verifyVoterCapacity is restated under Scaling here: the
			// membership phase is what it held.
			if c := meta.FindStatusCondition(q.Status.Conditions, conditionUpdating); c != nil &&
				c.Status == metav1.ConditionFalse {
				setCondition(ctx, r, q, conditionScaling, metav1.ConditionFalse, c.Reason, c.Message)
			}
		}
		return blocked, err
	}
	for _, p := range admitting {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return false, err
		}
		var class schedulingv1.PriorityClass
		err = remote.Get(ctx, client.ObjectKey{Name: target.PriorityClassName}, &class)
		if apierrors.IsNotFound(err) {
			msg := fmt.Sprintf(
				"Dataplane %s, about to host the new voter %s, does not carry the priority class %s; install the class before the member is admitted",
				p.DataPlane, p.Member, target.PriorityClassName)
			r.record(q, "Warning", reasonPriorityClassMissing, msg)
			setCondition(ctx, r, q, conditionScaling, metav1.ConditionFalse, reasonPriorityClassMissing, msg)
			return true, nil
		}
		if err != nil {
			return false, fmt.Errorf("reading the priority class %s on Dataplane %s: %w",
				target.PriorityClassName, p.DataPlane, err)
		}
	}
	return false, nil
}
