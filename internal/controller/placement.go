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
	"strings"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
)

// The placement selector (#42, ND3'/ND8/ND9/ND10). Placement is the
// control operator's decision, reported in status.placement.target and
// never written into the spec. The selector's contract:
//
//   - Stability is absolute. A settled quorum's target equals its
//     current, and a version update never changes placement (the
//     replacement mechanic rolls members on their own planes). Selection
//     runs only on a gap — a current plane that is deleting, not Ready,
//     or missing — or on growth (spec.members rose), and then exactly
//     one plane is admitted per pass. A plane is never selected merely
//     because it is free.
//   - Dataplanes are shared hosting (ND10): a plane carries members of
//     many quorums. The selector never reads another EtcdCluster, never
//     excludes a plane because another quorum uses it, and imposes no
//     per-plane member cap — density is the plane's scheduling problem.
//     Its only per-quorum constraints: distinct planes, distinct zones
//     under clusterZone, the plane Ready and not deleting, and never the
//     plane being retired.
//   - A gapped plane that cannot be replaced stays in target: its member
//     keeps serving until a replacement exists. A healthy quorum is
//     never shrunk on a guess (ND9 — the refusal is about planes, and
//     the finalizer stays held).

// maxMemberNameLength bounds <quorum>-<plane>-<suffix>, which names the
// member, its Certificate and its projected Member: an etcd member name
// and a DNS label.
const maxMemberNameLength = 63

// The two member-name suffixes (ND11): a member's name is not its plane —
// the suffix alternates so a successor can coexist with the member it
// replaces on the same plane. Only two exist per (quorum, plane); a third
// is refused.
const (
	memberSuffixA = "-a"
	memberSuffixB = "-b"
)

// Reasons a placement cannot be completed (the PlacementBlocked report
// and the Dataplane's EvacuationBlocked condition).
const (
	reasonNoSpare               = "NoSpareDataplane"
	reasonNoZoneCompatibleSpare = "NoZoneCompatibleSpare"
)

// placementError reports that the quorum's placement cannot be
// completed: fewer eligible distinct planes than members, or no plane
// that can host the replacement of a gap. It carries one reason per
// candidate so the refusal names what each plane was rejected for.
type placementError struct {
	cluster string
	need    int
	reasons []string
}

func (e *placementError) Error() string {
	return fmt.Sprintf("cannot complete the placement of %s: %d member(s) cannot be placed: %s",
		e.cluster, e.need, strings.Join(e.reasons, "; "))
}

// memberNameFor mints the name of a new member of quorum on plane:
// <quorum>-<plane> with the -a suffix, or -b when -a is already taken by
// a live member of the quorum on that plane. The alternation flips back
// to -a once -a is gone. A third name is refused — only two suffixes
// exist — and the name must fit an etcd member name and a DNS label.
func memberNameFor(quorum, plane string, existing []string) (string, error) {
	base := quorum + "-" + plane
	if len(base)+len(memberSuffixA) > maxMemberNameLength {
		return "", fmt.Errorf("member name %s%s would be %d characters; at most %d",
			base, memberSuffixA, len(base)+len(memberSuffixA), maxMemberNameLength)
	}
	for _, suffix := range []string{memberSuffixA, memberSuffixB} {
		name := base + suffix
		if !slices.Contains(existing, name) {
			return name, nil
		}
	}
	return "", fmt.Errorf("plane %s already hosts the two member names of quorum %s (%s%s, %s%s); a third is refused",
		plane, quorum, base, memberSuffixA, base, memberSuffixB)
}

// placementChoice is pickReplacement's verdict: the admitted plane and
// its zone, or why none was.
type placementChoice struct {
	// name is the admitted plane; empty when none qualifies.
	name string
	// zone is the zone chosen for the member under clusterZone; empty
	// under cluster.
	zone string
	// reason distinguishes the empty outcomes: reasonNoSpare (no ready
	// plane exists at all) and reasonNoZoneCompatibleSpare (ready planes
	// exist but none can host the member in a free zone).
	reason string
	// detail explains a zone-blocked outcome: the zones the quorum's
	// surviving members hold and what each rejected plane offers.
	detail string
}

// pickReplacement chooses the Dataplane to admit for a quorum leaving
// `retiring` ("" on growth): ready, not itself being deleted, and not
// already hosting a member of the quorum — the union of the planes in
// status.placement.current and target, so an in-flight admission is
// never duplicated. Ties break on name so the choice is deterministic.
// Other quorums' placements are deliberately not read (ND10): a plane
// hosting another quorum's members is a candidate like any other.
//
// Under failureDomain clusterZone the plane must also be able to place
// the member in a zone no surviving member holds (#8, ADR-0036, strict).
// The retiring member's own zone counts as free — it leaves when the
// replacement is done. A plane without reconciled zones is not admitted,
// and neither is any plane while a surviving member's zone is unobserved:
// the policy cannot be verified, and blocking is safe, guessing is not.
func pickReplacement(dps []etcdclusterv1alpha1.Dataplane, q *etcdclusterv1alpha1.EtcdCluster, retiring string) placementChoice {
	held := placementPlanes(q)
	var ready []*etcdclusterv1alpha1.Dataplane
	for i := range dps {
		d := &dps[i]
		if d.Name == retiring || held[d.Name] || !d.DeletionTimestamp.IsZero() || !dataplaneReady(d) {
			continue
		}
		ready = append(ready, d)
	}
	if len(ready) == 0 {
		return placementChoice{reason: reasonNoSpare}
	}
	slices.SortFunc(ready, func(a, b *etcdclusterv1alpha1.Dataplane) int { return strings.Compare(a.Name, b.Name) })
	if q.Spec.FailureDomainPolicy() != etcdclusterv1alpha1.FailureDomainClusterZone {
		return placementChoice{name: ready[0].Name}
	}

	occupied := map[string]bool{}
	var unobserved []string
	for _, pm := range q.Status.Placement.Current {
		if pm.Name == retiring {
			continue // the retiring member's zone counts free
		}
		if pm.Zone == "" {
			unobserved = append(unobserved, pm.Member)
			continue
		}
		occupied[pm.Zone] = true
	}
	if len(unobserved) > 0 {
		return placementChoice{reason: reasonNoZoneCompatibleSpare,
			detail: fmt.Sprintf("the zone of surviving member(s) %s has not been observed, so a plane's zone cannot be checked",
				strings.Join(unobserved, ", "))}
	}
	var rejected []string
	for _, d := range ready {
		offered := zoneNames(d.Status.Zones)
		for _, z := range offered {
			if !occupied[z] {
				return placementChoice{name: d.Name, zone: z}
			}
		}
		if len(offered) == 0 {
			rejected = append(rejected, d.Name+" (no reconciled zones)")
		} else {
			rejected = append(rejected, fmt.Sprintf("%s (%s)", d.Name, strings.Join(offered, ",")))
		}
	}
	return placementChoice{reason: reasonNoZoneCompatibleSpare,
		detail: fmt.Sprintf("the quorum's other members occupy zones [%s]; rejected planes: %s",
			strings.Join(sortedKeys(occupied), " "), strings.Join(rejected, ", "))}
}

// selectTarget computes the quorum's target placement from its observed
// current placement and the live Dataplane list. Pure, so the selector's
// decisions are testable without a cluster; selectPlacement publishes
// what it returns. note describes the change ("" when the target stands).
// err is a *placementError when the set cannot be completed; the target
// returned alongside it keeps every unreplaced plane, so a settled
// quorum keeps serving on it while the refusal is reported.
func selectTarget(q *etcdclusterv1alpha1.EtcdCluster, dps []etcdclusterv1alpha1.Dataplane) (
	[]etcdclusterv1alpha1.PlacementMember, string, error) {

	current := q.Status.Placement.Current
	target := q.Status.Placement.Target
	want := int(q.Spec.Members)

	// A fresh quorum selects its founding set at once: the members must
	// exist together before the quorum can bootstrap.
	if len(current) == 0 && len(target) == 0 {
		return initialTarget(q, dps, want)
	}

	// Current planes split into the healthy ones — kept as they are, in
	// current order — and gaps: planes that are deleting, not Ready or
	// missing. A gap is the only reason a settled plane leaves target.
	var kept, gapped []etcdclusterv1alpha1.PlacementMember
	for _, c := range current {
		if planeGapped(dps, c.Name) {
			gapped = append(gapped, c)
		} else {
			kept = append(kept, c)
		}
	}

	// In-flight admissions: target planes the members have not reached
	// yet. At most one plane is admitted per pass, so their presence
	// holds the next admission.
	currentPlanes := placementPlaneSet(current)
	var inflight []etcdclusterv1alpha1.PlacementMember
	for _, t := range target {
		if !currentPlanes[t.Name] {
			inflight = append(inflight, t)
		}
	}

	result := append([]etcdclusterv1alpha1.PlacementMember{}, kept...)
	result = append(result, inflight...)

	// Shrink (spec.members fell): keep the first want entries — current
	// planes win over in-flight ones — and let the dropped planes' members
	// retire through the membership engine.
	if len(result) > want {
		result = result[:want]
	}

	// The first in-flight admission (in admission order) stands for the
	// first gap: that plane's replacement is underway, so the gap leaves
	// target. Any further gap still needs its own replacement.
	remaining := gapped
	if len(inflight) > 0 && len(remaining) > 0 {
		remaining = remaining[1:]
	}

	note := ""
	if len(result) < want && len(inflight) == 0 {
		// One plane short and none in flight: growth or a replacement —
		// admit exactly one plane this pass.
		retiring := ""
		if len(gapped) > 0 {
			retiring = gapped[0].Name
		}
		if retiring != "" && planeDeleting(dps, retiring) && notEvacuable(q) != "" {
			// A Dataplane deletion is an evacuation, and an evacuation
			// only runs from a healthy settled quorum: hold the
			// admission this pass and keep the member where it serves.
			note = fmt.Sprintf("holding the replacement of %s: %s", retiring, notEvacuable(q))
		} else {
			choice := pickReplacement(dps, q, retiring)
			if choice.name != "" {
				member, err := memberNameFor(q.Name, choice.name, memberNamesOn(q, choice.name))
				if err != nil {
					return keepGaps(result, remaining, want), note, &placementError{cluster: q.Name, need: 1, reasons: []string{err.Error()}}
				}
				result = append(result, etcdclusterv1alpha1.PlacementMember{
					Name: choice.name, Member: member, Zone: choice.zone,
				})
				if retiring != "" {
					note = fmt.Sprintf("admitted %s to replace %s", choice.name, retiring)
				} else {
					note = fmt.Sprintf("admitted %s growing to %d members", choice.name, want)
				}
			} else {
				why := choice.detail
				if why == "" {
					why = "no ready Dataplane that is not deleting and not already hosting a member of the quorum"
				}
				return keepGaps(result, remaining, want), note, &placementError{cluster: q.Name, need: 1, reasons: []string{why}}
			}
		}
	}
	return keepGaps(result, remaining, want), note, nil
}

// keepGaps appends the unreplaced gaps to the target, up to spec.members:
// a gap the quorum could not replace keeps its member in target — a
// healthy quorum is never shrunk on a guess — while a shrink in progress
// is never undone by one.
func keepGaps(result []etcdclusterv1alpha1.PlacementMember, remaining []etcdclusterv1alpha1.PlacementMember,
	want int) []etcdclusterv1alpha1.PlacementMember {

	for _, g := range remaining {
		if len(result) >= want {
			break
		}
		result = append(result, g)
	}
	return result
}

// initialTarget selects the founding set of a fresh quorum: the first
// `want` eligible planes in name order — Dataplanes are shared hosting,
// so every quorum landing on the same first planes is the supported
// posture (ND10) — each minting a fresh member name and, under
// clusterZone, a distinct zone of its plane (zero-node zones eligible).
func initialTarget(q *etcdclusterv1alpha1.EtcdCluster, dps []etcdclusterv1alpha1.Dataplane,
	want int) ([]etcdclusterv1alpha1.PlacementMember, string, error) {

	clusterZone := q.Spec.FailureDomainPolicy() == etcdclusterv1alpha1.FailureDomainClusterZone
	candidates := make([]*etcdclusterv1alpha1.Dataplane, 0, len(dps))
	for i := range dps {
		d := &dps[i]
		if d.DeletionTimestamp.IsZero() && dataplaneReady(d) {
			candidates = append(candidates, d)
		}
	}
	slices.SortFunc(candidates, func(a, b *etcdclusterv1alpha1.Dataplane) int { return strings.Compare(a.Name, b.Name) })

	occupied := map[string]bool{}
	target := make([]etcdclusterv1alpha1.PlacementMember, 0, want)
	var reasons []string
	for _, d := range candidates {
		if len(target) == want {
			break
		}
		zone := ""
		if clusterZone {
			z, err := chooseZone(d.Name, d.Status.Zones, occupied)
			if err != nil {
				reasons = append(reasons, err.Error())
				continue
			}
			zone = z
		}
		member, err := memberNameFor(q.Name, d.Name, memberNamesOn(q, d.Name))
		if err != nil {
			reasons = append(reasons, err.Error())
			continue
		}
		if zone != "" {
			occupied[zone] = true
		}
		target = append(target, etcdclusterv1alpha1.PlacementMember{Name: d.Name, Member: member, Zone: zone})
	}
	if len(target) < want {
		if len(reasons) == 0 {
			reasons = append(reasons, fmt.Sprintf(
				"only %d eligible Dataplane(s) exist (ready, not deleting); create more Dataplanes to host the quorum", len(target)))
		}
		return nil, "", &placementError{cluster: q.Name, need: want, reasons: reasons}
	}
	names := make([]string, 0, len(target))
	for _, t := range target {
		names = append(names, t.Name)
	}
	return target, fmt.Sprintf("selected the founding planes %s", strings.Join(names, ", ")), nil
}

// selectPlacement computes and publishes the quorum's target placement:
// the target is written to status.placement.target before anything acts
// on it, on every pass where it differs from the settled set.
func (r *EtcdClusterReconciler) selectPlacement(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster) ([]etcdclusterv1alpha1.PlacementMember, string, error) {

	var dps etcdclusterv1alpha1.DataplaneList
	if err := r.List(ctx, &dps); err != nil {
		return nil, "", fmt.Errorf("listing Dataplanes: %w", err)
	}
	target, note, err := selectTarget(q, dps.Items)
	if err != nil {
		return target, note, err
	}
	if equality.Semantic.DeepEqual(q.Status.Placement.Target, target) {
		return target, note, nil
	}
	q.Status.Placement.Target = target
	if err := r.persistStatus(ctx, q); err != nil {
		return nil, "", fmt.Errorf("publishing status.placement.target: %w", err)
	}
	if note != "" {
		r.record(q, "Normal", "PlacementSelected", note)
	}
	return target, note, nil
}

// placementPlanes returns the set of planes hosting a member of the
// quorum: every plane in status.placement.current or target.
func placementPlanes(q *etcdclusterv1alpha1.EtcdCluster) map[string]bool {
	set := placementPlaneSet(q.Status.Placement.Current)
	for _, t := range q.Status.Placement.Target {
		set[t.Name] = true
	}
	return set
}

func placementPlaneSet(entries []etcdclusterv1alpha1.PlacementMember) map[string]bool {
	set := make(map[string]bool, len(entries))
	for _, pm := range entries {
		set[pm.Name] = true
	}
	return set
}

// memberNamesOn returns the member names the quorum currently has on a
// plane: current and target placements, the live members the selector
// sees. Remembered history (KnownMembers) is deliberately NOT consulted:
// it is append-only attribution for cleanup (ADR-0019) and never forgets,
// while ND11's alternation must flip back to -a once -a is gone — a
// plane that has hosted both suffixes stays placeable for the quorum. A
// retired Member still being cleaned up on the plane is a transient the
// projection requeue absorbs (the join-time wipe clears the earlier
// incarnation's data directory).
func memberNamesOn(q *etcdclusterv1alpha1.EtcdCluster, plane string) []string {
	var names []string
	for _, pm := range q.Status.Placement.Current {
		if pm.Name == plane {
			names = append(names, pm.Member)
		}
	}
	for _, pm := range q.Status.Placement.Target {
		if pm.Name == plane {
			names = append(names, pm.Member)
		}
	}
	return names
}

// dataplaneReady reports whether the Dataplane's Ready condition is True.
func dataplaneReady(d *etcdclusterv1alpha1.Dataplane) bool {
	cond := meta.FindStatusCondition(d.Status.Conditions, etcdclusterv1alpha1.ConditionDataplaneReady)
	return cond != nil && cond.Status == metav1.ConditionTrue
}

// planeGapped reports whether a current plane is a gap: its Dataplane is
// missing, being deleted, or not Ready. A gap — and only a gap — moves a
// settled placement.
func planeGapped(dps []etcdclusterv1alpha1.Dataplane, name string) bool {
	for i := range dps {
		if dps[i].Name != name {
			continue
		}
		return !dps[i].DeletionTimestamp.IsZero() || !dataplaneReady(&dps[i])
	}
	return true // the Dataplane object is gone
}

// planeDeleting reports whether the named Dataplane exists and is being
// deleted (as opposed to missing or not Ready).
func planeDeleting(dps []etcdclusterv1alpha1.Dataplane, name string) bool {
	for i := range dps {
		if dps[i].Name == name {
			return !dps[i].DeletionTimestamp.IsZero()
		}
	}
	return false
}

// planeExists reports whether the named Dataplane object exists at all
// (a missing plane is a gap no client can resolve).
func planeExists(dps []etcdclusterv1alpha1.Dataplane, name string) bool {
	for i := range dps {
		if dps[i].Name == name {
			return true
		}
	}
	return false
}
