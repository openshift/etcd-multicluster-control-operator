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
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
)

// The placement selector (#42, ND3'/ND8/ND9/ND10; load awareness #53,
// ADR-0048). Placement is the control operator's decision, reported in
// status.placement.target and never written into the spec. The
// selector's contract:
//
//   - Stability is absolute. A settled quorum's target equals its
//     current, and a version update never changes placement (the
//     replacement mechanic rolls members on their own planes). Selection
//     runs only on a gap — a current plane that is deleting, not Ready,
//     or missing — or on growth (spec.members rose), and then exactly
//     one plane is admitted per pass. A plane is never selected merely
//     because it is free.
//   - Dataplanes are shared hosting (ND10): a plane carries members of
//     many quorums. Other quorums' placements are read only as load —
//     never as exclusion — and no per-plane member cap is imposed:
//     density is the plane's scheduling problem. Its only per-quorum
//     constraints: distinct planes, distinct zones under clusterZone,
//     the plane Ready and not deleting, and never the plane being
//     retired.
//   - A gapped plane that cannot be replaced stays in target: its member
//     keeps serving until a replacement exists. A healthy quorum is
//     never shrunk on a guess (ND9 — the refusal is about planes, and
//     the finalizer stays held).

// MaxMemberNameLength bounds <quorum>-<plane>-<suffix>, which names the
// member, its Certificate and its projected Member: an etcd member name
// and a DNS label.
const MaxMemberNameLength = 63

// MaxPlaneNameLength bounds Dataplane.metadata.name. It is the worst-case
// plane-name reserve inside MaxMemberNameLength, enforced at admission by
// the Dataplane CRD's root-level CEL rule so the quorum-name bound is exact.
const MaxPlaneNameLength = 16

// MaxQuorumNameLength is the admission bound on EtcdCluster.metadata.name:
// a member name is <quorum>-<plane>-<suffix>, so the quorum name must fit
// the 63-char DNS-label budget with the worst-case plane name and suffix
// reserved. Plane names are bounded at MaxPlaneNameLength by the Dataplane
// CRD's CEL rule, making this bound exact. See ADR-0049.
func MaxQuorumNameLength() int {
	return MaxMemberNameLength - 1 - len(memberSuffixA) - MaxPlaneNameLength
}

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
	if len(base)+len(memberSuffixA) > MaxMemberNameLength {
		return "", fmt.Errorf("member name %s%s would be %d characters; at most %d",
			base, memberSuffixA, len(base)+len(memberSuffixA), MaxMemberNameLength)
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

// placementChoice is the selector's verdict for one admission: the
// admitted (plane, zone) slot and its minted member name, or why none
// was.
type placementChoice struct {
	// name is the admitted plane; empty when none qualifies.
	name string
	// zone is the zone chosen for the member: always set under
	// clusterZone, and under cluster set opportunistically whenever the
	// admitted plane reports zones (#53, ADR-0048) — empty only on a
	// plane that reports none.
	zone string
	// member is the minted name of the admitted member (<quorum>-<plane>
	// with the ND11 suffix); empty when no plane was admitted.
	member string
	// reason distinguishes the empty outcomes: reasonNoSpare (no ready
	// plane exists at all) and reasonNoZoneCompatibleSpare (ready planes
	// exist but none can host the member in a free zone).
	reason string
	// detail explains a blocked outcome: the zones the quorum's surviving
	// members hold and what each rejected plane offers.
	detail string
}

// planeZoneKey identifies one (plane, zone) slot.
type planeZoneKey struct{ plane, zone string }

// fleetLoad is the placement load across the fleet (#53, ADR-0048):
// members per plane, per (plane, zone) and per zone, combining the
// periodic counts every Dataplane reports about itself — every hub's
// members, whoever projected them — with the admissions this hub's
// quorums have not projected yet, so a burst of creations and a foreign
// hub's placements are both reflected without double-counting.
type fleetLoad struct {
	plane     map[string]int32
	planeZone map[planeZoneKey]int32
	zone      map[string]int32
}

// buildFleetLoad folds the Dataplanes' own counts and this hub's local
// placements into one load table. excludeKey (the quorum currently
// selecting) is skipped: its own current and target placements are the
// selector's held planes and occupied zones, and its admissions enter
// the load as each candidate is popped, so the quorum never counts
// itself twice. For every other quorum, a member counts once — by member
// identity, so a settled member present in both current and target is
// not double-counted while a same-plane replacement's retiring member
// and successor (different names) both are, as both Member objects exist
// on the plane during the overlap.
func buildFleetLoad(dps []etcdclusterv1alpha1.Dataplane, clusters []etcdclusterv1alpha1.EtcdCluster,
	excludeKey string) fleetLoad {

	load := fleetLoad{
		plane:     make(map[string]int32),
		planeZone: make(map[planeZoneKey]int32),
		zone:      make(map[string]int32),
	}
	allLocal := make(map[string]int32)           // plane -> members this hub places
	allLocalZone := make(map[planeZoneKey]int32) // (plane, zone) -> members
	unprojected := make(map[string]int32)        // plane -> admissions not yet projected
	unprojectedZone := make(map[planeZoneKey]int32)
	for i := range clusters {
		q := &clusters[i]
		if clusterKey(q) == excludeKey {
			continue
		}
		currentPlanes := make(map[string]bool, len(q.Status.Placement.Current))
		placed := make(map[string]etcdclusterv1alpha1.PlacementMember, len(q.Status.Placement.Target))
		for _, pm := range q.Status.Placement.Current {
			currentPlanes[pm.Name] = true
			placed[pm.Member] = pm
		}
		for _, pm := range q.Status.Placement.Target {
			placed[pm.Member] = pm // the zone being converged on wins
			if !currentPlanes[pm.Name] {
				unprojected[pm.Name]++
				if pm.Zone != "" {
					unprojectedZone[planeZoneKey{pm.Name, pm.Zone}]++
				}
			}
		}
		for _, pm := range placed {
			allLocal[pm.Name]++
			if pm.Zone != "" {
				allLocalZone[planeZoneKey{pm.Name, pm.Zone}]++
			}
		}
	}
	for i := range dps {
		d := &dps[i]
		if !d.DeletionTimestamp.IsZero() || !dataplaneAvailable(d) {
			continue // an unavailable plane keeps no load: it places nothing new
		}
		// The plane's own count is the truth every hub agrees on; the
		// unprojected admissions are what the 30s poll has not seen yet;
		// the local placements are the floor for a plane whose count is
		// stale the other way (members already gone from target).
		load.plane[d.Name] = max(derefInt32(d.Status.Members)+unprojected[d.Name], allLocal[d.Name])
		for _, z := range d.Status.Zones {
			pz := max(derefInt32(z.Members)+unprojectedZone[planeZoneKey{d.Name, z.Name}],
				allLocalZone[planeZoneKey{d.Name, z.Name}])
			load.planeZone[planeZoneKey{d.Name, z.Name}] = pz
			load.zone[z.Name] += pz
		}
	}
	return load
}

// derefInt32 reads a count that is absent while its plane could not be
// read; an absent count places nothing.
func derefInt32(p *int32) int32 {
	if p == nil {
		return 0
	}
	return *p
}

// slotCandidate is one (plane, zone) slot the placement selector can
// admit a member into (#53, ADR-0048). The zone is empty on a plane that
// reports none — unzoned planes stay eligible under the cluster policy,
// with no plane-zone or fleet-zone load of their own.
type slotCandidate struct {
	plane         string
	zone          string
	zoneOverlap   int // 1 when the quorum already holds the zone (cluster policy only)
	planeLoad     int32
	planeZoneLoad int32 // members the slot's plane hosts in the slot's zone
	fleetZoneLoad int32 // members the whole fleet hosts in the slot's zone
}

// candidateOrder compares two candidates best-first: the least zone
// overlap, then the least plane, (plane, zone) and fleet-wide zone load,
// then the plane and zone names. The queue is reverse-sorted on it so
// the best candidate pops from the tail in O(1) (OD-3).
func candidateOrder(a, b slotCandidate) int {
	if c := cmp.Compare(a.zoneOverlap, b.zoneOverlap); c != 0 {
		return c
	}
	if c := cmp.Compare(a.planeLoad, b.planeLoad); c != 0 {
		return c
	}
	if c := cmp.Compare(a.planeZoneLoad, b.planeZoneLoad); c != 0 {
		return c
	}
	if c := cmp.Compare(a.fleetZoneLoad, b.fleetZoneLoad); c != 0 {
		return c
	}
	if c := strings.Compare(a.plane, b.plane); c != 0 {
		return c
	}
	return strings.Compare(a.zone, b.zone)
}

// rejectedPlane records why one plane cannot host the quorum's next
// member: the zones it offered when the policy found none free, the zones
// dropped because the plane reports them Impaired (#59), or a free-text
// reason (a member name that cannot be minted on it).
type rejectedPlane struct {
	plane    string
	zones    []string // free zones offered but all occupied; nil when the plane reports none
	impaired []string // zones dropped because the plane reports them Impaired (#59)
	reason   string   // set for rejections that are not about zones
}

// placementSelector is the one load-aware candidate evaluator behind
// every admission (#53, ADR-0048): founding sets, growth, gap
// replacements and evacuations all pop (plane, zone) slots from the same
// reverse-sorted queue, ordered by candidateOrder, so new, grown and
// gap-replaced members spread evenly across Dataplanes and availability
// zones for 1-member and 3-member quorums alike.
type placementSelector struct {
	quorum      *etcdclusterv1alpha1.EtcdCluster
	dps         []etcdclusterv1alpha1.Dataplane
	clusterZone bool
	load        fleetLoad
	retiring    string
	held        map[string]bool // planes already hosting a member of the quorum
	occupied    map[string]bool // zones the quorum's surviving members hold
	unobserved  []string        // surviving members whose zone is not known
	anyEligible bool            // some plane passed the availability filter
	zoneBlocked bool            // some plane was rejected over zones
	rejected    map[string]rejectedPlane
}

// newPlacementSelector prepares the evaluation for one quorum leaving
// `retiring` ("" on founding and growth). The retiring member's own
// plane and zone count as free — it leaves when the replacement lands.
func newPlacementSelector(q *etcdclusterv1alpha1.EtcdCluster, dps []etcdclusterv1alpha1.Dataplane,
	load fleetLoad, retiring string) *placementSelector {

	s := &placementSelector{
		quorum:      q,
		dps:         dps,
		clusterZone: q.Spec.FailureDomainPolicy() == etcdclusterv1alpha1.FailureDomainClusterZone,
		load:        load,
		retiring:    retiring,
		held:        placementPlanes(q),
		occupied:    map[string]bool{},
		rejected:    map[string]rejectedPlane{},
	}
	delete(s.held, retiring)
	for _, pm := range q.Status.Placement.Current {
		if pm.Name == retiring {
			continue // the retiring member's zone counts free
		}
		if pm.Zone == "" {
			s.unobserved = append(s.unobserved, pm.Member)
			continue
		}
		s.occupied[pm.Zone] = true
	}
	return s
}

// pick admits up to need members, rebuilding and re-sorting the queue
// after each admission so the next member sees the planes, zones and
// load the last one took.
func (s *placementSelector) pick(need int) []placementChoice {
	chosen := make([]placementChoice, 0, need)
	for range need {
		choice, ok := s.pop()
		if !ok {
			break
		}
		chosen = append(chosen, choice)
	}
	return chosen
}

// blocked reports whether the policy cannot be verified at all: under
// clusterZone a surviving member whose zone has not been observed turns
// every zone check into a guess, and blocking is safe, guessing is not.
func (s *placementSelector) blocked() bool {
	return s.clusterZone && len(s.unobserved) > 0
}

// pop builds the candidate queue, reverse-sorts it and pops the best
// candidate from the tail, folding the admission into the held planes,
// occupied zones and load the next pop orders by. A plane whose member
// name cannot be minted is recorded as rejected and the pop continues
// down the queue.
func (s *placementSelector) pop() (placementChoice, bool) {
	queue := s.buildQueue()
	if s.blocked() {
		return placementChoice{}, false
	}
	slices.SortFunc(queue, func(a, b slotCandidate) int { return candidateOrder(b, a) })
	for len(queue) > 0 {
		cand := queue[len(queue)-1]
		queue = queue[:len(queue)-1]
		member, err := memberNameFor(s.quorum.Name, cand.plane, memberNamesOn(s.quorum, cand.plane))
		if err != nil {
			s.reject(rejectedPlane{plane: cand.plane, reason: err.Error()})
			continue
		}
		s.admit(cand)
		return placementChoice{name: cand.plane, zone: cand.zone, member: member}, true
	}
	return placementChoice{}, false
}

// buildQueue enumerates every (plane, zone) slot the quorum's next member
// can take: planes whose Available condition is True (#59: immediate
// operational verdict — a plane whose data-plane operator or webhook is
// down cannot host a new member), not deleting, not the retiring one and
// not already hosting a member of the quorum. A zone the plane reports
// Impaired (#59: a member pod stuck Pending beyond the threshold) is
// never offered, whichever the policy. Under clusterZone a plane without
// reconciled zones is rejected, and so is every zone a surviving member
// holds (strict); under cluster a zoneless plane stays eligible and an
// occupied zone only soft-loses its tie, so a fleet with fewer zones
// than members still places.
func (s *placementSelector) buildQueue() []slotCandidate {
	var queue []slotCandidate
	for i := range s.dps {
		d := &s.dps[i]
		if d.Name == s.retiring || s.held[d.Name] || !d.DeletionTimestamp.IsZero() || !dataplaneAvailable(d) {
			continue
		}
		s.anyEligible = true
		if len(d.Status.Zones) == 0 {
			if s.clusterZone {
				s.reject(rejectedPlane{plane: d.Name})
				continue
			}
			// An unzoned plane carries no plane-zone or fleet-zone load:
			// it must not lose to an empty zone of a zoned plane at equal
			// plane load.
			queue = append(queue, slotCandidate{plane: d.Name, planeLoad: s.load.plane[d.Name]})
			continue
		}
		var usable, impaired []string
		for _, z := range zoneNames(d.Status.Zones) {
			if zoneImpaired(d, z) {
				impaired = append(impaired, z)
				continue // an Impaired zone schedules nothing new (#59)
			}
			usable = append(usable, z)
		}
		if len(usable) == 0 {
			// Every reconciled zone is Impaired: the whole plane is a
			// zone-shaped refusal, whatever the policy (#59).
			s.reject(rejectedPlane{plane: d.Name, impaired: impaired})
			continue
		}
		for _, z := range usable {
			if s.clusterZone && s.occupied[z] {
				continue // a zone a surviving member holds is never reused
			}
			overlap := 0
			if !s.clusterZone && s.occupied[z] {
				overlap = 1 // soft: intra-quorum zone overlap is avoided, not refused
			}
			queue = append(queue, slotCandidate{
				plane: d.Name, zone: z, zoneOverlap: overlap,
				planeLoad:     s.load.plane[d.Name],
				planeZoneLoad: s.load.planeZone[planeZoneKey{d.Name, z}],
				fleetZoneLoad: s.load.zone[z],
			})
		}
		if s.clusterZone && !s.anyZoneFree(usable) {
			s.reject(rejectedPlane{plane: d.Name, zones: usable, impaired: impaired})
		}
	}
	return queue
}

// zoneImpaired reports whether the plane's zone entry carries the
// Impaired availability verdict of #59 (its value is absent while the
// plane could not be probed — never guessed either way).
func zoneImpaired(d *etcdclusterv1alpha1.Dataplane, zone string) bool {
	for i := range d.Status.Zones {
		if d.Status.Zones[i].Name == zone {
			return d.Status.Zones[i].Availability == etcdclusterv1alpha1.ZoneAvailabilityImpaired
		}
	}
	return false
}

// dataplaneAvailable reports whether the plane is eligible for NEW
// placements (#59, ADR-0052): Available=True when the condition has been
// populated — a reconciler probing the member operator, its webhook and
// the API writes it every pass — or, for a pre-upgrade object no such
// reconciler has reported on yet, Ready=True: availability tracking falls
// back to reachability during the rollout so existing fleets keep
// placing. This is deliberately NOT what planeGapped reads: a gapped
// plane loses its members, and only the debounced Ready condition may
// declare a gap.
func dataplaneAvailable(d *etcdclusterv1alpha1.Dataplane) bool {
	if cond := meta.FindStatusCondition(d.Status.Conditions, etcdclusterv1alpha1.ConditionDataplaneAvailable); cond != nil {
		return cond.Status == metav1.ConditionTrue
	}
	return dataplaneReady(d)
}

// anyZoneFree reports whether the plane offers a zone the quorum does
// not already hold.
func (s *placementSelector) anyZoneFree(offered []string) bool {
	for _, z := range offered {
		if !s.occupied[z] {
			return true
		}
	}
	return false
}

// admit folds one admitted slot into the state the next candidate is
// ordered by: the plane is held, the zone (when the slot has one) is
// occupied, and the plane, (plane, zone) and zone loads each take the
// admission.
func (s *placementSelector) admit(c slotCandidate) {
	s.held[c.plane] = true
	s.load.plane[c.plane]++
	if c.zone == "" {
		return
	}
	s.occupied[c.zone] = true
	s.load.planeZone[planeZoneKey{c.plane, c.zone}]++
	s.load.zone[c.zone]++
}

func (s *placementSelector) reject(r rejectedPlane) {
	if r.reason == "" {
		s.zoneBlocked = true // a zone-shaped rejection: no reconciled zones, none free, or all impaired (#59)
	}
	s.rejected[r.plane] = r
}

// sortedRejections returns the recorded rejections in plane order, so a
// refusal names deterministically what each plane was rejected for.
func (s *placementSelector) sortedRejections() []rejectedPlane {
	out := make([]rejectedPlane, 0, len(s.rejected))
	for _, r := range s.rejected {
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b rejectedPlane) int { return strings.Compare(a.plane, b.plane) })
	return out
}

// choiceDetail composes a single admission's refusal: the zones the
// quorum's surviving members hold and what each rejected plane offered.
func (s *placementSelector) choiceDetail() string {
	rejections := s.sortedRejections()
	if len(rejections) == 0 {
		return ""
	}
	entries := make([]string, 0, len(rejections))
	for _, r := range rejections {
		switch {
		case r.reason != "":
			entries = append(entries, r.reason)
		case r.zones == nil && len(r.impaired) == 0:
			entries = append(entries, fmt.Sprintf("%s (no reconciled zones)", r.plane))
		case len(r.impaired) > 0 && len(r.zones) == 0:
			entries = append(entries, fmt.Sprintf("%s (impaired zones: %s)", r.plane, strings.Join(r.impaired, ",")))
		case len(r.impaired) > 0:
			entries = append(entries, fmt.Sprintf("%s (%s; impaired zones: %s)", r.plane, strings.Join(r.zones, ","), strings.Join(r.impaired, ",")))
		default:
			entries = append(entries, fmt.Sprintf("%s (%s)", r.plane, strings.Join(r.zones, ",")))
		}
	}
	if !s.zoneBlocked {
		return strings.Join(entries, "; ")
	}
	return fmt.Sprintf("the quorum's other members occupy zones [%s]; rejected planes: %s",
		strings.Join(sortedKeys(s.occupied), " "), strings.Join(entries, ", "))
}

// foundingReasons composes a founding refusal's per-candidate reasons in
// the noZoneAvailableError terms the projection path also reports, so a
// zone-blocked founding reads the same whichever step refused it.
func (s *placementSelector) foundingReasons() []string {
	rejections := s.sortedRejections()
	reasons := make([]string, 0, len(rejections))
	for _, r := range rejections {
		if r.reason != "" {
			reasons = append(reasons, r.reason)
			continue
		}
		if len(r.impaired) > 0 && len(r.zones) == 0 {
			reasons = append(reasons, fmt.Sprintf("no availability zone available for a member on %s: the plane reports every zone impaired ([%s])",
				r.plane, strings.Join(r.impaired, " ")))
			continue
		}
		reasons = append(reasons, (&noZoneAvailableError{
			plane: r.plane, offered: r.zones, occupied: sortedKeys(s.occupied),
		}).Error())
	}
	return reasons
}

// pickReplacement chooses the (plane, zone) slot to admit for one member
// of a quorum leaving `retiring` ("" on growth): the best candidate of
// the load-aware queue over Ready, not-deleting planes that are neither
// the retiring one nor already hosting a member of the quorum — the
// union of the planes in status.placement.current and target, so an
// in-flight admission is never duplicated. The queue orders by
// (zone overlap, plane load, plane-zone load, fleet zone load, plane
// name, zone name), so a fleet of quorums spreads across planes and
// zones instead of piling onto the first names (#53, ADR-0048). Other
// quorums' placements are read only as load (ND10): a plane hosting
// another quorum's members is a candidate like any other.
//
// Under failureDomain clusterZone the plane must also be able to place
// the member in a zone no surviving member holds (#8, ADR-0036, strict);
// the retiring member's own zone counts as free. A plane without
// reconciled zones is not admitted, and neither is any plane while a
// surviving member's zone is unobserved: the policy cannot be verified,
// and blocking is safe, guessing is not. Under cluster the admitted
// plane's zone is assigned opportunistically whenever it reports one.
func pickReplacement(dps []etcdclusterv1alpha1.Dataplane, clusters []etcdclusterv1alpha1.EtcdCluster,
	q *etcdclusterv1alpha1.EtcdCluster, retiring string) placementChoice {

	s := newPlacementSelector(q, dps, buildFleetLoad(dps, clusters, clusterKey(q)), retiring)
	if choices := s.pick(1); len(choices) > 0 {
		return choices[0]
	}
	if !s.anyEligible {
		return placementChoice{reason: reasonNoSpare}
	}
	if s.blocked() {
		return placementChoice{reason: reasonNoZoneCompatibleSpare,
			detail: fmt.Sprintf("the zone of surviving member(s) %s has not been observed, so a plane's zone cannot be checked",
				strings.Join(s.unobserved, ", "))}
	}
	reason := reasonNoSpare
	if s.zoneBlocked {
		reason = reasonNoZoneCompatibleSpare
	}
	return placementChoice{reason: reason, detail: s.choiceDetail()}
}

// selectTarget computes the quorum's target placement from its observed
// current placement, the live Dataplane list and this hub's EtcdClusters
// (the local placements the fleet load is combined with, #53). Pure, so
// the selector's decisions are testable without a cluster;
// selectPlacement publishes what it returns. note describes the change
// ("" when the target stands). err is a *placementError when the set
// cannot be completed; the target returned alongside it keeps every
// unreplaced plane, so a settled quorum keeps serving on it while the
// refusal is reported.
//
// Growth — a plane admitted with no gap to replace — waits for the
// quorum's earned bootstrap (growthAwaitsEarnedBootstrap, #15): a tuned
// quorum without an applied state converges on its founding set
// (effectiveDesiredMembers) and admits no growth plane. The founding set
// and a gap's replacement are selected as before (OD-5).
func selectTarget(q *etcdclusterv1alpha1.EtcdCluster, dps []etcdclusterv1alpha1.Dataplane,
	clusters []etcdclusterv1alpha1.EtcdCluster) (
	[]etcdclusterv1alpha1.PlacementMember, string, error) {

	current := q.Status.Placement.Current
	target := q.Status.Placement.Target
	// A restoring quorum (#6, ADR-0055) converges on its founding member
	// alone until the snapshot is restored and healthy and the founder has
	// earned the quorum's applied state (restoreFounderOnly), and any tuned
	// quorum converges on its founding set until it earns that state (#15);
	// only then does the growth to spec.members admit its first plane.
	want := int(effectiveDesiredMembers(q))

	// A fresh quorum selects its founding set at once: the members must
	// exist together before the quorum can bootstrap.
	if len(current) == 0 && len(target) == 0 {
		return selectFounding(q, dps, clusters, want)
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
		} else if retiring == "" && growthAwaitsEarnedBootstrap(q) {
			// Growth waits for the earned bootstrap (#15): a joiner admitted
			// now would be a target member the membership phase must hold
			// and the projection can never adopt, so the pass would never
			// reach the update phase that earns the state. The membership
			// phase reports the hold (AwaitingEarnedBootstrap). With a
			// published target, want is already the founding set
			// (effectiveDesiredMembers) and growth is never asked for; this
			// branch is the defense for a quorum without one.
			note = fmt.Sprintf("holding the growth to %d members: the quorum has not earned its applied state", want)
		} else {
			choice := pickReplacement(dps, clusters, q, retiring)
			if choice.name != "" {
				result = append(result, etcdclusterv1alpha1.PlacementMember{
					Name: choice.name, Member: choice.member, Zone: choice.zone,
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

// selectFounding selects the founding set of a fresh quorum: `want`
// members at once — they must exist together before the quorum can
// bootstrap — popped from the load-aware candidate queue so a fleet of
// quorums spreads across planes and zones instead of piling onto the
// first planes in name order (#53, ADR-0048; Dataplanes remain shared
// hosting, ND10). Under clusterZone every member takes a distinct zone
// of its plane (zero-node zones eligible); under cluster a zoned plane's
// zone is assigned opportunistically.
func selectFounding(q *etcdclusterv1alpha1.EtcdCluster, dps []etcdclusterv1alpha1.Dataplane,
	clusters []etcdclusterv1alpha1.EtcdCluster, want int) (
	[]etcdclusterv1alpha1.PlacementMember, string, error) {

	s := newPlacementSelector(q, dps, buildFleetLoad(dps, clusters, clusterKey(q)), "")
	choices := s.pick(want)
	if len(choices) < want {
		reasons := s.foundingReasons()
		if len(reasons) == 0 {
			reasons = []string{fmt.Sprintf(
				"only %d eligible Dataplane(s) exist (ready, not deleting); create more Dataplanes to host the quorum", len(choices))}
		}
		return nil, "", &placementError{cluster: q.Name, need: want, reasons: reasons}
	}
	target := make([]etcdclusterv1alpha1.PlacementMember, 0, want)
	names := make([]string, 0, want)
	for _, c := range choices {
		target = append(target, etcdclusterv1alpha1.PlacementMember{Name: c.name, Member: c.member, Zone: c.zone})
		names = append(names, c.name)
	}
	return target, fmt.Sprintf("selected the founding planes %s", strings.Join(names, ", ")), nil
}

// placementSettled reports whether the quorum's placement needs no
// selection pass at all: it holds the effective desired members
// (spec.members, the single founding member of a restore whose founder
// has not earned the applied state yet, #6, or a tuned quorum's founding
// set until it earns that state, #15),
// the target equals the current, and no current plane is a gap. A settled
// quorum never runs the selector — no placement mutex, no EtcdCluster
// list, no status write (stability is absolute).
func placementSettled(q *etcdclusterv1alpha1.EtcdCluster, dps []etcdclusterv1alpha1.Dataplane) bool {
	current := q.Status.Placement.Current
	if len(current) != int(effectiveDesiredMembers(q)) {
		return false
	}
	if !equality.Semantic.DeepEqual(current, q.Status.Placement.Target) {
		return false
	}
	for _, c := range current {
		if planeGapped(dps, c.Name) {
			return false
		}
	}
	return true
}

// selectPlacement computes and publishes the quorum's target placement:
// the target is written to status.placement.target before anything acts
// on it, on every pass where it differs from the settled set.
//
// A settled quorum returns on the fast path with nothing listed beyond
// the Dataplanes the gap check needs. A selection that does run —
// founding, growth, or a gap replacement — holds r.placementMu and
// re-reads the quorum, the Dataplanes and every EtcdCluster through the
// uncached reader before selecting (#53, ADR-0048): the load the queue
// orders by then includes every admission a concurrent selection has
// already persisted, so a burst of quorums lands spread, not stacked,
// and the target is on the server before the mutex opens again.
func (r *EtcdClusterReconciler) selectPlacement(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster) ([]etcdclusterv1alpha1.PlacementMember, string, error) {

	var dps etcdclusterv1alpha1.DataplaneList
	if err := r.List(ctx, &dps); err != nil {
		return nil, "", fmt.Errorf("listing Dataplanes: %w", err)
	}
	if placementSettled(q, dps.Items) {
		return q.Status.Placement.Target, "", nil
	}

	r.placementMu.Lock()
	defer r.placementMu.Unlock()
	var live etcdclusterv1alpha1.EtcdCluster
	if err := r.freshReader().Get(ctx, client.ObjectKeyFromObject(q), &live); err != nil {
		return nil, "", fmt.Errorf("re-reading EtcdCluster %s: %w", clusterKey(q), err)
	}
	*q = live
	r.bases.remember(q)
	var freshDps etcdclusterv1alpha1.DataplaneList
	if err := r.freshReader().List(ctx, &freshDps); err != nil {
		return nil, "", fmt.Errorf("listing Dataplanes: %w", err)
	}
	var clusters etcdclusterv1alpha1.EtcdClusterList
	if err := r.freshReader().List(ctx, &clusters); err != nil {
		return nil, "", fmt.Errorf("listing EtcdClusters: %w", err)
	}
	target, note, err := selectTarget(q, freshDps.Items, clusters.Items)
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

// selectSpare runs one load-aware spare selection for the update phase —
// a gap replacement or a single-voter quorum's conservative cross-plane
// replacement — under the placement mutex, on fresh lists, so it uses
// the exact evaluator selectPlacement admits through (#53, ADR-0048).
func (r *EtcdClusterReconciler) selectSpare(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, retiring string) (placementChoice, error) {

	r.placementMu.Lock()
	defer r.placementMu.Unlock()
	var dps etcdclusterv1alpha1.DataplaneList
	if err := r.freshReader().List(ctx, &dps); err != nil {
		return placementChoice{}, fmt.Errorf("listing Dataplanes: %w", err)
	}
	var clusters etcdclusterv1alpha1.EtcdClusterList
	if err := r.freshReader().List(ctx, &clusters); err != nil {
		return placementChoice{}, fmt.Errorf("listing EtcdClusters: %w", err)
	}
	return pickReplacement(dps.Items, clusters.Items, q, retiring), nil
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
