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

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

// Failure domain policy enforcement (#8, ADR-0036). Under clusterZone the
// control operator assigns every new member a distinct availability zone of
// its plane (Member.spec.zone, immutable), re-derives it on every
// replacement, and reports the zones the member pods actually run in.

// zoneLabel is the node label carrying the availability zone name.
const zoneLabel = corev1.LabelTopologyZone

// Reasons of the PlacementVerified condition and the matching events.
const (
	reasonDistinctPlanes = "DistinctPlanes"
	reasonDistinctZones  = "DistinctZones"
	reasonPlaneCollision = "PlaneCollision"
	reasonZoneCollision  = "ZoneCollision"
	reasonZoneUnknown    = "ZoneUnknown"
	// reasonReplacing reports the legitimate overlap of a replacement:
	// the retiring member and its successor share a plane — and, under
	// clusterZone, a zone — for the duration of the learner catch-up
	// (#42, ND8/ND11). The overlap is the mechanic working, not a
	// policy violation.
	reasonReplacing = "Replacing"

	reasonAnchorZoneMismatch = "AnchorZoneMismatch"
	reasonNoZone             = "NoZoneAvailable"
)

// noZoneAvailableError reports that a plane cannot take a new member under
// clusterZone: it offers no zone the cluster's other members have not taken.
// The member is not projected: the cluster stays degraded rather than violate
// the policy.
type noZoneAvailableError struct {
	plane    string
	offered  []string // the plane's zones
	occupied []string // zones held by the cluster's other members
}

func (e *noZoneAvailableError) Error() string {
	why := "every zone of the plane is taken by the cluster's other members"
	if len(e.offered) == 0 {
		why = "the plane reports no zones"
	}
	return fmt.Sprintf("no availability zone available for a member on %s: %s (plane zones: [%s]; occupied: [%s])",
		e.plane, why, strings.Join(e.offered, " "), strings.Join(e.occupied, " "))
}

// nodeZone is the availability zone name a node reports, or "".
func nodeZone(n *corev1.Node) string { return n.Labels[zoneLabel] }

// zoneNames returns the plane's zone names, sorted and de-duplicated.
func zoneNames(zones []etcdclusterv1alpha1.DataplaneZone) []string {
	names := make([]string, 0, len(zones))
	for _, z := range zones {
		if z.Name != "" {
			names = append(names, z.Name)
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// sortedKeys returns the set's members in order.
func sortedKeys(set map[string]bool) []string {
	keys := make([]string, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// chooseZone picks the zone of a new member on a plane: the plane's first
// zone, alphabetically, that no other member of the cluster holds (occupied).
// Zones are the plane's registered subnets' zones, so a zone with no node is
// as eligible as one with many: the member pod is created pending in the
// chosen zone and the plane (Karpenter on Auto Mode) provides the node. The
// control operator never looks at nodes to decide (ADR-0036 I1). A
// *noZoneAvailableError names the occupied zones when nothing qualifies.
//
// Selection itself assigns zones into status.placement.target through the
// load-aware candidate queue (#53); this is the projection-time fallback
// for a target entry whose zone predates that — a placement written
// before the queue existed still gets a free, distinct zone instead of a
// member born without one (Member.spec.zone is immutable for life).
func chooseZone(plane string, planeZones []etcdclusterv1alpha1.DataplaneZone, occupied map[string]bool) (string, error) {
	offered := zoneNames(planeZones)
	for _, z := range offered {
		if !occupied[z] {
			return z, nil
		}
	}
	return "", &noZoneAvailableError{plane: plane, offered: offered, occupied: sortedKeys(occupied)}
}

// observedMemberZone is the availability zone the member's pod actually
// runs in: the zone label of the pod's node, read on the member's plane.
// It is "" while the pod is not scheduled yet, or when the node reports no
// zone. Errors read as unknown — the observation is advisory and
// PlacementVerified says so.
func observedMemberZone(ctx context.Context, remote client.Client, qm *memberv1alpha1.Member) string {
	if qm.Status.PodName == "" {
		return ""
	}
	var pod corev1.Pod
	if err := remote.Get(ctx, client.ObjectKey{Namespace: qm.Namespace, Name: qm.Status.PodName}, &pod); err != nil {
		return ""
	}
	if pod.Spec.NodeName == "" {
		return ""
	}
	var node corev1.Node
	if err := remote.Get(ctx, client.ObjectKey{Name: pod.Spec.NodeName}, &node); err != nil {
		return ""
	}
	return nodeZone(&node)
}

// observeZones returns the zone of the member's pod and the zone of its
// advertised node (spec.advertisement.nodeName, whose IP is advertised) when the policy
// cares (clusterZone). Under cluster no API call is spent — the member's
// zone is its immutable spec.zone, the zone the selector assigned at
// admission (opportunistically on a zoned plane, #53, ADR-0048) — so
// Current[].Zone stays equal to Member.spec.zone and the pass that
// copies current back into target never wipes the zone the load
// calculation reads. Either value is "" when it cannot be observed. The
// two are the same node by construction (ADR-0036 I3); comparing them stays
// as a defensive check.
func observeZones(ctx context.Context, remote client.Client, qm *memberv1alpha1.Member, policy string) (pod, anchor string) {
	if policy != etcdclusterv1alpha1.FailureDomainClusterZone {
		return qm.Spec.Zone, ""
	}
	if qm.Spec.Advertisement.NodeName != "" {
		var node corev1.Node
		if err := remote.Get(ctx, client.ObjectKey{Name: qm.Spec.Advertisement.NodeName}, &node); err == nil {
			anchor = nodeZone(&node)
		}
	}
	return observedMemberZone(ctx, remote, qm), anchor
}

// placementVerdict is the PlacementVerified condition's content.
type placementVerdict struct {
	status  metav1.ConditionStatus
	reason  string
	message string
}

// replacingMembers is the set of members evaluatePlacement must exempt
// from the strict checks: the members being retired, plus the
// predecessors of in-flight successors — during a same-plane replacement
// the successor and its predecessor legitimately share a plane (and a
// zone under clusterZone) until the roll retires the predecessor (#42,
// ND8/ND11), and that overlap reports as Replacing, never as a
// collision.
func replacingMembers(placements []memberPlacement) map[string]bool {
	exempt := map[string]bool{}
	for _, p := range placements {
		if p.Retiring {
			exempt[p.Member] = true
		}
		if p.SuccessorOf != "" {
			exempt[p.SuccessorOf] = true
		}
	}
	return exempt
}

// evaluatePlacement checks the observed placement against the policy.
// Under cluster every member must sit on a distinct Dataplane. Under
// clusterZone additionally every member's observed pod zone must be known
// and pairwise distinct, and equal to the zone of its anchor node
// (anchors: member name -> zone of the node whose IP the member
// advertises): a member advertised through another zone's node is lost
// with that zone however healthy its own is. Definite violations
// (collision, mismatch) outrank an unknown zone.
//
// A member being retired (retiring) is excluded from the strict checks:
// during a replacement the successor and its predecessor legitimately
// share a plane — and, under clusterZone, a zone — for the duration of
// the learner catch-up. That overlap is reported as Replacing, naming
// the pair; any other duplicate plane or zone still fails (#42, ND8).
func evaluatePlacement(policy string, members []etcdclusterv1alpha1.MemberStatus,
	anchors map[string]string, retiring map[string]bool) placementVerdict {

	var active []etcdclusterv1alpha1.MemberStatus
	for _, m := range members {
		if !retiring[m.Name] {
			active = append(active, m)
		}
	}

	byPlane := map[string][]string{}
	for _, m := range active {
		byPlane[m.DataPlane] = append(byPlane[m.DataPlane], m.Name)
	}
	for _, plane := range sortedPlanes(byPlane) {
		if names := byPlane[plane]; len(names) > 1 {
			return placementVerdict{metav1.ConditionFalse, reasonPlaneCollision,
				fmt.Sprintf("members %s share Dataplane %s", strings.Join(names, ", "), plane)}
		}
	}

	// The replacement overlap: a retiring member sharing a plane — or,
	// under clusterZone, a zone — with the member replacing it.
	var pairs []string
	for _, m := range members {
		if !retiring[m.Name] {
			continue
		}
		for _, a := range active {
			sharesPlane := a.DataPlane == m.DataPlane
			sharesZone := policy == etcdclusterv1alpha1.FailureDomainClusterZone && a.Zone != "" && a.Zone == m.Zone
			if sharesPlane || sharesZone {
				pairs = append(pairs, fmt.Sprintf("%s is being replaced by %s", m.Name, a.Name))
			}
		}
	}

	if policy != etcdclusterv1alpha1.FailureDomainClusterZone {
		if len(pairs) > 0 {
			return placementVerdict{metav1.ConditionTrue, reasonReplacing, strings.Join(pairs, ", ")}
		}
		return placementVerdict{metav1.ConditionTrue, reasonDistinctPlanes,
			fmt.Sprintf("%d member(s) on distinct Dataplanes", len(active))}
	}

	byZone := map[string][]string{}
	var unknown []string
	for _, m := range active {
		if m.Zone == "" {
			unknown = append(unknown, m.Name)
			continue
		}
		byZone[m.Zone] = append(byZone[m.Zone], m.Name)
	}
	for _, zone := range sortedPlanes(byZone) {
		if names := byZone[zone]; len(names) > 1 {
			return placementVerdict{metav1.ConditionFalse, reasonZoneCollision,
				fmt.Sprintf("members %s run in the same zone %s", strings.Join(names, ", "), zone)}
		}
	}
	for _, m := range active {
		if a := anchors[m.Name]; a != "" && m.Zone != "" && a != m.Zone {
			return placementVerdict{metav1.ConditionFalse, reasonAnchorZoneMismatch,
				fmt.Sprintf("member %s runs in zone %s but advertises the address of a node in zone %s", m.Name, m.Zone, a)}
		}
		if anchors[m.Name] == "" && m.Zone != "" {
			unknown = append(unknown, m.Name)
		}
	}
	if len(pairs) > 0 {
		return placementVerdict{metav1.ConditionTrue, reasonReplacing, strings.Join(pairs, ", ")}
	}
	if len(unknown) > 0 {
		return placementVerdict{metav1.ConditionFalse, reasonZoneUnknown,
			fmt.Sprintf("the zone of member(s) %s (pod or advertised node) could not be observed yet", strings.Join(unknown, ", "))}
	}
	return placementVerdict{metav1.ConditionTrue, reasonDistinctZones,
		fmt.Sprintf("%d member(s) in distinct zones on distinct Dataplanes", len(active))}
}

// sortedPlanes returns a map's keys in order.
func sortedPlanes(m map[string][]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
