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

	reasonAnchorZoneMismatch = "AnchorZoneMismatch"
	reasonNoZone             = "NoZoneAvailable"
)

// noZoneAvailableError reports that a plane cannot take a new member under
// clusterZone: it offers no zone the cluster's other members have not
// taken, or none of the free zones has a Ready schedulable node to anchor
// the member (its advertised address is that node's IP, so the node must be
// in the member's zone). The member is not projected: the cluster stays
// degraded rather than violate the policy.
type noZoneAvailableError struct {
	plane    string
	offered  []string // the plane's zones
	occupied []string // zones held by the cluster's other members
	lacking  []string // free zones with no Ready schedulable node
}

func (e *noZoneAvailableError) Error() string {
	why := "every zone of the plane is taken by the cluster's other members"
	if len(e.lacking) > 0 {
		why = fmt.Sprintf("free zone(s) [%s] have no Ready schedulable node to anchor the member", strings.Join(e.lacking, " "))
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

// chooseZoneNode picks the zone and the node of a new member on a plane.
// Candidate zones are the plane's zones that no other member of the cluster
// holds (occupied), taken alphabetically; the first one where the node
// selection succeeds restricted to that zone wins (density, then name,
// within the zone). Every backing is held to the same invariant — the
// member's zone, its anchor node's zone (the advertised address) and its
// pod's zone are one — so a zone without a Ready schedulable node is not a
// candidate however the data is stored: losing another zone must never
// take out a member advertised through it. A *noZoneAvailableError names
// the free zones lacking nodes when nothing qualifies.
func chooseZoneNode(plane string, planeZones []etcdclusterv1alpha1.DataplaneZone, occupied map[string]bool,
	nodes []corev1.Node, density map[string]int, maxPerNode int) (string, *corev1.Node, error) {

	offered := zoneNames(planeZones)
	var lacking []string
	for _, z := range offered {
		if occupied[z] {
			continue
		}
		if node, err := selectNode(nodesInZone(nodes, z), "", plane, density, maxPerNode); err == nil {
			return z, node, nil
		}
		lacking = append(lacking, z)
	}
	return "", nil, &noZoneAvailableError{plane: plane, offered: offered, occupied: sortedKeys(occupied), lacking: lacking}
}

// nodesInZone filters nodes to the zone.
func nodesInZone(nodes []corev1.Node, zone string) []corev1.Node {
	var out []corev1.Node
	for i := range nodes {
		if nodeZone(&nodes[i]) == zone {
			out = append(out, nodes[i])
		}
	}
	return out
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
// anchor node (spec.nodeName, whose IP is advertised) when the policy cares
// (clusterZone), else empty: cluster does not verify zones, so it spends no
// API calls on them. Either is "" when it cannot be observed.
func observeZones(ctx context.Context, remote client.Client, qm *memberv1alpha1.Member, policy string) (pod, anchor string) {
	if policy != etcdclusterv1alpha1.FailureDomainClusterZone {
		return "", ""
	}
	var node corev1.Node
	if err := remote.Get(ctx, client.ObjectKey{Name: qm.Spec.NodeName}, &node); err == nil {
		anchor = nodeZone(&node)
	}
	return observedMemberZone(ctx, remote, qm), anchor
}

// placementVerdict is the PlacementVerified condition's content.
type placementVerdict struct {
	status  metav1.ConditionStatus
	reason  string
	message string
}

// evaluatePlacement checks the observed placement against the policy.
// Under cluster every member must sit on a distinct Dataplane (structural
// today, reported for symmetry). Under clusterZone additionally every
// member's observed pod zone must be known and pairwise distinct, and equal
// to the zone of its anchor node (anchors: member name -> zone of the node
// whose IP the member advertises): a member advertised through another
// zone's node is lost with that zone however healthy its own is. Definite
// violations (collision, mismatch) outrank an unknown zone.
func evaluatePlacement(policy string, members []etcdclusterv1alpha1.MemberStatus, anchors map[string]string) placementVerdict {
	byPlane := map[string][]string{}
	for _, m := range members {
		byPlane[m.DataPlane] = append(byPlane[m.DataPlane], m.Name)
	}
	for _, plane := range sortedPlanes(byPlane) {
		if names := byPlane[plane]; len(names) > 1 {
			return placementVerdict{metav1.ConditionFalse, reasonPlaneCollision,
				fmt.Sprintf("members %s share Dataplane %s", strings.Join(names, ", "), plane)}
		}
	}
	if policy != etcdclusterv1alpha1.FailureDomainClusterZone {
		return placementVerdict{metav1.ConditionTrue, reasonDistinctPlanes,
			fmt.Sprintf("%d member(s) on distinct Dataplanes", len(members))}
	}

	byZone := map[string][]string{}
	var unknown []string
	for _, m := range members {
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
	for _, m := range members {
		if a := anchors[m.Name]; a != "" && m.Zone != "" && a != m.Zone {
			return placementVerdict{metav1.ConditionFalse, reasonAnchorZoneMismatch,
				fmt.Sprintf("member %s runs in zone %s but is advertised through an anchor node in zone %s", m.Name, m.Zone, a)}
		}
		if anchors[m.Name] == "" && m.Zone != "" {
			unknown = append(unknown, m.Name)
		}
	}
	if len(unknown) > 0 {
		return placementVerdict{metav1.ConditionFalse, reasonZoneUnknown,
			fmt.Sprintf("the zone of member(s) %s (pod or anchor node) could not be observed yet", strings.Join(unknown, ", "))}
	}
	return placementVerdict{metav1.ConditionTrue, reasonDistinctZones,
		fmt.Sprintf("%d member(s) in distinct zones on distinct Dataplanes", len(members))}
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
