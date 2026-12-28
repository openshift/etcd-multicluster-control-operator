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

// The #15 pinned rollback replay's current-evidence judgments, unit by
// unit: the live claim a latched rollback may recreate its member on, the
// storage and identity its new delete is bound to, and the surviving-voter
// evidence that delete needs. The envtest flows are in
// rollback_identity_test.go ("pinned replay current evidence").

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

const (
	reMember     = "re-m1"
	reClaimName  = reMember + dataClaimSuffix
	reClaimUID   = types.UID("re-claim-uid")
	reVolume     = "pv-re-1"
	reFailedUID  = "re-uid-failed-successor"
	reOriginal   = "re-uid-original"
	reQuorumUID  = types.UID("re-quorum-uid")
	rePlaneID    = "re-plane-identity"
	rePlaneName  = "re-dp1"
	reNode       = "re-node-1"
	reDataDir    = "/var/lib/kubelet/etcd-multicluster/re/re-m1"
	reClientPort = 30401

	// reNotProven is the substring of every replaySurvivorsWhy refusal
	// whose surviving voters answered but did not prove a majority.
	reNotProven = "majority of the surviving voters is not proven"
)

func reBinding() *retainedBinding {
	return &retainedBinding{
		QuorumUID: string(reQuorumUID), PlaneID: rePlaneID, Node: reNode, Arch: memberv1alpha1.ArchAMD64,
		Pin: []string{memberv1alpha1.ArchAMD64}, Image: "img", ClaimName: reClaimName,
		ClaimUID: string(reClaimUID), VolumeName: reVolume,
	}
}

// reRetainedClaim is the claim as the member operator's retention leaves
// it: no owner, marked with the retaining Member's UID, bound.
func reRetainedClaim() *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: reClaimName, UID: reClaimUID,
			Annotations: map[string]string{retainedFromUIDAnnotation: reFailedUID},
		},
		Spec:   corev1.PersistentVolumeClaimSpec{VolumeName: reVolume},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
}

func TestRetainedClaimWhy(t *testing.T) {
	now := metav1.Now()
	failed := &memberv1alpha1.Member{ObjectMeta: metav1.ObjectMeta{Name: reMember, UID: reFailedUID}}
	for _, c := range []struct {
		name  string
		bend  func(*corev1.PersistentVolumeClaim)
		wants string // "" stands; otherwise a substring of the why
	}{
		{name: "the claim the retention left stands"},
		{name: "the never-adopted claim, marked by the member the failed successor replaced, stands",
			bend: func(c *corev1.PersistentVolumeClaim) { c.Annotations[retainedFromUIDAnnotation] = reOriginal }},
		{name: "another claim object under the name, identical otherwise", wants: "not the retained claim",
			bend: func(c *corev1.PersistentVolumeClaim) { c.UID = "re-claim-uid-substitute" }},
		{name: "bound to another volume", wants: "not the retained volume",
			bend: func(c *corev1.PersistentVolumeClaim) { c.Spec.VolumeName = "pv-elsewhere" }},
		{name: "not bound", wants: "not the retained volume",
			bend: func(c *corev1.PersistentVolumeClaim) { c.Status.Phase = corev1.ClaimPending }},
		{name: "being deleted", wants: "being deleted",
			bend: func(c *corev1.PersistentVolumeClaim) { c.DeletionTimestamp = &now }},
		{name: "still controlled by the deleted failed successor (the retention never ran)", wants: "owner references",
			bend: func(c *corev1.PersistentVolumeClaim) {
				c.OwnerReferences = []metav1.OwnerReference{memberControllerRef(failed)}
			}},
		{name: "carrying no retention marker", wants: "retention marker",
			bend: func(c *corev1.PersistentVolumeClaim) { delete(c.Annotations, retainedFromUIDAnnotation) }},
		{name: "marked by another member", wants: "retention marker",
			bend: func(c *corev1.PersistentVolumeClaim) { c.Annotations[retainedFromUIDAnnotation] = "re-uid-other" }},
	} {
		t.Run(c.name, func(t *testing.T) {
			claim := reRetainedClaim()
			if c.bend != nil {
				c.bend(claim)
			}
			got := retainedClaimWhy(claim, reBinding(), reFailedUID, reOriginal)
			if c.wants == "" && got != "" {
				t.Fatalf("retainedClaimWhy() = %q, want the claim to stand", got)
			}
			if c.wants != "" && !strings.Contains(got, c.wants) {
				t.Fatalf("retainedClaimWhy() = %q, want it to contain %q", got, c.wants)
			}
		})
	}
}

func TestHeldClaimWhy(t *testing.T) {
	live := &memberv1alpha1.Member{ObjectMeta: metav1.ObjectMeta{Name: reMember, UID: reFailedUID}}
	other := &memberv1alpha1.Member{ObjectMeta: metav1.ObjectMeta{Name: reMember, UID: "re-uid-foreign"}}
	controlled := func(m *memberv1alpha1.Member) *corev1.PersistentVolumeClaim {
		c := reRetainedClaim()
		c.Annotations = map[string]string{retainedFromUIDAnnotation: reOriginal}
		c.OwnerReferences = []metav1.OwnerReference{memberControllerRef(m)}
		return c
	}
	unowned := reRetainedClaim()
	unowned.Annotations[retainedFromUIDAnnotation] = reOriginal

	if why := heldClaimWhy(controlled(live), live, reBinding(), reOriginal); why != "" {
		t.Errorf("a claim the failed successor controls is held for the step, got %q", why)
	}
	if why := heldClaimWhy(unowned, live, reBinding(), reOriginal); why != "" {
		t.Errorf("an unowned claim marked by the step's predecessor is held for the step, got %q", why)
	}
	if why := heldClaimWhy(controlled(other), live, reBinding(), reOriginal); !strings.Contains(why, "held by neither") {
		t.Errorf("a claim another Member controls is not the step's, got %q", why)
	}
	swapped := controlled(live)
	swapped.UID = "re-claim-uid-substitute"
	if why := heldClaimWhy(swapped, live, reBinding(), reOriginal); !strings.Contains(why, "not the retained claim") {
		t.Errorf("another claim object under the name is not the recorded claim, got %q", why)
	}
}

func TestHostPathBindingWhy(t *testing.T) {
	b := reBinding()
	b.ClaimName, b.ClaimUID, b.VolumeName = "", "", ""
	b.DataDir = reDataDir
	live := func() *memberv1alpha1.Member {
		m := &memberv1alpha1.Member{}
		m.Spec.DataDir = reDataDir
		m.Spec.Advertisement.NodeName = reNode
		return m
	}
	if why := hostPathBindingWhy(live(), b); why != "" {
		t.Errorf("the recorded dir on the recorded node matches, got %q", why)
	}
	moved := live()
	moved.Spec.Advertisement.NodeName = "re-node-9"
	if hostPathBindingWhy(moved, b) == "" {
		t.Error("another node is not the recorded storage")
	}
	elsewhere := live()
	elsewhere.Spec.DataDir = "/var/lib/kubelet/etcd-multicluster/elsewhere"
	if hostPathBindingWhy(elsewhere, b) == "" {
		t.Error("another data dir is not the recorded storage")
	}
	if hostPathBindingWhy(live(), reBinding()) == "" {
		t.Error("a binding that recorded a claim is never satisfied by a claimless member")
	}
}

func TestBindingIdentityWhy(t *testing.T) {
	if why := bindingIdentityWhy(reBinding(), reQuorumUID, rePlaneID, rePlaneName); why != "" {
		t.Errorf("the recorded quorum and plane identity match, got %q", why)
	}
	if !strings.Contains(bindingIdentityWhy(reBinding(), "re-quorum-replaced", rePlaneID, rePlaneName), "quorum UID") {
		t.Error("a same-name replacement quorum is not the recorded one")
	}
	if !strings.Contains(bindingIdentityWhy(reBinding(), reQuorumUID, "re-plane-repointed", rePlaneName), "plane identity") {
		t.Error("a re-pointed plane is not the recorded one")
	}
	if !strings.Contains(bindingIdentityWhy(reBinding(), reQuorumUID, "", rePlaneName), "plane identity") {
		t.Error("an unresolved plane identity proves nothing")
	}
}

// reQuorum is a quorum whose placement records the given members, one per
// plane.
func reQuorum(members ...string) *etcdclusterv1alpha1.EtcdCluster {
	q := &etcdclusterv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{Name: "re", UID: reQuorumUID}}
	for i, m := range members {
		pm := etcdclusterv1alpha1.PlacementMember{Name: fmt.Sprintf("re-dp%d", i+1), Member: m}
		q.Status.Placement.Current = append(q.Status.Placement.Current, pm)
		q.Status.Placement.Target = append(q.Status.Placement.Target, pm)
	}
	return q
}

func TestLoneVoterStep(t *testing.T) {
	if !loneVoterStep(reQuorum(reMember), reMember) {
		t.Error("a quorum whose placement records only the member is a lone voter's")
	}
	if loneVoterStep(reQuorum(reMember, "re-m2", "re-m3"), reMember) {
		t.Error("a three-member placement is not a lone voter's")
	}
	if loneVoterStep(reQuorum("re-m2"), reMember) {
		t.Error("a placement that records another member is not this member's")
	}
	growing := reQuorum(reMember)
	growing.Status.Placement.Target = append(growing.Status.Placement.Target,
		etcdclusterv1alpha1.PlacementMember{Name: "re-dp2", Member: "re-m2"})
	if loneVoterStep(growing, reMember) {
		t.Error("a quorum growing past one member is not a lone voter's")
	}
}

// reView is the quorum as etcd answers it: the listed voters (by raft ID,
// named re-m<id>), and Status answers from the answering ones naming leader.
func reView(listed []uint64, leader uint64, answering ...uint64) *gateProbe {
	g := &gateProbe{fakeCluster: &fakeCluster{}, statuses: map[string]*clientv3.StatusResponse{}}
	for _, id := range listed {
		m := voter(id, fmt.Sprintf("re-m%d", id), fmt.Sprintf("https://10.14.0.%d:30402", id))
		m.ClientURLs = []string{fmt.Sprintf("https://10.14.0.%d:%d", id, reClientPort)}
		g.members = append(g.members, m)
	}
	for _, id := range answering {
		g.statuses[fmt.Sprintf("https://10.14.0.%d:%d", id, reClientPort)] = voterStatus(id, leader)
	}
	return g
}

func TestReplaySurvivorsWhy(t *testing.T) {
	three := []uint64{1, 2, 3}
	probing := func(p quorumProbe, err error) *EtcdClusterReconciler {
		return &EtcdClusterReconciler{
			buildQuorumProbe: func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
				return p, err
			},
		}
	}
	aliased := reView(three, 2, 2)
	// Voter 3's endpoint answers as the departing member 1: an alias of the
	// target never carries the proof.
	aliased.statuses[fmt.Sprintf("https://10.14.0.3:%d", reClientPort)] = voterStatus(1, 2)
	for _, c := range []struct {
		name  string
		r     *EtcdClusterReconciler
		q     *etcdclusterv1alpha1.EtcdCluster
		wants string // "" proven; otherwise a substring of the why
	}{
		{name: "both surviving voters answer with one leader",
			r: probing(reView(three, 2, 2, 3), nil), q: reQuorum(reMember, "re-m2", "re-m3")},
		{name: "one surviving voter is silent", wants: reNotProven,
			r: probing(reView(three, 2, 2), nil), q: reQuorum(reMember, "re-m2", "re-m3")},
		{name: "the survivors answer but see no leader", wants: reNotProven,
			r: probing(reView(three, 0, 2, 3), nil), q: reQuorum(reMember, "re-m2", "re-m3")},
		{name: "the membership cannot be listed", wants: "could not be listed",
			r: probing(&flakyList{gateProbe: reView(three, 2, 2, 3), failing: true}, nil), q: reQuorum(reMember, "re-m2", "re-m3")},
		{name: "no quorum client can be built", wants: "no quorum client",
			r: probing(nil, errors.New("dial refused")), q: reQuorum(reMember, "re-m2", "re-m3")},
		{name: "the target is not a listed voter", wants: "cannot be bound",
			r: probing(reView([]uint64{2, 3}, 2, 2, 3), nil), q: reQuorum(reMember, "re-m2", "re-m3")},
		{name: "an endpoint answers as the departing member", wants: reNotProven,
			r: probing(aliased, nil), q: reQuorum(reMember, "re-m2", "re-m3")},
		{name: "the answering majority includes a voter the placement does not record",
			wants: reNotProven,
			r:     probing(reView([]uint64{1, 2, 3, 4, 5}, 4, 2, 4, 5), nil), q: reQuorum(reMember, "re-m2", "re-m3")},
		{name: "a lone voter has no survivors to confirm, and needs no client",
			r: probing(nil, errors.New("dial refused")), q: reQuorum(reMember)},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := c.r.replaySurvivorsWhy(context.Background(), c.q, reMember)
			if c.wants == "" && got != "" {
				t.Fatalf("replaySurvivorsWhy() = %q, want the evidence to stand", got)
			}
			if c.wants != "" && !strings.Contains(got, c.wants) {
				t.Fatalf("replaySurvivorsWhy() = %q, want it to contain %q", got, c.wants)
			}
		})
	}
}
