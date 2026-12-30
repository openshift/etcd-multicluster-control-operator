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
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
)

// The maintenance state's single-owner rule (#15 RC): the defrag action,
// the pending queue and the cool-down are one state machine, and a
// conflicted status retry may advance it only when the live state is still
// the state the pass read. A stale write never resets a concurrent action
// or a newer cool-down — the race itself is exercised against the API
// server in the maintenance suite ("never loses a winning claim to a stale
// cycle write racing it"); these pin the merge's decision table.
func TestMergeMaintenanceSingleOwner(t *testing.T) {
	at := func(mins int) *metav1.Time {
		return &metav1.Time{Time: time.Unix(1_700_000_000, 0).Add(time.Duration(mins) * time.Minute)}
	}
	action := func(id string) etcdclusterv1alpha1.MaintenanceAction {
		return etcdclusterv1alpha1.MaintenanceAction{
			MemberID: id, Name: "q-dp" + id, Endpoint: "https://10.0.0." + id + ":31279",
			StartedAt: at(0), Deadline: at(5),
		}
	}
	pending := func(ids ...string) []etcdclusterv1alpha1.MaintenancePendingMember {
		out := make([]etcdclusterv1alpha1.MaintenancePendingMember, 0, len(ids))
		for _, id := range ids {
			out = append(out, etcdclusterv1alpha1.MaintenancePendingMember{
				MemberID: id, Name: "q-dp" + id, Endpoint: "https://10.0.0." + id + ":31279",
			})
		}
		return out
	}
	state := func(m etcdclusterv1alpha1.MaintenanceStatus) *etcdclusterv1alpha1.MaintenanceStatus {
		return &m
	}

	t.Run("a pass that touched nothing keeps the live state", func(t *testing.T) {
		base := state(etcdclusterv1alpha1.MaintenanceStatus{LastCheckTime: at(0)})
		want := state(etcdclusterv1alpha1.MaintenanceStatus{LastCheckTime: at(0)})
		live := state(etcdclusterv1alpha1.MaintenanceStatus{Action: action("1"), PendingMembers: pending("2")})
		if got := mergeMaintenance(*base, *want, *live); !equality.Semantic.DeepEqual(got, *live) {
			t.Errorf("untouched maintenance must keep the live state, got %+v", got)
		}
	})

	t.Run("a transition lands when the live state is the one the pass read", func(t *testing.T) {
		base := state(etcdclusterv1alpha1.MaintenanceStatus{Action: action("1"), PendingMembers: pending("2")})
		want := state(etcdclusterv1alpha1.MaintenanceStatus{
			PendingMembers: pending("2"), CooldownUntil: at(15), // the outcome: action cleared
		})
		live := state(etcdclusterv1alpha1.MaintenanceStatus{Action: action("1"), PendingMembers: pending("2")})
		if got := mergeMaintenance(*base, *want, *live); !equality.Semantic.DeepEqual(got, *want) {
			t.Errorf("the owner's transition must land, got %+v", got)
		}
	})

	t.Run("a concurrent action is never reset by a stale write", func(t *testing.T) {
		// The stale pass read an empty state, wants to record a cycle, and
		// retries against a live object another owner claimed meanwhile.
		base := state(etcdclusterv1alpha1.MaintenanceStatus{})
		want := state(etcdclusterv1alpha1.MaintenanceStatus{LastCheckTime: at(1), PendingMembers: pending("1", "2")})
		live := state(etcdclusterv1alpha1.MaintenanceStatus{Action: action("1"), PendingMembers: pending("2", "3")})
		got := mergeMaintenance(*base, *want, *live)
		if got.Action.MemberID != "1" {
			t.Errorf("the concurrent claim must stand, got action %+v", got.Action)
		}
		if got.LastCheckTime != nil {
			t.Errorf("the stale cycle update must be dropped, got %+v", got)
		}
		if len(got.PendingMembers) != 2 || got.PendingMembers[0].MemberID != "2" || got.PendingMembers[1].MemberID != "3" {
			t.Errorf("the claim's narrowed queue stands, got pending %+v", got.PendingMembers)
		}
	})

	t.Run("a newer cool-down is never reset by a stale write", func(t *testing.T) {
		base := state(etcdclusterv1alpha1.MaintenanceStatus{})
		want := state(etcdclusterv1alpha1.MaintenanceStatus{LastCheckTime: at(1)}) // a stale pass's cycle update
		live := state(etcdclusterv1alpha1.MaintenanceStatus{CooldownUntil: at(12)})
		got := mergeMaintenance(*base, *want, *live)
		if got.CooldownUntil == nil || got.CooldownUntil.Unix() != at(12).Unix() {
			t.Errorf("the newer cool-down must stand, got %+v", got)
		}
		if got.LastCheckTime != nil {
			t.Errorf("the stale write's change must be dropped, got %+v", got)
		}
	})

	t.Run("the same transition is idempotent against a live state that already holds it", func(t *testing.T) {
		want := state(etcdclusterv1alpha1.MaintenanceStatus{LastCheckTime: at(1), PendingMembers: pending("1")})
		base := state(etcdclusterv1alpha1.MaintenanceStatus{})
		if got := mergeMaintenance(*base, *want, *want); !equality.Semantic.DeepEqual(got, *want) {
			t.Errorf("an idempotent rewrite keeps the state, got %+v", got)
		}
	})
}

// TestMergeStatusMaintenanceOwnership pins that the generic three-way
// merge applies the single-owner rule to the Maintenance field while every
// other field keeps its own field-wise semantics (#15 RC).
func TestMergeStatusMaintenanceOwnership(t *testing.T) {
	at := func(mins int) *metav1.Time {
		return &metav1.Time{Time: time.Unix(1_700_000_000, 0).Add(time.Duration(mins) * time.Minute)}
	}
	base := &etcdclusterv1alpha1.EtcdClusterStatus{
		AppliedImage: "sha256:old",
		Maintenance:  etcdclusterv1alpha1.MaintenanceStatus{},
	}
	want := &etcdclusterv1alpha1.EtcdClusterStatus{
		AppliedImage: "sha256:new", // this pass's own change
		Maintenance: etcdclusterv1alpha1.MaintenanceStatus{
			LastCheckTime: at(1), // a cycle update from a stale copy
		},
	}
	live := &etcdclusterv1alpha1.EtcdClusterStatus{
		AppliedImage: "sha256:old",
		Maintenance: etcdclusterv1alpha1.MaintenanceStatus{
			Action: etcdclusterv1alpha1.MaintenanceAction{
				MemberID: "1", Name: "q-dp1a", Endpoint: "https://10.0.0.1:31279",
				StartedAt: at(0), Deadline: at(5),
			},
			CooldownUntil: at(12),
		},
	}

	merged := mergeStatus(base, want, live)
	if merged.AppliedImage != "sha256:new" {
		t.Errorf("the pass's own non-maintenance change must land, got appliedImage %q", merged.AppliedImage)
	}
	if merged.Maintenance.Action.MemberID != "1" || merged.Maintenance.CooldownUntil == nil {
		t.Errorf("the concurrent action and cool-down must stand, got maintenance %+v", merged.Maintenance)
	}
	if merged.Maintenance.LastCheckTime != nil {
		t.Errorf("the stale cycle update must be dropped, got maintenance %+v", merged.Maintenance)
	}
}
