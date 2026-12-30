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
	"reflect"
	"sync"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
)

// statusBases remembers, per EtcdCluster a pass is working on, the status
// as that pass last saw it on the server: as read at the top of the pass,
// then as returned by each successful write. A conflicted status write is
// retried as a three-way merge against it (mergeStatus), so a retry
// re-applies only what this pass changed and never rolls back what another
// pass wrote after this one read the object (#36 CP-B: a pass that started
// from a stale informer copy rolled a live Updating=True/InPlaceRolling
// back to False/Completed, hiding the roll from notEvacuable).
//
// Keyed by the object pointer the pass threads through every phase, so two
// workers on two quorums never share an entry; Reconcile forgets its entry
// when the pass ends.
type statusBases struct {
	mu sync.Mutex
	m  map[*etcdclusterv1alpha1.EtcdCluster]*etcdclusterv1alpha1.EtcdClusterStatus
}

func (b *statusBases) remember(q *etcdclusterv1alpha1.EtcdCluster) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.m == nil {
		b.m = map[*etcdclusterv1alpha1.EtcdCluster]*etcdclusterv1alpha1.EtcdClusterStatus{}
	}
	b.m[q] = q.Status.DeepCopy()
}

func (b *statusBases) base(q *etcdclusterv1alpha1.EtcdCluster) *etcdclusterv1alpha1.EtcdClusterStatus {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.m[q]
}

func (b *statusBases) forget(q *etcdclusterv1alpha1.EtcdCluster) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.m, q)
}

// mergeStatus is the three-way merge a conflicted status write retries
// with: every field the pass changed since base takes the pass's value
// (want), every field it left alone takes the server's (live). Conditions
// merge per type the same way, so a pass writing PKIReady never carries a
// stale Updating with it. The maintenance state merges through its own
// single-owner rule (mergeMaintenance) instead: a stale write must never
// reset a concurrent defrag action or a newer cool-down and pending queue.
// With no base (a write outside a tracked pass) the pass's whole status
// wins, as before.
func mergeStatus(base, want, live *etcdclusterv1alpha1.EtcdClusterStatus) etcdclusterv1alpha1.EtcdClusterStatus {
	if base == nil {
		return *want.DeepCopy()
	}
	mine := want.DeepCopy()
	out := *live.DeepCopy()
	bv, wv, ov := reflect.ValueOf(base).Elem(), reflect.ValueOf(mine).Elem(), reflect.ValueOf(&out).Elem()
	for i := 0; i < wv.NumField(); i++ {
		name := wv.Type().Field(i).Name
		if name == "Conditions" || name == "Maintenance" {
			continue
		}
		if !equality.Semantic.DeepEqual(bv.Field(i).Interface(), wv.Field(i).Interface()) {
			ov.Field(i).Set(wv.Field(i))
		}
	}
	out.Maintenance = mergeMaintenance(base.Maintenance, mine.Maintenance, live.Maintenance)
	out.Conditions = mergeConditions(base.Conditions, mine.Conditions, live.Conditions)
	return out
}

// mergeMaintenance keeps a single owner on the quorum's maintenance state
// (#15 RC): the defrag action, the pending queue and the cool-down are one
// state machine, and a conflicted retry may advance it only when the live
// state is still the state this pass read (base). A pass that changed
// nothing takes the server's; a pass whose base matches the live state
// lands its transition; anything else — another owner claimed an action,
// resolved one, or started a cool-down after this pass read the object —
// keeps the live state: theirs stands, never a blind reapply of a stale
// write. The next pass re-derives whatever observation was dropped: the
// claim itself is the only writer of an action, and it verifies emptiness
// on the live object first.
func mergeMaintenance(base, want, live etcdclusterv1alpha1.MaintenanceStatus) etcdclusterv1alpha1.MaintenanceStatus {
	if equality.Semantic.DeepEqual(base, want) {
		return live // this pass did not touch the maintenance state
	}
	if equality.Semantic.DeepEqual(base, live) {
		return want // no concurrent owner transitioned it since this pass read
	}
	return live // a concurrent owner's transition stands, never a stale reapply
}

// mergeConditions merges condition lists per type: a type whose condition
// the pass set, changed or removed since base takes the pass's version,
// every other type keeps the server's.
func mergeConditions(base, want, live []metav1.Condition) []metav1.Condition {
	out := append([]metav1.Condition(nil), live...)
	types := map[string]bool{}
	for _, list := range [][]metav1.Condition{base, want} {
		for _, c := range list {
			types[c.Type] = true
		}
	}
	for t := range types {
		b, w := meta.FindStatusCondition(base, t), meta.FindStatusCondition(want, t)
		if equality.Semantic.DeepEqual(b, w) {
			continue // untouched by this pass: the server's version stands
		}
		if w == nil {
			meta.RemoveStatusCondition(&out, t)
			continue
		}
		replaced := false
		for i := range out {
			if out[i].Type == t {
				out[i] = *w
				replaced = true
			}
		}
		if !replaced {
			out = append(out, *w)
		}
	}
	return out
}
