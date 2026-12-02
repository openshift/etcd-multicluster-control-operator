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

	logf "sigs.k8s.io/controller-runtime/pkg/log"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/fleet"
)

// fleetIdentity is the quorum's fleet-global identity (#54, ADR-0049): a
// bounded DNS-1123 label derived from the management cluster's kube-system UID,
// the EtcdCluster's namespace and its name. Everything the operator names
// outside the management namespace derives from it — the per-quorum namespace
// on every data plane, the AWS target group and the listener tag value — so two
// hubs holding same-named EtcdClusters own disjoint fleet objects and neither
// can adopt or retire the other's.
//
// An unresolvable cluster ID is a programming error on a write path: Reconcile
// refuses the pass before it projects anything (fleetIdentityResolved), so no
// plane ever sees a namespace derived from an unknown hub.
func (r *EtcdClusterReconciler) fleetIdentity(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) string {
	return fleet.Identity(r.clusterID(ctx), q.Namespace, q.Name)
}

// fleetNamespace is the namespace the quorum's objects occupy on each data
// plane, which is the fleet identity itself: one string names the namespace,
// seeds the target-group name ("<id>-tg") and is the listener tag value.
func (r *EtcdClusterReconciler) fleetNamespace(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) string {
	return r.fleetIdentity(ctx, q)
}

// fleetIdentityResolved reports whether the management cluster identity a
// fleet-global name depends on is readable. A pass that cannot resolve it
// returns before any plane write.
func (r *EtcdClusterReconciler) fleetIdentityResolved(ctx context.Context) bool {
	return r.clusterID(ctx) != ""
}

// cleanupNamespace is the namespace to delete on a plane: the identity the
// quorum last recorded, so a finalizer retires exactly what projection created
// even if the management cluster identity became unreadable, else the derived
// one. A quorum deleted before it ever published an identity projected nothing.
func (r *EtcdClusterReconciler) cleanupNamespace(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) string {
	if q.Status.Fleet.ID != "" {
		return q.Status.Fleet.ID
	}
	return r.fleetNamespace(ctx, q)
}

// recordFleetIdentity publishes status.fleet.id (#54, OD-5): the report a
// harness or an operator reads instead of recomputing the derivation. It is
// written before projection, so it is available from the first pass and never
// lags the namespace it names.
func (r *EtcdClusterReconciler) recordFleetIdentity(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) {
	id := r.fleetIdentity(ctx, q)
	if q.Status.Fleet.ID == id {
		return
	}
	q.Status.Fleet = etcdclusterv1alpha1.FleetStatus{ID: id}
	if err := r.persistStatus(ctx, q); err != nil {
		logf.FromContext(ctx).Error(err, "Failed to publish the quorum's fleet identity", "fleetID", id)
	}
}
