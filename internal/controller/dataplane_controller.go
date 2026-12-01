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
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

const (
	// dataplaneFinalizer holds a Dataplane's deletion until every
	// EtcdCluster member has been evacuated off it and the projections
	// left on it are cleaned up (ADR-0027).
	dataplaneFinalizer = "etcd-multicluster.managed.openshift.io/dataplane-evacuation"

	requeueEvacuating = 10 * time.Second
	probeTimeout      = 5 * time.Second

	// zoneTimeout bounds one zone hydration: a cold lookup is an
	// assume-role, DescribeCluster and DescribeSubnets in sequence.
	zoneTimeout = 20 * time.Second
)

// DataplaneReconciler keeps a Dataplane's status current and, once the
// Dataplane is deleted, drains it. Deleting a Dataplane now means "the
// clusters placed on it re-select": each EtcdCluster's controller sees
// the plane as a gap in its current placement, admits a replacement
// into status.placement.target, and its membership engine runs the
// ADR-0021 add-then-remove replacement. This reconciler writes no
// cluster spec — a controller must not write the spec of a resource it
// does not reconcile (#42, ND3') — it only reports each cluster's
// progress and holds the finalizer until nothing is left on the plane
// (ADR-0027).
type DataplaneReconciler struct {
	client.Client
	// APIReader bypasses the informer cache for kubeconfig Secret reads:
	// with --watch-namespace the cache is scoped to the hub's namespace,
	// but the Dataplane's kubeconfig Secret may live elsewhere.
	APIReader client.Reader
	Scheme    *runtime.Scheme
	Recorder  record.EventRecorder
	dataplane *dataplaneCache

	// AWSRegion is the operator's --aws-region: the fallback region for
	// Dataplanes whose spec.sts.region is empty (#18, ADR-0035).
	AWSRegion string

	// AWSSTSRoleARN is the operator's --aws-sts-role-arn: the role assumed
	// for sts-auth Dataplanes that set no per-plane spec.sts.roleARN
	// override (#18, ADR-0035).
	AWSSTSRoleARN string

	// PlaneLimits is the operator's --dataplane-qps/--dataplane-burst, applied
	// to the clients this reconciler builds to probe its planes (#36).
	PlaneLimits PlaneLimits
}

// +kubebuilder:rbac:groups=etcd-multicluster.managed.openshift.io,resources=dataplanes,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=etcd-multicluster.managed.openshift.io,resources=dataplanes/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=etcd-multicluster.managed.openshift.io,resources=dataplanes/finalizers,verbs=update
// +kubebuilder:rbac:groups=etcd-multicluster.managed.openshift.io,resources=etcdclusters,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=core,resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch

// Reconcile registers the finalizer and reports status for a live
// Dataplane, and evacuates a deleted one.
func (r *DataplaneReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var dp etcdclusterv1alpha1.Dataplane
	if err := r.Get(ctx, req.NamespacedName, &dp); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if dp.DeletionTimestamp.IsZero() {
		if !containsString(dp.Finalizers, dataplaneFinalizer) {
			dp.Finalizers = append(dp.Finalizers, dataplaneFinalizer)
			if err := r.Update(ctx, &dp); err != nil {
				return ctrl.Result{}, err
			}
		}
		return r.reconcileActive(ctx, &dp)
	}
	if !containsString(dp.Finalizers, dataplaneFinalizer) {
		return ctrl.Result{}, nil
	}
	var clusters etcdclusterv1alpha1.EtcdClusterList
	if err := r.List(ctx, &clusters); err != nil {
		return ctrl.Result{}, err
	}
	return r.evacuate(ctx, &dp, clusters.Items, clustersPlacedOn(clusters.Items, dp.Name))
}

// reconcileActive records whether the Dataplane's API answers, how many
// members it hosts, and — per reconciled zone — how many it hosts there
// (#53, ADR-0048).
func (r *DataplaneReconciler) reconcileActive(ctx context.Context, dp *etcdclusterv1alpha1.Dataplane) (ctrl.Result, error) {

	before := dp.Status.DeepCopy()
	r.hydrateZones(ctx, dp)
	total, byZone, err := r.countMembers(ctx, dp)
	if err != nil {
		dp.Status.Members = nil
		for i := range dp.Status.Zones {
			dp.Status.Zones[i].Members = nil
		}
		meta.SetStatusCondition(&dp.Status.Conditions, metav1.Condition{
			Type: etcdclusterv1alpha1.ConditionDataplaneReady, Status: metav1.ConditionFalse,
			Reason: "Unreachable", Message: err.Error(), ObservedGeneration: dp.Generation,
		})
	} else {
		dp.Status.Members = &total
		for i := range dp.Status.Zones {
			count := byZone[dp.Status.Zones[i].Name]
			dp.Status.Zones[i].Members = &count
		}
		meta.SetStatusCondition(&dp.Status.Conditions, metav1.Condition{
			Type: etcdclusterv1alpha1.ConditionDataplaneReady, Status: metav1.ConditionTrue,
			Reason: "Reachable", Message: "kubeconfig resolves and the data plane API answers",
			ObservedGeneration: dp.Generation,
		})
	}
	if err := r.updateStatus(ctx, dp, before); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: requeueSteady}, nil
}

// hydrateZones records the availability zones an STS-profile plane can
// place members in (#8, ADR-0036). Zones are advisory, observed data: a
// failed lookup is logged and the previous zones are kept for the next
// cycle, so an ec2:DescribeSubnets outage never flips a plane NotReady or
// empties the table clusterZone placement depends on. A plane that cannot
// report zones (the kubeconfig profile) has none.
func (r *DataplaneReconciler) hydrateZones(ctx context.Context, dp *etcdclusterv1alpha1.Dataplane) {
	cctx, cancel := context.WithTimeout(ctx, zoneTimeout)
	defer cancel()
	zones, supported, err := r.dataplane.dpZones(cctx, dp)
	switch {
	case err != nil:
		logf.FromContext(ctx).Error(err, "Zone hydration failed; keeping the previous zones", "dataplane", dp.Name)
	case !supported:
		dp.Status.Zones = nil
	default:
		dp.Status.Zones = zones
	}
}

// evacuate drains a deleted Dataplane. It swaps nothing: the clusters
// placed on the plane re-select on their own reconciles — the member is
// removed from raft and its projection deleted by the EtcdCluster
// controller's membership engine once its replacement has joined — and
// the finalizer is released only when no cluster places a member on the
// plane any more and the projections are gone. A cluster that cannot
// re-select (no eligible plane, or none with a compatible zone) blocks
// the drain with a named reason: blocking is safe, guessing is not.
func (r *DataplaneReconciler) evacuate(ctx context.Context, dp *etcdclusterv1alpha1.Dataplane,
	all []etcdclusterv1alpha1.EtcdCluster, placed []etcdclusterv1alpha1.EtcdCluster) (ctrl.Result, error) {

	log := logf.FromContext(ctx).WithValues("dataplane", dp.Name)
	before := dp.Status.DeepCopy()

	if len(placed) == 0 {
		residue, err := r.projectionResidue(ctx, dp, all)
		if err != nil || len(residue) > 0 {
			var msg string
			if err != nil {
				msg = fmt.Sprintf("members evacuated; cannot yet verify projections are gone from %s: %v", dp.Name, err)
			} else {
				msg = fmt.Sprintf("members evacuated; projections of %s still on %s", strings.Join(residue, ", "), dp.Name)
			}
			r.setEvacuation(dp, metav1.ConditionTrue, "CleaningUp", msg, metav1.ConditionFalse, reasonNotBlocked, "no cluster needs a spare")
			if uerr := r.updateStatus(ctx, dp, before); uerr != nil {
				return ctrl.Result{}, uerr
			}
			return ctrl.Result{RequeueAfter: requeueEvacuating}, nil
		}
		controllerRemoveFinalizer(dp)
		if err := r.Update(ctx, dp); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		r.event(dp, "Normal", "Evacuated", fmt.Sprintf("Dataplane %s is drained; finalizer released", dp.Name))
		log.Info("Dataplane evacuated; finalizer released")
		return ctrl.Result{}, nil
	}

	var dps etcdclusterv1alpha1.DataplaneList
	if err := r.List(ctx, &dps); err != nil {
		return ctrl.Result{}, err
	}

	var waiting, blocked, zoneBlocked []string
	for i := range placed {
		c := &placed[i]
		key := clusterKey(c)
		if !c.DeletionTimestamp.IsZero() {
			// The cluster's own finalizer tears its projection down.
			waiting = append(waiting, key+" (being deleted)")
			continue
		}
		if why := notEvacuable(c); why != "" {
			waiting = append(waiting, fmt.Sprintf("%s (%s)", key, why))
			continue
		}
		if spare := reselectedTo(c, dp.Name); spare != "" {
			waiting = append(waiting, fmt.Sprintf("%s (replacement onto %s in progress)", key, spare))
			continue
		}
		choice := pickReplacement(dps.Items, all, c, dp.Name)
		if choice.name == "" {
			if choice.reason == reasonNoZoneCompatibleSpare {
				zoneBlocked = append(zoneBlocked, fmt.Sprintf("%s: %s", key, choice.detail))
			} else {
				blocked = append(blocked, key)
			}
			continue
		}
		// The cluster can re-select; its own controller admits the
		// replacement on its next reconcile.
		waiting = append(waiting, fmt.Sprintf("%s (re-selection onto %s pending)", key, choice.name))
	}

	blockedStatus, blockedReason, blockedMsg := metav1.ConditionFalse, reasonNotBlocked, "every cluster has a spare or is replacing"
	if len(blocked) > 0 || len(zoneBlocked) > 0 {
		blockedStatus = metav1.ConditionTrue
		var parts []string
		if len(blocked) > 0 {
			blockedReason = reasonNoSpare
			parts = append(parts, fmt.Sprintf("no spare Dataplane (ready, not deleting, not already in the cluster) for %s",
				strings.Join(blocked, ", ")))
		}
		if len(zoneBlocked) > 0 {
			if blockedReason == reasonNotBlocked {
				blockedReason = reasonNoZoneCompatibleSpare
			}
			parts = append(parts, "no zone-compatible spare Dataplane (failureDomain clusterZone) for "+strings.Join(zoneBlocked, "; "))
		}
		blockedMsg = strings.Join(parts, "; ") + "; the finalizer stays until one exists"
	}
	evacMsg := fmt.Sprintf("draining %s: %d cluster(s) still placed", dp.Name, len(placed))
	if len(waiting) > 0 {
		evacMsg += "; " + strings.Join(waiting, ", ")
	}
	r.setEvacuation(dp, metav1.ConditionTrue, "Draining", evacMsg, blockedStatus, blockedReason, blockedMsg)
	if err := r.updateStatus(ctx, dp, before); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: requeueEvacuating}, nil
}

// reselectedTo names the plane a cluster has already re-selected to take
// over from the retiring one: the first target plane that is neither a
// current plane nor the retiring plane itself.
func reselectedTo(c *etcdclusterv1alpha1.EtcdCluster, retiring string) string {
	current := placementPlaneSet(c.Status.Placement.Current)
	for _, t := range c.Status.Placement.Target {
		if t.Name != retiring && !current[t.Name] {
			return t.Name
		}
	}
	return ""
}

func (r *DataplaneReconciler) setEvacuation(dp *etcdclusterv1alpha1.Dataplane,
	evacStatus metav1.ConditionStatus, evacReason, evacMsg string,
	blockedStatus metav1.ConditionStatus, blockedReason, blockedMsg string) {
	meta.SetStatusCondition(&dp.Status.Conditions, metav1.Condition{
		Type: etcdclusterv1alpha1.ConditionDataplaneEvacuating, Status: evacStatus,
		Reason: evacReason, Message: evacMsg, ObservedGeneration: dp.Generation,
	})
	meta.SetStatusCondition(&dp.Status.Conditions, metav1.Condition{
		Type: etcdclusterv1alpha1.ConditionDataplaneEvacuationBlocked, Status: blockedStatus,
		Reason: blockedReason, Message: blockedMsg, ObservedGeneration: dp.Generation,
	})
}

func (r *DataplaneReconciler) updateStatus(ctx context.Context, dp *etcdclusterv1alpha1.Dataplane,
	before *etcdclusterv1alpha1.DataplaneStatus) error {
	if equality.Semantic.DeepEqual(*before, dp.Status) {
		return nil
	}
	return r.Status().Update(ctx, dp)
}

func (r *DataplaneReconciler) event(obj runtime.Object, t, reason, msg string) {
	if r.Recorder != nil {
		r.Recorder.Event(obj, t, reason, msg)
	}
}

// countMembers reads the Dataplane's API and counts the Member objects
// the plane hosts — every quorum's, whichever hub projected it — in total
// and per reconciled availability zone (#53, ADR-0048). The member list
// is both the reachability probe and the status count: Dataplanes are
// cluster-scoped and shared, so the plane itself is the only source
// every hub agrees on (a hub's own EtcdCluster list under-reports a plane
// another hub also uses). A Member's zone is its immutable spec.zone when
// set — counted even while the member is still Pending — or, for a
// legacy member without one, the topology.kubernetes.io/zone label of
// its scheduled node; the NodeList that resolves those runs only when
// some member needs it, and a plane that cannot be read keeps no guessed
// number, total or per zone. It requires no Ready schedulable node: the
// control operator does not select nodes (ADR-0036), and a plane that
// scales from zero — Karpenter on Auto Mode launches the node for a
// pending member pod — is placeable with none.
func (r *DataplaneReconciler) countMembers(ctx context.Context, dp *etcdclusterv1alpha1.Dataplane) (int32, map[string]int32, error) {
	remote, err := r.dataplane.dpClient(ctx, r.freshReader(), dp)
	if err != nil {
		return 0, nil, err
	}
	cctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	var members memberv1alpha1.MemberList
	if err := remote.List(cctx, &members); err != nil {
		return 0, nil, fmt.Errorf("listing members on %s: %w", dp.Name, err)
	}
	byZone := make(map[string]int32, len(dp.Status.Zones))
	var unzonedNodes []string
	for i := range members.Items {
		m := &members.Items[i]
		if m.Spec.Zone != "" {
			byZone[m.Spec.Zone]++
			continue
		}
		if m.Status.NodeName != "" {
			unzonedNodes = append(unzonedNodes, m.Status.NodeName)
		}
	}
	if len(dp.Status.Zones) > 0 && len(unzonedNodes) > 0 {
		var nodes corev1.NodeList
		if err := remote.List(cctx, &nodes); err != nil {
			return 0, nil, fmt.Errorf("listing nodes on %s: %w", dp.Name, err)
		}
		zones := make(map[string]string, len(nodes.Items))
		for i := range nodes.Items {
			zones[nodes.Items[i].Name] = nodeZone(&nodes.Items[i])
		}
		for _, name := range unzonedNodes {
			if z := zones[name]; z != "" {
				byZone[z]++
			}
		}
	}
	return int32(len(members.Items)), byZone, nil //nolint:gosec // a plane hosts far fewer than 2^31 members
}

// projectionResidue names the clusters that used the Dataplane and still
// have their projection namespace on it. Retired planes are cleaned by
// the EtcdCluster controller through the Dataplane object, so it must
// stay resolvable until that is done. A plane a KNOWN cluster used but
// that cannot be verified returns an error and keeps the finalizer:
// blocking is safe, guessing is not.
//
// The per-cluster view is not the whole plane: Dataplanes are
// cluster-scoped and shared, and a namespaced control operator (a second
// hub on the same fleet) lists only its own namespaces' EtcdClusters.
// When the plane's API resolves, the release condition therefore also
// holds on what the plane ITSELF hosts — any Member of any quorum still
// projected there keeps the finalizer, whoever owns it (observed live:
// the second hub's operator released dp3's finalizer the moment its own
// quorum left, while the first hub's quorums were still placed on the
// plane; their reconciles then failed on the vanished Dataplane and the
// evacuation deadlocked).
func (r *DataplaneReconciler) projectionResidue(ctx context.Context, dp *etcdclusterv1alpha1.Dataplane,
	all []etcdclusterv1alpha1.EtcdCluster) ([]string, error) {

	remote, remoteErr := r.dataplane.dpClient(ctx, r.freshReader(), dp)
	var residue []string
	for i := range all {
		c := &all[i]
		if !knowsDataplane(c, dp.Name) {
			continue
		}
		if remoteErr != nil {
			// A cluster this operator knows still has its projection
			// namespace on a plane that cannot be verified: not guessed
			// clean.
			return nil, remoteErr
		}
		cctx, cancel := context.WithTimeout(ctx, probeTimeout)
		var ns corev1.Namespace
		err := remote.Get(cctx, client.ObjectKey{Name: c.Name}, &ns)
		cancel()
		switch {
		case apierrors.IsNotFound(err):
		case err != nil:
			return nil, fmt.Errorf("checking namespace %s on %s: %w", c.Name, dp.Name, err)
		default:
			residue = append(residue, clusterKey(c))
		}
	}
	if remoteErr != nil {
		// No cluster this operator can see used the plane, and the plane
		// itself is unverifiable: nothing more to check here.
		return residue, nil
	}
	// The plane-wide member check: namespace-agnostic truth about what is
	// still projected on the plane, beyond the clusters this operator can
	// see.
	var members memberv1alpha1.MemberList
	cctx, cancel := context.WithTimeout(ctx, probeTimeout)
	err := remote.List(cctx, &members)
	cancel()
	if err != nil {
		return nil, fmt.Errorf("listing members on %s: %w", dp.Name, err)
	}
	if len(members.Items) > 0 {
		residue = append(residue, fmt.Sprintf("%d member projection(s) on %s", len(members.Items), dp.Name))
	}
	return residue, nil
}

// notEvacuable says why a cluster may not take another membership change
// now, or "" when it may. A replacement is only safe from a settled,
// healthy quorum that has already acted on its current spec - otherwise
// a second replacement could land on top of an unfinished first and
// cost quorum.
func notEvacuable(c *etcdclusterv1alpha1.EtcdCluster) string {
	healthy := meta.FindStatusCondition(c.Status.Conditions, conditionQuorumHealthy)
	if healthy == nil || healthy.Status != metav1.ConditionTrue {
		return "quorum not healthy"
	}
	if healthy.ObservedGeneration != c.Generation {
		return "current spec not yet reconciled"
	}
	for _, t := range []string{conditionScaling, conditionUpdating, conditionDriftRolling} {
		cond := meta.FindStatusCondition(c.Status.Conditions, t)
		if cond == nil || cond.Status != metav1.ConditionTrue {
			continue
		}
		if t == conditionUpdating && cond.Reason == reasonReplacing {
			// A replacement roll is join-first (#42, ND8): every member it
			// adds is a learner that catches up before anything is
			// removed, so the failure tolerance never dips and an
			// evacuation may proceed through it — without this carve-out
			// a Dataplane deleted mid-roll would hold its own replacement
			// until the roll completes and the roll would wait on the
			// held replacement forever. An in-place roll restarts members
			// and still holds.
			continue
		}
		if t == conditionDriftRolling {
			// A drift roll restarts members one at a time (#48): its
			// restart window has one member down, so evacuating another
			// member's plane would drop the quorum below its failure
			// tolerance.
			return "drift roll in progress"
		}
		return strings.ToLower(t) + " in progress"
	}
	return ""
}

// reasonNotBlocked is the EvacuationBlocked condition's healthy value;
// the blocking reasons (NoSpareDataplane, NoZoneCompatibleSpare) live
// with the placement selector in placement.go.
const reasonNotBlocked = "NotBlocked"

func clusterKey(c *etcdclusterv1alpha1.EtcdCluster) string { return c.Namespace + "/" + c.Name }

// clustersPlacedOn returns the clusters with a member placed on the
// Dataplane: its name appears in status.placement.current (the member
// runs there) or target (a replacement is converging there). A member
// leaves current only after it is out of the raft member list and its
// projection is gone, so an empty result means the plane is drained.
func clustersPlacedOn(all []etcdclusterv1alpha1.EtcdCluster, name string) []etcdclusterv1alpha1.EtcdCluster {
	var placed []etcdclusterv1alpha1.EtcdCluster
	for _, c := range all {
		if placementPlanes(&c)[name] {
			placed = append(placed, c)
		}
	}
	return placed
}

// knowsDataplane reports whether the cluster's history includes the
// Dataplane.
func knowsDataplane(c *etcdclusterv1alpha1.EtcdCluster, name string) bool {
	for _, d := range c.Status.KnownDataplanes {
		if d.Name == name {
			return true
		}
	}
	return false
}

func controllerRemoveFinalizer(dp *etcdclusterv1alpha1.Dataplane) {
	dp.Finalizers = removeString(dp.Finalizers, dataplaneFinalizer)
}

// clusterToDataplanes maps an EtcdCluster event to the Dataplanes it
// uses or has used, so their evacuation re-evaluates when the cluster's
// health or placement changes.
func clusterToDataplanes(_ context.Context, obj client.Object) []reconcile.Request {
	c, ok := obj.(*etcdclusterv1alpha1.EtcdCluster)
	if !ok {
		return nil
	}
	seen := map[string]bool{}
	var reqs []reconcile.Request
	for _, d := range allDataplaneRefs(c) {
		if !seen[d.Name] {
			seen[d.Name] = true
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKey{Name: d.Name}})
		}
	}
	return reqs
}

// freshReader returns the uncached API reader when the manager provided
// one, so kubeconfig Secrets are visible even under a namespace-scoped
// cache.
func (r *DataplaneReconciler) freshReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// SetupWithManager sets up the controller with the Manager.
func (r *DataplaneReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Recorder == nil {
		// core/v1 Events on purpose: the harness asserts records with
		// `kubectl get events`, which reads core/v1 only. The events.k8s.io/v1
		// migration changes that surface and is tracked on #30.
		r.Recorder = mgr.GetEventRecorderFor("dataplane-controller") //nolint:staticcheck // EventRecorder v1 migration is #30.
	}
	if r.APIReader == nil {
		r.APIReader = mgr.GetAPIReader()
	}
	if r.dataplane == nil {
		r.dataplane = newDataplaneCache(r.AWSRegion, r.AWSSTSRoleARN)
		r.dataplane.limits = r.PlaneLimits
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&etcdclusterv1alpha1.Dataplane{}).
		Watches(&etcdclusterv1alpha1.EtcdCluster{}, handler.EnqueueRequestsFromMapFunc(clusterToDataplanes)).
		Named("dataplane").
		Complete(r)
}
