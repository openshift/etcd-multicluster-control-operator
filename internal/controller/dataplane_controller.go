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
// Dataplane is deleted, drains it: every EtcdCluster placed on it is
// moved to a spare Dataplane by swapping the name in spec.dataplanes —
// the EtcdCluster controller then runs the ADR-0021 add-then-remove
// replacement — and the finalizer is released only when nothing is left
// on the plane (ADR-0027).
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

	var clusters etcdclusterv1alpha1.EtcdClusterList
	if err := r.List(ctx, &clusters); err != nil {
		return ctrl.Result{}, err
	}
	placed := clustersPlacedOn(clusters.Items, dp.Name)

	if dp.DeletionTimestamp.IsZero() {
		if !containsString(dp.Finalizers, dataplaneFinalizer) {
			dp.Finalizers = append(dp.Finalizers, dataplaneFinalizer)
			if err := r.Update(ctx, &dp); err != nil {
				return ctrl.Result{}, err
			}
		}
		return r.reconcileActive(ctx, &dp, placed)
	}
	if !containsString(dp.Finalizers, dataplaneFinalizer) {
		return ctrl.Result{}, nil
	}
	return r.evacuate(ctx, &dp, clusters.Items, placed)
}

// reconcileActive records which clusters sit on the Dataplane and whether
// its API answers.
func (r *DataplaneReconciler) reconcileActive(ctx context.Context, dp *etcdclusterv1alpha1.Dataplane,
	placed []etcdclusterv1alpha1.EtcdCluster) (ctrl.Result, error) {

	before := dp.Status.DeepCopy()
	dp.Status.ActiveClusters = clusterKeys(placed)
	r.hydrateZones(ctx, dp)
	if err := r.probe(ctx, dp); err != nil {
		meta.SetStatusCondition(&dp.Status.Conditions, metav1.Condition{
			Type: etcdclusterv1alpha1.ConditionDataplaneReady, Status: metav1.ConditionFalse,
			Reason: "Unreachable", Message: err.Error(), ObservedGeneration: dp.Generation,
		})
	} else {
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

// evacuate drains a deleted Dataplane: swap it out of every cluster that
// places a member on it, then wait for the replacement members to join and
// the retired projections to disappear before releasing the finalizer.
func (r *DataplaneReconciler) evacuate(ctx context.Context, dp *etcdclusterv1alpha1.Dataplane,
	all []etcdclusterv1alpha1.EtcdCluster, placed []etcdclusterv1alpha1.EtcdCluster) (ctrl.Result, error) {

	log := logf.FromContext(ctx).WithValues("dataplane", dp.Name)
	before := dp.Status.DeepCopy()
	dp.Status.ActiveClusters = clusterKeys(placed)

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
		choice := pickSpare(dps.Items, c, dp.Name)
		if choice.name == "" {
			if choice.reason == reasonNoZoneCompatibleSpare {
				zoneBlocked = append(zoneBlocked, fmt.Sprintf("%s: %s", key, choice.detail))
			} else {
				blocked = append(blocked, key)
			}
			continue
		}
		spare := choice.name
		if err := r.swapDataplane(ctx, c, dp.Name, spare); err != nil {
			return ctrl.Result{}, err
		}
		r.event(dp, "Normal", "EvacuatingCluster",
			fmt.Sprintf("Replacing %s with %s in EtcdCluster %s", dp.Name, spare, key))
		r.event(c, "Normal", "DataplaneEvacuation",
			fmt.Sprintf("Dataplane %s is being deleted; replacing it with %s", dp.Name, spare))
		log.Info("Swapped retiring Dataplane for a spare", "etcdcluster", key, "spare", spare)
		waiting = append(waiting, fmt.Sprintf("%s (replacement onto %s started)", key, spare))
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

// probe checks that the Dataplane's client resolves and its API answers.
// It no longer requires a Ready schedulable node: the control operator does
// not select nodes (ADR-0036), and a plane that scales from zero — Karpenter
// on Auto Mode launches the node for a pending member pod — is placeable with
// none.
func (r *DataplaneReconciler) probe(ctx context.Context, dp *etcdclusterv1alpha1.Dataplane) error {
	remote, err := r.dataplane.dpClient(ctx, r.freshReader(), dp)
	if err != nil {
		return err
	}
	cctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	var nodes corev1.NodeList
	if err := remote.List(cctx, &nodes, client.Limit(1)); err != nil {
		return fmt.Errorf("listing nodes on %s: %w", dp.Name, err)
	}
	return nil
}

// projectionResidue names the clusters that used the Dataplane and still
// have their projection namespace on it. Retired planes are cleaned by
// the EtcdCluster controller through the Dataplane object, so it must
// stay resolvable until that is done. An unverifiable plane returns an
// error and keeps the finalizer: blocking is safe, guessing is not.
func (r *DataplaneReconciler) projectionResidue(ctx context.Context, dp *etcdclusterv1alpha1.Dataplane,
	all []etcdclusterv1alpha1.EtcdCluster) ([]string, error) {

	var residue []string
	var remote client.Client
	for i := range all {
		c := &all[i]
		if !knowsDataplane(c, dp.Name) {
			continue
		}
		if remote == nil {
			var err error
			if remote, err = r.dataplane.dpClient(ctx, r.freshReader(), dp); err != nil {
				return nil, err
			}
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
	return residue, nil
}

// swapDataplane replaces one dataplane name with another in place,
// keeping the list order, under an optimistic lock so a concurrent edit
// is never clobbered.
func (r *DataplaneReconciler) swapDataplane(ctx context.Context, c *etcdclusterv1alpha1.EtcdCluster, from, to string) error {
	orig := c.DeepCopy()
	for i := range c.Spec.Dataplanes {
		if c.Spec.Dataplanes[i].Name == from {
			c.Spec.Dataplanes[i].Name = to
		}
	}
	return r.Patch(ctx, c, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}))
}

// notEvacuable says why a cluster may not take another membership change
// now, or "" when it may. A swap is only safe from a settled, healthy
// quorum that has already acted on its current spec — otherwise a second
// replacement could land on top of an unfinished first and cost quorum.
func notEvacuable(c *etcdclusterv1alpha1.EtcdCluster) string {
	healthy := meta.FindStatusCondition(c.Status.Conditions, conditionQuorumHealthy)
	if healthy == nil || healthy.Status != metav1.ConditionTrue {
		return "quorum not healthy"
	}
	if healthy.ObservedGeneration != c.Generation {
		return "current spec not yet reconciled"
	}
	for _, t := range []string{conditionScaling, conditionUpdating} {
		if cond := meta.FindStatusCondition(c.Status.Conditions, t); cond != nil && cond.Status == metav1.ConditionTrue {
			return strings.ToLower(t) + " in progress"
		}
	}
	return ""
}

// Reasons an evacuation can be blocked for a cluster (the
// EvacuationBlocked condition's reason).
const (
	reasonNoSpare               = "NoSpareDataplane"
	reasonNoZoneCompatibleSpare = "NoZoneCompatibleSpare"
	reasonNotBlocked            = "NotBlocked"
)

// spareChoice is pickSpare's verdict: the chosen plane, or why none was.
type spareChoice struct {
	// name is the chosen spare; empty when none qualifies.
	name string
	// reason distinguishes the two empty outcomes: reasonNoSpare (no ready
	// spare exists at all) and reasonNoZoneCompatibleSpare (ready spares
	// exist but none can host the replacement member in a free zone).
	reason string
	// detail explains a zone-blocked outcome: the zones the cluster's
	// surviving members hold and what each rejected spare offers.
	detail string
}

// pickSpare chooses the Dataplane to take over from the retiring one:
// ready, not itself being deleted and not already hosting a member of the
// cluster; ties break on name so the choice is deterministic.
//
// Under failureDomain clusterZone a spare must also be able to place the
// replacement member in a zone the surviving members do not hold (#8,
// ADR-0036, strict): one whose status.zones offer at least one such zone.
// The retiring member's own zone counts as free — it leaves when the
// replacement is done. A spare with no reconciled zones is not admitted,
// and neither is any spare while a surviving member's zone is unobserved:
// the policy cannot be verified, and blocking is safe, guessing is not.
// When no spare qualifies the choice is empty with the reason that tells
// "no spare at all" from "no zone-compatible spare"; the caller leaves
// the spec alone and holds the finalizer. Under cluster zones play no part.
func pickSpare(dps []etcdclusterv1alpha1.Dataplane, c *etcdclusterv1alpha1.EtcdCluster, retiring string) spareChoice {
	inCluster := map[string]bool{}
	for _, d := range c.Spec.Dataplanes {
		inCluster[d.Name] = true
	}
	var ready []*etcdclusterv1alpha1.Dataplane
	for i := range dps {
		d := &dps[i]
		if d.Name == retiring || inCluster[d.Name] || !d.DeletionTimestamp.IsZero() {
			continue
		}
		if cond := meta.FindStatusCondition(d.Status.Conditions, etcdclusterv1alpha1.ConditionDataplaneReady); cond == nil ||
			cond.Status != metav1.ConditionTrue {
			continue
		}
		ready = append(ready, d)
	}
	if len(ready) == 0 {
		return spareChoice{reason: reasonNoSpare}
	}
	slices.SortFunc(ready, func(a, b *etcdclusterv1alpha1.Dataplane) int { return strings.Compare(a.Name, b.Name) })
	if c.Spec.FailureDomainPolicy() != etcdclusterv1alpha1.FailureDomainClusterZone {
		return spareChoice{name: ready[0].Name}
	}

	occupied := map[string]bool{}
	var unobserved []string
	for _, m := range c.Status.MemberStatuses {
		if m.DataPlane == retiring {
			continue
		}
		if m.Zone == "" {
			unobserved = append(unobserved, m.Name)
			continue
		}
		occupied[m.Zone] = true
	}
	if len(unobserved) > 0 {
		return spareChoice{reason: reasonNoZoneCompatibleSpare,
			detail: fmt.Sprintf("the zone of surviving member(s) %s has not been observed, so a spare's zone cannot be checked",
				strings.Join(unobserved, ", "))}
	}
	var rejected []string
	for _, d := range ready {
		offered := zoneNames(d.Status.Zones)
		for _, z := range offered {
			if !occupied[z] {
				return spareChoice{name: d.Name}
			}
		}
		if len(offered) == 0 {
			rejected = append(rejected, d.Name+" (no reconciled zones)")
		} else {
			rejected = append(rejected, fmt.Sprintf("%s (%s)", d.Name, strings.Join(offered, ",")))
		}
	}
	return spareChoice{reason: reasonNoZoneCompatibleSpare,
		detail: fmt.Sprintf("the cluster's other members occupy zones [%s]; rejected spares: %s",
			strings.Join(sortedKeys(occupied), " "), strings.Join(rejected, ", "))}
}

func clusterKey(c *etcdclusterv1alpha1.EtcdCluster) string { return c.Namespace + "/" + c.Name }

func clusterKeys(cs []etcdclusterv1alpha1.EtcdCluster) []string {
	keys := make([]string, 0, len(cs))
	for i := range cs {
		keys = append(keys, clusterKey(&cs[i]))
	}
	slices.Sort(keys)
	return keys
}

// clustersPlacedOn returns the clusters whose spec lists the Dataplane.
func clustersPlacedOn(all []etcdclusterv1alpha1.EtcdCluster, name string) []etcdclusterv1alpha1.EtcdCluster {
	var placed []etcdclusterv1alpha1.EtcdCluster
	for _, c := range all {
		for _, d := range c.Spec.Dataplanes {
			if d.Name == name {
				placed = append(placed, c)
				break
			}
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
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&etcdclusterv1alpha1.Dataplane{}).
		Watches(&etcdclusterv1alpha1.EtcdCluster{}, handler.EnqueueRequestsFromMapFunc(clusterToDataplanes)).
		Named("dataplane").
		Complete(r)
}
