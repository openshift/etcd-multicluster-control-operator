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

package v1alpha1

import (
	"context"
	"fmt"
	"slices"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/version"
)

// etcdClusterGroupKind names EtcdCluster in the Invalid errors admission
// returns.
var etcdClusterGroupKind = schema.GroupKind{Group: "etcd-multicluster.managed.openshift.io", Kind: "EtcdCluster"}

// nolint:unused
// log is for logging in this package.
var etcdclusterlog = logf.Log.WithName("etcdcluster-resource")

// SetupEtcdClusterWebhookWithManager registers the webhook for EtcdCluster in the manager.
func SetupEtcdClusterWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &etcdclusterv1alpha1.EtcdCluster{}).
		WithValidator(&EtcdClusterCustomValidator{Client: mgr.GetClient()}).
		Complete()
}

// +kubebuilder:webhook:path=/validate-etcd-multicluster-managed-openshift-io-v1alpha1-etcdcluster,mutating=false,failurePolicy=fail,sideEffects=None,groups=etcd-multicluster.managed.openshift.io,resources=etcdclusters,verbs=create;update,versions=v1alpha1,name=vetcdcluster-v1alpha1.kb.io,admissionReviewVersions=v1

// EtcdClusterCustomValidator validates EtcdCluster resources: the
// declared versions must be comparable X.Y.Z cores
// (spec.deliveredVersion always, spec.etcdVersion when set), the
// delivered version may never move backwards and may not be raised
// without a new spec.image (#42, ADR-0038: a declaration may not run
// ahead of its delivery), and the optional etcd line, when set from
// empty, may not sit below the versions the members report
// (ADR-0018, amended by ADR-0025: the comparison uses the explicit
// version fields because digest-pinned images carry no parseable tag).
// Every newly referenced Dataplane must exist and must not be
// deleting (ADR-0027), and under failureDomain clusterZone must have
// reconciled zones; failureDomain itself is immutable (#8, ADR-0036).
type EtcdClusterCustomValidator struct {
	// Client reads Dataplane objects to verify references.
	Client client.Reader
}

// ValidateCreate implements admission.Validator so a webhook will be registered for the type EtcdCluster.
func (v *EtcdClusterCustomValidator) ValidateCreate(ctx context.Context, obj *etcdclusterv1alpha1.EtcdCluster) (admission.Warnings, error) {
	etcdclusterlog.Info("Validation for EtcdCluster upon creation", "name", obj.GetName())
	if err := validateDeliveredVersion(obj); err != nil {
		return nil, err
	}
	if err := validateEtcdVersion(obj); err != nil {
		return nil, err
	}
	if err := validateShape(obj); err != nil {
		return nil, err
	}
	return nil, v.validateDataplaneReferences(ctx, nil, obj)
}

// ValidateUpdate implements admission.Validator so a webhook will be registered for the type EtcdCluster.
func (v *EtcdClusterCustomValidator) ValidateUpdate(ctx context.Context, oldObj, newObj *etcdclusterv1alpha1.EtcdCluster) (admission.Warnings, error) {
	etcdclusterlog.Info("Validation for EtcdCluster upon update", "name", newObj.GetName())

	if err := validateDeliveredVersion(newObj); err != nil {
		return nil, err
	}
	if err := validateEtcdVersion(newObj); err != nil {
		return nil, err
	}
	if err := validateShape(newObj); err != nil {
		return nil, err
	}
	if err := validateFailureDomainImmutable(oldObj, newObj); err != nil {
		return nil, err
	}
	if err := validateDataplaneTransition(oldObj, newObj); err != nil {
		return nil, err
	}
	if err := v.validateDataplaneReferences(ctx, oldObj, newObj); err != nil {
		return nil, err
	}
	if err := validateDeliveredForwardOnly(oldObj, newObj); err != nil {
		return nil, err
	}
	if err := validateDeliveredImageMove(oldObj, newObj); err != nil {
		return nil, err
	}
	return nil, validateEtcdVersionTransition(oldObj, newObj)
}

// ValidateDelete implements admission.Validator so a webhook will be registered for the type EtcdCluster.
func (v *EtcdClusterCustomValidator) ValidateDelete(_ context.Context, obj *etcdclusterv1alpha1.EtcdCluster) (admission.Warnings, error) {
	etcdclusterlog.Info("Validation for EtcdCluster upon deletion", "name", obj.GetName())
	return nil, nil
}

// validateDeliveredVersion requires a parseable X.Y.Z core so every
// admitted quorum participates in delivered ordering (#42). Pre-release
// strings are rejected by shape: they carry no ordering the operator
// could rely on. The image reference itself is not parsed: digest pins
// carry no version.
func validateDeliveredVersion(obj *etcdclusterv1alpha1.EtcdCluster) error {
	if _, ok := version.Parse(obj.Spec.DeliveredVersion); ok {
		return nil
	}
	return apierrors.NewInvalid(
		etcdClusterGroupKind,
		obj.Name, field.ErrorList{
			field.Invalid(field.NewPath("spec", "deliveredVersion"), obj.Spec.DeliveredVersion,
				"deliveredVersion must be an X.Y.Z version (for example 5.1.0); pre-release strings are rejected"),
		})
}

// validateEtcdVersion requires a parseable X.Y.Z core whenever the
// optional etcd line is declared (ADR-0018/0025, #42). An omitted line
// is admitted: deliveredVersion carries the declared intent.
func validateEtcdVersion(obj *etcdclusterv1alpha1.EtcdCluster) error {
	if obj.Spec.EtcdVersion == "" {
		return nil
	}
	if _, ok := version.Parse(obj.Spec.EtcdVersion); ok {
		return nil
	}
	return apierrors.NewInvalid(
		etcdClusterGroupKind,
		obj.Name, field.ErrorList{
			field.Invalid(field.NewPath("spec", "etcdVersion"), obj.Spec.EtcdVersion,
				"etcdVersion must be an X.Y.Z version core (for example 3.6.16) when set"),
		})
}

// validateDeliveredForwardOnly rejects a delivered version below the
// floor of what the quorum has already declared or applied (#42): the
// floor is the maximum of the old spec and the old
// status.appliedVersion, each when parseable. A pre-#42 object without
// a parseable floor cannot be compared; the new field itself was
// already shape-checked.
func validateDeliveredForwardOnly(oldObj, newObj *etcdclusterv1alpha1.EtcdCluster) error {
	floor, haveFloor := version.Parse(oldObj.Spec.DeliveredVersion)
	if applied, ok := version.Parse(oldObj.Status.AppliedVersion); ok && (!haveFloor || floor.Before(applied)) {
		floor, haveFloor = applied, true
	}
	if !haveFloor {
		return nil
	}
	newV, _ := version.Parse(newObj.Spec.DeliveredVersion)
	if newV.Before(floor) {
		return apierrors.NewInvalid(
			etcdClusterGroupKind,
			newObj.Name, field.ErrorList{
				field.Invalid(field.NewPath("spec", "deliveredVersion"), newObj.Spec.DeliveredVersion,
					fmt.Sprintf("delivered version may never move backwards (was %s, applied %s, requested %s)",
						oldObj.Spec.DeliveredVersion, oldObj.Status.AppliedVersion, newObj.Spec.DeliveredVersion)),
			})
	}
	return nil
}

// validateDeliveredImageMove rejects raising deliveredVersion without
// changing spec.image (ND4, #42): a declaration may not run ahead of
// its delivery. A respin — the image changes while the delivered
// version stays — remains legal.
func validateDeliveredImageMove(oldObj, newObj *etcdclusterv1alpha1.EtcdCluster) error {
	oldV, oldOK := version.Parse(oldObj.Spec.DeliveredVersion)
	newV, newOK := version.Parse(newObj.Spec.DeliveredVersion)
	if !oldOK || !newOK || newV.Before(oldV) {
		// A backwards move is the forward-only rule's to reject; an
		// unparseable side belongs to a pre-#42 object.
		return nil
	}
	if oldV == newV || newObj.Spec.Image != oldObj.Spec.Image {
		return nil
	}
	return apierrors.NewInvalid(
		etcdClusterGroupKind,
		newObj.Name, field.ErrorList{
			field.Invalid(field.NewPath("spec", "deliveredVersion"), newObj.Spec.DeliveredVersion,
				"raising deliveredVersion requires a new spec.image: a declaration may not run ahead of its delivery"),
		})
}

// validateEtcdVersionTransition enforces the ordering rules of the
// optional etcd line (ADR-0018/0025, #42): clearing the line is
// admitted; setting it from empty is admitted only at or above the
// versions the members report; and the set-to-set case may never move
// backwards (etcd supports rolling upgrades only). An old object
// without a parseable line (pre-ADR-0025) cannot be compared; the new
// field itself was already shape-checked.
func validateEtcdVersionTransition(oldObj, newObj *etcdclusterv1alpha1.EtcdCluster) error {
	switch {
	case newObj.Spec.EtcdVersion == "":
		return nil
	case oldObj.Spec.EtcdVersion == "":
		return validateEtcdVersionAboveObserved(oldObj, newObj)
	}
	oldV, ok := version.Parse(oldObj.Spec.EtcdVersion)
	if !ok {
		return nil
	}
	newV, _ := version.Parse(newObj.Spec.EtcdVersion)
	if newV.Before(oldV) {
		return apierrors.NewInvalid(
			etcdClusterGroupKind,
			newObj.Name, field.ErrorList{
				field.Invalid(field.NewPath("spec", "etcdVersion"), newObj.Spec.EtcdVersion,
					fmt.Sprintf("etcd version downgrade from %s to %s is not allowed: etcd supports rolling upgrades only", oldV, newV)),
			})
	}
	return nil
}

// validateEtcdVersionAboveObserved rejects setting the etcd line from
// empty below the highest version any member reports through its
// health probe (#42): the fleet's observed state is the floor the
// declaration must meet. Unparseable reports are not floors.
func validateEtcdVersionAboveObserved(oldObj, newObj *etcdclusterv1alpha1.EtcdCluster) error {
	newV, _ := version.Parse(newObj.Spec.EtcdVersion)
	var highest version.Version
	var observed []string
	found := false
	for i := range oldObj.Status.MemberStatuses {
		reported := oldObj.Status.MemberStatuses[i].ServerVersion
		if reported == "" {
			continue
		}
		observed = append(observed, reported)
		if v, ok := version.Parse(reported); ok && (!found || highest.Before(v)) {
			highest, found = v, true
		}
	}
	if found && newV.Before(highest) {
		return apierrors.NewInvalid(
			etcdClusterGroupKind,
			newObj.Name, field.ErrorList{
				field.Invalid(field.NewPath("spec", "etcdVersion"), newObj.Spec.EtcdVersion,
					fmt.Sprintf("etcdVersion may not be set below the versions the members run (%s)",
						strings.Join(observed, ", "))),
			})
	}
	return nil
}

// validateShape enforces the size grammar (ADR-0019): members is 1 or 3,
// dataplanes matches the count, and the names are distinct and short
// enough to derive a member name from.
func validateShape(obj *etcdclusterv1alpha1.EtcdCluster) error {
	var errs field.ErrorList
	if obj.Spec.Members != 1 && obj.Spec.Members != 3 {
		errs = append(errs, field.Invalid(field.NewPath("spec", "members"), obj.Spec.Members,
			"quorum size must be 1 or 3"))
	}
	if len(obj.Spec.Dataplanes) != int(obj.Spec.Members) {
		errs = append(errs, field.Invalid(field.NewPath("spec", "dataplanes"), len(obj.Spec.Dataplanes),
			fmt.Sprintf("must list exactly %d dataplane(s) to match spec.members", obj.Spec.Members)))
	}
	seen := map[string]bool{}
	for i, dp := range obj.Spec.Dataplanes {
		if dp.Name == "" {
			errs = append(errs, field.Required(field.NewPath("spec", "dataplanes").Index(i), "dataplane name is required"))
			continue
		}
		if seen[dp.Name] {
			errs = append(errs, field.Duplicate(field.NewPath("spec", "dataplanes").Index(i), dp.Name))
		}
		seen[dp.Name] = true
		// Member names are clusterName-dataplaneName and must fit an
		// etcd member name and a DNS label (63 characters).
		if n := len(obj.Name) + 1 + len(dp.Name); n > maxMemberNameLength {
			errs = append(errs, field.Invalid(field.NewPath("spec", "dataplanes").Index(i).Child("name"), dp.Name,
				fmt.Sprintf("member name %s-%s would be %d characters; at most %d", obj.Name, dp.Name, n, maxMemberNameLength)))
		}
	}
	if len(errs) == 0 {
		return nil
	}
	return apierrors.NewInvalid(etcdClusterGroupKind, obj.Name, errs)
}

// maxMemberNameLength bounds clusterName-dataplaneName, which names the
// member, its Certificate and its projected Member.
const maxMemberNameLength = 63

// validateDataplaneReferences requires every newly referenced Dataplane to
// exist and not be deleting (ADR-0027). On create that is every entry; on
// update only entries added since the old object, so a cluster that still
// lists a retiring Dataplane — mid-evacuation, or being deleted itself —
// can still be updated and finalized. Nothing is checked on an object
// that is itself being deleted.
func (v *EtcdClusterCustomValidator) validateDataplaneReferences(ctx context.Context,
	oldObj, newObj *etcdclusterv1alpha1.EtcdCluster) error {

	if !newObj.DeletionTimestamp.IsZero() {
		return nil
	}
	existing := map[string]bool{}
	if oldObj != nil {
		existing = dataplaneNames(oldObj)
	}
	var errs field.ErrorList
	for i, ref := range newObj.Spec.Dataplanes {
		if ref.Name == "" || existing[ref.Name] {
			continue
		}
		path := field.NewPath("spec", "dataplanes").Index(i).Child("name")
		var dp etcdclusterv1alpha1.Dataplane
		switch err := v.Client.Get(ctx, client.ObjectKey{Name: ref.Name}, &dp); {
		case apierrors.IsNotFound(err):
			errs = append(errs, field.NotFound(path, ref.Name))
		case err != nil:
			errs = append(errs, field.InternalError(path, fmt.Errorf("reading Dataplane %s: %w", ref.Name, err)))
		case !dp.DeletionTimestamp.IsZero():
			errs = append(errs, field.Invalid(path, ref.Name,
				"Dataplane is being deleted and cannot take new members; choose another"))
		case newObj.Spec.FailureDomainPolicy() == etcdclusterv1alpha1.FailureDomainClusterZone && len(dp.Status.Zones) == 0:
			// Fail closed (#8, ADR-0036): the control operator cannot
			// place a member in a distinct zone of a plane whose zones
			// are unknown. Kubeconfig-profile planes never report zones.
			errs = append(errs, field.Invalid(field.NewPath("spec", "dataplanes").Index(i), ref.Name,
				fmt.Sprintf("plane %s has no reconciled zones; clusterZone requires zone-hydrated planes", ref.Name)))
		}
	}
	if len(errs) == 0 {
		return nil
	}
	return apierrors.NewInvalid(etcdClusterGroupKind,
		newObj.Name, errs)
}

// validateFailureDomainImmutable rejects any change of the failure domain
// policy after creation (#8, ADR-0036): flipping cluster to clusterZone on
// a live quorum has no rollout semantics (current placement may violate it
// and nothing drives re-placement), so changing policy means delete and
// recreate. An omitted field is the cluster default, so adding or removing
// the explicit default is not a change.
func validateFailureDomainImmutable(oldObj, newObj *etcdclusterv1alpha1.EtcdCluster) error {
	oldFD, newFD := oldObj.Spec.FailureDomainPolicy(), newObj.Spec.FailureDomainPolicy()
	if oldFD == newFD {
		return nil
	}
	return apierrors.NewInvalid(
		etcdClusterGroupKind,
		newObj.Name, field.ErrorList{
			field.Invalid(field.NewPath("spec", "failureDomain"), newFD,
				fmt.Sprintf("failureDomain is immutable: it was %s and cannot become %s; delete and recreate the EtcdCluster to change the policy", oldFD, newFD)),
		})
}

// validateDataplaneTransition enforces the transition grammar: growing
// must keep every existing member (superset); shrinking must keep only
// current members (subset); at the same size at most one data plane may
// be replaced per update — the replacement member joins as a learner
// and catches up before the retired member is removed.
func validateDataplaneTransition(oldObj, newObj *etcdclusterv1alpha1.EtcdCluster) error {
	oldSet := dataplaneNames(oldObj)
	newSet := dataplaneNames(newObj)

	var msg string
	switch {
	case len(newSet) == len(oldSet):
		switch removed := len(setDiff(oldSet, newSet)); removed {
		case 0:
			// unchanged
		case 1:
			// one-for-one member replacement
		default:
			msg = "at most one dataplane may be replaced per update: the replacement member joins as a learner and catches up before the retired member is removed"
		}
	case len(newSet) > len(oldSet):
		if !isSuperset(newSet, oldSet) {
			msg = "growing must keep every existing member: the new dataplane set must be a superset of the old"
		}
	default:
		if !isSuperset(oldSet, newSet) {
			msg = "shrinking must keep only current members: the new dataplane set must be a subset of the old"
		}
	}
	if msg == "" {
		return nil
	}
	return apierrors.NewInvalid(
		etcdClusterGroupKind,
		newObj.Name, field.ErrorList{
			field.Invalid(field.NewPath("spec", "dataplanes"), sortedSet(newSet), msg),
		})
}

func dataplaneNames(q *etcdclusterv1alpha1.EtcdCluster) map[string]bool {
	set := map[string]bool{}
	for _, dp := range q.Spec.Dataplanes {
		if dp.Name != "" {
			set[dp.Name] = true
		}
	}
	return set
}

// setDiff returns the names present in a but absent from b.
func setDiff(a, b map[string]bool) map[string]bool {
	diff := map[string]bool{}
	for name := range a {
		if !b[name] {
			diff[name] = true
		}
	}
	return diff
}

func isSuperset(sup, sub map[string]bool) bool {
	for name := range sub {
		if !sup[name] {
			return false
		}
	}
	return true
}

func sortedSet(set map[string]bool) []string {
	names := make([]string, 0, len(set))
	for name := range set {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}
