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
	"sort"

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

// EtcdClusterCustomValidator validates EtcdCluster resources: spec.etcdVersion
// must be a comparable X.Y.Z core, and the desired etcd version may never
// move backwards (ADR-0018, amended by ADR-0025: the comparison uses the
// explicit version field because digest-pinned images carry no parseable
// tag). Every newly referenced Dataplane must exist and must not be
// deleting (ADR-0027), and under failureDomain clusterZone must have
// reconciled zones; failureDomain itself is immutable (#8, ADR-0036).
type EtcdClusterCustomValidator struct {
	// Client reads Dataplane objects to verify references.
	Client client.Reader
}

// ValidateCreate implements admission.Validator so a webhook will be registered for the type EtcdCluster.
func (v *EtcdClusterCustomValidator) ValidateCreate(ctx context.Context, obj *etcdclusterv1alpha1.EtcdCluster) (admission.Warnings, error) {
	etcdclusterlog.Info("Validation for EtcdCluster upon creation", "name", obj.GetName())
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
	if oldObj.Spec.EtcdVersion == newObj.Spec.EtcdVersion {
		return nil, nil
	}

	// Downgrade guard (ADR-0018/0025): compare the explicit version
	// fields. An old object without an etcdVersion (pre-ADR-0025) cannot
	// be compared; the new field itself was already checked above.
	oldV, ok := version.Parse(oldObj.Spec.EtcdVersion)
	if !ok {
		return nil, nil
	}
	newV, _ := version.Parse(newObj.Spec.EtcdVersion)
	if newV.Before(oldV) {
		return nil, apierrors.NewInvalid(
			etcdClusterGroupKind,
			newObj.Name, field.ErrorList{
				field.Invalid(field.NewPath("spec", "etcdVersion"), newObj.Spec.EtcdVersion,
					fmt.Sprintf("etcd version downgrade from %s to %s is not allowed: etcd supports rolling upgrades only", oldV, newV)),
			})
	}
	return nil, nil
}

// ValidateDelete implements admission.Validator so a webhook will be registered for the type EtcdCluster.
func (v *EtcdClusterCustomValidator) ValidateDelete(_ context.Context, obj *etcdclusterv1alpha1.EtcdCluster) (admission.Warnings, error) {
	etcdclusterlog.Info("Validation for EtcdCluster upon deletion", "name", obj.GetName())
	return nil, nil
}

// validateEtcdVersion requires a parseable X.Y.Z core so every admitted
// quorum participates in downgrade ordering (ADR-0018/0025). The image
// reference itself is not parsed: digest pins carry no version.
func validateEtcdVersion(obj *etcdclusterv1alpha1.EtcdCluster) error {
	if _, ok := version.Parse(obj.Spec.EtcdVersion); ok {
		return nil
	}
	return apierrors.NewInvalid(
		etcdClusterGroupKind,
		obj.Name, field.ErrorList{
			field.Invalid(field.NewPath("spec", "etcdVersion"), obj.Spec.EtcdVersion,
				"etcdVersion must be an X.Y.Z version core (for example 3.6.16)"),
		})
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
		switch removed := len(setDiff(oldSet, newSet)); {
		case removed == 0:
			// unchanged
		case removed == 1:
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

func equalSets(a, b map[string]bool) bool {
	return isSuperset(a, b) && isSuperset(b, a)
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
	sort.Strings(names)
	return names
}
