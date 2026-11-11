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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	etcdmulticlusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
)

// dataplaneGroup is the API group of the Dataplane kind.
const dataplaneGroup = "etcd-multicluster.managed.openshift.io"

// nolint:unused
// log is for logging in this package.
var dataplanelog = logf.Log.WithName("dataplane-resource")

// SetupDataplaneWebhookWithManager registers the webhook for Dataplane in the manager.
func SetupDataplaneWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &etcdmulticlusterv1alpha1.Dataplane{}).
		WithValidator(&DataplaneValidator{}).
		Complete()
}

// +kubebuilder:webhook:path=/validate-etcd-multicluster-managed-openshift-io-v1alpha1-dataplane,mutating=false,failurePolicy=fail,sideEffects=None,groups=etcd-multicluster.managed.openshift.io,resources=dataplanes,verbs=create;update,versions=v1alpha1,name=vdataplane-v1alpha1.kb.io,admissionReviewVersions=v1

// DataplaneValidator validates Dataplane resources. A Dataplane reaches its
// Kubernetes API with exactly one auth profile: kubeconfigSecret (the
// kind/dev profile) or sts (AWS-native access to an EKS data plane, #18,
// ADR-0035). Auth fields are mutable by design — switching profiles only
// rebuilds the data-plane client and never moves a member — so an update
// flipping kubeconfigSecret to sts (or back) is admitted. Field shape and
// the role ARN pattern are declared on the API type and enforced by the
// CRD schema; this webhook owns the cross-field rule the schema cannot
// express.
type DataplaneValidator struct{}

// ValidateCreate implements admission.Validator so a webhook will be registered for the type Dataplane.
func (v *DataplaneValidator) ValidateCreate(_ context.Context, obj *etcdmulticlusterv1alpha1.Dataplane) (admission.Warnings, error) {
	dataplanelog.Info("Validation for Dataplane upon creation", "name", obj.GetName())
	return nil, validateDataplaneAuth(obj)
}

// ValidateUpdate implements admission.Validator so a webhook will be registered for the type Dataplane.
func (v *DataplaneValidator) ValidateUpdate(_ context.Context, _, newObj *etcdmulticlusterv1alpha1.Dataplane) (admission.Warnings, error) {
	dataplanelog.Info("Validation for Dataplane upon update", "name", newObj.GetName())
	return nil, validateDataplaneAuth(newObj)
}

// ValidateDelete implements admission.Validator so a webhook will be registered for the type Dataplane.
func (v *DataplaneValidator) ValidateDelete(_ context.Context, obj *etcdmulticlusterv1alpha1.Dataplane) (admission.Warnings, error) {
	dataplanelog.Info("Validation for Dataplane upon deletion", "name", obj.GetName())
	return nil, nil
}

// validateDataplaneAuth requires exactly one auth profile and, when sts is
// the profile, its cluster name (an empty field would otherwise be
// indistinguishable from an absent sts block on the wire). The role ARN is
// not required here: spec.sts.roleARN overrides the operator's
// --aws-sts-role-arn flag when set, and the flag alone is a valid
// deployment configuration (#18).
func validateDataplaneAuth(dp *etcdmulticlusterv1alpha1.Dataplane) error {
	path := field.NewPath("spec")
	var errs field.ErrorList

	hasKubeconfig := dp.Spec.KubeconfigSecret.Name != ""
	hasSTS := dp.Spec.STS.Configured()

	switch {
	case hasKubeconfig && hasSTS:
		errs = append(errs, field.Invalid(path, "", "exactly one of spec.kubeconfigSecret or spec.sts must be set, not both"))
	case !hasKubeconfig && !hasSTS:
		errs = append(errs, field.Invalid(path, "", "exactly one of spec.kubeconfigSecret or spec.sts must be set"))
	}

	if hasSTS && dp.Spec.STS.ClusterName == "" {
		errs = append(errs, field.Required(path.Child("sts", "clusterName"),
			"clusterName is required when spec.sts is set"))
	}

	if len(errs) == 0 {
		return nil
	}
	return apierrors.NewInvalid(
		schema.GroupKind{Group: dataplaneGroup, Kind: "Dataplane"},
		dp.Name, errs)
}
