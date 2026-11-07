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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	quorumv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-quorum-operator-control/api/v1alpha1"
	"gitlab.cee.redhat.com/scuppett/etcd-quorum-operator-control/internal/version"
)

// nolint:unused
// log is for logging in this package.
var etcdquorumlog = logf.Log.WithName("etcdquorum-resource")

// SetupEtcdQuorumWebhookWithManager registers the webhook for EtcdQuorum in the manager.
func SetupEtcdQuorumWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &quorumv1alpha1.EtcdQuorum{}).
		WithValidator(&EtcdQuorumValidator{}).
		Complete()
}

// +kubebuilder:webhook:path=/validate-quorum-io-v1alpha1-etcdquorum,mutating=false,failurePolicy=fail,sideEffects=None,groups=quorum.io,resources=etcdquorums,verbs=create;update,versions=v1alpha1,name=vetcdquorum-v1alpha1.kb.io,admissionReviewVersions=v1

// EtcdQuorumValidator validates EtcdQuorum resources: operand images must
// carry a comparable vX.Y.Z core, and the desired etcd version may never
// move backwards (ADR-0018).
type EtcdQuorumValidator struct{}

// ValidateCreate implements admission.Validator so a webhook will be registered for the type EtcdQuorum.
func (v *EtcdQuorumValidator) ValidateCreate(_ context.Context, obj *quorumv1alpha1.EtcdQuorum) (admission.Warnings, error) {
	etcdquorumlog.Info("Validation for EtcdQuorum upon creation", "name", obj.GetName())
	return nil, validateImageTag(obj)
}

// ValidateUpdate implements admission.Validator so a webhook will be registered for the type EtcdQuorum.
func (v *EtcdQuorumValidator) ValidateUpdate(_ context.Context, oldObj, newObj *quorumv1alpha1.EtcdQuorum) (admission.Warnings, error) {
	etcdquorumlog.Info("Validation for EtcdQuorum upon update", "name", newObj.GetName())

	if err := validateImageTag(newObj); err != nil {
		return nil, err
	}
	if oldObj.Spec.Image == newObj.Spec.Image {
		return nil, nil
	}

	// Downgrade guard (ADR-0018): compare core versions — suffixes are
	// truncated, so hotfix image swaps with an equal core pass. An old
	// image without a parseable core (pre-webhook object) cannot be
	// compared; the new tag itself was already checked above.
	oldV, ok := version.Parse(oldObj.Spec.Image)
	if !ok {
		return nil, nil
	}
	newV, _ := version.Parse(newObj.Spec.Image)
	if newV.Before(oldV) {
		return nil, apierrors.NewInvalid(
			schema.GroupKind{Group: "quorum.io", Kind: "EtcdQuorum"},
			newObj.Name, field.ErrorList{
				field.Invalid(field.NewPath("spec", "image"), newObj.Spec.Image,
					fmt.Sprintf("etcd version downgrade from %s to %s is not allowed: etcd supports rolling upgrades only (ADR-0018)", oldV, newV)),
			})
	}
	return nil, nil
}

// ValidateDelete implements admission.Validator so a webhook will be registered for the type EtcdQuorum.
func (v *EtcdQuorumValidator) ValidateDelete(_ context.Context, obj *quorumv1alpha1.EtcdQuorum) (admission.Warnings, error) {
	etcdquorumlog.Info("Validation for EtcdQuorum upon deletion", "name", obj.GetName())
	return nil, nil
}

// validateImageTag requires a parseable vX.Y.Z core so every admitted
// image participates in downgrade ordering (ADR-0018).
func validateImageTag(obj *quorumv1alpha1.EtcdQuorum) error {
	if _, ok := version.Parse(obj.Spec.Image); ok {
		return nil
	}
	return apierrors.NewInvalid(
		schema.GroupKind{Group: "quorum.io", Kind: "EtcdQuorum"},
		obj.Name, field.ErrorList{
			field.Invalid(field.NewPath("spec", "image"), obj.Spec.Image,
				"operand image tag must carry a vX.Y.Z version core (build suffixes such as -hotfix1 or -dev are allowed)"),
		})
}
