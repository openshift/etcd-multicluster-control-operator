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
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awsbackup"
	"github.com/openshift/etcd-multicluster-control-operator/internal/version"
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
		WithValidator(&EtcdClusterCustomValidator{}).
		Complete()
}

// +kubebuilder:webhook:path=/validate-etcd-multicluster-managed-openshift-io-v1alpha1-etcdcluster,mutating=false,failurePolicy=fail,sideEffects=None,groups=etcd-multicluster.managed.openshift.io,resources=etcdclusters,verbs=create;update,versions=v1alpha1,name=vetcdcluster-v1alpha1.kb.io,admissionReviewVersions=v1

// EtcdClusterCustomValidator validates EtcdCluster resources: the
// delivered version must be a comparable X.Y.Z core, may never move
// backwards, and may not be raised without a new spec.image (#42,
// ADR-0038: a declaration may not run ahead of its delivery). The etcd
// line is no longer declared (#44, ADR-0042): it is measured from the
// image, so admission enforces no etcd-line rule — everything admission
// checks about the image is its digest shape (the CRD's CEL rule). The
// spec names no Dataplane since placement moved to status (#42, ND3'),
// so the webhook reads nothing: it stays stateless, enforcing delivered
// ordering and digest shape only, and which planes host the members is
// the control operator's decision. failureDomain is immutable (#8,
// ADR-0036). spec.restore is immutable after creation (#6, ADR-0055):
// a snapshot is a creation-time input, and the quorum it seeds must
// never be re-seeded; its s3:// URL must also parse into a bucket and a
// key the presigner could sign.
type EtcdClusterCustomValidator struct{}

// ValidateCreate implements admission.Validator so a webhook will be registered for the type EtcdCluster.
func (v *EtcdClusterCustomValidator) ValidateCreate(ctx context.Context, obj *etcdclusterv1alpha1.EtcdCluster) (admission.Warnings, error) {
	etcdclusterlog.Info("Validation for EtcdCluster upon creation", "name", obj.GetName())
	if err := validateDeliveredVersion(obj); err != nil {
		return nil, err
	}
	if err := validateRestoreSpec(obj); err != nil {
		return nil, err
	}
	return nil, validateShape(obj)
}

// ValidateUpdate implements admission.Validator so a webhook will be registered for the type EtcdCluster.
func (v *EtcdClusterCustomValidator) ValidateUpdate(ctx context.Context, oldObj, newObj *etcdclusterv1alpha1.EtcdCluster) (admission.Warnings, error) {
	etcdclusterlog.Info("Validation for EtcdCluster upon update", "name", newObj.GetName())

	if err := validateDeliveredVersion(newObj); err != nil {
		return nil, err
	}
	if err := validateShape(newObj); err != nil {
		return nil, err
	}
	if err := validateFailureDomainImmutable(oldObj, newObj); err != nil {
		return nil, err
	}
	if err := validateRestoreImmutable(oldObj, newObj); err != nil {
		return nil, err
	}
	if err := validateDeliveredForwardOnly(oldObj, newObj); err != nil {
		return nil, err
	}
	return nil, validateDeliveredImageMove(oldObj, newObj)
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

// validateShape enforces the size grammar (ADR-0019): members is 1 or 3.
// The spec names no planes since placement moved to status (#42, ND3');
// the distinctness of planes — and the bound on the member names minted
// from them — is the placement selector's to enforce.
func validateShape(obj *etcdclusterv1alpha1.EtcdCluster) error {
	var errs field.ErrorList
	if obj.Spec.Members != 1 && obj.Spec.Members != 3 {
		errs = append(errs, field.Invalid(field.NewPath("spec", "members"), obj.Spec.Members,
			"quorum size must be 1 or 3"))
	}
	if len(errs) == 0 {
		return nil
	}
	return apierrors.NewInvalid(etcdClusterGroupKind, obj.Name, errs)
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

// validateRestoreSpec grammar-checks spec.restore (#6, ADR-0055): an s3://
// URL must parse into a bucket and a key the control operator's presigner
// could sign — the CRD's CEL rules already bound the schemes, the length
// and the s3.region requirement; this is the one check that needs real
// parsing. An omitted restore validates trivially.
func validateRestoreSpec(obj *etcdclusterv1alpha1.EtcdCluster) error {
	restore := obj.Spec.Restore
	if restore.URL == "" {
		return nil
	}
	if !strings.HasPrefix(restore.URL, "s3://") {
		return nil // an https:// URL is used as-is: nothing to parse here
	}
	bucket, key, err := awsbackup.ParseS3URL(restore.URL)
	if err != nil {
		return apierrors.NewInvalid(
			etcdClusterGroupKind,
			obj.Name, field.ErrorList{
				field.Invalid(field.NewPath("spec", "restore", "url"), restore.URL, err.Error()),
			})
	}
	if restore.S3.Region == "" {
		return apierrors.NewInvalid(
			etcdClusterGroupKind,
			obj.Name, field.ErrorList{
				field.Invalid(field.NewPath("spec", "restore", "s3", "region"), "",
					fmt.Sprintf("spec.restore.s3.region is required to presign the s3:// URL of bucket %s", bucket)),
			})
	}
	_ = key // ParseS3URL already rejected an empty key; the bucket is the nameable part
	return nil
}

// validateRestoreImmutable rejects any change of spec.restore after
// creation (#6, ADR-0055), mirroring validateFailureDomainImmutable: a
// restore runs once, on the founding member, before the quorum grows; a
// live quorum has no re-seed semantics, so changing the snapshot means
// delete and recreate the EtcdCluster.
func validateRestoreImmutable(oldObj, newObj *etcdclusterv1alpha1.EtcdCluster) error {
	if oldObj.Spec.Restore == newObj.Spec.Restore {
		return nil
	}
	return apierrors.NewInvalid(
		etcdClusterGroupKind,
		newObj.Name, field.ErrorList{
			field.Invalid(field.NewPath("spec", "restore"), newObj.Spec.Restore,
				fmt.Sprintf("restore is immutable: it seeds the quorum at creation (was %s) and cannot be changed; delete and recreate the EtcdCluster to restore a different snapshot",
					oldObj.Spec.Restore.URL)),
		})
}

// validateDataplaneTransition and the spec.dataplane reference checks it
// used are gone with the field itself (#42, ND3'): retiring a plane is a
// Dataplane deletion that the placement selector answers, not a spec edit
// the webhook could grammar-check.
