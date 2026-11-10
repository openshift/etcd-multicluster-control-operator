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

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// TargetGroupBinding contract (ADR-0031): the plane's AWS Load Balancer
// Controller maintains target membership from Pod IPs, so the control
// operator only renders the binding. The GVK is addressed as
// unstructured: control must not depend on the LBC's Go API, and kind
// deployments (provider external) never see these objects.
const (
	tgbAPIVersion  = "elbv2.k8s.aws/v1beta1"
	tgbKind        = "TargetGroupBinding"
	tgbServicePort = int64(2379)
)

var tgbGVK = schema.GroupVersionKind{Group: "elbv2.k8s.aws", Version: "v1beta1", Kind: tgbKind}

// targetGroupBinding renders one member's TargetGroupBinding. The
// member's Service is named after the Member, and the binding selects its
// client port; targetType ip is forced by the cross-VPC target group
// (instance targets cannot cross VPCs, ADR-0031).
func targetGroupBinding(namespace, member, targetGroupARN, vpcID string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": tgbAPIVersion,
		"kind":       tgbKind,
		"metadata": map[string]any{
			"name":      member,
			"namespace": namespace,
		},
		"spec": map[string]any{
			"targetGroupARN":          targetGroupARN,
			"targetType":              "ip",
			"ipAddressType":           "ipv4",
			"vpcID":                   vpcID,
			"multiClusterTargetGroup": true,
			"serviceRef": map[string]any{
				"name": member,
				"port": tgbServicePort,
			},
		},
	}}
}

// ensureTargetGroupBinding creates or converges one member's binding on
// its data plane. Spec-only updates keep the object's metadata (labels,
// annotations the LBC may add, finalizers).
func ensureTargetGroupBinding(ctx context.Context, remote client.Client,
	namespace, member, targetGroupARN, vpcID string) error {

	desired := targetGroupBinding(namespace, member, targetGroupARN, vpcID)
	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(tgbGVK)
	err := remote.Get(ctx, client.ObjectKey{Namespace: namespace, Name: member}, existing)
	if apierrors.IsNotFound(err) {
		if err := remote.Create(ctx, desired); err != nil {
			return fmt.Errorf("creating TargetGroupBinding %s/%s: %w", namespace, member, err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading TargetGroupBinding %s/%s: %w", namespace, member, err)
	}
	if equality.Semantic.DeepEqual(existing.Object["spec"], desired.Object["spec"]) {
		return nil
	}
	existing.Object["spec"] = desired.Object["spec"]
	if err := remote.Update(ctx, existing); err != nil {
		return fmt.Errorf("updating TargetGroupBinding %s/%s: %w", namespace, member, err)
	}
	return nil
}

// deleteTargetGroupBinding removes one member's binding, tolerating both
// an absent object and a plane without the elbv2 CRDs (there is nothing
// to remove then).
func deleteTargetGroupBinding(ctx context.Context, remote client.Client, namespace, member string) error {
	tgb := &unstructured.Unstructured{}
	tgb.SetGroupVersionKind(tgbGVK)
	tgb.SetNamespace(namespace)
	tgb.SetName(member)
	err := remote.Delete(ctx, tgb)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("deleting TargetGroupBinding %s/%s: %w", namespace, member, err)
	}
	return nil
}
