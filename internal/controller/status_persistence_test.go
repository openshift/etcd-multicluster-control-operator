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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
)

// Status persistence (#7): a condition write that loses an optimistic-
// concurrency conflict must still land. Before the fix setCondition
// logged and dropped the conflict, and the in-memory copy kept the new
// value, so a later setCondition with the same value saw "no change" and
// never wrote it. Updating=True then stuck forever and notEvacuable
// blocked every Dataplane evacuation.
var _ = Describe("EtcdCluster status persistence", func() {
	const ns, name = "default", "cluster1"
	key := client.ObjectKey{Namespace: ns, Name: name}

	newCluster := func() *etcdclusterv1alpha1.EtcdCluster {
		return &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Generation: 1},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members:          1,
				Image:            fixtureImage,
				EtcdVersion:      fixtureVersion,
				DeliveredVersion: fixtureDeliveredVersion,
				Endpoint:         etcdclusterv1alpha1.EndpointSpec{Host: fixtureEndpointIP, Port: 22379},
				Dataplanes:       []etcdclusterv1alpha1.DataplaneReference{{Name: fixtureDP1}},
			},
			Status: etcdclusterv1alpha1.EtcdClusterStatus{
				Conditions: []metav1.Condition{{
					Type: conditionUpdating, Status: metav1.ConditionTrue, Reason: "RollingUpdate",
					Message: "rolling", ObservedGeneration: 1, LastTransitionTime: metav1.Now(),
				}},
			},
		}
	}

	conflict := apierrors.NewConflict(
		schema.GroupResource{Group: etcdclusterv1alpha1.GroupVersion.Group, Resource: "etcdclusters"},
		name, nil)

	// conflictingReconciler returns a reconciler whose status writer
	// returns a Conflict for the first `fail` status updates, then
	// delegates to the fake API server. It counts every attempt.
	conflictingReconciler := func(fail int, attempts *int) (*EtcdClusterReconciler, client.Client) {
		scheme := runtime.NewScheme()
		Expect(etcdclusterv1alpha1.AddToScheme(scheme)).To(Succeed())
		base := fake.NewClientBuilder().WithScheme(scheme).
			WithObjects(newCluster()).
			WithStatusSubresource(&etcdclusterv1alpha1.EtcdCluster{}).
			Build()
		c := interceptor.NewClient(base, interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object,
				opts ...client.SubResourceUpdateOption) error {
				*attempts++
				if *attempts <= fail {
					return conflict
				}
				return cl.SubResource(sub).Update(ctx, obj, opts...)
			},
		})
		return &EtcdClusterReconciler{Client: c, Scheme: scheme}, base
	}

	serverUpdating := func(c client.Client) *metav1.Condition {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(c.Get(ctx, key, &live)).To(Succeed())
		return meta.FindStatusCondition(live.Status.Conditions, conditionUpdating)
	}

	It("lands a condition whose first write loses a conflict (the stuck-Updating case)", func() {
		attempts := 0
		r, server := conflictingReconciler(1, &attempts)
		var q etcdclusterv1alpha1.EtcdCluster
		Expect(r.Get(ctx, key, &q)).To(Succeed())

		setCondition(ctx, r, &q, conditionUpdating, metav1.ConditionFalse, "HealthGateFailed", "gate failed")

		Expect(attempts).To(Equal(2), "one conflict, then one successful retry")
		cond := serverUpdating(server)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("HealthGateFailed"))
	})

	It("re-writes a condition the in-memory copy already holds but the server does not", func() {
		// Exhaust the retry budget so the first setCondition really does
		// fail, reproducing the pre-fix divergence: q says False, the
		// server still says True.
		attempts := 0
		r, server := conflictingReconciler(100, &attempts)
		var q etcdclusterv1alpha1.EtcdCluster
		Expect(r.Get(ctx, key, &q)).To(Succeed())
		setCondition(ctx, r, &q, conditionUpdating, metav1.ConditionFalse, "HealthGateFailed", "gate failed")
		Expect(serverUpdating(server).Status).To(Equal(metav1.ConditionTrue), "precondition: write lost")
		Expect(meta.FindStatusCondition(q.Status.Conditions, conditionUpdating).Status).
			To(Equal(metav1.ConditionFalse), "precondition: in-memory copy diverged")

		By("letting writes through and setting the identical condition again")
		attempts = 100 // every further attempt succeeds
		setCondition(ctx, r, &q, conditionUpdating, metav1.ConditionFalse, "HealthGateFailed", "gate failed")

		Expect(serverUpdating(server).Status).To(Equal(metav1.ConditionFalse),
			"an unchanged in-memory value must not suppress the write")
	})

	It("keeps a concurrent spec change when retrying the status write", func() {
		attempts := 0
		r, server := conflictingReconciler(1, &attempts)
		var q etcdclusterv1alpha1.EtcdCluster
		Expect(r.Get(ctx, key, &q)).To(Succeed())

		By("the Dataplane controller swapping a plane while this reconcile holds a stale copy")
		var other etcdclusterv1alpha1.EtcdCluster
		Expect(server.Get(ctx, key, &other)).To(Succeed())
		other.Spec.Dataplanes = []etcdclusterv1alpha1.DataplaneReference{{Name: fixtureDP4}}
		Expect(server.Update(ctx, &other)).To(Succeed())

		setCondition(ctx, r, &q, conditionUpdating, metav1.ConditionFalse, "Completed", "done")

		var live etcdclusterv1alpha1.EtcdCluster
		Expect(server.Get(ctx, key, &live)).To(Succeed())
		Expect(live.Spec.Dataplanes).To(Equal([]etcdclusterv1alpha1.DataplaneReference{{Name: fixtureDP4}}),
			"the status retry must not revert the spec")
		Expect(meta.FindStatusCondition(live.Status.Conditions, conditionUpdating).Status).
			To(Equal(metav1.ConditionFalse))
	})
})
