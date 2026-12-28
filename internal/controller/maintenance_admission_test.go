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

// The #15 recovery hold's SERVER-side admission, against the generated CRD
// through the real status subresource. status.maintenance.recovery is
// omitted or a complete record: the schema carries minProperties: 1 and
// requires memberID, name, endpoint, startedAt and deadline (clusterID is
// optional). The refusals are proven with raw unstructured status writes —
// what a client that does not share this package's Go types would send —
// never with the typed client, whose omitzero encoding would simply drop an
// empty record before the server ever saw it. A refused write is refused
// whole, so a present-but-empty or partial object can neither plant a hold
// nor erase the valid hold already stored.

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
)

// The admission fixture's hold, and the JSON field names the generated
// schema gives status.maintenance.recovery.
const (
	admHoldName     = "hadm-dp1"
	admHoldEndpoint = "https://10.43.0.1:31279"

	rawFieldMemberID  = "memberID"
	rawFieldName      = "name"
	rawFieldEndpoint  = "endpoint"
	rawFieldStartedAt = "startedAt"
	rawFieldDeadline  = "deadline"
	rawFieldClusterID = "clusterID"
)

// admHoldStarted is the fixture hold's dispatch instant, whole seconds as
// the API server stores it.
var admHoldStarted = time.Date(2026, 12, 27, 11, 50, 0, 0, time.UTC)

// rawHold renders the fixture's complete hold as the raw JSON object a
// client without this package's Go types would send, keeping only the
// named fields: no field named is an empty object.
func rawHold(keep ...string) map[string]any {
	full := map[string]any{
		rawFieldMemberID:  "1",
		rawFieldName:      admHoldName,
		rawFieldEndpoint:  admHoldEndpoint,
		rawFieldStartedAt: admHoldStarted.Format(time.RFC3339),
		rawFieldDeadline:  admHoldStarted.Add(maintenanceActionTimeout).Format(time.RFC3339),
		rawFieldClusterID: fmt.Sprintf("%x", fixtureClusterID),
	}
	out := map[string]any{}
	for _, k := range keep {
		out[k] = full[k]
	}
	return out
}

var _ = Describe("maintenance recovery hold admission (#15)", func() {
	ctx := context.Background()

	var admCounter int

	newQuorum := func() *etcdclusterv1alpha1.EtcdCluster {
		admCounter++
		q := &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("hadm%d", admCounter), Namespace: fixtureNamespace},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members:          3,
				Image:            fixtureImage,
				DeliveredVersion: fixtureDeliveredVersion,
				Endpoint:         etcdclusterv1alpha1.EndpointSpec{Host: "hadm-vip.quorum.local"},
			},
		}
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		DeferCleanup(func() { remove(ctx, q) })
		return q
	}

	live := func(q *etcdclusterv1alpha1.EtcdCluster) *etcdclusterv1alpha1.EtcdCluster {
		l := &etcdclusterv1alpha1.EtcdCluster{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), l)).To(Succeed())
		return l
	}

	// completeHold is a hold as the dispatcher records it; legacyHold is one
	// an earlier operator recorded before the cluster identity was.
	at := admHoldStarted
	completeHold := func() etcdclusterv1alpha1.MaintenanceRecovery {
		return etcdclusterv1alpha1.MaintenanceRecovery{
			MemberID: "1", Name: admHoldName, Endpoint: admHoldEndpoint,
			StartedAt: &metav1.Time{Time: at}, Deadline: &metav1.Time{Time: at.Add(maintenanceActionTimeout)},
			ClusterID: fmt.Sprintf("%x", fixtureClusterID),
		}
	}
	legacyHold := func() etcdclusterv1alpha1.MaintenanceRecovery {
		h := completeHold()
		h.ClusterID = ""
		return h
	}

	// writeHold stores a hold through the typed status subresource.
	writeHold := func(q *etcdclusterv1alpha1.EtcdCluster, rec etcdclusterv1alpha1.MaintenanceRecovery) {
		l := live(q)
		l.Status.Maintenance.Recovery = rec
		Expect(k8sClient.Status().Update(ctx, l)).To(Succeed())
	}

	// rawUnstructured reads the live object without this package's Go types.
	rawUnstructured := func(q *etcdclusterv1alpha1.EtcdCluster) *unstructured.Unstructured {
		u := &unstructured.Unstructured{}
		u.SetGroupVersionKind(etcdclusterv1alpha1.GroupVersion.WithKind(testKindEtcdCluster))
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), u)).To(Succeed())
		return u
	}

	// rawRecovery is the stored status.maintenance.recovery object, if any.
	rawRecovery := func(q *etcdclusterv1alpha1.EtcdCluster) (map[string]any, bool) {
		m, found, err := unstructured.NestedMap(rawUnstructured(q).Object, "status", "maintenance", "recovery")
		Expect(err).NotTo(HaveOccurred())
		return m, found
	}

	// rawWriteRecovery sends status.maintenance.recovery exactly as given,
	// through an unstructured status-subresource update: nothing on the
	// client side omits, completes or validates it.
	rawWriteRecovery := func(q *etcdclusterv1alpha1.EtcdCluster, recovery map[string]any) error {
		u := rawUnstructured(q)
		Expect(unstructured.SetNestedMap(u.Object, recovery, "status", "maintenance", "recovery")).To(Succeed())
		return k8sClient.Status().Update(ctx, u)
	}

	It("omits an unrecorded hold and stores a complete one, with and without a cluster identity, unchanged", func() {
		q := newQuorum()

		By("an unrecorded hold is omitted on the server and reads back unheld")
		l := live(q)
		cooling := metav1.NewTime(at.Add(time.Hour))
		l.Status.Maintenance.CooldownUntil = &cooling
		Expect(k8sClient.Status().Update(ctx, l)).To(Succeed())
		_, found := rawRecovery(q)
		Expect(found).To(BeFalse(), "the zero hold never reaches the server")
		Expect(live(q).Status.Maintenance.Recovery.Held()).To(BeFalse())

		By("a complete hold with a cluster identity round-trips unchanged")
		writeHold(q, completeHold())
		got := live(q).Status.Maintenance.Recovery
		Expect(got.Held()).To(BeTrue())
		Expect(got.Complete()).To(BeTrue())
		Expect(equality.Semantic.DeepEqual(got, completeHold())).To(BeTrue(), "stored: %+v", got)
		raw, found := rawRecovery(q)
		Expect(found).To(BeTrue())
		Expect(raw).To(HaveKeyWithValue(rawFieldClusterID, fmt.Sprintf("%x", fixtureClusterID)))

		By("a complete hold an earlier operator wrote without a cluster identity is admitted and stays without one")
		writeHold(q, legacyHold())
		got = live(q).Status.Maintenance.Recovery
		Expect(got.Held()).To(BeTrue())
		Expect(got.Complete()).To(BeTrue())
		Expect(got.ClusterID).To(BeEmpty())
		Expect(equality.Semantic.DeepEqual(got, legacyHold())).To(BeTrue(), "stored: %+v", got)
		raw, _ = rawRecovery(q)
		Expect(raw).NotTo(HaveKey(rawFieldClusterID), "no identity is invented by the round trip")
	})

	DescribeTable("refuses a present but empty or partial hold, and the valid hold already stored survives",
		func(recovery map[string]any) {
			q := newQuorum()
			writeHold(q, completeHold())

			err := rawWriteRecovery(q, recovery)
			Expect(err).To(HaveOccurred(), "the server must refuse %v", recovery)
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "a schema refusal, not a transport failure: %v", err)

			got := live(q).Status.Maintenance.Recovery
			Expect(got.Held()).To(BeTrue(), "the refused write erased nothing")
			Expect(equality.Semantic.DeepEqual(got, completeHold())).To(BeTrue(), "stored: %+v", got)
		},
		Entry("an empty object", rawHold()),
		Entry("only a member ID", rawHold(rawFieldMemberID)),
		Entry("only a cluster identity", rawHold(rawFieldClusterID)),
		Entry("everything but the member ID", rawHold(
			rawFieldName, rawFieldEndpoint, rawFieldStartedAt, rawFieldDeadline, rawFieldClusterID)),
		Entry("everything but the name", rawHold(
			rawFieldMemberID, rawFieldEndpoint, rawFieldStartedAt, rawFieldDeadline, rawFieldClusterID)),
		Entry("everything but the endpoint", rawHold(
			rawFieldMemberID, rawFieldName, rawFieldStartedAt, rawFieldDeadline, rawFieldClusterID)),
		Entry("everything but the dispatch instant", rawHold(
			rawFieldMemberID, rawFieldName, rawFieldEndpoint, rawFieldDeadline, rawFieldClusterID)),
		Entry("everything but the deadline", rawHold(
			rawFieldMemberID, rawFieldName, rawFieldEndpoint, rawFieldStartedAt, rawFieldClusterID)),
	)

	It("admits the same raw write once it is complete: the refusals above are about completeness alone", func() {
		// The positive control for the raw path: an unstructured write of the
		// complete record — legacy shape, no cluster identity — is admitted
		// and reads back as the typed complete hold.
		q := newQuorum()
		Expect(rawWriteRecovery(q, rawHold(
			rawFieldMemberID, rawFieldName, rawFieldEndpoint, rawFieldStartedAt, rawFieldDeadline))).To(Succeed())
		Expect(equality.Semantic.DeepEqual(live(q).Status.Maintenance.Recovery, legacyHold())).To(BeTrue())
	})

	It("refuses a present but empty hold on a quorum that holds none, planting nothing", func() {
		q := newQuorum()
		err := rawWriteRecovery(q, rawHold())
		Expect(err).To(HaveOccurred())
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "a schema refusal, not a transport failure: %v", err)
		_, found := rawRecovery(q)
		Expect(found).To(BeFalse())
		Expect(live(q).Status.Maintenance.Recovery.Held()).To(BeFalse())
	})
})
