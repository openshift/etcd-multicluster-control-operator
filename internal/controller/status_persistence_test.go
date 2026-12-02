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
	"errors"
	"fmt"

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
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/awssts"
	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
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
				DeliveredVersion: fixtureDeliveredVersion,
				Endpoint:         etcdclusterv1alpha1.EndpointSpec{Host: fixtureEndpointIP},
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

	// The #36 CP-B finding ([A2] Updating/InPlaceRolling never observed in
	// flight on AWS): a pass reads a STALE copy (the informer has not caught
	// up with the previous pass's Updating=True/InPlaceRolling), its first
	// status write — any condition, here PKIReady — loses the conflict, and
	// the retry re-applied the pass's WHOLE stale status onto the live
	// object. Updating fell back to False/Completed while the roll was in
	// flight, so the roll was invisible and notEvacuable stopped holding
	// Dataplane evacuations through it. A retry re-applies only what the
	// pass changed since it read the object.
	setServer := func(server client.Client, mutate func(*etcdclusterv1alpha1.EtcdClusterStatus)) {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(server.Get(ctx, key, &live)).To(Succeed())
		mutate(&live.Status)
		Expect(server.Status().Update(ctx, &live)).To(Succeed())
	}
	updatingCond := func(s metav1.ConditionStatus, reason string) func(*etcdclusterv1alpha1.EtcdClusterStatus) {
		return func(st *etcdclusterv1alpha1.EtcdClusterStatus) {
			meta.SetStatusCondition(&st.Conditions, metav1.Condition{
				Type: conditionUpdating, Status: s, Reason: reason, Message: reason, ObservedGeneration: 1,
			})
		}
	}

	It("keeps a condition another pass wrote when retrying a write of a different one", func() {
		attempts := 0
		r, server := conflictingReconciler(1, &attempts)
		setServer(server, updatingCond(metav1.ConditionFalse, "Completed"))

		By("this pass reading the object, then the previous pass's write landing")
		var stale etcdclusterv1alpha1.EtcdCluster
		Expect(r.readQuorum(ctx, key, &stale)).To(Succeed())
		setServer(server, updatingCond(metav1.ConditionTrue, "InPlaceRolling"))

		By("this pass writing an unrelated condition from its stale copy")
		setCondition(ctx, r, &stale, conditionPKIReady, metav1.ConditionTrue, "Issued", "certs ready")

		Expect(attempts).To(Equal(2), "one conflict, then one successful retry")
		cond := serverUpdating(server)
		Expect(cond.Status).To(Equal(metav1.ConditionTrue),
			"the retry must not roll the in-flight Updating back to the stale copy's value")
		Expect(cond.Reason).To(Equal("InPlaceRolling"))
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(server.Get(ctx, key, &live)).To(Succeed())
		Expect(meta.IsStatusConditionTrue(live.Status.Conditions, conditionPKIReady)).To(BeTrue(),
			"the condition this write set still lands")
		Expect(meta.IsStatusConditionTrue(stale.Status.Conditions, conditionUpdating)).To(BeTrue(),
			"the caller's copy follows the server, so the pass reads the live Updating from here on")
	})

	It("keeps a status field another pass wrote (appliedImage) when retrying", func() {
		attempts := 0
		r, server := conflictingReconciler(1, &attempts)
		setServer(server, func(st *etcdclusterv1alpha1.EtcdClusterStatus) { st.AppliedImage = "old" })

		var stale etcdclusterv1alpha1.EtcdCluster
		Expect(r.readQuorum(ctx, key, &stale)).To(Succeed())
		By("the previous pass recording the finished roll after this pass read the object")
		setServer(server, func(st *etcdclusterv1alpha1.EtcdClusterStatus) { st.AppliedImage = fixtureImage })

		setCondition(ctx, r, &stale, conditionPKIReady, metav1.ConditionTrue, "Issued", "certs ready")

		var live etcdclusterv1alpha1.EtcdCluster
		Expect(server.Get(ctx, key, &live)).To(Succeed())
		Expect(live.Status.AppliedImage).To(Equal(fixtureImage),
			"a stale appliedImage re-applied by the retry would re-classify and re-roll the quorum")
	})

	It("still re-applies a field this pass changed when retrying", func() {
		attempts := 0
		r, server := conflictingReconciler(1, &attempts)
		var q etcdclusterv1alpha1.EtcdCluster
		Expect(r.readQuorum(ctx, key, &q)).To(Succeed())
		setServer(server, func(st *etcdclusterv1alpha1.EtcdClusterStatus) { st.Endpoint = "https://other:1" })

		q.Status.AppliedImage = fixtureImage
		setCondition(ctx, r, &q, conditionUpdating, metav1.ConditionFalse, "Completed", "done")

		var live etcdclusterv1alpha1.EtcdCluster
		Expect(server.Get(ctx, key, &live)).To(Succeed())
		Expect(live.Status.AppliedImage).To(Equal(fixtureImage), "this pass's own change lands")
		Expect(serverUpdating(server).Reason).To(Equal("Completed"), "this pass's condition lands")
		Expect(live.Status.Endpoint).To(Equal("https://other:1"), "the field it did not touch keeps the live value")
	})

	It("keeps a concurrent spec change when retrying the status write", func() {
		attempts := 0
		r, server := conflictingReconciler(1, &attempts)
		var q etcdclusterv1alpha1.EtcdCluster
		Expect(r.Get(ctx, key, &q)).To(Succeed())

		By("another writer changing the spec while this reconcile holds a stale copy")
		var other etcdclusterv1alpha1.EtcdCluster
		Expect(server.Get(ctx, key, &other)).To(Succeed())
		other.Spec.Image = fixtureImage + "-repinned"
		Expect(server.Update(ctx, &other)).To(Succeed())

		setCondition(ctx, r, &q, conditionUpdating, metav1.ConditionFalse, "Completed", "done")

		var live etcdclusterv1alpha1.EtcdCluster
		Expect(server.Get(ctx, key, &live)).To(Succeed())
		Expect(live.Spec.Image).To(Equal(fixtureImage+"-repinned"),
			"the status retry must not revert the spec")
		Expect(meta.FindStatusCondition(live.Status.Conditions, conditionUpdating).Status).
			To(Equal(metav1.ConditionFalse))
	})
})

// The member version stamps (#44): observeMembers reads each member's
// etcd version from the pod-start stamp (Member.status.etcdVersion), so
// the status a pass persists carries real versions even while members
// are still starting — the !allReady pass that never ran the health
// probe which used to be serverVersion's only writer.
var _ = Describe("observeMembers version stamps (#44)", func() {
	ctx := context.Background()

	const name = "cluster-stamps"
	plane := func(i int) string { return fmt.Sprintf("st-dp%d", i) }
	member := func(i int) string { return memberName(name, plane(i)) }
	ip := func(i int) string { return fmt.Sprintf("10.21.0.%d", i) }
	port := int32(30001)

	var remote map[string]client.Client

	// stampedMember builds the Member CR of one placed member: running
	// the quorum's image (or not, while its pod starts) and carrying the
	// etcd-version stamp of its pod (or not, when its pod predates the
	// stamp).
	stampedMember := func(i int, ready bool, stamp string) *memberv1alpha1.Member {
		m := &memberv1alpha1.Member{
			ObjectMeta: metav1.ObjectMeta{Namespace: planeNS(fixtureNamespace, name), Name: member(i)},
			Spec: memberv1alpha1.MemberSpec{
				QuorumName: name, MemberName: member(i), Image: fixtureImage,
			},
			Status: memberv1alpha1.MemberStatus{Image: fixtureImage, EtcdVersion: stamp},
		}
		status := metav1.ConditionTrue
		reason := "Running"
		if !ready {
			status, reason = metav1.ConditionFalse, "Pending"
		}
		m.Status.Conditions = []metav1.Condition{{
			Type: updPodRunning, Status: status, Reason: reason, LastTransitionTime: metav1.Now(),
		}}
		return m
	}

	newReconciler := func(members ...*memberv1alpha1.Member) *EtcdClusterReconciler {
		remote = map[string]client.Client{}
		cache := newDataplaneCache(testAWSRegion, "")
		cache.buildSTS = func(_ context.Context, cfg awssts.Config) (client.Client, string, error) {
			c, ok := remote[cfg.ClusterName]
			if !ok {
				return nil, "", errors.New("no such plane " + cfg.ClusterName)
			}
			return c, "https://" + cfg.ClusterName, nil
		}
		r := &EtcdClusterReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache}
		for i, m := range members {
			dp := &etcdclusterv1alpha1.Dataplane{
				ObjectMeta: metav1.ObjectMeta{Name: plane(i + 1)},
				Spec: etcdclusterv1alpha1.DataplaneSpec{
					STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + plane(i+1), RoleARN: testRoleARN},
				},
			}
			Expect(k8sClient.Create(ctx, dp)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, dp) })
			remote["eqo-"+plane(i+1)] = fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(m).Build()
		}
		return r
	}

	placements := func() []memberPlacement {
		ps := make([]memberPlacement, 0, 3)
		for i := 1; i <= 3; i++ {
			ps = append(ps, memberPlacement{
				Quorum: name, Member: member(i), DataPlane: plane(i),
				NodeIP: ip(i), ClientNodePort: port, PeerNodePort: port + 1,
			})
		}
		return ps
	}

	quorum := func() *etcdclusterv1alpha1.EtcdCluster {
		return &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members: 3, Image: fixtureImage, DeliveredVersion: fixtureDeliveredVersion,
			},
		}
	}

	It("keeps the stamps on the pass whose members are not all ready", func() {
		// One member's pod is still starting: the pass reports
		// MembersReady=False and never reaches the health probe — the
		// versions it persists come from the stamps alone.
		r := newReconciler(
			stampedMember(1, true, fixtureVersion),
			stampedMember(2, true, updEtcdOld),
			stampedMember(3, false, fixtureVersion),
		)
		status := &etcdclusterv1alpha1.EtcdClusterStatus{}

		_, allReady := r.observeMembers(ctx, quorum(), placements(),
			etcdclusterv1alpha1.FailureDomainCluster, status, map[string]string{})

		Expect(allReady).To(BeFalse(), "the starting member holds readiness back")
		Expect(status.MemberStatuses).To(HaveLen(3))
		for i := 1; i <= 3; i++ {
			want := fixtureVersion
			if i == 2 {
				want = updEtcdOld
			}
			Expect(status.MemberStatuses[i-1].ServerVersion).To(Equal(want),
				"member %d carries its stamp on the !allReady pass", i)
		}
	})

	It("leaves the version empty for a pod that predates the stamp", func() {
		// The digest-measurement fallback's seam reports not-found until
		// C2's canary cache exists, so an unstamped pod observes an empty
		// version rather than a guess.
		r := newReconciler(
			stampedMember(1, true, ""),
			stampedMember(2, true, ""),
			stampedMember(3, true, ""),
		)
		status := &etcdclusterv1alpha1.EtcdClusterStatus{}

		_, allReady := r.observeMembers(ctx, quorum(), placements(),
			etcdclusterv1alpha1.FailureDomainCluster, status, map[string]string{})

		Expect(allReady).To(BeTrue())
		for i := 1; i <= 3; i++ {
			Expect(status.MemberStatuses[i-1].ServerVersion).To(BeEmpty(),
				"member %d has no stamp and no measurement: unknown, never guessed", i)
		}
	})
})
