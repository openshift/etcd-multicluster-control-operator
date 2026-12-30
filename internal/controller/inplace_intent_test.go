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
	"encoding/json"
	"errors"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awssts"
	"github.com/openshift/etcd-multicluster-control-operator/internal/tuning"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// The in-place crash matrix (#56): an in-place step persists its intent on
// the quorum before its first destructive write, and the next pass finishes
// (or abandons) whatever a pass that ended mid-step left — whichever of the
// four states the plane holds, for a forward step and a rollback, for a
// hostPath member and a PVC-backed one, for one voter and three.
var _ = Describe("in-place intent recovery (#56)", func() {
	ctx := context.Background()

	const (
		ipiQuorum     = "ipi"
		ipiClientPort = int32(30101)
		ipiPeerPort   = int32(30102)
		ipiZone       = "us-east-2b"
		// ipiOriginalUID is the replaced-from UID the stalled-successor
		// fixtures carry.
		ipiOriginalUID = "ipi-uid-original"
		oldImage       = "quay.io/openshift/origin-etcd@sha256:3333333333333333333333333333333333333333333333333333333333333333"
		newImage       = "quay.io/openshift/origin-etcd@sha256:4444444444444444444444444444444444444444444444444444444444444444"
	)

	plane := func(i int) string { return fmt.Sprintf("ipi-dp%d", i) }
	node := func(i int) string { return fmt.Sprintf("ipn%d", i) }
	ip := func(i int) string { return fmt.Sprintf("10.12.0.%d", i) }
	clientEp := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), ipiClientPort) }
	peerURL := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), ipiPeerPort) }
	member := func(i int) string { return memberName(ipiQuorum, plane(i)) }
	uid := func(i int) types.UID { return types.UID(fmt.Sprintf("ipi-uid-dp%d", i)) }
	errKilled := errors.New("operator killed between the delete and the create")

	var (
		r      *EtcdClusterReconciler
		events *record.FakeRecorder
		remote map[string]client.Client
		q      *etcdclusterv1alpha1.EtcdCluster
		seen   []string
	)

	newReconciler := func() *EtcdClusterReconciler {
		cache := newDataplaneCache(testAWSRegion, "")
		cache.buildSTS = func(_ context.Context, cfg awssts.Config) (client.Client, string, error) {
			c, ok := remote[cfg.ClusterName]
			if !ok {
				return nil, "", errors.New("no such plane " + cfg.ClusterName)
			}
			return c, "https://" + cfg.ClusterName, nil
		}
		return &EtcdClusterReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache, Recorder: events,
			updateGateTimeout: 300 * time.Millisecond, updateGateInterval: 20 * time.Millisecond,
			updatePortTimeout: 50 * time.Millisecond,
		}
	}

	BeforeEach(func() {
		remote = map[string]client.Client{}
		seen = nil
		events = record.NewFakeRecorder(200)
		r = newReconciler()
		q = &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: ipiQuorum, Namespace: fixtureNamespace},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members: 3, Image: newImage, DeliveredVersion: oldDelivered,
				Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: vipHost},
			},
		}
	})

	ns := func() string { return planeNS(fixtureNamespace, ipiQuorum) }

	// newPlane registers Dataplane i (Ready, optionally with claim
	// templates) and its fake plane holding objs; funcs, when set,
	// intercepts the plane's calls beneath the write-order recorder.
	newPlane := func(i int, settle func(*memberv1alpha1.Member), funcs *interceptor.Funcs,
		templates []etcdclusterv1alpha1.DataplaneVolumeClaimTemplate, objs ...client.Object) *planeClient {

		dp := &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: plane(i)},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				STS:                  etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + plane(i), RoleARN: testRoleARN},
				VolumeClaimTemplates: templates,
			},
		}
		Expect(k8sClient.Create(ctx, dp)).To(Succeed())
		dp.Status.Conditions = []metav1.Condition{{
			Type: etcdclusterv1alpha1.ConditionDataplaneReady, Status: metav1.ConditionTrue,
			Reason: testReachableReason, LastTransitionTime: metav1.Now(),
		}}
		Expect(k8sClient.Status().Update(ctx, dp)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, dp) })
		entry := etcdclusterv1alpha1.PlacementMember{Name: plane(i), Member: member(i)}
		q.Status.Placement.Target = append(q.Status.Placement.Target, entry)
		q.Status.Placement.Current = append(q.Status.Placement.Current, entry)

		c := fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(objs...).Build()
		if funcs != nil {
			c = interceptor.NewClient(c, *funcs)
		}
		pc := &planeClient{Client: c, settle: settle}
		remote["eqo-"+plane(i)] = pc
		return pc
	}

	// persist creates the quorum with the given applied image (a roll is in
	// flight when it differs from spec.image).
	persist := func(applied string) {
		st := q.Status.DeepCopy()
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		DeferCleanup(func() { remove(ctx, q) })
		q.Status = *st
		q.Status.AppliedImage = applied
		q.Status.AppliedVersion = oldDelivered
		q.Status.KnownDataplanes = nil
		for _, pm := range q.Status.Placement.Target {
			q.Status.KnownDataplanes = append(q.Status.KnownDataplanes, etcdclusterv1alpha1.DataplaneReference{Name: pm.Name})
		}
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
	}

	liveQuorum := func() *etcdclusterv1alpha1.EtcdCluster {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
		return &live
	}

	// restart is an operator restart: a reconciler with no memory of the
	// last one, starting a pass from the quorum as the server holds it.
	restart := func() {
		r = newReconciler()
		q = liveQuorum()
		r.bases.remember(q)
		DeferCleanup(func() { r.bases.forget(q) })
	}

	persistedIntent := func() (*inPlaceIntent, bool) {
		intent, ok, err := parseInPlaceIntent(liveQuorum())
		Expect(err).NotTo(HaveOccurred())
		return intent, ok
	}

	memberAt := func(i int) (*memberv1alpha1.Member, error) {
		var m memberv1alpha1.Member
		err := remote["eqo-"+plane(i)].Get(ctx, client.ObjectKey{Namespace: ns(), Name: member(i)}, &m)
		return &m, err
	}
	mustMember := func(i int) *memberv1alpha1.Member {
		m, err := memberAt(i)
		Expect(err).NotTo(HaveOccurred())
		return m
	}
	actions := func(i int) []string { return remote["eqo-"+plane(i)].(*planeClient).actions }

	// hostPathMember is a joined hostPath member pinned to its node.
	hostPathMember := func(i int, image string, ready bool) *memberv1alpha1.Member {
		m := &memberv1alpha1.Member{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns(), Name: member(i), UID: uid(i)},
			Spec: memberv1alpha1.MemberSpec{
				QuorumName: ipiQuorum, MemberName: member(i), Image: image, Zone: ipiZone,
				Advertisement:       memberv1alpha1.MemberAdvertisement{NodeName: node(i), Address: ip(i)},
				InitialClusterState: clusterStateExisting,
				InitialCluster:      []memberv1alpha1.MemberPeer{{Name: member(i), PeerURL: peerURL(i)}},
				ClientPort:          2379, PeerPort: 2380,
				DataDir: "/var/lib/kubelet/etcd-multicluster/" + ipiQuorum + "/" + member(i),
				TLS:     memberv1alpha1.MemberTLS{CASecretName: ipiQuorum + "-ca", CertSecretName: member(i) + "-tls"},
				Owner: memberv1alpha1.MemberOwner{
					ClusterID: "cid-born-with", Namespace: fixtureNamespace, Name: ipiQuorum, UID: "quorum-uid-born-with",
				},
			},
			Status: memberv1alpha1.MemberStatus{
				NodeName: node(i), NodeIP: ip(i),
				ClientNodePort: ipiClientPort, PeerNodePort: ipiPeerPort, Image: image, EtcdVersion: fixtureVersion,
			},
		}
		if ready {
			m.Status.Conditions = []metav1.Condition{{
				Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
			}}
		}
		return m
	}
	claimSpec := func(size string) *corev1.PersistentVolumeClaimSpec {
		return &corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse(size)},
			},
		}
	}
	// pvcMember is a PVC-backed member: no data dir, a data claim template.
	pvcMember := func(i int, image string, ready bool) *memberv1alpha1.Member {
		m := hostPathMember(i, image, ready)
		m.Spec.DataDir = ""
		m.Spec.VolumeClaimTemplates = []memberv1alpha1.MemberVolumeClaimTemplate{{
			Name: testDataClaimName, Spec: claimSpec("8Gi"),
		}}
		return m
	}

	// settled simulates the member operator bringing a created Member up on
	// its spec image, ready.
	settled := func(m *memberv1alpha1.Member) {
		m.Status.Image = m.Spec.Image
		m.Status.NodeName, m.Status.NodeIP = m.Spec.Advertisement.NodeName, m.Spec.Advertisement.Address
		m.Status.ClientNodePort, m.Status.PeerNodePort = ipiClientPort, ipiPeerPort
	}

	healthyProbe := func(n, leader int) *gateProbe {
		g := &gateProbe{fakeCluster: &fakeCluster{}, statuses: map[string]*clientv3.StatusResponse{}}
		for i := 1; i <= n; i++ {
			m := voter(uint64(i), member(i), peerURL(i))
			m.ClientURLs = []string{clientEp(i)}
			g.members = append(g.members, m)
			g.statuses[clientEp(i)] = voterStatus(uint64(i), uint64(leader))
		}
		return g
	}
	withProbe := func(probe quorumProbe) {
		r.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
			return probe, nil
		}
	}
	unreachable := func() {
		r.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
			return nil, errors.New("no member answers")
		}
	}

	allEvents := func() []string {
		for {
			select {
			case e := <-events.Events:
				seen = append(seen, e)
			default:
				return seen
			}
		}
	}
	countEventsOf := func(reason, text string) int { return countEventsFor(allEvents(), reason, text) }

	// intentFor is the intent the step on member i to image would persist.
	intentFor := func(m *memberv1alpha1.Member, i int, image string) *inPlaceIntent {
		target, err := effectiveTargetOf(q)
		Expect(err).NotTo(HaveOccurred())
		return newInPlaceIntent(plane(i), m, image, target, r.ownerOf(ctx, q))
	}

	// crashInWindow makes the next in-place step end the pass right after
	// its predecessor is gone and before its successor is created — the
	// #56 window.
	crashInWindow := func() {
		r.afterInPlaceDelete = func(context.Context, string) error { return errKilled }
	}

	// expectSuccessorOf asserts the plane holds an in-place successor of
	// pred on image: replaced-from naming the predecessor, the predecessor's
	// identity and storage exactly, no retention latch, no bootstrap list.
	expectSuccessorOf := func(i int, pred *memberv1alpha1.Member, image string) *memberv1alpha1.Member {
		got := mustMember(i)
		Expect(got.UID).NotTo(Equal(pred.UID), "a new Member, not the predecessor")
		Expect(got.Annotations).To(HaveKeyWithValue(memberv1alpha1.AnnotationReplacedFrom, string(pred.UID)))
		Expect(got.Spec.Image).To(Equal(image))
		Expect(got.Spec.RetainData).To(BeFalse())
		Expect(got.Spec.InitialCluster).To(BeEmpty(), "the roll refreshes the list from the live membership")
		Expect(got.Spec.Advertisement).To(Equal(pred.Spec.Advertisement), "the node pin survives")
		Expect(got.Spec.DataDir).To(Equal(pred.Spec.DataDir))
		Expect(got.Spec.VolumeClaimTemplates).To(Equal(pred.Spec.VolumeClaimTemplates))
		Expect(got.Spec.Zone).To(Equal(pred.Spec.Zone))
		Expect(got.Spec.InitialClusterState).To(Equal(pred.Spec.InitialClusterState))
		Expect(got.Spec.TLS).To(Equal(pred.Spec.TLS))
		Expect(got.Spec.ClientPort).To(Equal(pred.Spec.ClientPort))
		Expect(got.Spec.PeerPort).To(Equal(pred.Spec.PeerPort))
		Expect(got.Spec.QuorumName).To(Equal(pred.Spec.QuorumName))
		Expect(got.Spec.MemberName).To(Equal(pred.Spec.MemberName))
		return got
	}

	Context("the step persists its intent before anything destructive", func() {
		It("writes the intent before the retention latch, and clears it once the successor exists", func() {
			var intentAtLatch *inPlaceIntent
			funcs := &interceptor.Funcs{Patch: func(ctx context.Context, c client.WithWatch, obj client.Object,
				patch client.Patch, opts ...client.PatchOption) error {
				intentAtLatch, _ = persistedIntent()
				return c.Patch(ctx, obj, patch, opts...)
			}}
			pred := hostPathMember(1, oldImage, true)
			pc := newPlane(1, nil, funcs, nil, pred)
			persist(oldImage)

			Expect(r.replaceMemberForPatch(ctx, q, pc, plane(1), member(1), newImage, mustTarget(q))).To(Succeed())

			Expect(pc.actions).To(Equal([]string{actPatch, actDelete, actCreate}))
			Expect(intentAtLatch).NotTo(BeNil(), "the quorum carried the intent when the latch went on")
			Expect(intentAtLatch.PredecessorUID).To(Equal(string(uid(1))))
			Expect(intentAtLatch.TargetImage).To(Equal(newImage))
			Expect(intentAtLatch.DataPlane).To(Equal(plane(1)))
			Expect(intentAtLatch.Namespace).To(Equal(ns()))
			Expect(intentAtLatch.Spec.Advertisement).To(Equal(pred.Spec.Advertisement))
			_, ok := persistedIntent()
			Expect(ok).To(BeFalse(), "the step finished in one pass: the intent is spent and cleared")
			Expect(q.Annotations).NotTo(HaveKey(inPlaceIntentAnnotation), "the pass's copy mirrors the server")
			expectSuccessorOf(1, pred, newImage)
		})

		It("writes nothing destructive when the intent cannot be persisted", func() {
			pc := newPlane(1, nil, nil, nil, hostPathMember(1, oldImage, true))
			// The quorum is never created: the intent has nowhere to go.

			err := r.replaceMemberForPatch(ctx, q, pc, plane(1), member(1), newImage, mustTarget(q))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(inPlaceIntentAnnotation))
			Expect(pc.actions).To(BeEmpty(), "no latch, no delete, no create")
			m := mustMember(1)
			Expect(m.UID).To(Equal(uid(1)))
			Expect(m.Spec.RetainData).To(BeFalse())
		})

		It("skips the latch on a predecessor already latched by an interrupted step", func() {
			pred := hostPathMember(1, oldImage, true)
			pred.Spec.RetainData = true
			pc := newPlane(1, nil, nil, nil, pred)
			persist(oldImage)

			Expect(r.replaceMemberForPatch(ctx, q, pc, plane(1), member(1), newImage, mustTarget(q))).To(Succeed())
			Expect(pc.actions).To(Equal([]string{actDelete, actCreate}))
		})

		It("keeps the pass's status writes conflict-free and never clobbers another writer's status", func() {
			newPlane(1, nil, nil, nil, hostPathMember(1, oldImage, true))
			persist(oldImage)
			restart()
			m := mustMember(1)

			By("with no other writer, the pass's copy adopts the patched resourceVersion")
			Expect(r.setInPlaceIntent(ctx, q, intentFor(m, 1, newImage))).To(Succeed())
			Expect(q.ResourceVersion).To(Equal(liveQuorum().ResourceVersion), "the next status write cannot conflict")
			Expect(q.Annotations).To(HaveKey(inPlaceIntentAnnotation))

			By("with another writer, the stale resourceVersion is kept, so the next write merges")
			other := liveQuorum()
			meta.SetStatusCondition(&other.Status.Conditions, metav1.Condition{
				Type: conditionDriftRolling, Status: metav1.ConditionTrue, Reason: "DriftRolling", Message: "another writer",
			})
			Expect(k8sClient.Status().Update(ctx, other)).To(Succeed())
			Expect(r.clearInPlaceIntent(ctx, q)).To(Succeed())
			Expect(q.ResourceVersion).NotTo(Equal(liveQuorum().ResourceVersion))
			Expect(q.Annotations).NotTo(HaveKey(inPlaceIntentAnnotation))

			setCondition(ctx, r, q, conditionUpdating, metav1.ConditionTrue, "InPlaceRolling", "this pass")
			live := liveQuorum()
			Expect(meta.FindStatusCondition(live.Status.Conditions, conditionDriftRolling)).NotTo(BeNil(),
				"the other writer's condition survived")
			Expect(meta.FindStatusCondition(live.Status.Conditions, conditionUpdating)).NotTo(BeNil(),
				"this pass's condition landed")
			Expect(live.Annotations).NotTo(HaveKey(inPlaceIntentAnnotation))
		})
	})

	Context("recovery, by what the plane holds", func() {
		It("abandons an intent whose step never latched retention", func() {
			pred := hostPathMember(1, oldImage, true)
			newPlane(1, nil, nil, nil, pred)
			persist(oldImage)
			Expect(r.setInPlaceIntent(ctx, q, intentFor(pred, 1, newImage))).To(Succeed())
			restart()

			requeue, err := r.recoverInPlaceIntent(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(requeue).To(BeFalse(), "the pass continues; the roll retries the step on its own terms")
			_, ok := persistedIntent()
			Expect(ok).To(BeFalse())
			Expect(actions(1)).To(BeEmpty(), "the predecessor is left untouched")
			Expect(mustMember(1).UID).To(Equal(uid(1)))
		})

		It("finishes the delete of a latched predecessor and holds the pass, keeping the intent", func() {
			pred := hostPathMember(1, oldImage, true)
			pred.Spec.RetainData = true
			newPlane(1, nil, nil, nil, pred)
			persist(oldImage)
			Expect(r.setInPlaceIntent(ctx, q, intentFor(pred, 1, newImage))).To(Succeed())
			restart()

			requeue, err := r.recoverInPlaceIntent(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(requeue).To(BeTrue(), "projection must not run against the deleting predecessor")
			Expect(actions(1)).To(Equal([]string{actDelete}))
			_, ok := persistedIntent()
			Expect(ok).To(BeTrue(), "the successor is still owed")

			By("the next pass finds it gone and creates the successor")
			requeue, err = r.recoverInPlaceIntent(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(requeue).To(BeFalse())
			expectSuccessorOf(1, pred, newImage)
			_, ok = persistedIntent()
			Expect(ok).To(BeFalse())
		})

		It("waits out a predecessor its finalizer still holds, then creates the successor", func() {
			pred := hostPathMember(1, oldImage, true)
			pred.Spec.RetainData = true
			pred.Finalizers = []string{"etcd-multicluster.managed.openshift.io/data-cleanup"}
			pc := newPlane(1, nil, nil, nil, pred)
			persist(oldImage)
			Expect(r.setInPlaceIntent(ctx, q, intentFor(pred, 1, newImage))).To(Succeed())
			Expect(pc.Client.Delete(ctx, pred.DeepCopy())).To(Succeed()) // the step's delete, before the crash
			Expect(mustMember(1).DeletionTimestamp.IsZero()).To(BeFalse(), "precondition: terminating")
			restart()

			requeue, err := r.recoverInPlaceIntent(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(requeue).To(BeTrue())
			Expect(actions(1)).To(BeEmpty(), "a terminating predecessor is not deleted again")

			By("the finalizer releases the retained data")
			held := mustMember(1)
			held.Finalizers = nil
			Expect(pc.Client.Update(ctx, held)).To(Succeed())
			_, err = memberAt(1)
			Expect(apierrors.IsNotFound(err)).To(BeTrue())

			requeue, err = r.recoverInPlaceIntent(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(requeue).To(BeFalse())
			expectSuccessorOf(1, pred, newImage)
		})

		It("clears a spent intent when the successor already exists, creating no duplicate", func() {
			pred := hostPathMember(1, oldImage, true)
			successor := successorMemberFromIntent(intentFor(pred, 1, newImage))
			successor.UID = "ipi-uid-successor"
			newPlane(1, nil, nil, nil, successor)
			persist(oldImage)
			Expect(r.setInPlaceIntent(ctx, q, intentFor(pred, 1, newImage))).To(Succeed())
			restart()

			requeue, err := r.recoverInPlaceIntent(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(requeue).To(BeFalse())
			Expect(actions(1)).To(BeEmpty())
			Expect(mustMember(1).UID).To(Equal(types.UID("ipi-uid-successor")))
			_, ok := persistedIntent()
			Expect(ok).To(BeFalse())
			Expect(countEventsOf("MemberReplacedInPlace", "")).To(BeZero())
		})

		It("is a no-op on a quorum that carries no intent", func() {
			newPlane(1, nil, nil, nil, hostPathMember(1, oldImage, true))
			persist(oldImage)
			restart()

			requeue, err := r.recoverInPlaceIntent(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(requeue).To(BeFalse())
			Expect(actions(1)).To(BeEmpty())
		})
	})

	Context("the #56 window: the predecessor gone, no successor", func() {
		It("recreates a hostPath successor with replaced-from, its node pin and its exact spec", func() {
			pred := hostPathMember(1, oldImage, true)
			pc := newPlane(1, nil, nil, nil, pred)
			persist(oldImage)
			crashInWindow()

			err := r.replaceMemberForPatch(ctx, q, pc, plane(1), member(1), newImage, mustTarget(q))
			Expect(err).To(MatchError(errKilled))
			_, err = memberAt(1)
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "precondition: the predecessor is gone, no successor")
			intent, ok := persistedIntent()
			Expect(ok).To(BeTrue(), "the crash left the intent behind")
			Expect(intent.Spec.Owner).To(Equal(r.ownerOf(ctx, q)))

			restart()
			requeue, err := r.recoverInPlaceIntent(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(requeue).To(BeFalse(), "the pass continues straight into placement resolution")

			got := expectSuccessorOf(1, pred, newImage)
			Expect(got.Spec.Advertisement.NodeName).To(Equal(node(1)), "the hostPath member stays on the node holding its data")
			Expect(got.Spec.Owner).To(Equal(intent.Spec.Owner))
			_, ok = persistedIntent()
			Expect(ok).To(BeFalse())
			Expect(q.Annotations).NotTo(HaveKey(inPlaceIntentAnnotation))
			Expect(countEventsOf("MemberReplacedInPlace", "Recovered in-place replacement of member "+member(1))).To(Equal(1))
		})

		It("keeps a PVC-backed member's claim templates although its Dataplane no longer renders them", func() {
			templates := []etcdclusterv1alpha1.DataplaneVolumeClaimTemplate{{Name: testDataClaimName, Spec: claimSpec("8Gi")}}
			pred := pvcMember(1, oldImage, true)
			pc := newPlane(1, nil, nil, templates, pred)
			persist(oldImage)
			crashInWindow()
			Expect(r.replaceMemberForPatch(ctx, q, pc, plane(1), member(1), newImage, mustTarget(q))).To(MatchError(errKilled))

			By("the plane's templates are removed while the operator is down")
			var dp etcdclusterv1alpha1.Dataplane
			Expect(k8sClient.Get(ctx, client.ObjectKey{Name: plane(1)}, &dp)).To(Succeed())
			dp.Spec.VolumeClaimTemplates = nil
			Expect(k8sClient.Update(ctx, &dp)).To(Succeed())

			restart()
			requeue, err := r.recoverInPlaceIntent(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(requeue).To(BeFalse())
			got := expectSuccessorOf(1, pred, newImage)
			Expect(got.Spec.VolumeClaimTemplates).To(HaveLen(1), "the successor adopts the retained claim it was born with")
			Expect(got.Spec.DataDir).To(BeEmpty())
		})

		It("recovers a forward step the roll was killed in, on spec.image", func() {
			q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: newImage, EtcdVersion: fixtureVersion}
			var preds []*memberv1alpha1.Member
			for i := 1; i <= 3; i++ {
				pred := hostPathMember(i, oldImage, true)
				preds = append(preds, pred.DeepCopy())
				newPlane(i, settled, nil, nil, pred)
			}
			persist(oldImage)
			restart()
			crashInWindow()
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())

			_, err = r.rollInPlaceStep(ctx, q, healthyProbe(3, 3), ps, "a respin")
			Expect(err).To(MatchError(errKilled))
			Expect(actions(1)).To(Equal([]string{actPatch, actDelete}), "the first non-leader, killed in the window")

			restart()
			requeue, err := r.recoverInPlaceIntent(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(requeue).To(BeFalse())
			expectSuccessorOf(1, preds[0], newImage)
			Expect(actions(2)).To(BeEmpty())
			Expect(actions(3)).To(BeEmpty())
		})

		It("recovers a successor with the exact non-nil target configuration the intent carried", func() {
			// A tuned step (#15): the intent carries the resolved target
			// configuration, and the recovery's reconstruction preserves it
			// — a crash between the delete and the create cannot lose it.
			q.Spec.Tuning = etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("400m")},
			}
			cfg, err := tuning.Resolve(q.Spec.Tuning)
			Expect(err).NotTo(HaveOccurred())
			Expect(cfg).NotTo(BeNil())
			pred := hostPathMember(1, oldImage, true)
			pc := newPlane(1, settled, nil, nil, pred)
			newPlane(2, nil, nil, nil, hostPathMember(2, oldImage, true))
			newPlane(3, nil, nil, nil, hostPathMember(3, oldImage, true))
			persist(oldImage)
			restart()
			crashInWindow()
			Expect(r.replaceMemberForPatch(ctx, q, pc, plane(1), member(1), newImage, cfg)).To(MatchError(errKilled))

			intent, ok := persistedIntent()
			Expect(ok).To(BeTrue())
			Expect(intent.TargetConfig).To(Equal(cfg), "the stored intent carries the non-nil target configuration")

			restart()
			requeue, err := r.recoverInPlaceIntent(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(requeue).To(BeFalse())
			got := expectSuccessorOf(1, pred, newImage)
			Expect(got.Spec.EffectiveConfig).To(Equal(cfg),
				"the reconstructed successor carries the intent's target configuration")
		})

		It("recovers a rollback the watchdog was killed in, on status.appliedImage — never spec.image", func() {
			stalled := hostPathMember(1, newImage, false)
			stalled.Annotations = map[string]string{memberv1alpha1.AnnotationReplacedFrom: ipiOriginalUID}
			stalled.CreationTimestamp = metav1.NewTime(time.Now().Add(-2 * time.Hour))
			newPlane(1, settled, nil, nil, stalled)
			newPlane(2, nil, nil, nil, hostPathMember(2, oldImage, true))
			newPlane(3, nil, nil, nil, hostPathMember(3, oldImage, true))
			persist(oldImage) // spec.image is newImage: the roll is under way
			restart()
			crashInWindow()
			withProbe(healthyProbe(3, 3))
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())

			err = r.reconcileInPlaceHook(ctx, q, ps)
			Expect(err).To(MatchError(errKilled), "the watchdog's rollback was killed in the window")
			intent, ok := persistedIntent()
			Expect(ok).To(BeTrue())
			Expect(intent.TargetImage).To(Equal(oldImage))

			restart()
			requeue, err := r.recoverInPlaceIntent(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(requeue).To(BeFalse())
			got := expectSuccessorOf(1, stalled, oldImage)
			Expect(got.Spec.Image).NotTo(Equal(q.Spec.Image), "a rollback is recovered onto the applied image")
			Expect(stepDeadlinePassed(q, got, time.Now().Add(time.Hour), time.Minute)).To(BeFalse(),
				"a rollback's own successor is never stalled")
		})
	})

	Context("a single voter in state existing (#56)", func() {
		BeforeEach(func() { q.Spec.Members = 1 })

		It("writes the successor's own bootstrap entry offline after a recovered step, although the quorum cannot be listed", func() {
			pred := pvcMember(1, oldImage, true)
			pc := newPlane(1, settled, nil, nil, pred)
			persist(oldImage)
			crashInWindow()
			Expect(r.replaceMemberForPatch(ctx, q, pc, plane(1), member(1), newImage, mustTarget(q))).To(MatchError(errKilled))

			restart()
			requeue, err := r.recoverInPlaceIntent(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(requeue).To(BeFalse())
			Expect(mustMember(1).Spec.InitialCluster).To(BeEmpty(), "precondition: the successor waits for its flags")

			unreachable() // the lone voter is down: nothing answers a member list
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(r.reconcileInPlaceHook(ctx, q, ps)).To(Succeed())

			got := mustMember(1)
			Expect(got.Spec.InitialCluster).To(Equal([]memberv1alpha1.MemberPeer{{Name: member(1), PeerURL: peerURL(1)}}))
			Expect(got.Spec.InitialClusterState).To(Equal(clusterStateExisting), "its state is kept")
			Expect(ps[0].Bootstrapped).To(BeTrue(), "projection must not take it for a founder")
			Expect(countEventsOf("MemberBootstrapRefreshed", member(1))).To(Equal(1))
		})

		It("rolls a dead lone voter's stalled successor back without a member list", func() {
			// The lone voter is down: nothing answers a member list or a
			// status probe, and its successor is past the step deadline.
			// The watchdog recognizes the persisted deadline without the
			// member list and rolls the step back (#15 RC).
			stalled := pvcMember(1, newImage, false)
			stalled.Annotations = map[string]string{memberv1alpha1.AnnotationReplacedFrom: ipiOriginalUID}
			stalled.CreationTimestamp = metav1.NewTime(time.Now().Add(-2 * time.Hour))
			newPlane(1, settled, nil, nil, stalled)
			persist(oldImage) // spec.image is newImage: the roll is under way
			restart()
			withProbe(&unlistable{gateProbe: &gateProbe{
				fakeCluster: &fakeCluster{}, statuses: map[string]*clientv3.StatusResponse{},
			}})
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())

			err = r.reconcileInPlaceHook(ctx, q, ps)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("health gate failed for " + member(1)))
			Expect(err.Error()).To(ContainSubstring("cannot be listed"))
			got := expectSuccessorOf(1, stalled, oldImage)
			Expect(got.Spec.EffectiveConfig).To(BeNil(), "the rollback restores the legacy applied configuration")
			Expect(countEventsOf("MemberRolledBack", member(1))).To(Equal(1))
		})

		It("rolls a dead lone voter's reverted config step back without a member list", func() {
			// The same-image config step on the quorum's only voter (#15 RC):
			// the successor was born carrying the superseded configuration,
			// the user restored the applied spec, and the lone voter is down
			// — nothing answers a member list or a status probe, and the
			// declaration names nothing in flight. The step is identified by
			// durable evidence — the successor's replaced-from record against
			// the applied state — and rolled back on the retained data.
			applied, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("400m")},
			})
			Expect(err).NotTo(HaveOccurred())
			born, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("600m")},
			})
			Expect(err).NotTo(HaveOccurred())
			stalled := pvcMember(1, newImage, false)
			stalled.Spec.EffectiveConfig = born
			stalled.Annotations = map[string]string{memberv1alpha1.AnnotationReplacedFrom: ipiOriginalUID}
			stalled.CreationTimestamp = metav1.NewTime(time.Now().Add(-2 * time.Hour))
			newPlane(1, settled, nil, nil, stalled)
			// The user restored the previous (applied) spec: the declaration
			// and the applied state agree, whatever the successor runs.
			q.Spec.Tuning = etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("400m")},
			}
			q.Status.Tuning.AppliedConfig = tuning.AppliedOf(applied)
			persist(newImage) // the same-image step: spec.image equals the applied one
			restart()
			withProbe(&unlistable{gateProbe: &gateProbe{
				fakeCluster: &fakeCluster{}, statuses: map[string]*clientv3.StatusResponse{},
			}})
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())

			err = r.reconcileInPlaceHook(ctx, q, ps)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("health gate failed for " + member(1)))
			Expect(err.Error()).To(ContainSubstring("cannot be listed"))
			got := expectSuccessorOf(1, stalled, newImage)
			Expect(got.Spec.EffectiveConfig).To(Equal(applied),
				"the rollback restores the applied configuration the spec was reverted to")
			Expect(got.Spec.Image).To(Equal(newImage), "the same-image step never moved the image")
			Expect(countEventsOf("MemberRolledBack", member(1))).To(Equal(1))
		})

		It("leaves a lone voter alone whose endpoint still answers without a member list", func() {
			// An answering endpoint is a healthy quorum whose listing is
			// transiently unavailable: nothing is rolled back (#15 RC).
			stalled := pvcMember(1, newImage, true)
			stalled.Annotations = map[string]string{memberv1alpha1.AnnotationReplacedFrom: ipiOriginalUID}
			stalled.CreationTimestamp = metav1.NewTime(time.Now().Add(-2 * time.Hour))
			newPlane(1, settled, nil, nil, stalled)
			persist(oldImage)
			restart()
			probe := &unlistable{gateProbe: &gateProbe{
				fakeCluster: &fakeCluster{}, statuses: map[string]*clientv3.StatusResponse{},
			}}
			probe.statuses[clientEp(1)] = voterStatus(1, 1)
			withProbe(probe)
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())

			Expect(r.reconcileInPlaceHook(ctx, q, ps)).To(Succeed())
			Expect(actions(1)).To(BeEmpty(), "an answering lone voter is not stalled")
		})

		It("rolls a lone voter's stalled successor back when no endpoint was ever advertised", func() {
			// The successor's Service never published its client NodePort:
			// nothing can answer for the lone voter, so a hook that waited
			// for a probe would strand the quorum forever. The durable
			// record — the replaced-from annotation and the successor's age
			// against the gate budget — judges the step BEFORE any endpoint
			// is required, through the production path that builds no probe
			// at all (#15 CY).
			stalled := pvcMember(1, newImage, false)
			stalled.Annotations = map[string]string{memberv1alpha1.AnnotationReplacedFrom: ipiOriginalUID}
			stalled.CreationTimestamp = metav1.NewTime(time.Now().Add(-2 * time.Hour))
			stalled.Status.ClientNodePort, stalled.Status.PeerNodePort = 0, 0
			newPlane(1, settled, nil, nil, stalled)
			persist(oldImage) // spec.image is newImage: the roll is under way
			restart()
			r.buildQuorumProbe = nil // the production path: no convenient endpoint is injected
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())

			err = r.reconcileInPlaceHook(ctx, q, ps)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("health gate failed for " + member(1)))
			Expect(err.Error()).To(ContainSubstring("no advertised endpoint"))
			got := expectSuccessorOf(1, stalled, oldImage)
			Expect(got.Spec.EffectiveConfig).To(BeNil(), "the rollback restores the legacy applied configuration")
			Expect(countEventsOf("MemberRolledBack", member(1))).To(Equal(1))
		})

		It("freezes the no-endpoint rollback that would lower the quota floor", func() {
			// Policy floors hold even with no endpoint (#15 CY): the stalled
			// successor runs a raised quota, and restoring the applied
			// configuration would lower it below what the live member runs.
			// The rollback is refused, the member freezes on its target and
			// nothing is disturbed — the durable safe retained-data path is
			// evaluated, not assumed.
			applied, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{BackendQuota: ptrQuantity("2Gi")})
			Expect(err).NotTo(HaveOccurred())
			born, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{BackendQuota: ptrQuantity("8Gi")})
			Expect(err).NotTo(HaveOccurred())
			stalled := pvcMember(1, newImage, false)
			stalled.Spec.EffectiveConfig = born
			stalled.Annotations = map[string]string{memberv1alpha1.AnnotationReplacedFrom: ipiOriginalUID}
			stalled.CreationTimestamp = metav1.NewTime(time.Now().Add(-2 * time.Hour))
			stalled.Status.ClientNodePort, stalled.Status.PeerNodePort = 0, 0
			newPlane(1, settled, nil, nil, stalled)
			// The user restored the previous (applied) spec; the step was
			// same-image, so spec.image equals the applied one.
			q.Spec.Tuning = etcdclusterv1alpha1.TuningSpec{BackendQuota: ptrQuantity("2Gi")}
			q.Status.Tuning.AppliedConfig = tuning.AppliedOf(applied)
			persist(newImage)
			restart()
			r.buildQuorumProbe = nil
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())

			err = r.reconcileInPlaceHook(ctx, q, ps)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("the rollback is refused"))
			m := mustMember(1)
			Expect(m.UID).To(Equal(stalled.UID), "the member freezes on its target; nothing is disturbed")
			Expect(m.Spec.EffectiveConfig.BackendQuotaBytes).To(Equal(int64(8589934592)))
			var live etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
			_, ok, ierr := parseInPlaceIntent(&live)
			Expect(ierr).NotTo(HaveOccurred())
			Expect(ok).To(BeFalse(), "no recovery intent is constructed for an unsafe rollback")
			cond := meta.FindStatusCondition(live.Status.Conditions, conditionUpdating)
			Expect(cond).NotTo(BeNil())
			Expect(cond.Reason).To(Equal(reasonRollbackUnsafe))
		})

		It("leaves a fresh single-member bootstrap to projection", func() {
			founder := hostPathMember(1, newImage, false)
			founder.Spec.InitialClusterState = clusterStateNew
			founder.Spec.InitialCluster = nil
			newPlane(1, nil, nil, nil, founder)
			persist("")
			unreachable()
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())

			Expect(r.reconcileInPlaceHook(ctx, q, ps)).To(Succeed())
			Expect(actions(1)).To(BeEmpty())
			Expect(ps[0].Bootstrapped).To(BeFalse())
		})

		It("leaves a three-member quorum's successor to the online refresh", func() {
			q.Spec.Members = 3
			stranded := hostPathMember(1, newImage, false)
			stranded.Annotations = map[string]string{memberv1alpha1.AnnotationReplacedFrom: ipiOriginalUID}
			stranded.Spec.InitialCluster = nil
			newPlane(1, nil, nil, nil, stranded)
			newPlane(2, nil, nil, nil, hostPathMember(2, newImage, true))
			newPlane(3, nil, nil, nil, hostPathMember(3, newImage, true))
			persist(newImage)
			unreachable()
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())

			Expect(r.reconcileInPlaceHook(ctx, q, ps)).To(Succeed())
			Expect(actions(1)).To(BeEmpty(), "three voters can be asked; a guess would be wrong")
		})
	})

	Context("an intent that can never be finished", func() {
		It("is discarded with a warning when it cannot be decoded", func() {
			newPlane(1, nil, nil, nil, hostPathMember(1, oldImage, true))
			persist(oldImage)
			for _, raw := range []string{"{not json", `{"dataPlane":"ipi-dp1"}`} {
				live := liveQuorum()
				live.Annotations = map[string]string{inPlaceIntentAnnotation: raw}
				Expect(k8sClient.Update(ctx, live)).To(Succeed())
				restart()

				requeue, err := r.recoverInPlaceIntent(ctx, q)
				Expect(err).NotTo(HaveOccurred(), raw)
				Expect(requeue).To(BeFalse(), raw)
				Expect(liveQuorum().Annotations).NotTo(HaveKey(inPlaceIntentAnnotation), raw)
				Expect(actions(1)).To(BeEmpty(), raw)
			}
			Expect(countEventsOf("InPlaceIntentInvalid", "")).To(Equal(2))
		})

		It("is discarded when its Dataplane is gone", func() {
			pred := hostPathMember(1, oldImage, true)
			newPlane(1, nil, nil, nil, pred)
			persist(oldImage)
			intent := intentFor(pred, 1, newImage)
			intent.DataPlane = "ipi-dp-gone"
			Expect(r.setInPlaceIntent(ctx, q, intent)).To(Succeed())
			restart()

			requeue, err := r.recoverInPlaceIntent(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(requeue).To(BeFalse())
			_, ok := persistedIntent()
			Expect(ok).To(BeFalse())
		})
	})

	Context("Reconcile", func() {
		// annotate persists intent on the quorum the way a step would.
		annotate := func(intent *inPlaceIntent) {
			raw, err := json.Marshal(intent)
			Expect(err).NotTo(HaveOccurred())
			live := liveQuorum()
			live.Annotations = map[string]string{inPlaceIntentAnnotation: string(raw)}
			Expect(k8sClient.Update(ctx, live)).To(Succeed())
		}
		reconcileOnce := func() (ctrl.Result, error) {
			return r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(q)})
		}

		BeforeEach(func() { q.Spec.Members = 1 })

		It("ends the pass before placement resolution while the predecessor terminates", func() {
			pred := hostPathMember(1, oldImage, true)
			pred.Spec.RetainData = true
			newPlane(1, nil, nil, nil, pred)
			persist(oldImage)
			annotate(intentFor(pred, 1, newImage))

			res, err := reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeueInPlaceRecovery}))
			Expect(actions(1)).To(Equal([]string{actDelete}), "the recovery's delete is the pass's only plane write")
		})

		It("recreates the successor with replaced-from before projection can recreate a plain shell", func() {
			pred := hostPathMember(1, oldImage, true)
			newPlane(1, nil, nil, nil)
			persist(oldImage)
			annotate(intentFor(pred, 1, newImage))

			// The pass goes on past the recovery and stops at PKI (envtest
			// runs no cert-manager); what matters is the Member it left.
			_, _ = reconcileOnce()

			expectSuccessorOf(1, pred, newImage)
			Expect(actions(1)).To(Equal([]string{actCreate}), "one create, by the recovery")
			Expect(liveQuorum().Annotations).NotTo(HaveKey(inPlaceIntentAnnotation))
		})
	})
})
