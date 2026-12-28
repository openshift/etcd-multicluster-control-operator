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

// The #15 rollback-identity cases: an in-place rollback acts only on the
// exact, uniquely identified successor of the current step — never on a
// previous step's healthy successor that merely lacks fresh proof, never on
// a same-name replacement that appeared between the observation and the
// mutation, and never by guessing from elapsed time alone. The current step
// is anchored in durable state (the in-place step record written with the
// step's intent), the destructive writes carry UID preconditions, and a
// restart resumes the actual failed UID exactly once.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awssts"
	"github.com/openshift/etcd-multicluster-control-operator/internal/tuning"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-member-operator/pkg/effectiveconfig"
)

var _ = Describe("in-place rollback identity (#15)", func() {
	ctx := context.Background()

	const (
		ridQuorum     = "rid"
		ridClientPort = int32(30201)
		ridPeerPort   = int32(30202)
		ridZone       = "us-east-2c"
		oldImage      = "quay.io/openshift/origin-etcd@sha256:5555555555555555555555555555555555555555555555555555555555555555"
		newImage      = "quay.io/openshift/origin-etcd@sha256:6666666666666666666666666666666666666666666666666666666666666666"
	)

	plane := func(i int) string { return fmt.Sprintf("rid-dp%d", i) }
	node := func(i int) string { return fmt.Sprintf("rin%d", i) }
	ip := func(i int) string { return fmt.Sprintf("10.13.0.%d", i) }
	clientEp := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), ridClientPort) }
	peerURL := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), ridPeerPort) }
	member := func(i int) string { return memberName(ridQuorum, plane(i)) }
	uid := func(i int) types.UID { return types.UID(fmt.Sprintf("rid-uid-dp%d", i)) }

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
		// The probe caches start empty, as a restarted operator's do: they
		// live in process memory only.
		return &EtcdClusterReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache, Recorder: events,
			measurements: newMeasurementCache(), flagChecks: newFlagCache(),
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
			ObjectMeta: metav1.ObjectMeta{Name: ridQuorum, Namespace: fixtureNamespace},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members: 3, Image: newImage, DeliveredVersion: oldDelivered,
				Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: vipHost},
			},
		}
	})

	ns := func() string { return planeNS(fixtureNamespace, ridQuorum) }

	newPlane := func(i int, settle func(*memberv1alpha1.Member), funcs *interceptor.Funcs,
		objs ...client.Object) *planeClient {

		dp := &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: plane(i)},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + plane(i), RoleARN: testRoleARN},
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

	// recordStep persists the current-step record on the quorum the way a
	// step's own intent write would, without an intent: the anchored-state
	// fixture of a step whose successor exists.
	recordStep := func(step *inPlaceStep) {
		raw, err := json.Marshal(step)
		Expect(err).NotTo(HaveOccurred())
		live := liveQuorum()
		if live.Annotations == nil {
			live.Annotations = map[string]string{}
		}
		live.Annotations[inPlaceStepAnnotation] = string(raw)
		Expect(k8sClient.Update(ctx, live)).To(Succeed())
		restart()
	}

	persistedStep := func() (*inPlaceStep, bool) {
		step, ok, err := parseInPlaceStep(liveQuorum())
		Expect(err).NotTo(HaveOccurred())
		return step, ok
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

	hostPathMember := func(i int, image string, ready bool) *memberv1alpha1.Member {
		m := &memberv1alpha1.Member{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns(), Name: member(i), UID: uid(i)},
			Spec: memberv1alpha1.MemberSpec{
				QuorumName: ridQuorum, MemberName: member(i), Image: image, Zone: ridZone,
				Advertisement:       memberv1alpha1.MemberAdvertisement{NodeName: node(i), Address: ip(i)},
				InitialClusterState: clusterStateExisting,
				InitialCluster:      []memberv1alpha1.MemberPeer{{Name: member(i), PeerURL: peerURL(i)}},
				ClientPort:          2379, PeerPort: 2380,
				DataDir: "/var/lib/kubelet/etcd-multicluster/" + ridQuorum + "/" + member(i),
				TLS:     memberv1alpha1.MemberTLS{CASecretName: ridQuorum + "-ca", CertSecretName: member(i) + "-tls"},
				Owner: memberv1alpha1.MemberOwner{
					ClusterID: "cid-born-with", Namespace: fixtureNamespace, Name: ridQuorum, UID: "quorum-uid-born-with",
				},
			},
			Status: memberv1alpha1.MemberStatus{
				NodeName: node(i), NodeIP: ip(i),
				ClientNodePort: ridClientPort, PeerNodePort: ridPeerPort, Image: image, EtcdVersion: fixtureVersion,
			},
		}
		if ready {
			m.Status.Conditions = []metav1.Condition{{
				Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
			}}
		}
		return m
	}

	// stepped is a Member as an in-place step leaves it: replaced-from set,
	// created age ago, on the given image.
	stepped := func(i int, image string, ready bool) *memberv1alpha1.Member {
		m := hostPathMember(i, image, ready)
		m.Annotations = map[string]string{memberv1alpha1.AnnotationReplacedFrom: fmt.Sprintf("rid-pred-%d", i)}
		m.CreationTimestamp = metav1.NewTime(time.Now().Add(-2 * time.Hour))
		return m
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

	runHook := func() error {
		ps, err := r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		return r.reconcileInPlaceHook(ctx, q, ps)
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

	intentFor := func(m *memberv1alpha1.Member, i int, image string) *inPlaceIntent {
		target, err := effectiveTargetOf(q)
		Expect(err).NotTo(HaveOccurred())
		return newInPlaceIntent(plane(i), m, image, target, r.ownerOf(ctx, q))
	}

	It("rolls a uniquely identified stalled successor back with no step record: the legacy path", func() {
		// The pre-record fallback: one candidate is the only active
		// evidence, and the reviewed rollback still runs through it.
		newPlane(1, nil, nil, stepped(1, newImage, false))
		newPlane(2, nil, nil, hostPathMember(2, oldImage, true))
		newPlane(3, nil, nil, hostPathMember(3, oldImage, true))
		persist(oldImage)
		withProbe(healthyProbe(3, 3))

		err := runHook()

		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("health gate failed for " + member(1)))
		Expect(mustMember(1).Spec.Image).To(Equal(oldImage), "the stalled successor was rolled back")
		Expect(actions(2)).To(BeEmpty())
		Expect(actions(3)).To(BeEmpty())
	})

	It("touches nothing when two possible antecedents exist and no step record identifies one", func() {
		// Two members are past their step deadline and stalled; with no
		// durable record of the current step there is no unique active
		// evidence, and no rollback picks between them (#15).
		newPlane(1, nil, nil, stepped(1, newImage, false))
		newPlane(2, nil, nil, stepped(2, newImage, false))
		newPlane(3, nil, nil, hostPathMember(3, oldImage, true))
		persist(oldImage)
		withProbe(healthyProbe(3, 3))

		err := runHook()

		Expect(err).NotTo(HaveOccurred(), "no wrong deletion: the watchdog reports instead of picking")
		for i := 1; i <= 3; i++ {
			Expect(actions(i)).To(BeEmpty(), "plane %d is untouched", i)
		}
		Expect(mustMember(1).UID).To(Equal(uid(1)), "the first candidate is never touched")
		Expect(mustMember(2).UID).To(Equal(uid(2)), "the second candidate is never touched")
		ev := countEventsOf(reasonStepAmbiguous, "")
		Expect(ev).NotTo(BeZero())
		Expect(allEvents()).To(ContainElement(ContainSubstring(member(1))))
		Expect(allEvents()).To(ContainElement(ContainSubstring(member(2))))

		By("the ambiguity is a durable observation, not only an event, and it survives a restart")
		updating := func() *metav1.Condition {
			return meta.FindStatusCondition(liveQuorum().Status.Conditions, conditionUpdating)
		}
		c := updating()
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(metav1.ConditionFalse))
		Expect(c.Reason).To(Equal(reasonStepAmbiguous))
		Expect(c.Message).To(ContainSubstring("proceeds on that fresh evidence"))
		restart()
		withProbe(healthyProbe(3, 3))
		Expect(runHook()).To(Succeed())
		Expect(updating().Reason).To(Equal(reasonStepAmbiguous), "a restarted pass reports the same hold")
		for i := 1; i <= 3; i++ {
			Expect(actions(i)).To(BeEmpty(), "plane %d is still untouched after the restart", i)
		}
	})

	It("never latches a same-name replacement that appears inside the retention latch, and unwinds only its own records", func() {
		// The judged predecessor is replaced between the step's read and its
		// latch patch. The version-locked latch is refused, the re-read finds
		// another UID, and the step writes nothing to the replacement: no
		// latch, no delete, no create. It removes the intent and step record
		// it wrote itself, so no anchor points at a step that never ran.
		swapped := false
		funcs := &interceptor.Funcs{
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch,
				opts ...client.PatchOption) error {
				if !swapped && obj.GetName() == member(1) {
					swapped = true
					old := &memberv1alpha1.Member{ObjectMeta: metav1.ObjectMeta{Namespace: obj.GetNamespace(), Name: obj.GetName()}}
					Expect(c.Delete(ctx, old)).To(Succeed())
					replacement := hostPathMember(1, oldImage, true)
					replacement.UID = "rid-uid-swapped"
					Expect(c.Create(ctx, replacement)).To(Succeed())
				}
				return c.Patch(ctx, obj, patch, opts...)
			},
		}
		newPlane(1, nil, funcs, hostPathMember(1, oldImage, true))
		newPlane(2, nil, nil, hostPathMember(2, oldImage, true))
		newPlane(3, nil, nil, hostPathMember(3, oldImage, true))
		persist(oldImage)
		restart()

		err := r.replaceMemberForPatchJudged(ctx, q, remote["eqo-"+plane(1)], plane(1), member(1), newImage, nil, uid(1))

		Expect(err).To(MatchError(errLatchTargetGone))
		Expect(swapped).To(BeTrue(), "precondition: the replacement appeared inside the latch")
		got := mustMember(1)
		Expect(got.UID).To(Equal(types.UID("rid-uid-swapped")), "the replacement stands")
		Expect(got.Spec.RetainData).To(BeFalse(), "the replacement was never latched")
		Expect(got.Spec.Image).To(Equal(oldImage))
		Expect(actions(1)).To(BeEmpty(), "no latch, no delete, no create")
		_, ok, ierr := parseInPlaceIntent(liveQuorum())
		Expect(ierr).NotTo(HaveOccurred())
		Expect(ok).To(BeFalse(), "the step unwound its own intent")
		_, ok = persistedStep()
		Expect(ok).To(BeFalse(), "and its own step record")
	})

	It("writes no in-place record onto another quorum under the name, and never drops another actor's newer record", func() {
		// The quorum annotations are fenced to the object the pass holds. A
		// write carries the pass's UID, so the server refuses it against any
		// other object of the same name. A removal tests the exact value the
		// pass read, so it never drops an intent another actor wrote since.
		newPlane(1, nil, nil, hostPathMember(1, oldImage, true))
		persist(oldImage)
		restart()
		pred := mustMember(1)

		By("a copy that names another object annotates nothing")
		other := q.DeepCopy()
		other.UID = "rid-quorum-replaced"
		err := r.setInPlaceIntent(ctx, other, intentFor(pred, 1, newImage))
		Expect(err).To(MatchError(errQuorumAnnotationsMoved))
		Expect(other.Annotations).NotTo(HaveKey(inPlaceIntentAnnotation), "a refused write mirrors nothing")
		_, ok, ierr := parseInPlaceIntent(liveQuorum())
		Expect(ierr).NotTo(HaveOccurred())
		Expect(ok).To(BeFalse())
		_, ok = persistedStep()
		Expect(ok).To(BeFalse())

		By("a paused pass's clear leaves the newer intent written since its read")
		Expect(r.setInPlaceIntent(ctx, q, intentFor(pred, 1, newImage))).To(Succeed())
		paused := q.DeepCopy()
		Expect(r.setInPlaceIntent(ctx, q, intentFor(pred, 1, oldImage))).To(Succeed())
		err = r.clearInPlaceIntent(ctx, paused)
		Expect(err).To(MatchError(errQuorumAnnotationsMoved))
		intent, ok, ierr := parseInPlaceIntent(liveQuorum())
		Expect(ierr).NotTo(HaveOccurred())
		Expect(ok).To(BeTrue(), "the newer intent survives")
		Expect(intent.TargetImage).To(Equal(oldImage))
		Expect(paused.Annotations).To(HaveKey(inPlaceIntentAnnotation), "a refused clear mirrors nothing")

		By("the holder of the live record clears exactly it")
		Expect(r.clearInPlaceIntent(ctx, q)).To(Succeed())
		_, ok, ierr = parseInPlaceIntent(liveQuorum())
		Expect(ierr).NotTo(HaveOccurred())
		Expect(ok).To(BeFalse())
		_, ok = persistedStep()
		Expect(ok).To(BeTrue(), "the step record is not the intent's to clear")
	})

	It("rolls back only the successor the recorded step identifies, never a prior step's successor without fresh proof", func() {
		// A tuned quorum mid-roll: member 1's step COMPLETED — it is ready,
		// reports its image and sits in the raft — but nobody freshly proved
		// its configuration, which alone must not make it the recovery's.
		// Member 2 is the current step's stalled successor. The step record
		// anchors the rollback to member 2 only (#15).
		applied, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{
			Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("400m")},
		})
		Expect(err).NotTo(HaveOccurred())
		q.Spec.Tuning = etcdclusterv1alpha1.TuningSpec{
			Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("400m")},
		}
		q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionBaseline
		q.Status.Tuning.AppliedConfig = tuning.AppliedOf(applied)

		prior := stepped(1, newImage, true) // a completed step's successor
		prior.Spec.EffectiveConfig = applied.DeepCopy()
		prior.Status.PodUID = "" // its configuration was never freshly proven
		current := stepped(2, newImage, false)
		current.Spec.EffectiveConfig = applied.DeepCopy()
		current.Status.PodUID = ""
		healthy := hostPathMember(3, oldImage, true)
		healthy.Spec.EffectiveConfig = applied.DeepCopy()
		newPlane(1, nil, nil, prior)
		newPlane(2, nil, nil, current)
		newPlane(3, nil, nil, healthy)
		persist(oldImage)
		recordStep(&inPlaceStep{Member: member(2), PredecessorUID: "rid-pred-2"})
		withProbe(healthyProbe(3, 3))

		err = runHook()

		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("health gate failed for " + member(2)))
		Expect(mustMember(2).Spec.Image).To(Equal(oldImage), "the current step's successor was rolled back")
		Expect(mustMember(2).Spec.EffectiveConfig).To(Equal(applied), "the rollback restores the applied configuration")
		p := mustMember(1)
		Expect(p.UID).To(Equal(uid(1)), "the prior step's successor is never touched")
		Expect(p.Spec.Image).To(Equal(newImage))
		Expect(actions(1)).To(BeEmpty())
		Expect(actions(3)).To(BeEmpty())
		Expect(countEventsOf("MemberRolledBack", member(2))).To(Equal(1))
	})

	It("refuses the rollback when a recorded step owns no stalled candidate", func() {
		// The record names member 3 — a step that never was; the two
		// stalled members belong to no recorded step, so nothing is rolled
		// back and the ambiguity is reported (#15).
		newPlane(1, nil, nil, stepped(1, newImage, false))
		newPlane(2, nil, nil, stepped(2, newImage, false))
		newPlane(3, nil, nil, hostPathMember(3, oldImage, true))
		persist(oldImage)
		recordStep(&inPlaceStep{Member: member(3), PredecessorUID: "rid-pred-3"})
		withProbe(healthyProbe(3, 3))

		err := runHook()

		Expect(err).NotTo(HaveOccurred())
		for i := 1; i <= 3; i++ {
			Expect(actions(i)).To(BeEmpty(), "plane %d is untouched", i)
		}
		Expect(countEventsOf(reasonStepAmbiguous, member(3))).NotTo(BeZero())
	})

	It("never touches a same-name replacement that appeared between the observation and the mutation", func() {
		// The watchdog judges the stalled successor; before the rollback's
		// destructive write a healthy replacement of the same name appears.
		// The judged UID is the precondition: the replacement is never
		// latched, deleted or replaced (#15).
		armed := false
		swapped := false
		probe := healthyProbe(3, 3)
		// armingProbe arms the swap at the gate's first status probe — the
		// last read before the rollback acts.
		arming := &armingProbe{gateProbe: probe}
		arming.onStatus = func() { armed = true }
		funcs := &interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
				opts ...client.GetOption) error {
				if err := c.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				if armed && !swapped && key.Name == member(1) {
					swapped = true
					old := &memberv1alpha1.Member{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name}}
					if err := c.Delete(ctx, old); err != nil {
						return err
					}
					replacement := hostPathMember(1, newImage, true)
					replacement.UID = "rid-uid-swapped"
					replacement.Status.Image = newImage
					if err := c.Create(ctx, replacement); err != nil {
						return err
					}
					return c.Get(ctx, key, obj, opts...)
				}
				return nil
			},
		}
		newPlane(1, nil, funcs, stepped(1, newImage, false))
		newPlane(2, nil, nil, hostPathMember(2, oldImage, true))
		newPlane(3, nil, nil, hostPathMember(3, oldImage, true))
		persist(oldImage)
		withProbe(arming)

		err := runHook()

		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("refusing to replace Member " + member(1)))
		Expect(swapped).To(BeTrue(), "precondition: the replacement was installed under the name")
		got := mustMember(1)
		Expect(got.UID).To(Equal(types.UID("rid-uid-swapped")), "the replacement UID is never touched")
		Expect(got.Spec.Image).To(Equal(newImage))
		Expect(got.Spec.RetainData).To(BeFalse(), "nothing was latched on the replacement")
		Expect(actions(1)).To(BeEmpty(), "no latch, no delete, no create")
		_, ok, ierr := parseInPlaceIntent(liveQuorum())
		Expect(ierr).NotTo(HaveOccurred())
		Expect(ok).To(BeFalse(), "no recovery intent is constructed for a member the pass did not judge")
	})

	It("resumes the actual failed UID exactly once, with the delete preconditioned on it", func() {
		// An operator restart resumes the interrupted step: the predecessor
		// the intent names is deleted under its own UID precondition, the
		// successor is created once on the retained data, and a later pass
		// that finds the successor existing creates no duplicate (#56, #15).
		pred := hostPathMember(1, oldImage, true)
		pred.Spec.RetainData = true
		var deletedUIDs []string
		funcs := &interceptor.Funcs{
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				d := &client.DeleteOptions{}
				d.ApplyOptions(opts)
				Expect(d.Preconditions).NotTo(BeNil(), "the destructive write carries a UID precondition")
				Expect(d.Preconditions.UID).NotTo(BeNil())
				deletedUIDs = append(deletedUIDs, string(*d.Preconditions.UID))
				return c.Delete(ctx, obj, opts...)
			},
		}
		newPlane(1, nil, funcs, pred)
		newPlane(2, nil, nil, hostPathMember(2, oldImage, true))
		newPlane(3, nil, nil, hostPathMember(3, oldImage, true))
		persist(oldImage)
		Expect(r.setInPlaceIntent(ctx, q, intentFor(pred, 1, newImage))).To(Succeed())
		restart()

		By("the restarted operator finishes the predecessor's delete")
		requeue, err := r.recoverInPlaceIntent(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		Expect(requeue).To(BeTrue(), "projection must not race the terminating predecessor")
		Expect(deletedUIDs).To(Equal([]string{string(uid(1))}), "the delete carried the actual predecessor's UID")

		By("the next pass creates the successor on the retained data, exactly once")
		requeue, err = r.recoverInPlaceIntent(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		Expect(requeue).To(BeFalse())
		got := mustMember(1)
		Expect(got.UID).NotTo(Equal(uid(1)))
		Expect(got.Annotations).To(HaveKeyWithValue(memberv1alpha1.AnnotationReplacedFrom, string(uid(1))))
		Expect(got.Spec.Image).To(Equal(newImage))
		Expect(got.Spec.RetainData).To(BeFalse())
		successorUID := got.UID
		Expect(countEventsOf("MemberReplacedInPlace", "Recovered in-place replacement of member "+member(1))).To(Equal(1))
		step, ok := persistedStep()
		Expect(ok).To(BeTrue())
		Expect(step.SuccessorUID).To(Equal(string(successorUID)), "the step record names the exact UID the recovery's create admitted")

		By("a pass that finds the successor existing — the intent still recorded, as after a crash before its clear — recovers nothing again")
		Expect(r.setInPlaceIntent(ctx, q, intentFor(pred, 1, newImage))).To(Succeed())
		restart()
		requeue, err = r.recoverInPlaceIntent(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		Expect(requeue).To(BeFalse())
		Expect(actions(1)).To(Equal([]string{actDelete, actCreate}), "no duplicate delete or create")
		Expect(mustMember(1).UID).To(Equal(successorUID), "the successor the recovery created stands")
		step, ok = persistedStep()
		Expect(ok).To(BeTrue(), "the step record stays: the successor is gated by no pass yet")
		Expect(step.SuccessorUID).To(Equal(string(successorUID)), "the spent intent re-records exactly the same successor")
		Expect(countEventsOf("MemberReplacedInPlace", "Recovered in-place replacement of member "+member(1))).To(Equal(1))
	})

	// The pinned rollback's own evidence (#15 B2). A tuned forward step
	// raises the member's resource requests beyond what its retained node
	// can give, so the pinned successor's pod is never scheduled and stays
	// Pending. The rollback to the applied, lower-resource configuration
	// must not require that never-scheduled pod to have run: it is bound to
	// what the FORWARD step proved from the serving predecessor before its
	// first destructive write (the step record's binding) and to the exact
	// successor UID the step created, matched against the live quorum,
	// plane, pin, workload and storage. Every spec drives the watchdog's
	// production entrypoint (runHook: resolvePlacements, then
	// reconcileInPlaceHook) after an operator restart, so nothing the
	// forward pass held in memory — probe evidence included — survives.
	Describe("the pinned rollback's own evidence (#15 B2)", func() {
		const (
			pinnedArch = memberv1alpha1.ArchAMD64
			claimUID   = types.UID("rid-claim-uid-dp1")
			volumeName = "pv-rid-dp1"
			// whyStorage is the refusal's named reason for storage that is
			// not the recorded retained storage.
			whyStorage = "mismatched storage"
		)
		claimKey := func() client.ObjectKey { return client.ObjectKey{Namespace: ns(), Name: member(1) + dataClaimSuffix} }
		pvcTemplates := func() []memberv1alpha1.MemberVolumeClaimTemplate {
			return []memberv1alpha1.MemberVolumeClaimTemplate{{Name: testDataClaimName, Spec: &corev1.PersistentVolumeClaimSpec{}}}
		}

		// tunedRoll declares a roll whose target raises the CPU request far
		// past the applied one (24 cores, inside the member contract's
		// bounds): the applied configuration is the lower-resource one a
		// rollback restores.
		tunedRoll := func() *memberv1alpha1.MemberEffectiveConfig {
			lower, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("400m")},
			})
			Expect(err).NotTo(HaveOccurred())
			q.Spec.Tuning = etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("24")},
			}
			q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionBaseline
			q.Status.Tuning.AppliedConfig = tuning.AppliedOf(lower)
			return lower
		}

		// pinnedMember is a serving member of the applied state, pinned to
		// amd64 and carrying the applied configuration.
		pinnedMember := func(i int, applied *memberv1alpha1.MemberEffectiveConfig, pvc bool) *memberv1alpha1.Member {
			m := hostPathMember(i, oldImage, true)
			m.Spec.VerifiedArchitectures = []string{pinnedArch}
			m.Spec.EffectiveConfig = applied.DeepCopy()
			if pvc {
				m.Spec.VolumeClaimTemplates = pvcTemplates()
			}
			return m
		}

		// pendingStatus is what the member operator reports for a successor
		// whose pod is Pending: its Service published, its advertisement
		// standing, no pod running and no applied configuration proven.
		pendingStatus := func(m *memberv1alpha1.Member) {
			m.Status = memberv1alpha1.MemberStatus{
				NodeName: m.Spec.Advertisement.NodeName, NodeIP: m.Spec.Advertisement.Address,
				ClientNodePort: ridClientPort, PeerNodePort: ridPeerPort,
			}
		}

		// dataClaim creates member 1's bound data claim, controlled by owner
		// (nil: unowned, as the finalizer's retention leaves it).
		dataClaim := func(pc *planeClient, owner *memberv1alpha1.Member, annotations map[string]string) {
			claim := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: ns(), Name: claimKey().Name, UID: claimUID, Annotations: annotations,
				},
				Spec: corev1.PersistentVolumeClaimSpec{VolumeName: volumeName},
			}
			if owner != nil {
				claim.OwnerReferences = []metav1.OwnerReference{memberControllerRef(owner)}
			}
			Expect(pc.Create(ctx, claim)).To(Succeed())
			claim.Status.Phase = corev1.ClaimBound
			Expect(pc.Status().Update(ctx, claim)).To(Succeed())
		}
		mustClaim := func(pc *planeClient) *corev1.PersistentVolumeClaim {
			var claim corev1.PersistentVolumeClaim
			Expect(pc.Get(ctx, claimKey(), &claim)).To(Succeed())
			return &claim
		}

		updatingReason := func() string {
			c := meta.FindStatusCondition(liveQuorum().Status.Conditions, conditionUpdating)
			if c == nil {
				return ""
			}
			return c.Reason
		}

		// forwardThenRollBack runs the whole scenario on member 1: the
		// forward step from a serving pinned predecessor, the successor's
		// pod Pending on its raised requests, an operator restart, and the
		// watchdog's rollback.
		forwardThenRollBack := func(pvc bool) {
			applied := tunedRoll()
			pred := pinnedMember(1, applied, pvc)
			pc := newPlane(1, pendingStatus, nil, pred)
			pc.age = 2 * time.Hour // the successor's step deadline has passed
			for i := 2; i <= 3; i++ {
				m := hostPathMember(i, oldImage, true)
				m.Spec.EffectiveConfig = applied.DeepCopy()
				newPlane(i, nil, nil, m)
			}
			persist(oldImage)
			restart()
			target, err := effectiveTargetOf(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(target.CPURequestMillis).To(BeNumerically(">", applied.CPURequestMillis), "precondition: the target raises the requests")

			By("the serving predecessor's render is the forward step's proof: its own pod, controlled by it, bound in the pin")
			renderMemberPodOn(ctx, pc, pred, node(1), nil)
			if pvc {
				dataClaim(pc, pred, nil)
			}
			_, err = r.dataplaneClient(ctx, plane(1))
			Expect(err).NotTo(HaveOccurred())
			planeID := r.planeIdentity(plane(1))
			Expect(planeID).NotTo(BeEmpty())
			// The raised target is proven on the inherited amd64 inside the
			// member's zone by one constrained probe the plane settles.
			pc.canaryVersion = fixtureVersion
			Expect(r.replaceMemberForPatchJudged(ctx, q, pc, plane(1), member(1), newImage, target, uid(1))).To(Succeed())
			ev, known := r.flagChecks.lookupConstrainedOn(constrainedFlagKey(plane(1), newImage,
				effectiveconfig.Resolve(target).EtcdArgs(), probeConstraint{zone: ridZone, arch: pinnedArch}), planeID)
			Expect(known).To(BeTrue(), "the forward step's target proof is zone- and arch-constrained")
			Expect(ev.accepted).To(BeTrue())

			failed := mustMember(1)
			Expect(failed.UID).NotTo(Equal(uid(1)))
			Expect(equality.Semantic.DeepEqual(failed.Spec.EffectiveConfig, target)).To(BeTrue(), "the successor carries the raised target")
			Expect(failed.Spec.VerifiedArchitectures).To(Equal([]string{pinnedArch}))
			step, ok := persistedStep()
			Expect(ok).To(BeTrue())
			Expect(step.SuccessorUID).To(Equal(string(failed.UID)), "the step names the exact successor it created")
			want := retainedBinding{
				QuorumUID: string(q.UID), PlaneID: planeID, Node: node(1), Arch: pinnedArch, Zone: ridZone,
				Pin: []string{pinnedArch}, Image: oldImage, Config: applied, DataDir: pred.Spec.DataDir,
			}
			if pvc {
				want.ClaimName, want.ClaimUID, want.VolumeName = claimKey().Name, string(claimUID), volumeName
			}
			Expect(step.Binding).NotTo(BeNil())
			Expect(equality.Semantic.DeepEqual(*step.Binding, want)).To(BeTrue(),
				"the proof was captured from the serving predecessor before its first write: %+v", *step.Binding)

			By("the member operator replaces the pod: the successor's pod never schedules on its raised requests")
			Expect(pc.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns(), Name: member(1)}})).To(Succeed())
			renderMemberPodOn(ctx, pc, failed, "", nil)
			if pvc {
				// The finalizer's retention, then the successor's adoption
				// (ensurePVCs): controlled by the failed successor, the
				// predecessor's marker kept.
				claim := mustClaim(pc)
				claim.OwnerReferences = []metav1.OwnerReference{memberControllerRef(failed)}
				claim.Annotations = map[string]string{retainedFromUIDAnnotation: string(uid(1))}
				Expect(pc.Update(ctx, claim)).To(Succeed())
			}
			var pending corev1.Pod
			Expect(pc.Get(ctx, client.ObjectKey{Namespace: ns(), Name: member(1)}, &pending)).To(Succeed())
			Expect(pending.Spec.NodeName).To(BeEmpty(), "precondition: the failed successor never ran")

			By("after an operator restart, the watchdog rolls the never-scheduled successor back on the recorded proof alone")
			restart()
			withProbe(healthyProbe(3, 3))
			pc.actions = nil
			err = runHook()
			Expect(err).To(HaveOccurred())
			Expect(err).NotTo(MatchError(errRollbackUnproven))
			Expect(err.Error()).To(ContainSubstring(member(1)))
			Expect(err.Error()).To(ContainSubstring("rolled back to " + oldImage))
			Expect(updatingReason()).To(Equal("HealthGateFailed"))

			restored := mustMember(1)
			Expect(restored.UID).NotTo(Equal(failed.UID))
			Expect(restored.Annotations).To(HaveKeyWithValue(memberv1alpha1.AnnotationReplacedFrom, string(failed.UID)),
				"the rollback replaced exactly the failed successor")
			retainedOf := failed.Annotations[memberv1alpha1.AnnotationReplacedFrom]
			Expect(retainedOf).NotTo(BeEmpty())
			Expect(restored.Annotations).To(HaveKeyWithValue(retainedDataOfAnnotation, retainedOf),
				"the never-run successor never re-marked the data: the rollback successor keeps the marker of the member it replaced")
			Expect(restored.Spec.Image).To(Equal(oldImage))
			Expect(equality.Semantic.DeepEqual(restored.Spec.EffectiveConfig, applied)).To(BeTrue(),
				"the lower-resource applied configuration comes back exactly")
			Expect(restored.Spec.VerifiedArchitectures).To(Equal([]string{pinnedArch}), "the pin is never mutated")
			Expect(restored.Spec.Zone).To(Equal(ridZone))
			Expect(restored.Spec.DataDir).To(Equal(pred.Spec.DataDir), "the same data")
			Expect(restored.Spec.Advertisement.NodeName).To(Equal(node(1)), "on the same retained node")
			Expect(restored.Spec.VolumeClaimTemplates).To(Equal(pred.Spec.VolumeClaimTemplates))
			if pvc {
				claim := mustClaim(pc)
				Expect(claim.UID).To(Equal(claimUID), "the same claim: never deleted or recreated")
				Expect(claim.Spec.VolumeName).To(Equal(volumeName), "bound to the same volume")
			}
			Expect(pc.actions).To(ContainElements(actPatch, actDelete, actCreate))
			deletes := 0
			for _, a := range pc.actions {
				if a == actDelete {
					deletes++
				}
			}
			Expect(deletes).To(Equal(1), "exactly the failed successor was deleted, once")
			Expect(actions(2)).To(BeEmpty(), "no other voter is touched")
			Expect(actions(3)).To(BeEmpty())
			Expect(countEventsOf("MemberRolledBack", member(1))).To(Equal(1))

			step, ok = persistedStep()
			Expect(ok).To(BeTrue())
			Expect(step.PredecessorUID).To(Equal(string(failed.UID)))
			Expect(step.SuccessorUID).To(Equal(string(restored.UID)), "the rollback's own step names its successor")
			Expect(equality.Semantic.DeepEqual(*step.Binding, want)).To(BeTrue(), "the rollback carries the same retained binding forward")
			_, ok, ierr := parseInPlaceIntent(liveQuorum())
			Expect(ierr).NotTo(HaveOccurred())
			Expect(ok).To(BeFalse(), "the rollback's intent is spent")

			By("the restored member at the applied state is resolved: the next pass after a restart touches nothing")
			restart()
			withProbe(healthyProbe(3, 3))
			pc.actions = nil
			Expect(runHook()).To(Succeed())
			Expect(pc.actions).NotTo(ContainElement(actDelete))
			Expect(pc.actions).NotTo(ContainElement(actCreate))
			Expect(mustMember(1).UID).To(Equal(restored.UID))
		}

		It("rolls a Pending pinned hostPath successor back to the lower-resource applied config after a restart, on the same node and data", func() {
			forwardThenRollBack(false)
		})

		It("rolls a Pending pinned PVC successor back to the lower-resource applied config after a restart, on the same claim and volume", func() {
			forwardThenRollBack(true)
		})

		// stalledPinned is the state a forward step leaves when the
		// successor's pod never schedules, built from the step's own intent:
		// the predecessor is gone, its successor (created from the intent,
		// past its deadline, Pending) stands under the name, and the proof
		// the forward step captured is returned for the record. The caller
		// records the step.
		stalledPinned := func(pvc bool) (*planeClient, *memberv1alpha1.Member, *inPlaceIntent) {
			applied := tunedRoll()
			pc := newPlane(1, pendingStatus, nil)
			pc.age = 2 * time.Hour
			for i := 2; i <= 3; i++ {
				m := hostPathMember(i, oldImage, true)
				m.Spec.EffectiveConfig = applied.DeepCopy()
				newPlane(i, nil, nil, m)
			}
			persist(oldImage)
			restart()
			_, err := r.dataplaneClient(ctx, plane(1))
			Expect(err).NotTo(HaveOccurred())
			pred := pinnedMember(1, applied, pvc)
			intent := intentFor(pred, 1, newImage)
			intent.Binding = &retainedBinding{
				QuorumUID: string(q.UID), PlaneID: r.planeIdentity(plane(1)), Node: node(1), Arch: pinnedArch,
				Zone: ridZone, Pin: []string{pinnedArch}, Image: oldImage, Config: applied, DataDir: pred.Spec.DataDir,
			}
			if pvc {
				intent.Binding.ClaimName = claimKey().Name
				intent.Binding.ClaimUID = string(claimUID)
				intent.Binding.VolumeName = volumeName
			}
			failed := successorMemberFromIntent(intent)
			failed.UID = "rid-uid-failed-successor"
			// The step's own tail refreshed the bootstrap list.
			failed.Spec.InitialCluster = []memberv1alpha1.MemberPeer{{Name: member(1), PeerURL: peerURL(1)}}
			Expect(pc.Create(ctx, failed)).To(Succeed())
			renderMemberPodOn(ctx, pc, failed, "", nil)
			if pvc {
				dataClaim(pc, failed, map[string]string{retainedFromUIDAnnotation: string(uid(1))})
			}
			pc.actions = nil
			return pc, mustMember(1), intent
		}

		// expectRefused asserts a refusal that wrote nothing: no latch, no
		// delete, no create, no intent; the failed successor and its claim
		// stand; the refusal is durable on Updating.
		expectRefused := func(pc *planeClient, failed *memberv1alpha1.Member, err error, why string, pvc bool) {
			Expect(err).To(MatchError(errRollbackUnproven))
			Expect(err.Error()).To(ContainSubstring(why))
			Expect(pc.actions).NotTo(ContainElement(actPatch), "nothing latched")
			Expect(pc.actions).NotTo(ContainElement(actDelete), "nothing deleted")
			Expect(pc.actions).NotTo(ContainElement(actCreate), "nothing created")
			got := mustMember(1)
			Expect(got.UID).To(Equal(failed.UID))
			Expect(got.Spec.RetainData).To(BeFalse())
			if pvc {
				Expect(mustClaim(pc).UID).NotTo(BeEmpty(), "the claim is never deleted")
			}
			Expect(actions(2)).To(BeEmpty())
			Expect(actions(3)).To(BeEmpty())
			_, ok, ierr := parseInPlaceIntent(liveQuorum())
			Expect(ierr).NotTo(HaveOccurred())
			Expect(ok).To(BeFalse(), "no recovery intent is written for a refused rollback")
			Expect(updatingReason()).To(Equal(reasonRollbackUnproven))
			Expect(countEventsOf(reasonRollbackUnproven, member(1))).NotTo(BeZero())
		}

		for _, tc := range []struct {
			name string
			pvc  bool
			// record is the step record the quorum carries.
			record func(failed *memberv1alpha1.Member, intent *inPlaceIntent) *inPlaceStep
			// bend changes the live plane after the record, before the pass.
			bend func(pc *planeClient)
			why  string
		}{{
			name: "a changed successor UID",
			record: func(_ *memberv1alpha1.Member, intent *inPlaceIntent) *inPlaceStep {
				s := stepFor(intent)
				s.SuccessorUID = "rid-uid-another-incarnation"
				return s
			},
			why: "changed UID",
		}, {
			name: "a step record without the binding proof",
			record: func(failed *memberv1alpha1.Member, intent *inPlaceIntent) *inPlaceStep {
				s := stepFor(intent)
				s.Binding = nil
				s.SuccessorUID = string(failed.UID)
				return s
			},
			why: "missing proof",
		}, {
			name: "a hostPath data dir the proof does not name",
			record: func(failed *memberv1alpha1.Member, intent *inPlaceIntent) *inPlaceStep {
				s := stepFor(intent)
				s.SuccessorUID = string(failed.UID)
				b := *s.Binding
				b.DataDir = "/var/lib/kubelet/etcd-multicluster/elsewhere"
				s.Binding = &b
				return s
			},
			why: whyStorage,
		}, {
			name: "a hostPath node the proof does not name",
			record: func(failed *memberv1alpha1.Member, intent *inPlaceIntent) *inPlaceStep {
				s := stepFor(intent)
				s.SuccessorUID = string(failed.UID)
				b := *s.Binding
				b.Node = node(9)
				s.Binding = &b
				return s
			},
			why: whyStorage,
		}, {
			name: "a recreated data claim",
			pvc:  true,
			record: func(failed *memberv1alpha1.Member, intent *inPlaceIntent) *inPlaceStep {
				s := stepFor(intent)
				s.SuccessorUID = string(failed.UID)
				b := *s.Binding
				b.ClaimUID = "rid-claim-uid-previous"
				s.Binding = &b
				return s
			},
			why: whyStorage,
		}, {
			name: "a data claim rebound to another volume",
			pvc:  true,
			record: func(failed *memberv1alpha1.Member, intent *inPlaceIntent) *inPlaceStep {
				s := stepFor(intent)
				s.SuccessorUID = string(failed.UID)
				return s
			},
			bend: func(pc *planeClient) {
				claim := mustClaim(pc)
				claim.Spec.VolumeName = "pv-someone-else"
				Expect(pc.Update(ctx, claim)).To(Succeed())
			},
			why: whyStorage,
		}, {
			name: "a data claim another owner controls",
			pvc:  true,
			record: func(failed *memberv1alpha1.Member, intent *inPlaceIntent) *inPlaceStep {
				s := stepFor(intent)
				s.SuccessorUID = string(failed.UID)
				return s
			},
			bend: func(pc *planeClient) {
				claim := mustClaim(pc)
				other := &memberv1alpha1.Member{ObjectMeta: metav1.ObjectMeta{Name: member(1), UID: "rid-uid-foreign-owner"}}
				claim.OwnerReferences = []metav1.OwnerReference{memberControllerRef(other)}
				Expect(pc.Update(ctx, claim)).To(Succeed())
			},
			why: whyStorage + " ownership",
		}} {
			It("refuses the pinned rollback on "+tc.name+", writing nothing", func() {
				pc, failed, intent := stalledPinned(tc.pvc)
				recordStep(tc.record(failed, intent))
				if tc.bend != nil {
					tc.bend(pc)
				}
				withProbe(healthyProbe(3, 3))

				err := runHook()

				expectRefused(pc, failed, err, tc.why, tc.pvc)
			})
		}

		It("leaves no unrecoverable member: a rollback refused for a missing successor UID proceeds once the recovery records it", func() {
			// A pass ended between the successor's create and its record: the
			// intent still stands, and the step names no successor UID. The
			// rollback is refused for want of that proof — durable, nothing
			// written. (Reconcile runs the recovery ahead of the watchdog;
			// the order here isolates the refusal.) The recovery then
			// records the UID of the one Member that is exactly the intent's
			// successor, and the next pass after a restart rolls back.
			pc, failed, intent := stalledPinned(false)
			Expect(r.setInPlaceIntent(ctx, q, intent)).To(Succeed())
			restart()
			step, ok := persistedStep()
			Expect(ok).To(BeTrue())
			Expect(step.SuccessorUID).To(BeEmpty(), "precondition: the successor UID was never recorded")
			Expect(step.Binding).NotTo(BeNil())
			withProbe(healthyProbe(3, 3))

			By("the watchdog refuses for want of the successor UID")
			err := runHook()
			Expect(err).To(MatchError(errRollbackUnproven))
			Expect(err.Error()).To(ContainSubstring("missing proof"))
			Expect(pc.actions).NotTo(ContainElement(actDelete))
			Expect(mustMember(1).UID).To(Equal(failed.UID))
			Expect(updatingReason()).To(Equal(reasonRollbackUnproven))

			By("the recovery records exactly the intent's successor")
			restart()
			requeue, err := r.recoverInPlaceIntent(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(requeue).To(BeFalse())
			step, _ = persistedStep()
			Expect(step.SuccessorUID).To(Equal(string(failed.UID)))

			By("the evidence stands: the next pass after a restart rolls back")
			restart()
			withProbe(healthyProbe(3, 3))
			err = runHook()
			Expect(err).To(HaveOccurred())
			Expect(err).NotTo(MatchError(errRollbackUnproven))
			Expect(err.Error()).To(ContainSubstring("rolled back to " + oldImage))
			restored := mustMember(1)
			Expect(restored.Annotations).To(HaveKeyWithValue(memberv1alpha1.AnnotationReplacedFrom, string(failed.UID)))
			Expect(restored.Annotations).To(HaveKeyWithValue(retainedDataOfAnnotation, step.PredecessorUID))
			Expect(restored.Spec.Image).To(Equal(oldImage))
			Expect(restored.Spec.DataDir).To(Equal(failed.Spec.DataDir))
			Expect(actions(2)).To(BeEmpty())
			Expect(actions(3)).To(BeEmpty())
			Expect(updatingReason()).To(Equal("HealthGateFailed"))
		})

		// A pinned rollback interrupted after it recorded its intent and
		// before its retention latch landed (#15, combined review finding 2).
		// Every scenario is driven through production calls only: the real
		// forward step from a serving pinned predecessor, the watchdog's
		// rollback (runHook) with the plane refusing the latch write (a 503
		// from its API server), then a restarted operator's replay
		// (recoverInPlaceIntent, which Reconcile runs ahead of the hook) and
		// watchdog. No in-place record is written by hand.
		Context("rollback retention latch recovery", func() {
			var (
				// failLatchOf makes the plane refuse the retention latch on
				// the Member of exactly that UID; latchAttempts counts the
				// refused writes.
				failLatchOf   types.UID
				latchAttempts int
				// failCreateFrom makes the plane refuse creating a Member
				// whose replaced-from names that UID.
				failCreateFrom string
			)
			unavailable := func() error {
				return apierrors.NewServiceUnavailable("the data plane's API server is unavailable")
			}
			planeFaults := &interceptor.Funcs{
				Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch,
					opts ...client.PatchOption) error {
					if m, ok := obj.(*memberv1alpha1.Member); ok && failLatchOf != "" && m.UID == failLatchOf {
						if data, err := patch.Data(obj); err == nil && strings.Contains(string(data), `"retainData":true`) {
							latchAttempts++
							return unavailable()
						}
					}
					return c.Patch(ctx, obj, patch, opts...)
				},
				Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if m, ok := obj.(*memberv1alpha1.Member); ok && failCreateFrom != "" &&
						m.Annotations[memberv1alpha1.AnnotationReplacedFrom] == failCreateFrom {
						return unavailable()
					}
					return c.Create(ctx, obj, opts...)
				},
			}
			BeforeEach(func() {
				failLatchOf, latchAttempts, failCreateFrom = "", 0, ""
			})

			countOf := func(list []string, action string) int {
				n := 0
				for _, a := range list {
					if a == action {
						n++
					}
				}
				return n
			}
			expectNoDestructiveWrite := func(pc *planeClient, what string) {
				Expect(pc.actions).NotTo(ContainElement(actPatch), "%s: nothing latched", what)
				Expect(pc.actions).NotTo(ContainElement(actDelete), "%s: nothing deleted", what)
				Expect(pc.actions).NotTo(ContainElement(actCreate), "%s: nothing created", what)
				Expect(actions(2)).To(BeEmpty(), "%s: no other voter is touched", what)
				Expect(actions(3)).To(BeEmpty(), "%s: no other voter is touched", what)
			}

			// stalledForward runs the real forward step on member 1 and
			// leaves its pinned successor Pending past its step deadline, as
			// forwardThenRollBack does.
			stalledForward := func(pvc bool) (*planeClient, *memberv1alpha1.Member, *memberv1alpha1.Member,
				*memberv1alpha1.MemberEffectiveConfig) {

				applied := tunedRoll()
				pred := pinnedMember(1, applied, pvc)
				pc := newPlane(1, pendingStatus, planeFaults, pred)
				pc.age = 2 * time.Hour
				for i := 2; i <= 3; i++ {
					m := hostPathMember(i, oldImage, true)
					m.Spec.EffectiveConfig = applied.DeepCopy()
					newPlane(i, nil, nil, m)
				}
				persist(oldImage)
				restart()
				target, err := effectiveTargetOf(q)
				Expect(err).NotTo(HaveOccurred())
				renderMemberPodOn(ctx, pc, pred, node(1), nil)
				if pvc {
					dataClaim(pc, pred, nil)
				}
				_, err = r.dataplaneClient(ctx, plane(1))
				Expect(err).NotTo(HaveOccurred())
				pc.canaryVersion = fixtureVersion
				Expect(r.replaceMemberForPatchJudged(ctx, q, pc, plane(1), member(1), newImage, target, uid(1))).To(Succeed())
				failed := mustMember(1)
				Expect(failed.UID).NotTo(Equal(uid(1)))
				Expect(failed.Annotations).To(HaveKeyWithValue(memberv1alpha1.AnnotationReplacedFrom, string(uid(1))))

				// The successor's pod never schedules on its raised requests;
				// a PVC-backed successor adopted the retained claim.
				Expect(pc.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns(), Name: member(1)}})).To(Succeed())
				renderMemberPodOn(ctx, pc, failed, "", nil)
				if pvc {
					claim := mustClaim(pc)
					claim.OwnerReferences = []metav1.OwnerReference{memberControllerRef(failed)}
					claim.Annotations = map[string]string{retainedFromUIDAnnotation: string(uid(1))}
					Expect(pc.Update(ctx, claim)).To(Succeed())
				}
				pc.actions, pc.retained = nil, nil // only the rollback's own writes are judged
				return pc, pred, failed, applied
			}

			// interruptBeforeLatch runs the watchdog's rollback of the failed
			// successor after a restart while the plane refuses the latch
			// write, and confirms the exact pause point: the rollback's
			// evidence stood, its intent is recorded naming exactly the
			// failed successor, one latch write was attempted and refused,
			// and nothing on the plane was latched, deleted or created. The
			// plane then recovers.
			interruptBeforeLatch := func(pc *planeClient, failed *memberv1alpha1.Member) {
				restart()
				withProbe(healthyProbe(3, 3))
				failLatchOf = failed.UID
				err := runHook()
				Expect(err).To(HaveOccurred())
				Expect(err).NotTo(MatchError(errRollbackUnproven), "the rollback's evidence stood: it reached the latch")
				Expect(err.Error()).To(ContainSubstring("latching spec.retainData on Member " + member(1)))
				Expect(latchAttempts).To(Equal(1), "exactly one latch write was attempted, and refused")
				intent, ok, ierr := parseInPlaceIntent(liveQuorum())
				Expect(ierr).NotTo(HaveOccurred())
				Expect(ok).To(BeTrue(), "the rollback recorded its intent before the latch")
				Expect(intent.PredecessorUID).To(Equal(string(failed.UID)), "the intent names exactly the failed successor")
				Expect(intent.TargetImage).To(Equal(oldImage))
				got := mustMember(1)
				Expect(got.UID).To(Equal(failed.UID))
				Expect(got.Spec.RetainData).To(BeFalse(), "the latch never landed")
				expectNoDestructiveWrite(pc, "the interrupted pass")
				failLatchOf = ""
				pc.actions = nil
			}

			// replay is a restarted operator's recovery pass.
			replay := func() (bool, error) {
				restart()
				return r.recoverInPlaceIntent(ctx, q)
			}

			// expectRolledBack asserts the rollback restored member 1 from
			// exactly the failed successor, onto the applied workload, on
			// the same retained node, data dir, claim and volume, as the same
			// raft voter — one delete, no membership change, no other voter
			// touched — and that a later pass touches nothing.
			expectRolledBack := func(pc *planeClient, pred, failed *memberv1alpha1.Member,
				applied *memberv1alpha1.MemberEffectiveConfig, probe *gateProbe, err error, pvc bool) {

				Expect(err).To(HaveOccurred())
				Expect(err).NotTo(MatchError(errRollbackUnproven))
				Expect(err.Error()).To(ContainSubstring("rolled back to " + oldImage))
				restored := mustMember(1)
				Expect(restored.UID).NotTo(Equal(failed.UID))
				Expect(restored.Annotations).To(HaveKeyWithValue(memberv1alpha1.AnnotationReplacedFrom, string(failed.UID)),
					"the rollback replaced exactly the failed successor")
				Expect(restored.Annotations).To(HaveKeyWithValue(retainedDataOfAnnotation, string(uid(1))),
					"the retained data the never-run successor never re-marked is kept")
				Expect(restored.Spec.Image).To(Equal(oldImage))
				Expect(equality.Semantic.DeepEqual(restored.Spec.EffectiveConfig, applied)).To(BeTrue(),
					"the applied configuration comes back exactly")
				Expect(restored.Spec.VerifiedArchitectures).To(Equal([]string{pinnedArch}))
				Expect(restored.Spec.Zone).To(Equal(ridZone))
				Expect(restored.Spec.DataDir).To(Equal(pred.Spec.DataDir), "the same hostPath data dir")
				Expect(restored.Spec.Advertisement.NodeName).To(Equal(node(1)), "on the same retained node")
				Expect(restored.Spec.VolumeClaimTemplates).To(Equal(pred.Spec.VolumeClaimTemplates))
				Expect(restored.Spec.MemberName).To(Equal(member(1)), "the same member identity")
				Expect(restored.Spec.InitialClusterState).To(Equal(clusterStateExisting),
					"it restarts as the existing voter on its retained data, never a fresh member")
				if pvc {
					claim := mustClaim(pc)
					Expect(claim.UID).To(Equal(claimUID), "the same claim: never deleted or recreated")
					Expect(claim.Spec.VolumeName).To(Equal(volumeName), "bound to the same volume")
				}
				Expect(probe.added).To(BeEmpty(), "no member was added to the raft membership")
				Expect(probe.members).To(HaveLen(3))
				Expect(memberByName(probe.members, member(1))).NotTo(BeNil(), "the same raft voter stands")
				Expect(memberByName(probe.members, member(1)).ID).To(Equal(uint64(1)))
				Expect(countOf(pc.actions, actDelete)).To(Equal(1), "exactly the failed successor was deleted, once")
				Expect(countOf(pc.actions, actCreate)).To(Equal(1), "exactly one rollback successor was created")
				Expect(actions(2)).To(BeEmpty(), "no other voter is touched")
				Expect(actions(3)).To(BeEmpty(), "no other voter is touched")
				Expect(countEventsOf("MemberRolledBack", member(1))).To(Equal(1))
				_, ok, ierr := parseInPlaceIntent(liveQuorum())
				Expect(ierr).NotTo(HaveOccurred())
				Expect(ok).To(BeFalse(), "the rollback's intent is spent")

				By("a later pass after a restart touches nothing")
				requeue, rerr := replay()
				Expect(rerr).NotTo(HaveOccurred())
				Expect(requeue).To(BeFalse())
				withProbe(healthyProbe(3, 3))
				pc.actions = nil
				Expect(runHook()).To(Succeed())
				Expect(pc.actions).NotTo(ContainElement(actDelete))
				Expect(pc.actions).NotTo(ContainElement(actCreate))
				Expect(mustMember(1).UID).To(Equal(restored.UID))
			}

			for _, pvc := range []bool{false, true} {
				storage := "hostPath"
				if pvc {
					storage = "PVC"
				}

				It("re-judges and completes a "+storage+" rollback interrupted before its latch, on the same failed successor, data and voter", func() {
					pc, pred, failed, applied := stalledForward(pvc)
					interruptBeforeLatch(pc, failed)

					By("the restarted operator's replay resumes nothing destructive on its own")
					requeue, err := replay()
					Expect(err).NotTo(HaveOccurred())
					Expect(requeue).To(BeFalse(), "the pass proceeds to the watchdog")
					expectNoDestructiveWrite(pc, "the replay")
					Expect(mustMember(1).UID).To(Equal(failed.UID), "the failed successor still stands")
					Expect(mustMember(1).Spec.RetainData).To(BeFalse())

					By("the watchdog re-judges the same failed successor on the forward step's proof and rolls it back")
					probe := healthyProbe(3, 3)
					withProbe(probe)
					err = runHook()
					expectRolledBack(pc, pred, failed, applied, probe, err, pvc)
				})

				It("never recreates a "+storage+" failed successor that vanished unlatched after the interruption", func() {
					pc, _, failed, _ := stalledForward(pvc)
					interruptBeforeLatch(pc, failed)

					By("the failed successor is deleted without the latch; its data is cleaned as usual")
					Expect(pc.Client.Delete(ctx, failed.DeepCopy())).To(Succeed())
					if pvc {
						// The claim it controlled goes with it.
						Expect(pc.Client.Delete(ctx, mustClaim(pc))).To(Succeed())
					}
					_, err := memberAt(1)
					Expect(apierrors.IsNotFound(err)).To(BeTrue(), "precondition: the name is empty")

					for pass := 1; pass <= 2; pass++ {
						requeue, err := replay()
						Expect(err).NotTo(HaveOccurred())
						Expect(requeue).To(BeTrue(), "pass %d holds: nothing may project a member onto unproven data", pass)
						_, err = memberAt(1)
						Expect(apierrors.IsNotFound(err)).To(BeTrue(), "pass %d recreates no member on data that may have been cleaned", pass)
						expectNoDestructiveWrite(pc, fmt.Sprintf("replay %d", pass))
					}
					c := meta.FindStatusCondition(liveQuorum().Status.Conditions, conditionUpdating)
					Expect(c).NotTo(BeNil())
					Expect(c.Status).To(Equal(metav1.ConditionFalse))
					Expect(c.Reason).To(Equal(reasonRollbackUnproven), "the hold is durable")
					Expect(c.Message).To(ContainSubstring(member(1)))
				})
			}

			It("rolls back cleanly from the empty-name replay when the interruption follows the latch and the delete", func() {
				// The #56 window of a rollback: the latch landed and the
				// failed successor was deleted, then its successor's create
				// failed. The replay finds the name empty and finishes the
				// rollback on the retained hostPath data, which only the
				// latch proves.
				pc, pred, failed, applied := stalledForward(false)
				restart()
				probe := healthyProbe(3, 3)
				withProbe(probe)
				failCreateFrom = string(failed.UID)
				err := runHook()
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("creating successor Member " + member(1)))
				Expect(pc.retained).To(ContainElement(BeTrue()), "the latch landed on the failed successor")
				Expect(countOf(pc.actions, actDelete)).To(Equal(1))
				Expect(pc.actions).NotTo(ContainElement(actCreate))
				_, err = memberAt(1)
				Expect(apierrors.IsNotFound(err)).To(BeTrue(), "precondition: the name is empty")
				_, ok, ierr := parseInPlaceIntent(liveQuorum())
				Expect(ierr).NotTo(HaveOccurred())
				Expect(ok).To(BeTrue(), "the rollback's intent survived the failed create")
				failCreateFrom = ""

				requeue, err := replay()
				Expect(err).NotTo(HaveOccurred())
				Expect(requeue).To(BeFalse())
				restored := mustMember(1)
				Expect(restored.Annotations).To(HaveKeyWithValue(memberv1alpha1.AnnotationReplacedFrom, string(failed.UID)))
				Expect(restored.Annotations).To(HaveKeyWithValue(retainedDataOfAnnotation, string(uid(1))))
				Expect(restored.Spec.Image).To(Equal(oldImage))
				Expect(equality.Semantic.DeepEqual(restored.Spec.EffectiveConfig, applied)).To(BeTrue())
				Expect(restored.Spec.DataDir).To(Equal(pred.Spec.DataDir))
				Expect(restored.Spec.Advertisement.NodeName).To(Equal(node(1)))
				Expect(restored.Spec.InitialClusterState).To(Equal(clusterStateExisting))
				Expect(countOf(pc.actions, actCreate)).To(Equal(1), "created exactly once")
				Expect(probe.added).To(BeEmpty())
				Expect(actions(2)).To(BeEmpty())
				Expect(actions(3)).To(BeEmpty())
				_, ok, ierr = parseInPlaceIntent(liveQuorum())
				Expect(ierr).NotTo(HaveOccurred())
				Expect(ok).To(BeFalse(), "the rollback's intent is spent")

				By("a later pass after a restart touches nothing")
				requeue, err = replay()
				Expect(err).NotTo(HaveOccurred())
				Expect(requeue).To(BeFalse())
				withProbe(healthyProbe(3, 3))
				pc.actions = nil
				Expect(runHook()).To(Succeed())
				Expect(pc.actions).NotTo(ContainElement(actDelete))
				Expect(pc.actions).NotTo(ContainElement(actCreate))
				Expect(mustMember(1).UID).To(Equal(restored.UID))
			})

			It("refuses a same-name object of another UID that replaced the failed successor after the interruption", func() {
				pc, _, failed, _ := stalledForward(false)
				interruptBeforeLatch(pc, failed)

				By("another object of the same name and lineage replaces the failed successor")
				Expect(pc.Client.Delete(ctx, failed.DeepCopy())).To(Succeed())
				impostor := failed.DeepCopy()
				impostor.ResourceVersion = ""
				impostor.UID = "rid-uid-same-name-other"
				Expect(pc.Client.Create(ctx, impostor)).To(Succeed())

				requeue, err := replay()
				Expect(err).NotTo(HaveOccurred())
				Expect(requeue).To(BeFalse())
				expectNoDestructiveWrite(pc, "the replay")

				for pass := 1; pass <= 2; pass++ {
					restart()
					withProbe(healthyProbe(3, 3))
					pc.actions = nil
					err = runHook()
					Expect(err).To(MatchError(errRollbackUnproven), "pass %d refuses", pass)
					expectNoDestructiveWrite(pc, fmt.Sprintf("watchdog pass %d", pass))
					got := mustMember(1)
					Expect(got.UID).To(Equal(impostor.UID), "the other object is never replaced")
					Expect(got.Spec.RetainData).To(BeFalse(), "nor latched")
					_, ok, ierr := parseInPlaceIntent(liveQuorum())
					Expect(ierr).NotTo(HaveOccurred())
					Expect(ok).To(BeFalse(), "no rollback intent is recorded against it")
					Expect(updatingReason()).To(Equal(reasonRollbackUnproven))
				}
			})

			It("refuses a rebound data claim after the interruption, and rolls back once the retained binding stands again", func() {
				pc, pred, failed, applied := stalledForward(true)
				interruptBeforeLatch(pc, failed)

				By("the data claim is rebound to another volume")
				claim := mustClaim(pc)
				claim.Spec.VolumeName = "pv-someone-else"
				Expect(pc.Update(ctx, claim)).To(Succeed())

				requeue, err := replay()
				Expect(err).NotTo(HaveOccurred())
				Expect(requeue).To(BeFalse())
				expectNoDestructiveWrite(pc, "the replay")

				restart()
				withProbe(healthyProbe(3, 3))
				pc.actions = nil
				err = runHook()
				Expect(err).To(MatchError(errRollbackUnproven), "a rebound claim is not the retained storage")
				expectNoDestructiveWrite(pc, "the refused watchdog pass")
				Expect(mustMember(1).UID).To(Equal(failed.UID))
				Expect(mustMember(1).Spec.RetainData).To(BeFalse())
				Expect(mustClaim(pc).UID).To(Equal(claimUID), "the claim is never deleted")
				Expect(updatingReason()).To(Equal(reasonRollbackUnproven))

				By("the claim is bound to the retained volume again: the next pass rolls back on that evidence")
				claim = mustClaim(pc)
				claim.Spec.VolumeName = volumeName
				Expect(pc.Update(ctx, claim)).To(Succeed())
				restart()
				probe := healthyProbe(3, 3)
				withProbe(probe)
				pc.actions = nil
				err = runHook()
				expectRolledBack(pc, pred, failed, applied, probe, err, true)
			})
		})

		// A pinned rollback replayed after its retention latch landed, judged
		// on the evidence that stands at the replay (#15). Two interruption
		// points past the latch, each reached through production calls only:
		// the real forward step from a serving pinned predecessor, the
		// watchdog's rollback (runHook) with the plane refusing exactly one
		// write, then a fresh reconciler's recovery (recoverInPlaceIntent,
		// which Reconcile runs ahead of the hook). No in-place record is
		// written by hand. Plane 1's interceptor records every Member delete
		// and create DISPATCHED to it — refused or not — so the safety
		// assertions bind to the writes themselves, not to status strings.
		//
		//   - Latched, not yet deleted: a NEW delete of the failed successor
		//     needs fresh evidence that the surviving voters still hold a
		//     majority. A delete already in flight is not a new one, and a
		//     single voter has no survivors to confirm.
		//   - Latched and deleted, successor not yet created: the recorded
		//     latch proves the finalizer was asked to retain the data, not
		//     that the claim the step bound still stands; nothing is created
		//     over an absent or substituted claim, and the unchanged claim
		//     lets the rollback finish.
		Context("pinned replay current evidence", func() {
			const (
				// memberFinalizer stands in for the member operator's
				// data-retention finalizer (the string inplace_intent_test
				// uses): it holds a deleted Member while its data is released.
				memberFinalizer = "etcd-multicluster.managed.openshift.io/data-cleanup"
				// substituteClaimUID is a different claim object that took the
				// retained claim's name after the interruption.
				substituteClaimUID = types.UID("rid-claim-uid-substitute")
			)
			var (
				// failDeleteOf refuses (503) the delete of the Member of exactly
				// that UID; lostDeleteOf admits it, then loses the response.
				failDeleteOf, lostDeleteOf types.UID
				// failCreateFrom refuses (503) creating a Member whose
				// replaced-from names that UID.
				failCreateFrom string
				// deletes holds the UID precondition of every Member delete
				// dispatched to plane 1 ("" when it carried none); creates the
				// replaced-from of every Member create dispatched to it.
				deletes, creates []string
			)
			BeforeEach(func() {
				failDeleteOf, lostDeleteOf, failCreateFrom = "", "", ""
				deletes, creates = nil, nil
			})
			unavailable := func() error {
				return apierrors.NewServiceUnavailable("the data plane's API server is unavailable")
			}
			planeWrites := &interceptor.Funcs{
				Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					m, ok := obj.(*memberv1alpha1.Member)
					if !ok {
						return c.Delete(ctx, obj, opts...)
					}
					d := &client.DeleteOptions{}
					d.ApplyOptions(opts)
					pre := ""
					if d.Preconditions != nil && d.Preconditions.UID != nil {
						pre = string(*d.Preconditions.UID)
					}
					deletes = append(deletes, pre)
					switch {
					case failDeleteOf != "" && m.UID == failDeleteOf:
						return unavailable()
					case lostDeleteOf != "" && m.UID == lostDeleteOf:
						if err := c.Delete(ctx, obj, opts...); err != nil {
							return err
						}
						return apierrors.NewTimeoutError("the delete was admitted but its response was lost", 1)
					}
					return c.Delete(ctx, obj, opts...)
				},
				Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if m, ok := obj.(*memberv1alpha1.Member); ok {
						from := m.Annotations[memberv1alpha1.AnnotationReplacedFrom]
						creates = append(creates, from)
						if failCreateFrom != "" && from == failCreateFrom {
							return unavailable()
						}
					}
					return c.Create(ctx, obj, opts...)
				},
			}

			countOf := func(list []string, action string) int {
				n := 0
				for _, a := range list {
					if a == action {
						n++
					}
				}
				return n
			}

			// etcdView is the quorum as etcd answers it after the
			// interruption: n voters listed with their client URLs (an
			// in-place step never changes the raft membership), and a Status
			// answer, naming the answering member, the cluster and the leader
			// it sees, from exactly the voters in answering. The failed
			// successor's pod never ran, so it never answers.
			etcdView := func(n int, leader uint64, answering ...int) *gateProbe {
				g := &gateProbe{fakeCluster: &fakeCluster{}, statuses: map[string]*clientv3.StatusResponse{}}
				for i := 1; i <= n; i++ {
					m := voter(uint64(i), member(i), peerURL(i))
					m.ClientURLs = []string{clientEp(i)}
					g.members = append(g.members, m)
				}
				for _, i := range answering {
					g.statuses[clientEp(i)] = voterStatus(uint64(i), leader)
				}
				return g
			}
			// credible is affirmative survivor evidence for the three-voter
			// quorum: the membership lists, and both surviving voters answer
			// and agree on one leader.
			credible := func() *gateProbe { return etcdView(3, 2, 2, 3) }
			noClient := func() {
				r.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
					return nil, errors.New("no quorum endpoint answered the dial")
				}
			}

			// replayWith is a fresh reconciler's recovery pass with the etcd
			// evidence install gives it: nothing the interrupted pass held in
			// memory survives the restart.
			replayWith := func(install func()) (bool, error) {
				restart()
				install()
				return r.recoverInPlaceIntent(ctx, q)
			}

			// records is the quorum's raw intent and step annotations.
			records := func() (string, string) {
				live := liveQuorum()
				return live.Annotations[inPlaceIntentAnnotation], live.Annotations[inPlaceStepAnnotation]
			}

			expectNoPlaneWrite := func(pc *planeClient, n int, what string) {
				Expect(pc.actions).NotTo(ContainElement(actPatch), "%s: nothing patched", what)
				Expect(pc.actions).NotTo(ContainElement(actDelete), "%s: nothing deleted", what)
				Expect(pc.actions).NotTo(ContainElement(actCreate), "%s: nothing created", what)
				for i := 2; i <= n; i++ {
					Expect(actions(i)).To(BeEmpty(), "%s: voter %d is untouched", what, i)
				}
			}

			// latchedIntent asserts the rollback's intent as the latch left
			// it: naming exactly the failed successor, with the latch recorded
			// on exactly that UID.
			latchedIntent := func(failed *memberv1alpha1.Member) {
				intent, ok, err := parseInPlaceIntent(liveQuorum())
				Expect(err).NotTo(HaveOccurred())
				Expect(ok).To(BeTrue(), "the rollback's intent is recorded")
				Expect(intent.PredecessorUID).To(Equal(string(failed.UID)), "it names exactly the failed successor")
				Expect(intent.LatchedUID).To(Equal(string(failed.UID)), "the latch is recorded on exactly that UID")
				Expect(intent.RetainedDataOf).To(Equal(string(uid(1))))
				Expect(intent.TargetImage).To(Equal(oldImage))
			}

			// stalledForwardN is stalledForward on an n-voter quorum, with
			// plane 1 behind planeWrites: the real forward step on member 1,
			// its pinned successor left Pending past its step deadline.
			stalledForwardN := func(n int, pvc bool) (*planeClient, *memberv1alpha1.Member, *memberv1alpha1.Member,
				*memberv1alpha1.MemberEffectiveConfig) {

				q.Spec.Members = int32(n)
				applied := tunedRoll()
				pred := pinnedMember(1, applied, pvc)
				pc := newPlane(1, pendingStatus, planeWrites, pred)
				pc.age = 2 * time.Hour
				for i := 2; i <= n; i++ {
					m := hostPathMember(i, oldImage, true)
					m.Spec.EffectiveConfig = applied.DeepCopy()
					newPlane(i, nil, nil, m)
				}
				persist(oldImage)
				restart()
				target, err := effectiveTargetOf(q)
				Expect(err).NotTo(HaveOccurred())
				renderMemberPodOn(ctx, pc, pred, node(1), nil)
				if pvc {
					dataClaim(pc, pred, nil)
				}
				_, err = r.dataplaneClient(ctx, plane(1))
				Expect(err).NotTo(HaveOccurred())
				pc.canaryVersion = fixtureVersion
				Expect(r.replaceMemberForPatchJudged(ctx, q, pc, plane(1), member(1), newImage, target, uid(1))).To(Succeed())
				failed := mustMember(1)
				Expect(failed.UID).NotTo(Equal(uid(1)))
				Expect(failed.Annotations).To(HaveKeyWithValue(memberv1alpha1.AnnotationReplacedFrom, string(uid(1))))

				Expect(pc.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns(), Name: member(1)}})).To(Succeed())
				renderMemberPodOn(ctx, pc, failed, "", nil)
				if pvc {
					claim := mustClaim(pc)
					claim.OwnerReferences = []metav1.OwnerReference{memberControllerRef(failed)}
					claim.Annotations = map[string]string{retainedFromUIDAnnotation: string(uid(1))}
					Expect(pc.Update(ctx, claim)).To(Succeed())
				}
				pc.actions, pc.retained = nil, nil // only the rollback's own writes are judged
				deletes, creates = nil, nil
				return pc, pred, failed, applied
			}

			// interruptBeforeDelete runs the watchdog's rollback of the failed
			// successor after a restart while the plane refuses its delete,
			// and confirms the exact pause point: the latch landed and is
			// recorded, one delete was dispatched (preconditioned on the
			// failed successor) and refused, the failed successor stands
			// latched and not deleting, nothing was created.
			interruptBeforeDelete := func(pc *planeClient, failed *memberv1alpha1.Member, n int) {
				restart()
				if n == 1 {
					// A lone voter whose only member is down: nothing lists,
					// nothing answers.
					withProbe(&unlistable{gateProbe: etcdView(1, 0)})
				} else {
					withProbe(credible())
				}
				failDeleteOf = failed.UID
				err := runHook()
				Expect(err).To(HaveOccurred())
				Expect(err).NotTo(MatchError(errRollbackUnproven), "precondition: the rollback's evidence stood")
				Expect(err.Error()).To(ContainSubstring("deleting Member "+member(1)), "precondition: the pass ended at the refused delete")
				Expect(deletes).To(Equal([]string{string(failed.UID)}),
					"precondition: exactly one delete was dispatched, preconditioned on the failed successor, and refused")
				Expect(creates).To(BeEmpty(), "precondition: nothing was created")
				Expect(pc.retained).To(ContainElement(BeTrue()), "precondition: the latch landed")
				got := mustMember(1)
				Expect(got.UID).To(Equal(failed.UID))
				Expect(got.Spec.RetainData).To(BeTrue())
				Expect(got.DeletionTimestamp.IsZero()).To(BeTrue(), "precondition: not deleting")
				latchedIntent(failed)
				for i := 2; i <= n; i++ {
					Expect(actions(i)).To(BeEmpty(), "precondition: voter %d is untouched", i)
				}
				failDeleteOf = ""
				deletes, creates, pc.actions = nil, nil, nil
			}

			// interruptBeforeCreate runs the watchdog's rollback of a
			// PVC-backed failed successor after a restart while the plane
			// refuses the rollback successor's create: the latch landed and
			// is recorded, the failed successor was deleted under its UID
			// precondition, the name is empty. The member operator's
			// finalizer then retained the claim as it does: owner reference
			// stripped, marked with the failed successor's UID — the same
			// claim object (UID), bound to the same volume.
			interruptBeforeCreate := func(pc *planeClient, failed *memberv1alpha1.Member) {
				restart()
				withProbe(credible())
				failCreateFrom = string(failed.UID)
				err := runHook()
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("creating successor Member "+member(1)), "precondition: the pass ended at the refused create")
				Expect(pc.retained).To(ContainElement(BeTrue()), "precondition: the latch landed")
				Expect(deletes).To(Equal([]string{string(failed.UID)}), "precondition: the failed successor was deleted under its UID precondition")
				Expect(creates).To(Equal([]string{string(failed.UID)}), "precondition: one create was dispatched and refused")
				_, err = memberAt(1)
				Expect(apierrors.IsNotFound(err)).To(BeTrue(), "precondition: the name is empty")
				latchedIntent(failed)
				failCreateFrom = ""

				claim := mustClaim(pc)
				Expect(claim.UID).To(Equal(claimUID), "precondition: the recorded claim object")
				Expect(claim.Spec.VolumeName).To(Equal(volumeName))
				claim.OwnerReferences = nil
				claim.Annotations = map[string]string{retainedFromUIDAnnotation: string(failed.UID)}
				Expect(pc.Update(ctx, claim)).To(Succeed())
				deletes, creates, pc.actions = nil, nil, nil
			}

			// expectRestored asserts the recovery restored member 1 from
			// exactly the failed successor, once, onto the applied workload on
			// the same node, data dir, claim and volume, with no other voter
			// touched; it returns the restored Member.
			expectRestored := func(pc *planeClient, pred, failed *memberv1alpha1.Member,
				applied *memberv1alpha1.MemberEffectiveConfig, n int, pvc bool) *memberv1alpha1.Member {

				restored := mustMember(1)
				Expect(restored.UID).NotTo(Equal(failed.UID))
				Expect(restored.Annotations).To(HaveKeyWithValue(memberv1alpha1.AnnotationReplacedFrom, string(failed.UID)),
					"the rollback replaced exactly the failed successor")
				Expect(restored.Annotations).To(HaveKeyWithValue(retainedDataOfAnnotation, string(uid(1))))
				Expect(restored.Spec.Image).To(Equal(oldImage))
				Expect(equality.Semantic.DeepEqual(restored.Spec.EffectiveConfig, applied)).To(BeTrue(),
					"the applied configuration comes back exactly")
				Expect(restored.Spec.VerifiedArchitectures).To(Equal([]string{pinnedArch}))
				Expect(restored.Spec.DataDir).To(Equal(pred.Spec.DataDir))
				Expect(restored.Spec.Advertisement.NodeName).To(Equal(node(1)))
				Expect(restored.Spec.VolumeClaimTemplates).To(Equal(pred.Spec.VolumeClaimTemplates))
				Expect(restored.Spec.InitialClusterState).To(Equal(clusterStateExisting))
				if pvc {
					claim := mustClaim(pc)
					Expect(claim.UID).To(Equal(claimUID), "the same claim object")
					Expect(claim.Spec.VolumeName).To(Equal(volumeName), "bound to the same volume")
				}
				Expect(creates).To(Equal([]string{string(failed.UID)}), "exactly one rollback successor was dispatched")
				Expect(countOf(pc.actions, actCreate)).To(Equal(1))
				for i := 2; i <= n; i++ {
					Expect(actions(i)).To(BeEmpty(), "voter %d is untouched", i)
				}
				Expect(countEventsOf("MemberReplacedInPlace", "Recovered in-place replacement of member "+member(1))).To(Equal(1))
				_, ok, ierr := parseInPlaceIntent(liveQuorum())
				Expect(ierr).NotTo(HaveOccurred())
				Expect(ok).To(BeFalse(), "the rollback's intent is spent")
				step, ok := persistedStep()
				Expect(ok).To(BeTrue())
				Expect(step.PredecessorUID).To(Equal(string(failed.UID)))
				Expect(step.SuccessorUID).To(Equal(string(restored.UID)))
				return restored
			}

			// laterPass: after a restart, neither the recovery nor the
			// watchdog touches the restored member.
			laterPass := func(pc *planeClient, restored types.UID) {
				By("a later pass after a restart touches nothing")
				requeue, err := replayWith(func() { withProbe(credible()) })
				Expect(err).NotTo(HaveOccurred())
				Expect(requeue).To(BeFalse())
				withProbe(healthyProbe(3, 3))
				pc.actions = nil
				Expect(runHook()).To(Succeed())
				Expect(pc.actions).NotTo(ContainElement(actDelete))
				Expect(pc.actions).NotTo(ContainElement(actCreate))
				Expect(mustMember(1).UID).To(Equal(restored))
			}

			for _, tc := range []struct {
				name    string
				install func()
			}{{
				name:    "one surviving voter has stopped answering",
				install: func() { withProbe(etcdView(3, 2, 2)) },
			}, {
				name:    "the membership cannot be listed and no answering voter sees a leader",
				install: func() { withProbe(&flakyList{gateProbe: etcdView(3, 0, 2, 3), failing: true}) },
			}, {
				name:    "no quorum client can be built",
				install: noClient,
			}} {
				It("dispatches no new delete of a latched failed successor while "+tc.name+", and proceeds once credible survivor evidence returns", func() {
					pc, pred, failed, applied := stalledForwardN(3, false)
					interruptBeforeDelete(pc, failed, 3)
					intentRaw, stepRaw := records()

					By("a fresh reconciler replays the latched rollback while " + tc.name)
					requeue, err := replayWith(tc.install)

					Expect(deletes).To(BeEmpty(),
						"REPLAY_SURVIVORS: the replay dispatched a delete of the latched failed successor (UID %s) while %s: no fresh evidence that the surviving voters hold a majority",
						failed.UID, tc.name)
					Expect(err != nil || requeue).To(BeTrue(), "the pass holds")
					got := mustMember(1)
					Expect(got.UID).To(Equal(failed.UID), "the failed successor still stands")
					Expect(got.Spec.RetainData).To(BeTrue(), "still latched")
					Expect(got.DeletionTimestamp.IsZero()).To(BeTrue(), "not deleting")
					heldIntent, heldStep := records()
					Expect(heldIntent).To(Equal(intentRaw), "the intent is preserved exactly")
					Expect(heldStep).To(Equal(stepRaw), "the step record is preserved exactly")
					expectNoPlaneWrite(pc, 3, "the held replay")

					By("credible survivor evidence returns: the replay deletes exactly the failed successor, once")
					probe := credible()
					requeue, err = replayWith(func() { withProbe(probe) })
					Expect(err).NotTo(HaveOccurred())
					Expect(requeue).To(BeTrue(), "projection must not race the deleted failed successor")
					Expect(deletes).To(Equal([]string{string(failed.UID)}), "one delete, preconditioned on the failed successor's UID")
					_, err = memberAt(1)
					Expect(apierrors.IsNotFound(err)).To(BeTrue())
					latchedIntent(failed)

					By("the next pass restores the member on the retained data")
					requeue, err = replayWith(func() { withProbe(probe) })
					Expect(err).NotTo(HaveOccurred())
					Expect(requeue).To(BeFalse())
					restored := expectRestored(pc, pred, failed, applied, 3, false)
					Expect(deletes).To(HaveLen(1), "no second delete")
					Expect(probe.added).To(BeEmpty(), "no raft membership change")
					Expect(probe.members).To(HaveLen(3))
					laterPass(pc, restored.UID)
				})
			}

			It("dispatches no second delete of a latched failed successor whose delete is already in flight, and restores it once its finalizer releases", func() {
				pc, pred, failed, applied := stalledForwardN(3, false)
				held := mustMember(1)
				held.Finalizers = []string{memberFinalizer}
				Expect(pc.Client.Update(ctx, held)).To(Succeed())

				restart()
				withProbe(credible())
				lostDeleteOf = failed.UID
				err := runHook()
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("deleting Member "+member(1)), "precondition: the pass ended at the delete whose response was lost")
				Expect(deletes).To(Equal([]string{string(failed.UID)}), "precondition: one delete was dispatched, preconditioned on the failed successor")
				got := mustMember(1)
				Expect(got.UID).To(Equal(failed.UID))
				Expect(got.Spec.RetainData).To(BeTrue(), "precondition: latched")
				Expect(got.DeletionTimestamp.IsZero()).To(BeFalse(), "precondition: the admitted delete is in flight, held by the finalizer")
				latchedIntent(failed)
				lostDeleteOf = ""
				deletes, creates, pc.actions = nil, nil, nil
				intentRaw, stepRaw := records()

				By("a fresh reconciler replays while a surviving voter has stopped answering")
				requeue, err := replayWith(func() { withProbe(etcdView(3, 2, 2)) })
				Expect(deletes).To(BeEmpty(),
					"REPLAY_SURVIVORS: the replay dispatched a second delete of the failed successor (UID %s) whose delete was already in flight", failed.UID)
				Expect(err != nil || requeue).To(BeTrue(), "the pass holds while the in-flight delete completes")
				got = mustMember(1)
				Expect(got.UID).To(Equal(failed.UID))
				Expect(got.DeletionTimestamp.IsZero()).To(BeFalse(), "the in-flight delete still stands")
				heldIntent, heldStep := records()
				Expect(heldIntent).To(Equal(intentRaw), "the intent is preserved exactly")
				Expect(heldStep).To(Equal(stepRaw), "the step record is preserved exactly")
				expectNoPlaneWrite(pc, 3, "the replay")

				By("the finalizer releases the retained data")
				held = mustMember(1)
				held.Finalizers = nil
				Expect(pc.Client.Update(ctx, held)).To(Succeed())
				_, err = memberAt(1)
				Expect(apierrors.IsNotFound(err)).To(BeTrue(), "precondition: the name is empty")

				probe := credible()
				requeue, err = replayWith(func() { withProbe(probe) })
				Expect(err).NotTo(HaveOccurred())
				Expect(requeue).To(BeFalse())
				Expect(deletes).To(BeEmpty(), "the only delete was the one already in flight")
				restored := expectRestored(pc, pred, failed, applied, 3, false)
				Expect(probe.added).To(BeEmpty(), "no raft membership change")
				laterPass(pc, restored.UID)
			})

			It("lets a single voter's latched replay delete its failed successor without survivor evidence: a lone voter has no survivors to confirm", func() {
				pc, pred, failed, applied := stalledForwardN(1, false)
				interruptBeforeDelete(pc, failed, 1)

				By("a fresh reconciler replays with no quorum client: the lone voter is the failed successor itself")
				requeue, err := replayWith(noClient)
				Expect(err).NotTo(HaveOccurred())
				Expect(requeue).To(BeTrue(), "projection must not race the deleted failed successor")
				Expect(deletes).To(Equal([]string{string(failed.UID)}),
					"the singleton is not stranded on survivor evidence that cannot exist: one delete, preconditioned on the failed successor's UID")
				_, err = memberAt(1)
				Expect(apierrors.IsNotFound(err)).To(BeTrue())
				latchedIntent(failed)

				requeue, err = replayWith(noClient)
				Expect(err).NotTo(HaveOccurred())
				Expect(requeue).To(BeFalse())
				expectRestored(pc, pred, failed, applied, 1, false)
				Expect(deletes).To(HaveLen(1), "no second delete")
			})

			for _, tc := range []struct {
				name string
				// bend changes the plane's claim after the interruption.
				bend func(pc *planeClient, failed *memberv1alpha1.Member)
				// stands asserts the claim the bend left is untouched.
				stands func(pc *planeClient, failed *memberv1alpha1.Member)
			}{{
				name: "the retained data claim is gone",
				bend: func(pc *planeClient, _ *memberv1alpha1.Member) {
					Expect(pc.Client.Delete(ctx, mustClaim(pc))).To(Succeed())
				},
				stands: func(pc *planeClient, _ *memberv1alpha1.Member) {
					var claim corev1.PersistentVolumeClaim
					err := pc.Get(ctx, claimKey(), &claim)
					Expect(apierrors.IsNotFound(err)).To(BeTrue(), "no claim was created in its place")
				},
			}, {
				name: "another claim of the same name, bound to the same volume and marked retained, stands in its place",
				bend: func(pc *planeClient, failed *memberv1alpha1.Member) {
					Expect(pc.Client.Delete(ctx, mustClaim(pc))).To(Succeed())
					sub := &corev1.PersistentVolumeClaim{
						ObjectMeta: metav1.ObjectMeta{
							Namespace: ns(), Name: claimKey().Name, UID: substituteClaimUID,
							Annotations: map[string]string{retainedFromUIDAnnotation: string(failed.UID)},
						},
						Spec: corev1.PersistentVolumeClaimSpec{VolumeName: volumeName},
					}
					Expect(pc.Create(ctx, sub)).To(Succeed())
					sub.Status.Phase = corev1.ClaimBound
					Expect(pc.Status().Update(ctx, sub)).To(Succeed())
					got := mustClaim(pc)
					Expect(got.UID).To(Equal(substituteClaimUID), "precondition: a different claim object holds the name")
					Expect(got.Spec.VolumeName).To(Equal(volumeName), "precondition: only its UID differs from the recorded binding")
					Expect(got.Status.Phase).To(Equal(corev1.ClaimBound))
					Expect(got.OwnerReferences).To(BeEmpty())
				},
				stands: func(pc *planeClient, failed *memberv1alpha1.Member) {
					got := mustClaim(pc)
					Expect(got.UID).To(Equal(substituteClaimUID), "the substitute is neither deleted nor replaced")
					Expect(got.DeletionTimestamp.IsZero()).To(BeTrue())
					Expect(got.OwnerReferences).To(BeEmpty(), "nothing adopted it")
					Expect(got.Annotations).To(HaveKeyWithValue(retainedFromUIDAnnotation, string(failed.UID)))
				},
			}} {
				It("creates no rollback successor after the latch and the delete when "+tc.name, func() {
					pc, _, failed, _ := stalledForwardN(3, true)
					interruptBeforeCreate(pc, failed)
					tc.bend(pc, failed)
					intentRaw, stepRaw := records()

					for pass := 1; pass <= 2; pass++ {
						requeue, err := replayWith(func() { withProbe(credible()) })

						Expect(creates).To(BeEmpty(),
							"REPLAY_CLAIM: replay %d created the rollback successor of %s while %s: the recorded latch does not prove the claim the step bound (UID %s, volume %s) still stands",
							pass, member(1), tc.name, claimUID, volumeName)
						Expect(err != nil || requeue).To(BeTrue(),
							"replay %d holds: requeue=false with the name empty would hand the member to projection", pass)
						_, gerr := memberAt(1)
						Expect(apierrors.IsNotFound(gerr)).To(BeTrue(), "replay %d leaves the name empty", pass)
						expectNoPlaneWrite(pc, 3, fmt.Sprintf("replay %d", pass))
						heldIntent, heldStep := records()
						Expect(heldIntent).To(Equal(intentRaw), "replay %d preserves the intent exactly", pass)
						Expect(heldStep).To(Equal(stepRaw), "replay %d preserves the step record exactly", pass)
						tc.stands(pc, failed)
					}
				})
			}

			It("restores the member on the unchanged retained data claim after the latch and the delete", func() {
				pc, pred, failed, applied := stalledForwardN(3, true)
				interruptBeforeCreate(pc, failed)

				probe := credible()
				requeue, err := replayWith(func() { withProbe(probe) })
				Expect(err).NotTo(HaveOccurred())
				Expect(requeue).To(BeFalse())
				Expect(deletes).To(BeEmpty(), "nothing was left to delete")
				restored := expectRestored(pc, pred, failed, applied, 3, true)
				claim := mustClaim(pc)
				Expect(claim.DeletionTimestamp.IsZero()).To(BeTrue())
				Expect(claim.Annotations).To(HaveKeyWithValue(retainedFromUIDAnnotation, string(failed.UID)),
					"the retention the finalizer left stands for the restored member to adopt")
				Expect(probe.added).To(BeEmpty(), "no raft membership change")
				laterPass(pc, restored.UID)
			})
		})
	})
})

// armingProbe arms a callback at the first status probe: the seam between
// the gate's observation of a member and the mutation that follows it.
type armingProbe struct {
	*gateProbe
	onStatus func()
	armed    bool
}

func (a *armingProbe) Status(ctx context.Context, ep string) (*clientv3.StatusResponse, error) {
	if !a.armed {
		a.armed = true
		a.onStatus()
	}
	return a.gateProbe.Status(ctx, ep)
}
