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
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/awssts"
	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/pkg/etcdbinary"
)

// versionOutput renders the `etcd --version` output of one etcd version
// the way the real binary does — the shape etcdbinary.ParseVersionOutput
// requires (exactly one version line, everything else ignored).
func versionOutput(v string) string {
	return fmt.Sprintf("etcd Version: %s\nGit SHA: c0ffee\nGo Version: go1.99\nOS/Arch: linux/amd64\n", v)
}

// TestCanaryObservation exercises the reason mapping of one canary pod
// (#44, ADR-0042 §6.4): what the pod shows decides the ImageVerified=False
// reason, and the deadline is the CONTROLLER's — activeDeadlineSeconds
// never fires for an unschedulable pod, which has no start time.
func TestCanaryObservation(t *testing.T) {
	const timeout = 180 * time.Second
	now := time.Now()
	pendingPod := func() *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.Time{Time: now}},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: canaryContainer}}},
		}
	}
	terminated := func(exit int32, message string) *corev1.Pod {
		pod := pendingPod()
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: canaryContainer,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ExitCode: exit, Message: message,
			}},
		}}
		return pod
	}

	tests := []struct {
		name       string
		pod        *corev1.Pod
		wantState  canaryOutcome
		wantReason string
	}{
		{
			name:      "a pod with no result yet is pending",
			pod:       pendingPod(),
			wantState: canaryPending,
		},
		{
			name: "unschedulable",
			pod: func() *corev1.Pod {
				pod := pendingPod()
				pod.Status.Conditions = []corev1.PodCondition{{
					Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: "Unschedulable",
				}}
				return pod
			}(),
			wantState:  canaryFailed,
			wantReason: reasonUnschedulable,
		},
		{
			name: "ErrImagePull",
			pod: func() *corev1.Pod {
				pod := pendingPod()
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  canaryContainer,
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ErrImagePull"}},
				}}
				return pod
			}(),
			wantState:  canaryFailed,
			wantReason: reasonImagePullFailed,
		},
		{
			name: "ImagePullBackOff",
			pod: func() *corev1.Pod {
				pod := pendingPod()
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  canaryContainer,
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}},
				}}
				return pod
			}(),
			wantState:  canaryFailed,
			wantReason: reasonImagePullFailed,
		},
		{
			name: "the kubelet's active deadline fired",
			pod: func() *corev1.Pod {
				pod := pendingPod()
				pod.Status.Phase = corev1.PodFailed
				pod.Status.Reason = "DeadlineExceeded"
				return pod
			}(),
			wantState:  canaryFailed,
			wantReason: reasonCanaryTimedOut,
		},
		{
			name: "past the controller-enforced deadline (an unschedulable pod never starts, so only the controller can time it out)",
			pod: func() *corev1.Pod {
				pod := pendingPod()
				pod.CreationTimestamp = metav1.Time{Time: now.Add(-2 * timeout)}
				return pod
			}(),
			wantState:  canaryFailed,
			wantReason: reasonCanaryTimedOut,
		},
		{
			name: "a failed pod that did not exceed its deadline",
			pod: func() *corev1.Pod {
				pod := pendingPod()
				pod.Status.Phase = corev1.PodFailed
				return pod
			}(),
			wantState:  canaryFailed,
			wantReason: reasonCanaryFailed,
		},
		{
			name:       "a non-zero exit",
			pod:        terminated(1, versionOutput(fixtureVersion)),
			wantState:  canaryFailed,
			wantReason: reasonCanaryFailed,
		},
		{
			name:       "output that does not parse",
			pod:        terminated(0, "garbage"),
			wantState:  canaryFailed,
			wantReason: reasonOutputUnparseable,
		},
		{
			name:       "a successful measurement",
			pod:        terminated(0, versionOutput(fixtureVersion)),
			wantState:  canaryMeasured,
			wantReason: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := canaryObservation(tt.pod, now, timeout)
			if m.outcome != tt.wantState {
				t.Errorf("canaryObservation() outcome = %v, want %v", m.outcome, tt.wantState)
			}
			if m.reason != tt.wantReason {
				t.Errorf("canaryObservation() reason = %q, want %q", m.reason, tt.wantReason)
			}
			if tt.wantState == canaryMeasured && m.version != fixtureVersion {
				t.Errorf("canaryObservation() version = %q, want %q", m.version, fixtureVersion)
			}
		})
	}
}

// TestCanaryPodShape pins the canary pod's spec (#44, ADR-0042 §6.4): the
// member pod's stamp init container's shape — the operand image, the
// shared version command, no security context (the member pod sets
// none), 10m/32Mi — plus the canary's own constraints: Never restart, an
// active deadline, no service account token, and a preferred affinity
// for the nodes running this quorum's members.
func TestCanaryPodShape(t *testing.T) {
	const image = "quay.io/openshift/origin-etcd@sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	q := &etcdclusterv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "shape", Namespace: metav1.NamespaceDefault},
		Spec:       etcdclusterv1alpha1.EtcdClusterSpec{Image: image},
	}

	name := canaryPodName(image)
	if len(name) != len("etcd-version-")+10 {
		t.Fatalf("canaryPodName() = %q, want etcd-version- plus ten hex characters", name)
	}
	if name != canaryPodName(image) {
		t.Error("canaryPodName() is not deterministic")
	}
	if name == canaryPodName("quay.io/openshift/origin-etcd@sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee") {
		t.Error("canaryPodName() collides across images")
	}

	pod := canaryPod(q, fixtureNamespace, image, name)
	if pod.Namespace != fixtureNamespace || pod.Name != name {
		t.Errorf("canary pod is %s/%s, want %s/%s", pod.Namespace, pod.Name, fixtureNamespace, name)
	}
	if got := pod.Labels[canaryLabel]; got != canaryEtcdVersion {
		t.Errorf("canary label = %q, want %q", got, canaryEtcdVersion)
	}
	if got := pod.Labels[quorumLabel]; got != q.Name {
		t.Errorf("quorum label = %q, want %q", got, q.Name)
	}
	if got := pod.Annotations[canaryImageAnnotation]; got != image {
		t.Errorf("image annotation = %q, want the measured reference", got)
	}
	if pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
		t.Errorf("restartPolicy = %q, want Never", pod.Spec.RestartPolicy)
	}
	if pod.Spec.ActiveDeadlineSeconds == nil || *pod.Spec.ActiveDeadlineSeconds != 180 {
		t.Errorf("activeDeadlineSeconds = %v, want 180", pod.Spec.ActiveDeadlineSeconds)
	}
	if pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken {
		t.Error("automountServiceAccountToken must be false")
	}
	if len(pod.Spec.Containers) != 1 {
		t.Fatalf("containers = %d, want 1", len(pod.Spec.Containers))
	}
	c := pod.Spec.Containers[0]
	if c.Image != image {
		t.Errorf("container image = %q, want the measured reference", c.Image)
	}
	if fmt.Sprint(c.Command) != fmt.Sprint(etcdbinary.VersionCommand) {
		t.Errorf("command = %v, want the shared version command", c.Command)
	}
	if c.Resources.Requests.Cpu().String() != "10m" || c.Resources.Requests.Memory().String() != "32Mi" {
		t.Errorf("requests = %s/%s, want 10m/32Mi", c.Resources.Requests.Cpu(), c.Resources.Requests.Memory())
	}
	if c.SecurityContext != nil || pod.Spec.SecurityContext != nil {
		t.Error("the canary sets no security context: the member pod sets none")
	}
	aff := pod.Spec.Affinity.PodAffinity.PreferredDuringSchedulingIgnoredDuringExecution
	if len(aff) != 1 || aff[0].PodAffinityTerm.LabelSelector.MatchLabels[quorumLabel] != q.Name ||
		aff[0].PodAffinityTerm.TopologyKey != "kubernetes.io/hostname" {
		t.Error("the canary must prefer the nodes running this quorum's members")
	}
}

// The etcd-version canary and the roll gate (#44, ADR-0042 §6.4 and §5):
// measureImage against fake planes, verifyImage's verdicts, the
// digest-keyed cache, the sweep, and the fail-closed paths.
var _ = Describe("etcd-version canary (#44)", func() {
	ctx := context.Background()

	const (
		canQuorum = "can"

		// canImageSpec is the quorum's spec.image; canImageMember is an
		// older digest a member still runs (the fallback's input);
		// canImageStale is a digest no measurement needs (the sweep's).
		canImageSpec   = "quay.io/openshift/origin-etcd@sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
		canImageMember = "quay.io/openshift/origin-etcd@sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
		canImageStale  = "quay.io/openshift/origin-etcd@sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	)

	plane := func(i int) string { return fmt.Sprintf("can-dp%d", i) }
	member := func(i int) string { return memberName(canQuorum, plane(i)) }

	var (
		r      *EtcdClusterReconciler
		events *record.FakeRecorder
		remote map[string]client.Client
		q      *etcdclusterv1alpha1.EtcdCluster
	)

	// memberCR builds a settled member's Member CR: running image, ready,
	// with the given pod-start stamp ("" for a pod that predates it).
	memberCR := func(i int, image, stamp string) *memberv1alpha1.Member {
		m := &memberv1alpha1.Member{
			ObjectMeta: metav1.ObjectMeta{Namespace: planeNS(fixtureNamespace, canQuorum), Name: member(i)},
			Spec:       memberv1alpha1.MemberSpec{QuorumName: canQuorum, MemberName: member(i), Image: image},
			Status: memberv1alpha1.MemberStatus{Image: image, EtcdVersion: stamp,
				Conditions: []metav1.Condition{{
					Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
				}}},
		}
		return m
	}

	// newPlane registers the Dataplane and a fake plane client carrying
	// the given objects (Members, pre-created canary pods).
	newPlane := func(i int, objs ...client.Object) *planeClient {
		dp := &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: plane(i)},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + plane(i), RoleARN: testRoleARN},
			},
		}
		Expect(k8sClient.Create(ctx, dp)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, dp) })
		builder := fake.NewClientBuilder().WithScheme(remoteScheme())
		if len(objs) > 0 {
			builder = builder.WithObjects(objs...)
		}
		pc := &planeClient{Client: builder.Build()}
		remote["eqo-"+plane(i)] = pc
		return pc
	}

	placementsOf := func() []memberPlacement {
		ps := make([]memberPlacement, 0, 3)
		for i := 1; i <= 3; i++ {
			ps = append(ps, memberPlacement{Quorum: canQuorum, Member: member(i), DataPlane: plane(i)})
		}
		return ps
	}

	// canaryPodInState pre-creates the canary pod of one image in a given
	// state, the way a plane's kubelet would have left it.
	canaryPodInState := func(image string, mutate func(*corev1.Pod)) *corev1.Pod {
		pod := canaryPod(q, planeNS(fixtureNamespace, canQuorum), image, canaryPodName(image))
		// The fake client stamps no creationTimestamp; the API server
		// always does, and the controller-enforced deadline reads it.
		pod.CreationTimestamp = metav1.Now()
		if mutate != nil {
			mutate(pod)
		}
		return pod
	}
	succeededCanary := func(v string) func(*corev1.Pod) {
		return func(pod *corev1.Pod) {
			pod.Status = corev1.PodStatus{
				Phase: corev1.PodSucceeded,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: canaryContainer,
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
						ExitCode: 0, Message: versionOutput(v),
					}},
				}},
			}
		}
	}

	// measured presets the quorum's persisted measurement, the state a
	// completed canary leaves behind.
	measured := func(image, etcdVersion string) {
		q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: image, EtcdVersion: etcdVersion}
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
	}

	imageVerifiedCondition := func() *metav1.Condition {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
		return meta.FindStatusCondition(live.Status.Conditions, conditionImageVerified)
	}
	liveMeasuredImage := func() etcdclusterv1alpha1.MeasuredImage {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
		return live.Status.MeasuredImage
	}
	canaries := func(i int) []corev1.Pod {
		var pods corev1.PodList
		Expect(remote["eqo-"+plane(i)].List(ctx, &pods, client.InNamespace(planeNS(fixtureNamespace, canQuorum)),
			client.MatchingLabels{canaryLabel: canaryEtcdVersion})).To(Succeed())
		return pods.Items
	}

	BeforeEach(func() {
		remote = map[string]client.Client{}
		cache := newDataplaneCache(testAWSRegion, "")
		cache.buildSTS = func(_ context.Context, cfg awssts.Config) (client.Client, string, error) {
			c, ok := remote[cfg.ClusterName]
			if !ok {
				return nil, "", errors.New("no such plane " + cfg.ClusterName)
			}
			return c, "https://" + cfg.ClusterName, nil
		}
		events = record.NewFakeRecorder(50)
		r = &EtcdClusterReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache, Recorder: events,
			measurements: newMeasurementCache(),
		}
		q = &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: canQuorum, Namespace: metav1.NamespaceDefault, UID: "can-uid"},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members: 3, Image: canImageSpec, DeliveredVersion: fixtureDeliveredVersion,
				Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: "vip.can.local"},
			},
		}
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
	})

	Context("measurement", func() {
		It("starts a canary on every plane and reports Measuring", func() {
			for i := 1; i <= 3; i++ {
				newPlane(i, memberCR(i, canImageSpec, fixtureVersion))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageMeasuring))

			cond := imageVerifiedCondition()
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionUnknown))
			Expect(cond.Reason).To(Equal(reasonMeasuring))
			for i := 1; i <= 3; i++ {
				pods := canaries(i)
				Expect(pods).To(HaveLen(1), "plane %d runs one canary", i)
				Expect(pods[0].Name).To(Equal(canaryPodName(canImageSpec)))
				Expect(pods[0].Annotations[canaryImageAnnotation]).To(Equal(canImageSpec))
			}
		})

		It("records the measurement, deletes the pods, and verifies at or above the floor", func() {
			for i := 1; i <= 3; i++ {
				newPlane(i, memberCR(i, canImageSpec, fixtureVersion), canaryPodInState(canImageSpec, succeededCanary(fixtureVersion)))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageVerified))

			Expect(liveMeasuredImage()).To(Equal(etcdclusterv1alpha1.MeasuredImage{
				Image: canImageSpec, EtcdVersion: fixtureVersion}))
			v, ok := r.measurements.lookup(canImageSpec)
			Expect(ok).To(BeTrue(), "the digest-keyed cache records the measurement")
			Expect(v).To(Equal(fixtureVersion))
			for i := 1; i <= 3; i++ {
				Expect(canaries(i)).To(BeEmpty(), "the measured canary pods are deleted")
			}
			cond := imageVerifiedCondition()
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionTrue))
			Expect(cond.Reason).To(Equal(reasonVerified))
		})

		It("deletes the failed canary so the retry starts fresh", func() {
			unschedulable := func(pod *corev1.Pod) {
				pod.Status.Conditions = []corev1.PodCondition{{
					Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: "Unschedulable",
				}}
			}
			for i := 1; i <= 3; i++ {
				newPlane(i, memberCR(i, canImageSpec, fixtureVersion), canaryPodInState(canImageSpec, unschedulable))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageRefused))

			cond := imageVerifiedCondition()
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal(reasonUnschedulable))
			Expect(canaries(1)).To(BeEmpty(), "the failed canary pod is deleted")
		})

		It("times a canary out on the controller-enforced deadline", func() {
			// An unschedulable-then-forgotten pod never starts, so its
			// activeDeadlineSeconds never fires: creationTimestamp plus
			// updateGateTimeout is the budget the controller enforces.
			stale := func(pod *corev1.Pod) {
				pod.CreationTimestamp = metav1.Time{Time: time.Now().Add(-2 * updateGateTimeout)}
			}
			for i := 1; i <= 3; i++ {
				newPlane(i, memberCR(i, canImageSpec, fixtureVersion), canaryPodInState(canImageSpec, stale))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageRefused))
			Expect(imageVerifiedCondition().Reason).To(Equal(reasonCanaryTimedOut))
			Expect(canaries(1)).To(BeEmpty(), "the timed-out canary pod is deleted")
		})

		It("fails closed when the planes disagree", func() {
			for i := 1; i <= 3; i++ {
				v := fixtureVersion
				if i == 2 {
					v = updEtcdDrift
				}
				newPlane(i, memberCR(i, canImageSpec, fixtureVersion), canaryPodInState(canImageSpec, succeededCanary(v)))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageRefused))
			cond := imageVerifiedCondition()
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal(reasonCanaryFailed))
			Expect(cond.Message).To(ContainSubstring("disagree across planes"))
			for i := 1; i <= 3; i++ {
				Expect(canaries(i)).To(BeEmpty(), "the disagreeing canary pods are deleted")
			}
		})
	})

	Context("the observed floor", func() {
		BeforeEach(func() {
			measured(canImageSpec, fixtureVersion)
		})

		It("is a cache hit once the measurement is made: no canary runs", func() {
			for i := 1; i <= 3; i++ {
				newPlane(i, memberCR(i, canImageSpec, fixtureVersion))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageVerified))
			for i := 1; i <= 3; i++ {
				Expect(canaries(i)).To(BeEmpty(), "a verified measurement is a cache hit: no canary")
			}
		})

		It("refuses a measured version below the floor, patch regressions included", func() {
			// The L2 shape (#44, §8.4): the members run the APPLIED digest
			// and stamp 3.6.16; the respinned spec image measures below
			// that. The 3.6.16 -> 3.5.26 line regression and the
			// 3.6.16 -> 3.6.5 patch regression are both refused: the
			// comparison is strict (#44, §5).
			for i := 1; i <= 3; i++ {
				newPlane(i, memberCR(i, canImageMember, fixtureVersion))
			}
			for _, regression := range []string{updEtcdDrift, updEtcdOld} {
				By(fmt.Sprintf("measuring %s against the %s floor", regression, fixtureVersion))
				for i := 1; i <= 3; i++ {
					Expect(remote["eqo-"+plane(i)].Create(ctx,
						canaryPodInState(canImageSpec, succeededCanary(regression)))).To(Succeed())
				}
				// The spec image moved under the old measurement: the gate
				// re-measures it.
				measured(canImageStale, fixtureVersion)

				verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
				Expect(err).NotTo(HaveOccurred())
				Expect(verdict).To(Equal(imageRefused), "a measured %s is below the %s floor", regression, fixtureVersion)
				cond := imageVerifiedCondition()
				Expect(cond.Status).To(Equal(metav1.ConditionFalse))
				Expect(cond.Reason).To(Equal(reasonBelowObservedVersion))
				Expect(liveMeasuredImage()).To(Equal(etcdclusterv1alpha1.MeasuredImage{
					Image: canImageSpec, EtcdVersion: regression}),
					"the bad measurement is recorded: it is the truth about the image")
			}
		})

		It("refuses on an unknown floor: a stamp that does not parse is never guessed", func() {
			for i := 1; i <= 3; i++ {
				stamp := fixtureVersion
				if i == 2 {
					stamp = etcdTruncated
				}
				newPlane(i, memberCR(i, canImageSpec, stamp))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageRefused))
			Expect(imageVerifiedCondition().Reason).To(Equal(reasonFloorUnknown))
		})
	})

	Context("the digest-measurement fallback (#44, ADR-0042 §6.7 part 3)", func() {
		It("answers an unstamped member's version from the digest cache", func() {
			r.measurements.record(canImageMember, fixtureVersion)

			Expect(r.memberVersion(memberCR(2, canImageMember, ""))).To(Equal(fixtureVersion),
				"the fallback reads the member's image digest from the cache")
			Expect(r.memberVersion(memberCR(1, canImageSpec, fixtureVersion))).To(Equal(fixtureVersion),
				"the stamp stays the primary source")
			Expect(r.memberVersion(memberCR(3, canImageStale, ""))).To(BeEmpty(),
				"an uncached digest reports unknown, never a guess")
		})

		It("serves the floor from the cache for a member whose pod predates the stamp", func() {
			measured(canImageSpec, fixtureVersion)
			r.measurements.record(canImageMember, fixtureVersion)
			for i := 1; i <= 3; i++ {
				image, stamp := canImageSpec, fixtureVersion
				if i == 2 {
					image, stamp = canImageMember, "" // predates the stamp: the cache answers
				}
				newPlane(i, memberCR(i, image, stamp))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageVerified), "the fallback-populated floor clears")
		})

		It("lazily measures an unstamped member's digest through the same canary path", func() {
			measured(canImageSpec, fixtureVersion)
			for i := 1; i <= 3; i++ {
				image, stamp := canImageSpec, fixtureVersion
				if i == 2 {
					image, stamp = canImageMember, "" // uncached: the floor needs it measured
				}
				newPlane(i, memberCR(i, image, stamp))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageMeasuring), "the lazy measurement runs before the floor is compared")
			Expect(canaries(1)).To(HaveLen(1), "a canary for the member's digest runs")
			Expect(canaries(1)[0].Name).To(Equal(canaryPodName(canImageMember)))
			Expect(canaries(1)[0].Annotations[canaryImageAnnotation]).To(Equal(canImageMember))
			Expect(imageVerifiedCondition().Reason).To(Equal(reasonMeasuring))

			By("the measurement landing: the floor is served and the gate passes")
			for i := 1; i <= 3; i++ {
				var pod corev1.Pod
				Expect(remote["eqo-"+plane(i)].Get(ctx, client.ObjectKey{
					Namespace: planeNS(fixtureNamespace, canQuorum), Name: canaryPodName(canImageMember)}, &pod)).To(Succeed())
				succeededCanary(fixtureVersion)(&pod)
				Expect(remote["eqo-"+plane(i)].Status().Update(ctx, &pod)).To(Succeed())
			}
			verdict, err = r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageVerified))
			v, ok := r.measurements.lookup(canImageMember)
			Expect(ok).To(BeTrue(), "the lazy measurement is cached")
			Expect(v).To(Equal(fixtureVersion))
			for i := 1; i <= 3; i++ {
				Expect(canaries(i)).To(BeEmpty(), "the lazy canary pods are deleted once read")
			}
		})

		It("fails closed when a stamp disagrees with the measured version of the same digest", func() {
			measured(canImageSpec, fixtureVersion)
			// The member's stamp says 3.5.26 while its digest measured
			// 3.6.16: a tampered or mis-measured image, not a policy
			// question — report the stamp, refuse the roll, emit an event.
			r.measurements.record(canImageMember, fixtureVersion)
			for i := 1; i <= 3; i++ {
				image, stamp := canImageSpec, fixtureVersion
				if i == 2 {
					image, stamp = canImageMember, updEtcdDrift
				}
				newPlane(i, memberCR(i, image, stamp))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageRefused))
			cond := imageVerifiedCondition()
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal(reasonStampDisagreement))
			Expect(cond.Message).To(ContainSubstring("reporting the stamp"))
			Expect(events.Events).To(Receive(ContainSubstring(reasonStampDisagreement)))
		})
	})

	Context("cleanup", func() {
		It("sweeps canaries no measurement needs and keeps the needed ones", func() {
			measured(canImageSpec, fixtureVersion)
			for i := 1; i <= 3; i++ {
				image, stamp := canImageSpec, fixtureVersion
				if i == 2 {
					image, stamp = canImageMember, "" // its digest's canary is still needed
				}
				newPlane(i, memberCR(i, image, stamp),
					canaryPodInState(canImageStale, nil), // a previous spec's leftover
					canaryPodInState(canImageMember, nil))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageMeasuring), "the needed canary is still pending")

			for i := 1; i <= 3; i++ {
				pods := canaries(i)
				Expect(pods).To(HaveLen(1), "plane %d keeps exactly the needed canary", i)
				Expect(pods[0].Annotations[canaryImageAnnotation]).To(Equal(canImageMember))
			}
		})
	})
})
