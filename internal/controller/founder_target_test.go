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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awssts"
	"github.com/openshift/etcd-multicluster-control-operator/internal/tuning"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-member-operator/pkg/effectiveconfig"
)

// The founder target pin (#15 RC): a bootstrapping quorum persists the
// image and canonical effective configuration its founders converge on
// once, ahead of the first partial projection, and reuses it until the
// bootstrap is earned — so a spec edit between the first founder and the
// last, a controller restart or a delayed plane cannot leave the founding
// set divergent, and pre-existing partially projected objects recover
// safely (their founders pin what they agree on) or are reported for human
// remediation (when they disagree), with nothing deleted speculatively.
var _ = Describe("the founder target pin (#15 RC)", func() {
	ctx := context.Background()

	const (
		fndQuorum     = "fnd"
		fndClientPort = int32(32001)
		fndPeerPort   = int32(32002)
		fndImage      = "quay.io/openshift/origin-etcd@sha256:7777777777777777777777777777777777777777777777777777777777777777"
		fndImageNext  = "quay.io/openshift/origin-etcd@sha256:8888888888888888888888888888888888888888888888888888888888888888"
	)

	plane := func(i int) string { return fmt.Sprintf("fnd-dp%d", i) }
	node := func(i int) string { return fmt.Sprintf("fn%d", i) }
	ip := func(i int) string { return fmt.Sprintf("10.17.0.%d", i) }
	clientEp := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), fndClientPort) }
	peerURL := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), fndPeerPort) }
	member := func(i int) string { return memberName(fndQuorum, plane(i)) }
	uid := func(i int) string { return fmt.Sprintf("fnd-uid-dp%d", i) }

	var (
		r      *EtcdClusterReconciler
		events *record.FakeRecorder
		remote map[string]client.Client
		q      *etcdclusterv1alpha1.EtcdCluster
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
			measurements: newMeasurementCache(),
			flagChecks:   newFlagCache(),
		}
	}

	ns := func() string { return planeNS(fixtureNamespace, fndQuorum) }

	// newPlane registers Dataplane i and its fake plane; delayedPlane
	// registers only the Dataplane — the plane a bootstrapping quorum is
	// still waiting for, whose client resolves to nothing this pass.
	newPlane := func(i int, objs ...client.Object) *planeClient {
		dp := &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: plane(i)},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + plane(i), RoleARN: testRoleARN},
			},
		}
		Expect(k8sClient.Create(ctx, dp)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, dp) })
		pc := &planeClient{
			Client:        fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(objs...).Build(),
			canaryVersion: fixtureVersion,
		}
		remote["eqo-"+plane(i)] = pc
		return pc
	}
	delayedPlane := func(i int) {
		dp := &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: plane(i)},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + plane(i), RoleARN: testRoleARN},
			},
		}
		Expect(k8sClient.Create(ctx, dp)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, dp) })
	}

	// hubSecrets creates the PKI Secrets projection copies from.
	hubSecrets := func() {
		for _, m := range []string{member(1), member(2), member(3)} {
			for _, name := range []string{fndQuorum + "-ca-tls", m + "-tls"} {
				var existing corev1.Secret
				if err := k8sClient.Get(ctx, client.ObjectKey{
					Namespace: fixtureNamespace, Name: name,
				}, &existing); err == nil {
					continue
				}
				Expect(k8sClient.Create(ctx, &corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fixtureNamespace},
					Data: map[string][]byte{
						testCACertKey: []byte("ca"), testCertKey: []byte("crt"), testPrivateKeyFile: []byte("key"),
					},
				})).To(Succeed())
				DeferCleanup(func() {
					_ = k8sClient.Delete(ctx, &corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fixtureNamespace}})
				})
			}
		}
	}

	// persist creates the quorum carrying the given status, the way a
	// reconciled quorum exists on the server.
	persist := func(status *etcdclusterv1alpha1.EtcdClusterStatus) {
		st := status.DeepCopy()
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
		q.Status = *st
		if q.Status.ObservedGeneration == 0 {
			q.Status.ObservedGeneration = 1
		}
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
	}

	// seedTarget builds a fresh quorum the way Reconcile shapes one: the
	// adoption stamp lands before the placement selector publishes its
	// target, so the stamp reads the quorum's durable nothing.
	seedFresh := func() {
		q = &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: fndQuorum, Namespace: fixtureNamespace, UID: "fnd-uid"},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members: 3, Image: fndImage, DeliveredVersion: fixtureDeliveredVersion,
				Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: "vip.fnd.local"},
			},
		}
		persist(&etcdclusterv1alpha1.EtcdClusterStatus{})
		Expect(r.adoptTuning(ctx, q)).To(Succeed())
		var stamped etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &stamped)).To(Succeed())
		q.Status = stamped.Status
		for i := 1; i <= 3; i++ {
			q.Status.Placement.Target = append(q.Status.Placement.Target, etcdclusterv1alpha1.PlacementMember{
				Name: plane(i), Member: member(i),
			})
		}
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
		hubSecrets()
	}

	// seedPreexisting builds a quorum that predates this operator's pin —
	// partially projected by an older one — with the given founders
	// materialized on their planes and recorded in the quorum's history.
	// known names the plane indexes a recorded member exists on; the
	// founders themselves are seeded into the plane clients beforehand.
	seedPreexisting := func(known ...int) {
		q = &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: fndQuorum, Namespace: fixtureNamespace, UID: "fnd-uid"},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members: 3, Image: fndImage, DeliveredVersion: fixtureDeliveredVersion,
				Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: "vip.fnd.local"},
			},
		}
		status := &etcdclusterv1alpha1.EtcdClusterStatus{}
		for i := 1; i <= 3; i++ {
			status.Placement.Target = append(status.Placement.Target, etcdclusterv1alpha1.PlacementMember{
				Name: plane(i), Member: member(i),
			})
			status.KnownDataplanes = append(status.KnownDataplanes,
				etcdclusterv1alpha1.DataplaneReference{Name: plane(i)})
		}
		knownOn := map[int]bool{}
		for _, i := range known {
			knownOn[i] = true
		}
		for i := 1; i <= 3; i++ {
			if !knownOn[i] {
				continue
			}
			status.KnownMembers = append(status.KnownMembers, etcdclusterv1alpha1.KnownMember{
				MemberName: member(i), DataPlane: plane(i), PeerURL: peerURL(i),
			})
			// The founders that exist are in current: a plane that goes
			// unreachable with a member on it is tolerated, not fatal.
			status.Placement.Current = append(status.Placement.Current, etcdclusterv1alpha1.PlacementMember{
				Name: plane(i), Member: member(i),
			})
		}
		persist(status)
		Expect(r.adoptTuning(ctx, q)).To(Succeed())
		var stamped etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &stamped)).To(Succeed())
		q.Status = stamped.Status
		hubSecrets()
	}

	// founder builds a pre-existing founder Member on its plane.
	founder := func(i int, image string, config *memberv1alpha1.MemberEffectiveConfig) *memberv1alpha1.Member {
		return &memberv1alpha1.Member{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns(), Name: member(i), UID: types.UID(uid(i))},
			Spec: memberv1alpha1.MemberSpec{
				QuorumName: fndQuorum, MemberName: member(i), Image: image,
				InitialClusterState: clusterStateNew,
				DataDir:             "/var/lib/kubelet/etcd-multicluster/" + fndQuorum + "/" + member(i),
				TLS:                 memberv1alpha1.MemberTLS{CASecretName: fndQuorum + "-ca", CertSecretName: member(i) + "-tls"},
				EffectiveConfig:     config,
			},
		}
	}

	placementsOf := func(planes ...string) []memberPlacement {
		if len(planes) == 0 {
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			return ps
		}
		ps := make([]memberPlacement, 0, len(planes))
		for _, pl := range planes {
			ps = append(ps, memberPlacement{
				Quorum: fndQuorum, Member: memberName(fndQuorum, pl), DataPlane: pl,
			})
		}
		return ps
	}

	memberAt := func(i int) *memberv1alpha1.Member {
		var m memberv1alpha1.Member
		Expect(remote["eqo-"+plane(i)].Get(ctx, client.ObjectKey{Namespace: ns(), Name: member(i)}, &m)).To(Succeed())
		return &m
	}

	liveBootstrapTarget := func() etcdclusterv1alpha1.BootstrapTarget {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
		return live.Status.BootstrapTarget
	}

	BeforeEach(func() {
		remote = map[string]client.Client{}
		events = record.NewFakeRecorder(200)
		r = newReconciler()
	})

	It("pins the declaration ahead of the first founder and reuses it across a spec edit and a restart", func() {
		seedFresh()
		newPlane(1)
		newPlane(2)
		newPlane(3)

		By("the first partial projection: two founders materialize, the third plane is still delayed")
		_, err := r.projectMembers(ctx, q, placementsOf(plane(1), plane(2)), "")
		Expect(err).NotTo(HaveOccurred())
		pin := liveBootstrapTarget()
		Expect(pin.Pinned()).To(BeTrue(), "the pin is persisted ahead of the first founder")
		Expect(pin.Image).To(Equal(fndImage))
		target, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{})
		Expect(err).NotTo(HaveOccurred())
		Expect(tuning.Equal(pin.Config, tuning.AppliedOf(target))).To(BeTrue(),
			"the pin carries the resolved baseline configuration")
		for _, i := range []int{1, 2} {
			m := memberAt(i)
			Expect(m.Spec.Image).To(Equal(fndImage))
			Expect(m.Spec.EffectiveConfig).To(Equal(target))
		}

		By("a spec edit lands between the first founders and the delayed plane")
		q.Spec.Image = fndImageNext
		q.Spec.Tuning = etcdclusterv1alpha1.TuningSpec{
			Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("700m")},
		}
		Expect(k8sClient.Update(ctx, q)).To(Succeed())

		By("a controller restart: a fresh operator continues from the durable pin")
		r = newReconciler()
		_, err = r.projectMembers(ctx, q, placementsOf(), "")
		Expect(err).NotTo(HaveOccurred())
		m := memberAt(3)
		Expect(m.Spec.Image).To(Equal(fndImage), "the late founder carries the pinned image, not the edited spec")
		Expect(m.Spec.EffectiveConfig).To(Equal(target),
			"the late founder carries the pinned configuration, not the edited spec")
		Expect(liveBootstrapTarget()).To(Equal(pin), "the pin is reused, not re-derived from the edited spec")
		for _, i := range []int{1, 2} {
			Expect(memberAt(i).Spec.EffectiveConfig).To(Equal(target), "the materialized founders are untouched")
		}
	})

	It("earns the bootstrap from the pinned founders, never claiming the edited spec, then rolls to it", func() {
		seedFresh()
		settle := func(m *memberv1alpha1.Member) {
			m.Status.Image = m.Spec.Image
			m.Status.NodeName = m.Spec.Advertisement.NodeName
			m.Status.NodeIP = m.Spec.Advertisement.Address
			m.Status.ClientNodePort, m.Status.PeerNodePort = fndClientPort, fndPeerPort
			m.Status.EtcdVersion = fixtureVersion
			m.Status.PodUID = fmt.Sprintf("pod-uid-%s", m.Name)
			if m.Spec.EffectiveConfig != nil {
				m.Status.AppliedConfigHash = effectiveconfig.Resolve(m.Spec.EffectiveConfig).Identity()
			}
			m.Status.Conditions = []metav1.Condition{{
				Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
			}}
		}
		adopted := func(m *memberv1alpha1.Member) *memberv1alpha1.Member {
			m.Spec.Advertisement = memberv1alpha1.MemberAdvertisement{NodeName: node(1), Address: ip(1)}
			return m
		}
		for i := 1; i <= 3; i++ {
			pc := newPlane(i, fndPriorityClass("etcd-multicluster-member"))
			pc.settle = settle
		}
		_, err := r.projectMembers(ctx, q, placementsOf(), "")
		Expect(err).NotTo(HaveOccurred())
		target, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{})
		Expect(err).NotTo(HaveOccurred())
		for i := 1; i <= 3; i++ {
			m := adopted(memberAt(i))
			settle(m)
			Expect(remote["eqo-"+plane(i)].(*planeClient).Update(ctx, m)).To(Succeed())
		}

		By("a spec edit lands after the founders materialized, before the bootstrap is earned")
		edited, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{
			Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("700m")},
		})
		Expect(err).NotTo(HaveOccurred())
		q.Spec.Tuning = etcdclusterv1alpha1.TuningSpec{
			Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("700m")},
		}
		Expect(k8sClient.Update(ctx, q)).To(Succeed())
		// The canary's measurement of the unchanged spec image, the state a
		// completed measuring pass leaves behind.
		q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: fndImage, EtcdVersion: fixtureVersion}
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())

		// The pass's built status, the way observeAndProbeHealth hands it to
		// reconcileUpdate; the canary measures the edited spec image.
		st := &etcdclusterv1alpha1.EtcdClusterStatus{}
		for i := 1; i <= 3; i++ {
			st.MemberStatuses = append(st.MemberStatuses, etcdclusterv1alpha1.MemberStatus{
				Name: member(i), DataPlane: plane(i), ClientEndpoint: clientEp(i), ServerVersion: fixtureVersion,
			})
			st.Endpoints = append(st.Endpoints, clientEp(i))
		}
		res, err := r.reconcileUpdate(ctx, q, placementsOf(), st)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}), "the bootstrap is earned from the pinned founders")
		Expect(st.AppliedImage).To(Equal(fndImage), "no false Applied: what the voters run is recorded")
		Expect(tuning.Equal(st.Tuning.AppliedConfig, tuning.AppliedOf(target))).To(BeTrue(),
			"the pinned configuration is recorded as applied, never the edited spec")
		Expect(st.BootstrapTarget.Pinned()).To(BeFalse(), "earning clears the founder pin")
		Expect(tuning.Equal(st.Tuning.AppliedConfig, tuning.AppliedOf(edited))).To(BeFalse())

		By("the next pass rolls the edited spec behind the ordinary guards")
		q.Status.AppliedImage = st.AppliedImage
		q.Status.AppliedVersion = st.AppliedVersion
		q.Status.Tuning.AppliedConfig = st.Tuning.AppliedConfig
		q.Status.BootstrapTarget = st.BootstrapTarget
		q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: fndImage, EtcdVersion: fixtureVersion}
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
		probe := &gateProbe{fakeCluster: &fakeCluster{}, statuses: map[string]*clientv3.StatusResponse{}}
		for i := 1; i <= 3; i++ {
			m := voter(uint64(i), member(i), peerURL(i))
			m.ClientURLs = []string{clientEp(i)}
			probe.members = append(probe.members, m)
			probe.statuses[clientEp(i)] = voterStatus(uint64(i), 3)
		}
		r.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
			return probe, nil
		}
		st = &etcdclusterv1alpha1.EtcdClusterStatus{}
		for i := 1; i <= 3; i++ {
			st.MemberStatuses = append(st.MemberStatuses, etcdclusterv1alpha1.MemberStatus{
				Name: member(i), DataPlane: plane(i), ClientEndpoint: clientEp(i), ServerVersion: fixtureVersion,
			})
			st.Endpoints = append(st.Endpoints, clientEp(i))
		}
		res, err = r.reconcileUpdate(ctx, q, placementsOf(), st)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}), "the ordinary roll converges the edit")
		Expect(memberAt(1).Spec.EffectiveConfig).To(Equal(edited), "the roll replaces toward the edited target")
	})

	It("derives the pin from pre-existing founders that agree, then earns their legacy bootstrap and adopts", func() {
		// A quorum an older operator partially projected: two legacy
		// founders (no effective configuration) that agree on the image.
		newPlane(1, founder(1, fndImage, nil))
		newPlane(2, founder(2, fndImage, nil))
		newPlane(3)
		seedPreexisting(1, 2)

		_, err := r.projectMembers(ctx, q, placementsOf(), "")
		Expect(err).NotTo(HaveOccurred())
		pin := liveBootstrapTarget()
		Expect(pin.Pinned()).To(BeTrue())
		Expect(pin.Image).To(Equal(fndImage), "the pin adopts the materialized founders' image")
		Expect(pin.Config.Configured()).To(BeFalse(),
			"a legacy bootstrap pins no configuration: its founders carry none")
		m := memberAt(3)
		Expect(m.Spec.Image).To(Equal(fndImage), "the late founder matches the materialized set")
		Expect(m.Spec.EffectiveConfig).To(BeNil(), "the late founder keeps the legacy render")

		By("the user adopts a workload policy mid-bootstrap: the legacy bootstrap still earns")
		adopted, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{
			Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("500m")},
		})
		Expect(err).NotTo(HaveOccurred())
		_ = adopted
		q.Spec.Tuning = etcdclusterv1alpha1.TuningSpec{
			Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("500m")},
		}
		Expect(k8sClient.Update(ctx, q)).To(Succeed())
		q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: fndImage, EtcdVersion: fixtureVersion}
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
		settle := func(m *memberv1alpha1.Member) {
			m.Status.Image = m.Spec.Image
			m.Status.NodeName = m.Spec.Advertisement.NodeName
			m.Status.NodeIP = m.Spec.Advertisement.Address
			m.Status.ClientNodePort, m.Status.PeerNodePort = fndClientPort, fndPeerPort
			m.Status.EtcdVersion = fixtureVersion
			if m.Spec.EffectiveConfig != nil {
				m.Status.PodUID = fmt.Sprintf("pod-uid-%s", m.Name)
				m.Status.AppliedConfigHash = effectiveconfig.Resolve(m.Spec.EffectiveConfig).Identity()
			}
			m.Status.Conditions = []metav1.Condition{{
				Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
			}}
		}
		for i := 1; i <= 3; i++ {
			m := memberAt(i)
			m.Spec.Advertisement = memberv1alpha1.MemberAdvertisement{NodeName: node(1), Address: ip(1)}
			settle(m)
			Expect(remote["eqo-"+plane(i)].(*planeClient).Update(ctx, m)).To(Succeed())
			remote["eqo-"+plane(i)].(*planeClient).settle = settle
		}

		st := &etcdclusterv1alpha1.EtcdClusterStatus{}
		for i := 1; i <= 3; i++ {
			st.MemberStatuses = append(st.MemberStatuses, etcdclusterv1alpha1.MemberStatus{
				Name: member(i), DataPlane: plane(i), ClientEndpoint: clientEp(i), ServerVersion: fixtureVersion,
			})
			st.Endpoints = append(st.Endpoints, clientEp(i))
		}
		res, err := r.reconcileUpdate(ctx, q, placementsOf(), st)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}), "the legacy bootstrap earns instead of stalling")
		Expect(st.AppliedImage).To(Equal(fndImage))
		Expect(st.Tuning.AppliedConfig.Configured()).To(BeFalse(),
			"no configuration is claimed that nobody runs")
		Expect(st.BootstrapTarget.Pinned()).To(BeFalse())

		By("the next pass adopts the workload policy through the ordinary roll")
		q.Status.AppliedImage = st.AppliedImage
		q.Status.AppliedVersion = st.AppliedVersion
		q.Status.Tuning.AppliedConfig = st.Tuning.AppliedConfig
		q.Status.BootstrapTarget = st.BootstrapTarget
		q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: fndImage, EtcdVersion: fixtureVersion}
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
		probe := &gateProbe{fakeCluster: &fakeCluster{}, statuses: map[string]*clientv3.StatusResponse{}}
		for i := 1; i <= 3; i++ {
			m := voter(uint64(i), member(i), peerURL(i))
			m.ClientURLs = []string{clientEp(i)}
			probe.members = append(probe.members, m)
			probe.statuses[clientEp(i)] = voterStatus(uint64(i), 3)
		}
		r.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
			return probe, nil
		}
		// The baseline class a tuned successor's pod depends on.
		for i := 1; i <= 3; i++ {
			pc := remote["eqo-"+plane(i)].(*planeClient)
			Expect(pc.Create(ctx, fndPriorityClass("etcd-multicluster-member"))).To(Succeed())
		}
		st = &etcdclusterv1alpha1.EtcdClusterStatus{}
		for i := 1; i <= 3; i++ {
			st.MemberStatuses = append(st.MemberStatuses, etcdclusterv1alpha1.MemberStatus{
				Name: member(i), DataPlane: plane(i), ClientEndpoint: clientEp(i), ServerVersion: fixtureVersion,
			})
			st.Endpoints = append(st.Endpoints, clientEp(i))
		}
		res, err = r.reconcileUpdate(ctx, q, placementsOf(), st)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}), "the adoption roll starts")
		Expect(memberAt(1).Spec.EffectiveConfig).To(Equal(adopted),
			"the legacy members are replaced onto the adopted policy")
	})

	It("reports pre-existing founders that disagree and projects nothing, deleting nothing", func() {
		// The divergence an operator predating the pin could leave behind:
		// two founders on different images. Nothing is pinned, nothing is
		// projected and nothing is deleted — a human aligns the founders.
		newPlane(1, founder(1, fndImage, nil))
		newPlane(2, founder(2, fndImageNext, nil))
		newPlane(3)
		seedPreexisting(1, 2)

		_, err := r.projectMembers(ctx, q, placementsOf(), "")
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("disagree"))
		Expect(err.Error()).To(ContainSubstring(fndImage))
		Expect(err.Error()).To(ContainSubstring(fndImageNext))
		Expect(liveBootstrapTarget().Pinned()).To(BeFalse(), "divergent founders pin nothing")
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
		c := meta.FindStatusCondition(live.Status.Conditions, conditionMembersReady)
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(metav1.ConditionFalse))
		Expect(c.Reason).To(Equal(reasonBootstrapDiverged))
		// The founders stand untouched and no new founder is projected: a
		// human recovery may need their data.
		for _, i := range []int{1, 2} {
			Expect(memberAt(i).Spec.Image).NotTo(BeEmpty())
		}
		var m memberv1alpha1.Member
		Expect(remote["eqo-"+plane(3)].Get(ctx, client.ObjectKey{Namespace: ns(), Name: member(3)}, &m)).
			NotTo(Succeed(), "no new founder is projected against divergent ones")
	})

	It("holds the pin while a plane that hosts a recorded member is unreachable", func() {
		// A pre-existing founder and a recorded member on a plane that
		// cannot be read: founding against an unknown founder is how
		// divergence is made, so the pass holds and names the plane.
		newPlane(1, founder(1, fndImage, nil))
		delayedPlane(2)
		newPlane(3)
		// The recorded member on the unreachable plane, attributed through
		// the quorum's history.
		seedPreexisting(1, 2)

		_, err := r.projectMembers(ctx, q, placementsOf(), "")
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(plane(2)))
		Expect(err.Error()).To(ContainSubstring("unreachable"))
		Expect(liveBootstrapTarget().Pinned()).To(BeFalse())
		var m memberv1alpha1.Member
		Expect(remote["eqo-"+plane(3)].Get(ctx, client.ObjectKey{Namespace: ns(), Name: member(3)}, &m)).
			NotTo(Succeed(), "no founder is projected while the pin cannot be established")
	})
})

// fndPriorityClass builds the non-preempting priority class a tuned
// successor's pod depends on, the member manifests' own shape.
func fndPriorityClass(name string) *schedulingv1.PriorityClass {
	never := corev1.PreemptNever
	return &schedulingv1.PriorityClass{
		ObjectMeta:       metav1.ObjectMeta{Name: name},
		Value:            100,
		PreemptionPolicy: &never,
	}
}
