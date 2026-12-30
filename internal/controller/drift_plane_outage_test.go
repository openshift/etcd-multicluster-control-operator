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
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"sync"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awssts"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// condAbsent is how the #68 specs' condition diagnostics render a
// condition the live object does not carry.
const condAbsent = "<absent>"

// errPendingHealthPlaneDown is what a data plane's Kubernetes API answers
// while it is not answering at all: a transport failure, never a NotFound
// and never a NoMatch, so no caller can read it as the object's absence.
var errPendingHealthPlaneDown = errors.New(
	"dial tcp: connect: connection refused: the data plane's Kubernetes API is not answering")

// pendingHealthPlane is the external boundary of one data plane's
// Kubernetes API for the #68 pending-drift health specs: it forwards every
// call to the plane's fake client while the API answers and refuses every
// call — reads, writes and subresources alike — while it is down. The
// client itself is built normally (STS role assumption still succeeds), so
// the dataplane cache holds it like any other; only the API behind it stops
// answering. Every Pod or Member delete and every Member create is recorded
// whether or not it was refused, so a destructive attempt made into the
// outage is visible too.
type pendingHealthPlane struct {
	client.Client

	mu            sync.Mutex
	down          bool
	refused       int
	deletes       []string
	memberCreates []string
}

func (p *pendingHealthPlane) setDown(down bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = down
}

func (p *pendingHealthPlane) refusedCalls() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.refused
}

func (p *pendingHealthPlane) deleteAttempts() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string{}, p.deletes...)
}

func (p *pendingHealthPlane) memberCreateAttempts() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string{}, p.memberCreates...)
}

func (p *pendingHealthPlane) refuse() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.down {
		return nil
	}
	p.refused++
	return errPendingHealthPlaneDown
}

func (p *pendingHealthPlane) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := p.refuse(); err != nil {
		return err
	}
	return p.Client.Get(ctx, key, obj, opts...)
}

func (p *pendingHealthPlane) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := p.refuse(); err != nil {
		return err
	}
	return p.Client.List(ctx, list, opts...)
}

func (p *pendingHealthPlane) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if m, ok := obj.(*memberv1alpha1.Member); ok {
		p.mu.Lock()
		p.memberCreates = append(p.memberCreates, m.Name)
		p.mu.Unlock()
	}
	if err := p.refuse(); err != nil {
		return err
	}
	return p.Client.Create(ctx, obj, opts...)
}

func (p *pendingHealthPlane) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	switch o := obj.(type) {
	case *corev1.Pod:
		p.mu.Lock()
		p.deletes = append(p.deletes, "Pod/"+o.Name)
		p.mu.Unlock()
	case *memberv1alpha1.Member:
		p.mu.Lock()
		p.deletes = append(p.deletes, "Member/"+o.Name)
		p.mu.Unlock()
	}
	if err := p.refuse(); err != nil {
		return err
	}
	return p.Client.Delete(ctx, obj, opts...)
}

func (p *pendingHealthPlane) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if err := p.refuse(); err != nil {
		return err
	}
	return p.Client.Update(ctx, obj, opts...)
}

func (p *pendingHealthPlane) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if err := p.refuse(); err != nil {
		return err
	}
	return p.Client.Patch(ctx, obj, patch, opts...)
}

func (p *pendingHealthPlane) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	if err := p.refuse(); err != nil {
		return err
	}
	return p.Client.Apply(ctx, obj, opts...)
}

func (p *pendingHealthPlane) DeleteAllOf(ctx context.Context, obj client.Object, opts ...client.DeleteAllOfOption) error {
	if err := p.refuse(); err != nil {
		return err
	}
	return p.Client.DeleteAllOf(ctx, obj, opts...)
}

func (p *pendingHealthPlane) Status() client.SubResourceWriter {
	return &pendingHealthSub{plane: p, writer: p.Client.Status()}
}

func (p *pendingHealthPlane) SubResource(name string) client.SubResourceClient {
	sr := p.Client.SubResource(name)
	return &pendingHealthSub{plane: p, writer: sr, reader: sr}
}

// pendingHealthSub is the plane's subresource surface, refused while the
// plane's API is down exactly like its main surface.
type pendingHealthSub struct {
	plane  *pendingHealthPlane
	writer client.SubResourceWriter
	reader client.SubResourceReader
}

func (s *pendingHealthSub) Get(ctx context.Context, obj client.Object, sub client.Object, opts ...client.SubResourceGetOption) error {
	if err := s.plane.refuse(); err != nil {
		return err
	}
	if s.reader == nil {
		return errors.New("the status subresource writer has no reader")
	}
	return s.reader.Get(ctx, obj, sub, opts...)
}

func (s *pendingHealthSub) Create(ctx context.Context, obj client.Object, sub client.Object, opts ...client.SubResourceCreateOption) error {
	if err := s.plane.refuse(); err != nil {
		return err
	}
	return s.writer.Create(ctx, obj, sub, opts...)
}

func (s *pendingHealthSub) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if err := s.plane.refuse(); err != nil {
		return err
	}
	return s.writer.Update(ctx, obj, opts...)
}

func (s *pendingHealthSub) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	if err := s.plane.refuse(); err != nil {
		return err
	}
	return s.writer.Patch(ctx, obj, patch, opts...)
}

func (s *pendingHealthSub) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
	if err := s.plane.refuse(); err != nil {
		return err
	}
	return s.writer.Apply(ctx, obj, opts...)
}

// pendingHealthFixture is one whole-Reconcile quorum of the #68
// pending-drift health specs: the management cluster as a fake running the
// production gate order, three planes behind their API boundaries, ONE
// functional etcd membership every probe reads, and the endpoint-aware
// health probe (newDialProbeFactory) whose linearizable list answers only
// through a configured, reachable endpoint while a majority serves.
type pendingHealthFixture struct {
	mgmt   client.Client
	scheme *runtime.Scheme
	etcd   *driftQuorumFake
	health func(context.Context, *etcdclusterv1alpha1.EtcdCluster, []string) (quorumProbe, error)
	dials  func() [][]string
	planes map[int]*planeClient
	edges  map[int]*pendingHealthPlane
}

// The pending drift restart and the data plane that stops answering (#68).
// A plane whose Kubernetes API cannot be read is not evidence that the
// quorum is lost: while the committed restart is pending, the pass must
// keep observing through the planes and voters that do answer — an
// answering majority is intact, a measured roster whose majority is silent
// is a current QuorumLost with the survivors' telemetry, and a record that
// never measured its roster is Unknown — and the auto-replacement status
// must name the runbook's PausedQuorumLost under a proven loss instead of
// retaining an older reason. Nothing in any of it deletes a pod, changes
// the membership, creates a Member or rewrites the committed record.
var _ = Describe("drift restart plane outage (#68)", func() {
	ctx := context.Background()

	const (
		phClientPort = int32(30001)
		phPeerPort   = int32(30002)
		phReady      = "Ready"
		phTemplate   = "TemplateChanged"
	)

	plane := func(quorum string, i int) string { return fmt.Sprintf("%s-dp%d", quorum, i) }
	stsName := func(quorum string, i int) string { return "eqo-" + plane(quorum, i) }
	node := func(i int) string { return fmt.Sprintf("pn%d", i) }
	ip := func(i int) string { return fmt.Sprintf("10.15.0.%d", i) }
	clientEp := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), phClientPort) }
	peerURL := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), phPeerPort) }
	member := func(quorum string, i int) string { return memberName(quorum, plane(quorum, i)) }
	uid := func(quorum string, i int) types.UID { return types.UID(fmt.Sprintf("ph-uid-%s-%d", quorum, i)) }
	podName := func(quorum string, i int) string { return fmt.Sprintf("pod-%s-%d", quorum, i) }
	podUID := func(quorum string, i, gen int) types.UID {
		return types.UID(fmt.Sprintf("ph-pod-uid-%s-%d-v%d", quorum, i, gen))
	}
	quorumKey := func(quorum string) client.ObjectKey {
		return client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: quorum}
	}

	var (
		events *record.FakeRecorder
		remote map[string]client.Client
	)

	BeforeEach(func() {
		remote = map[string]client.Client{}
		events = record.NewFakeRecorder(1000)
	})

	// newCache is a dataplane cache over the spec's plane boundaries: every
	// controller — the first and each fresh one — builds its own. The STS
	// build itself always succeeds; an outage is the API behind the client.
	newCache := func() *dataplaneCache {
		cache := newDataplaneCache(testAWSRegion, "")
		cache.buildSTS = func(_ context.Context, cfg awssts.Config) (client.Client, string, error) {
			c, ok := remote[cfg.ClusterName]
			if !ok {
				return nil, "", fmt.Errorf("no such plane %s", cfg.ClusterName)
			}
			return c, "https://" + cfg.ClusterName, nil
		}
		return cache
	}

	// servingMember is a settled, serving Member, reporting template drift
	// when stale.
	servingMember := func(quorum string, i int, stale bool) *memberv1alpha1.Member {
		conds := []metav1.Condition{
			{Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now()},
		}
		if stale {
			conds = append(conds, metav1.Condition{
				Type: conditionPodTemplateStale, Status: metav1.ConditionTrue, Reason: phTemplate, LastTransitionTime: metav1.Now(),
			})
		}
		return &memberv1alpha1.Member{
			ObjectMeta: metav1.ObjectMeta{Namespace: planeNS(fixtureNamespace, quorum), Name: member(quorum, i), UID: uid(quorum, i)},
			Spec: memberv1alpha1.MemberSpec{
				QuorumName: quorum, MemberName: member(quorum, i), Image: fixtureImage,
				Advertisement:       memberv1alpha1.MemberAdvertisement{NodeName: node(i), Address: ip(i)},
				InitialClusterState: clusterStateNew,
				InitialCluster:      []memberv1alpha1.MemberPeer{{Name: member(quorum, i), PeerURL: peerURL(i)}},
				ClientPort:          2379, PeerPort: 2380,
				DataDir: "/var/lib/kubelet/etcd-multicluster/" + quorum + "/" + member(quorum, i),
				TLS:     memberv1alpha1.MemberTLS{CASecretName: quorum + "-ca", CertSecretName: member(quorum, i) + "-tls"},
			},
			Status: memberv1alpha1.MemberStatus{
				NodeName: node(i), NodeIP: ip(i), PodName: podName(quorum, i),
				ClientNodePort: phClientPort, PeerNodePort: phPeerPort,
				Image: fixtureImage, EtcdVersion: fixtureVersion,
				Conditions: conds,
			},
		}
	}

	// memberPod is the member's pod in its gen'th incarnation, owned by it.
	memberPod := func(quorum string, i, gen int) *corev1.Pod {
		gvk, err := apiutil.GVKForObject(&memberv1alpha1.Member{}, remoteScheme())
		Expect(err).NotTo(HaveOccurred())
		isController := true
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Namespace: planeNS(fixtureNamespace, quorum), Name: podName(quorum, i),
			UID:    podUID(quorum, i, gen),
			Labels: map[string]string{quorumLabel: quorum},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: gvk.GroupVersion().String(), Kind: gvk.Kind,
				Name: member(quorum, i), UID: uid(quorum, i), Controller: &isController,
			}},
		}}
	}

	newFixture := func(quorum string, leader int, stale map[int]bool, autoReplace string) *pendingHealthFixture {
		mgmtScheme := runtime.NewScheme()
		Expect(corev1.AddToScheme(mgmtScheme)).To(Succeed())
		Expect(certmanagerv1.AddToScheme(mgmtScheme)).To(Succeed())
		Expect(etcdclusterv1alpha1.AddToScheme(mgmtScheme)).To(Succeed())

		ca := newTestCA()
		caKey, err := x509.MarshalPKCS8PrivateKey(ca.key)
		Expect(err).NotTo(HaveOccurred())

		q := &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: quorum, Namespace: metav1.NamespaceDefault, UID: types.UID(quorum + "-uid")},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members: 3, Image: fixtureImage, DeliveredVersion: fixtureDeliveredVersion,
				Endpoint:    etcdclusterv1alpha1.EndpointSpec{Host: quorum + "-vip.quorum.local"},
				AutoReplace: autoReplace,
			},
		}
		target := []etcdclusterv1alpha1.PlacementMember{}
		objects := []client.Object{
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: quorum + "-ca-tls", Namespace: metav1.NamespaceDefault},
				Type: corev1.SecretTypeTLS,
				Data: map[string][]byte{
					corev1.TLSCertKey:       ca.certPEM,
					corev1.TLSPrivateKeyKey: pem.EncodeToMemory(&pem.Block{Type: pemTypePrivateKey, Bytes: caKey}),
					testCACertKey:           ca.certPEM,
				}},
			readyCert(quorum + "-client"),
			// No tls.key: nothing builds a live client; every probe is the fake.
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: quorum + "-client-tls", Namespace: metav1.NamespaceDefault},
				Data: map[string][]byte{testCertKey: ca.sign(), testCACertKey: ca.certPEM}},
		}
		fx := &pendingHealthFixture{planes: map[int]*planeClient{}, edges: map[int]*pendingHealthPlane{}}
		for i := 1; i <= 3; i++ {
			m := servingMember(quorum, i, stale[i])
			crt, key := signLeaf(ca, ip(i))
			target = append(target, etcdclusterv1alpha1.PlacementMember{Name: plane(quorum, i), Member: m.Name})
			objects = append(objects,
				&etcdclusterv1alpha1.Dataplane{
					ObjectMeta: metav1.ObjectMeta{Name: plane(quorum, i)},
					Spec: etcdclusterv1alpha1.DataplaneSpec{
						STS: etcdclusterv1alpha1.STSAuth{ClusterName: stsName(quorum, i), RoleARN: testRoleARN},
					},
					Status: etcdclusterv1alpha1.DataplaneStatus{Conditions: []metav1.Condition{{
						Type: etcdclusterv1alpha1.ConditionDataplaneReady, Status: metav1.ConditionTrue,
						Reason: phReady, LastTransitionTime: metav1.Now(),
					}}},
				},
				readyCert(m.Name),
				&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: m.Name + "-tls", Namespace: metav1.NamespaceDefault},
					Data: map[string][]byte{testCertKey: crt, corev1.TLSPrivateKeyKey: key, testCACertKey: ca.certPEM}},
			)
			pc := &planeClient{Client: fake.NewClientBuilder().WithScheme(remoteScheme()).
				WithObjects(m, memberPod(quorum, i, 0)).Build()}
			edge := &pendingHealthPlane{Client: pc}
			fx.planes[i] = pc
			fx.edges[i] = edge
			remote[stsName(quorum, i)] = edge
		}
		// An already-bootstrapped, settled HA quorum at its declared image.
		q.Status.Placement.Target = target
		q.Status.Placement.Current = append([]etcdclusterv1alpha1.PlacementMember{}, target...)
		q.Status.AppliedImage = q.Spec.Image
		q.Status.AppliedVersion = q.Spec.DeliveredVersion
		q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: fixtureImage, EtcdVersion: fixtureVersion}
		fx.mgmt = fake.NewClientBuilder().WithScheme(mgmtScheme).
			WithStatusSubresource(&etcdclusterv1alpha1.EtcdCluster{}, &etcdclusterv1alpha1.Dataplane{}).
			WithObjects(append(objects, q)...).Build()
		fx.scheme = mgmtScheme

		fx.etcd = &driftQuorumFake{
			fakeCluster: &fakeCluster{}, leader: uint64(leader),
			serving: map[uint64]bool{1: true, 2: true, 3: true}, statusLearners: map[uint64]bool{},
		}
		for i := 1; i <= 3; i++ {
			v := voter(uint64(i), member(quorum, i), peerURL(i))
			v.ClientURLs = []string{clientEp(i)}
			fx.etcd.members = append(fx.etcd.members, v)
		}
		fx.health, fx.dials = newDialProbeFactory(fx.etcd)
		return fx
	}

	// freshReconciler is a newly started controller over the fixture's
	// management cluster, planes and probes, with the caches production's
	// SetupWithManager builds: a fresh dataplane cache, drift tracker,
	// failure tracker and measurement cache — nothing carried in memory.
	freshReconciler := func(fx *pendingHealthFixture) *EtcdClusterReconciler {
		rr := &EtcdClusterReconciler{
			Client: fx.mgmt, Scheme: fx.scheme, Recorder: events, ClusterID: managementClusterID(),
			APIReader: fx.mgmt, dataplane: newCache(), drift: newDriftTracker(),
			failures: newFailureTracker(), measurements: newMeasurementCache(),
		}
		etcd := fx.etcd
		rr.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
			return etcd, nil
		}
		rr.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster, []memberPlacement) (quorumProbe, error) {
			return etcd, nil
		}
		rr.buildPinnedProbe = func(_ context.Context, _ *etcdclusterv1alpha1.EtcdCluster, ep string) (quorumProbe, error) {
			return etcd.pinnedAt(ep), nil
		}
		rr.healthProbeFor = fx.health
		return rr
	}

	pass := func(rr *EtcdClusterReconciler, quorum string) (ctrl.Result, error) {
		return rr.Reconcile(ctx, ctrl.Request{NamespacedName: quorumKey(quorum)})
	}
	liveOn := func(rr *EtcdClusterReconciler, quorum string) *etcdclusterv1alpha1.EtcdCluster {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(rr.Get(ctx, quorumKey(quorum), &live)).To(Succeed())
		return &live
	}
	condOn := func(rr *EtcdClusterReconciler, quorum, t string) *metav1.Condition {
		return meta.FindStatusCondition(liveOn(rr, quorum).Status.Conditions, t)
	}
	condString := func(c *metav1.Condition) string {
		if c == nil {
			return condAbsent
		}
		return fmt.Sprintf("%s/%s (%q)", c.Status, c.Reason, c.Message)
	}
	lastDial := func(fx *pendingHealthFixture) []string {
		all := fx.dials()
		Expect(all).NotTo(BeEmpty(), "the health phase built a probe")
		return all[len(all)-1]
	}

	// memberAway is the member operator's view while the pod is missing.
	memberAway := func(fx *pendingHealthFixture, quorum string, i int) {
		var m memberv1alpha1.Member
		Expect(fx.planes[i].Get(ctx, client.ObjectKey{Namespace: planeNS(fixtureNamespace, quorum), Name: member(quorum, i)}, &m)).To(Succeed())
		m.Status.Conditions = []metav1.Condition{
			{Type: updPodRunning, Status: metav1.ConditionFalse, Reason: updPodStarting, LastTransitionTime: metav1.Now()},
		}
		Expect(fx.planes[i].Update(ctx, &m)).To(Succeed())
	}

	// memberBack lands the member's recreated pod — a new UID, Ready — and
	// the member operator's report of it, the template current again.
	memberBack := func(fx *pendingHealthFixture, quorum string, i int) {
		pc := fx.planes[i]
		pod := memberPod(quorum, i, 2)
		Expect(pc.Create(ctx, pod)).To(Succeed())
		pod.Status = corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{
			Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now(),
		}}}
		Expect(pc.Status().Update(ctx, pod)).To(Succeed())
		var m memberv1alpha1.Member
		Expect(pc.Get(ctx, client.ObjectKey{Namespace: planeNS(fixtureNamespace, quorum), Name: member(quorum, i)}, &m)).To(Succeed())
		m.Status.Conditions = []metav1.Condition{{
			Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
		}}
		Expect(pc.Update(ctx, &m)).To(Succeed())
	}

	// podGone removes the member's pod through the bare plane client: the
	// disruption is under way, and it is not one of control's deletes.
	podGone := func(fx *pendingHealthFixture, quorum string, i int) {
		var pod corev1.Pod
		Expect(fx.planes[i].Get(ctx, client.ObjectKey{Namespace: planeNS(fixtureNamespace, quorum), Name: podName(quorum, i)}, &pod)).To(Succeed())
		Expect(fx.planes[i].Client.Delete(ctx, &pod)).To(Succeed())
	}

	// writeUnmeasuredRecord stands a record that never measured its voting
	// roster on the quorum — the shape written before the roster was
	// recorded — and returns its raw value.
	writeUnmeasuredRecord := func(rr *EtcdClusterReconciler, quorum string) string {
		raw, err := json.Marshal(map[string]any{
			"dataPlane": plane(quorum, 1), "namespace": planeNS(fixtureNamespace, quorum), "member": member(quorum, 1),
			"memberUID": string(uid(quorum, 1)), "podName": podName(quorum, 1), "podUID": string(podUID(quorum, 1, 0)),
			"clusterID": fakeClusterID, "raftID": 1,
		})
		Expect(err).NotTo(HaveOccurred())
		live := liveOn(rr, quorum)
		if live.Annotations == nil {
			live.Annotations = map[string]string{}
		}
		live.Annotations[driftIntentAnnotation] = string(raw)
		Expect(rr.Update(ctx, live)).To(Succeed())
		intent, ok, perr := parseDriftIntent(liveOn(rr, quorum))
		Expect(perr).NotTo(HaveOccurred(), "fixture premise: the unmeasured record decodes")
		Expect(ok).To(BeTrue())
		Expect(intent.Voters).To(BeEmpty(), "fixture premise: the record carries no measured roster")
		return string(raw)
	}

	// saneRequeue: a held pass comes back on its own — a bounded RequeueAfter,
	// or an error controller-runtime retries under its rate limiter. A zero
	// result without an error would park the quorum until an unrelated event.
	saneRequeue := func(res ctrl.Result, err error) {
		if err != nil {
			return
		}
		Expect(res.RequeueAfter).To(BeNumerically(">", 0),
			"a held pass must requeue itself; a zero result with no error waits for an unrelated event")
		Expect(res.RequeueAfter).To(BeNumerically("<=", requeueSteady))
	}

	// expectNoReplacement: the auto-replacement response never reports or
	// starts a replacement.
	expectNoReplacement := func(rr *EtcdClusterReconciler, quorum string) {
		c := condOn(rr, quorum, etcdclusterv1alpha1.ConditionAutoReplacement)
		if c == nil {
			return
		}
		Expect(c.Status).NotTo(Equal(metav1.ConditionTrue), "no replacement is suggested or started: %s", condString(c))
		Expect(c.Reason).NotTo(BeElementOf(reasonAutoReplaceReplacing, reasonAutoReplaceSuggested))
	}

	// expectHeld is the whole hold: the exact durable record (when one is
	// given), no pod or Member deleted beyond the committed restart's one
	// delete, no Member created anywhere (no replacement successor and no
	// rollback successor), no membership change, no leadership move, no
	// roll and no replacement.
	expectHeld := func(fx *pendingHealthFixture, rr *EtcdClusterReconciler, quorum, raw string, committedDelete bool) {
		if raw != "" {
			Expect(liveOn(rr, quorum).Annotations[driftIntentAnnotation]).To(Equal(raw),
				"the exact committed drift-restart record stands, unrewritten and uncleared")
		}
		for i := 1; i <= 3; i++ {
			wantAttempts := []string{}
			wantDeletes := []podDelete(nil)
			if i == 1 && committedDelete {
				wantAttempts = []string{"Pod/" + podName(quorum, 1)}
				wantDeletes = []podDelete{{name: podName(quorum, 1), uid: string(podUID(quorum, 1, 0))}}
			}
			Expect(fx.edges[i].deleteAttempts()).To(Equal(wantAttempts),
				"plane %d: no Pod or Member delete is attempted beyond the committed restart's", i)
			if wantDeletes == nil {
				Expect(fx.planes[i].podDeletes).To(BeEmpty(), "plane %d: no pod deleted", i)
			} else {
				Expect(fx.planes[i].podDeletes).To(Equal(wantDeletes), "plane %d: only the committed UID-preconditioned delete", i)
			}
			Expect(fx.edges[i].memberCreateAttempts()).To(BeEmpty(),
				"plane %d: no Member is created — no replacement or rollback successor", i)
		}
		Expect(fx.etcd.removed).To(BeEmpty(), "no MemberRemove")
		Expect(fx.etcd.added).To(BeEmpty(), "no MemberAdd")
		Expect(fx.etcd.updates).To(BeEmpty(), "no MemberUpdate")
		Expect(fx.etcd.moved).To(BeEmpty(), "no leadership move")
		if c := condOn(rr, quorum, conditionUpdating); c != nil {
			Expect(c.Status).NotTo(Equal(metav1.ConditionTrue), "no roll or rollback runs beside the pending restart")
		}
		expectNoReplacement(rr, quorum)
	}

	// expectSurvivorTelemetry: the persisted member statuses carry the
	// answering survivor's telemetry and none for the silent voter.
	expectSurvivorTelemetry := func(rr *EtcdClusterReconciler, quorum, tag string, survivor, silent int) {
		live := liveOn(rr, quorum)
		alive := memberStatusOf(&live.Status, member(quorum, survivor))
		Expect(alive).NotTo(BeNil(), "%s: the survivor's member status is published", tag)
		Expect(alive.Health).To(Equal("Healthy"), "%s: the survivor answered", tag)
		Expect(alive.RaftTerm).NotTo(BeNil(), "%s: the survivor's raft term is published", tag)
		Expect(alive.RaftIndex).NotTo(BeNil(), "%s: the survivor's raft index is published", tag)
		Expect(alive.Revision).NotTo(BeNil(), "%s: the survivor's store revision is published", tag)
		dead := memberStatusOf(&live.Status, member(quorum, silent))
		Expect(dead).NotTo(BeNil(), "%s: the silent voter's member status is published", tag)
		Expect(dead.Health).To(Equal("Unhealthy"), "%s: the silent voter did not answer", tag)
		Expect(dead.RaftTerm).To(BeNil(), "%s: no telemetry is invented for the silent voter", tag)
	}

	Context("pending drift health reporting", func() {

		It("B1 baseline: with no drift restart pending, the same plane outage reaches the health phase, reports intact, then lost", func() {
			const q = "phb0"
			fx := newFixture(q, 2, nil, "")
			rr := freshReconciler(fx)

			By("a healthy pass: nothing is stale, nothing is pending")
			res, err := pass(rr, q)
			Expect(err).NotTo(HaveOccurred(), "B1_BASELINE: the healthy pass succeeds")
			Expect(res.RequeueAfter).To(BeNumerically(">", 0))
			_, pending, _ := parseDriftIntent(liveOn(rr, q))
			Expect(pending).To(BeFalse(), "B1_BASELINE premise: no drift restart is pending")
			Expect(condOn(rr, q, conditionQuorumHealthy)).To(HaveField("Status", metav1.ConditionTrue),
				"B1_BASELINE premise: the quorum starts healthy")
			Expect(liveOn(rr, q).Status.KnownMembers).To(HaveLen(3), "the placement history every degraded pass reads is recorded")

			By("plane 1's Kubernetes API stops answering and voter 1 is silent; voters 2 and 3 answer as a majority")
			rr = freshReconciler(fx)
			fx.edges[1].setDown(true)
			fx.etcd.serving[1] = false
			dialsBefore, refusedBefore := len(fx.dials()), fx.edges[1].refusedCalls()
			res, err = pass(rr, q)
			Expect(err).NotTo(HaveOccurred(),
				"B1_BASELINE: placement, PKI, addresses and projection tolerate the unreachable plane")
			Expect(fx.edges[1].refusedCalls()).To(BeNumerically(">", refusedBefore), "fixture premise: the pass met the outage")
			Expect(len(fx.dials())).To(BeNumerically(">", dialsBefore),
				"B1_BASELINE: with nothing pending, the outage pass reaches the health phase and probes")
			Expect(lastDial(fx)).To(ContainElements(clientEp(2), clientEp(3)))
			lost := condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).To(Equal(metav1.ConditionFalse), "B1_BASELINE: an answering majority is intact: %s", condString(lost))
			Expect(lost.Reason).To(Equal("QuorumIntact"))
			saneRequeue(res, err)
			expectHeld(fx, rr, q, "", false)

			By("voter 2 falls silent too: the plane outage pass reports a current loss with the survivor's telemetry")
			fx.etcd.serving[2] = false
			fx.etcd.leader = 0
			res, err = pass(rr, q)
			Expect(err).NotTo(HaveOccurred(), "B1_BASELINE: the loss pass succeeds")
			lost = condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).To(Equal(metav1.ConditionTrue), "B1_BASELINE: one of three answering is a loss: %s", condString(lost))
			Expect(lost.Message).To(ContainSubstring(member(q, 3) + "@" + plane(q, 3) + " term="))
			Expect(lost.Message).To(ContainSubstring(member(q, 1)), "the member of the unreadable plane is named")
			healthy := condOn(rr, q, conditionQuorumHealthy)
			Expect(healthy).NotTo(BeNil())
			Expect(healthy.Status).To(Equal(metav1.ConditionFalse))
			Expect(healthy.Reason).To(Equal("QuorumLost"))
			expectSurvivorTelemetry(rr, q, "B1_BASELINE", 3, 2)
			ar := condOn(rr, q, etcdclusterv1alpha1.ConditionAutoReplacement)
			Expect(ar).NotTo(BeNil())
			Expect(ar.Reason).To(Equal(reasonPausedQuorumLost),
				"B1_BASELINE: with nothing pending the response publishes the runbook's paused reason: %s", condString(ar))
			saneRequeue(res, err)
			expectHeld(fx, rr, q, "", false)

			By("the plane and the voters return: the quorum is healthy again, untouched")
			fx.edges[1].setDown(false)
			fx.etcd.serving = map[uint64]bool{1: true, 2: true, 3: true}
			fx.etcd.leader = 2
			_, err = pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)).To(HaveField("Status", metav1.ConditionFalse))
			Expect(condOn(rr, q, conditionQuorumHealthy)).To(HaveField("Status", metav1.ConditionTrue))
			expectHeld(fx, rr, q, "", false)
		})

		It("B1: keeps observing while the pending restart's plane API is down — intact with a majority, a measured QuorumLost without one", func() {
			const q = "phb1"
			fx := newFixture(q, 2, map[int]bool{1: true}, "")
			rr := freshReconciler(fx)

			By("the first pass commits member 1's restart against its freshly measured roster and deletes its pod once")
			res, err := pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).To(Equal(requeuePKI))
			live := liveOn(rr, q)
			Expect(live.Status.AppliedImage).NotTo(BeEmpty(), "fixture premise: an already-bootstrapped quorum")
			Expect(live.Spec.Members).To(Equal(int32(3)), "fixture premise: an HA quorum")
			intent, pending, perr := parseDriftIntent(live)
			Expect(perr).NotTo(HaveOccurred())
			Expect(pending).To(BeTrue())
			Expect(intent.Member).To(Equal(member(q, 1)))
			Expect(intent.PodUID).To(Equal(string(podUID(q, 1, 0))))
			Expect(intent.ClusterID).To(Equal(fakeClusterID), "valid provenance: the measured cluster")
			Expect(intent.RaftID).To(Equal(uint64(1)), "valid provenance: the measured voter seat")
			Expect(intent.Voters).To(HaveLen(3), "valid provenance: the measured three-voter roster")
			raw := live.Annotations[driftIntentAnnotation]
			expectHeld(fx, rr, q, raw, true)

			By("baseline: the plane answers, member 1 is away; the hold still observes and reports intact")
			memberAway(fx, q, 1)
			fx.etcd.serving[1] = false
			dialsBefore := len(fx.dials())
			res, err = pass(rr, q)
			Expect(err).NotTo(HaveOccurred(), "B1_BASELINE: a hold on a reachable plane is no error")
			Expect(len(fx.dials())).To(BeNumerically(">", dialsBefore),
				"B1_BASELINE: the pending restart's hold leaves the health phase running")
			lost := condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).To(Equal(metav1.ConditionFalse), "B1_BASELINE: %s", condString(lost))
			drifting := condOn(rr, q, conditionDriftRolling)
			Expect(drifting).NotTo(BeNil())
			Expect(drifting.Status).To(Equal(metav1.ConditionTrue))
			Expect(drifting.Message).To(ContainSubstring(member(q, 1)))
			saneRequeue(res, err)
			expectHeld(fx, rr, q, raw, true)

			By("a fresh controller; plane 1's Kubernetes API stops answering while voters 2 and 3 answer as a majority")
			rr = freshReconciler(fx)
			fx.edges[1].setDown(true)
			dialsBefore, refusedBefore := len(fx.dials()), fx.edges[1].refusedCalls()
			res, err = pass(rr, q)
			Expect(fx.edges[1].refusedCalls()).To(BeNumerically(">", refusedBefore), "fixture premise: the pass met the outage")
			Expect(len(fx.dials())).To(BeNumerically(">", dialsBefore),
				"B1_TARGET_OBSERVATION (majority answers): an unreadable plane under a pending drift restart must not end the pass "+
					"before the health phase observes the answering voters (Reconcile returned err=%v)", err)
			Expect(lastDial(fx)).To(ContainElements(clientEp(2), clientEp(3)), "the answering voters are dialed")
			lost = condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).To(Equal(metav1.ConditionFalse),
				"an unreadable plane is not evidence of loss while two voters answer: %s", condString(lost))
			Expect(lost.Reason).To(Equal("QuorumIntact"))
			saneRequeue(res, err)
			expectHeld(fx, rr, q, raw, true)

			By("voter 2 falls silent too: the measured roster's majority is gone — a current QuorumLost, not the old verdict")
			fx.etcd.serving[2] = false
			fx.etcd.leader = 0
			res, err = pass(rr, q)
			lost = condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).To(Equal(metav1.ConditionTrue),
				"B1_TARGET_OBSERVATION (majority lost): one of the measured three voters answers while the pending restart's plane "+
					"is unreadable; QuorumLost must be published, got %s (Reconcile returned err=%v)", condString(lost), err)
			Expect(lost.Reason).To(Equal("QuorumLost"))
			Expect(lost.Message).To(ContainSubstring(member(q, 3)+"@"+plane(q, 3)+" term="), "the survivor and its telemetry are named")
			Expect(lost.Message).To(ContainSubstring(member(q, 1)), "the member of the unreadable plane is named")
			healthy := condOn(rr, q, conditionQuorumHealthy)
			Expect(healthy).NotTo(BeNil())
			Expect(healthy.Status).To(Equal(metav1.ConditionFalse), "QuorumHealthy is current, not stale: %s", condString(healthy))
			Expect(healthy.Reason).To(Equal("QuorumLost"))
			expectSurvivorTelemetry(rr, q, "B1 majority lost", 3, 2)
			Expect(lastDial(fx)).To(ContainElements(clientEp(1), clientEp(2), clientEp(3)),
				"the recorded roster, the unreadable plane's voter included, is dialed")
			saneRequeue(res, err)
			expectHeld(fx, rr, q, raw, true)

			By("the plane answers again and the majority returns while member 1 is still away: intact, still held")
			fx.edges[1].setDown(false)
			fx.etcd.serving[2] = true
			fx.etcd.leader = 2
			res, err = pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			lost = condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).To(HaveField("Status", metav1.ConditionFalse), "%s", condString(lost))
			drifting = condOn(rr, q, conditionDriftRolling)
			Expect(drifting).To(HaveField("Status", metav1.ConditionTrue))
			saneRequeue(res, err)
			expectHeld(fx, rr, q, raw, true)

			By("member 1 returns as the expected voter: the proof releases the record and the quorum is healthy")
			memberBack(fx, q, 1)
			fx.etcd.serving[1] = true
			res, err = pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).To(BeNumerically(">", 0))
			_, pending, perr = parseDriftIntent(liveOn(rr, q))
			Expect(perr).NotTo(HaveOccurred())
			Expect(pending).To(BeFalse(), "the proven return releases the record")
			Expect(condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)).To(HaveField("Status", metav1.ConditionFalse))
			Expect(condOn(rr, q, conditionQuorumHealthy)).To(HaveField("Status", metav1.ConditionTrue))
			drifting = condOn(rr, q, conditionDriftRolling)
			Expect(drifting).To(HaveField("Status", metav1.ConditionFalse))
			Expect(drifting.Reason).To(Equal("Completed"))
			expectHeld(fx, rr, q, "", true)
		})

		It("B1: reports Unknown, never a manufactured loss, for an unmeasured record while the pending restart's plane API is down", func() {
			const q = "phbu"
			fx := newFixture(q, 2, nil, "")
			rr := freshReconciler(fx)

			By("a healthy pass, then a record without a measured roster stands while member 1's pod is gone")
			_, err := pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)).To(HaveField("Status", metav1.ConditionFalse),
				"fixture premise: the verdict before the window is intact")
			raw := writeUnmeasuredRecord(rr, q)
			podGone(fx, q, 1)
			memberAway(fx, q, 1)

			By("a fresh controller; plane 1's API stops answering and every voter is silent")
			rr = freshReconciler(fx)
			fx.edges[1].setDown(true)
			fx.etcd.serving = map[uint64]bool{}
			fx.etcd.leader = 0
			refusedBefore := fx.edges[1].refusedCalls()
			res, err := pass(rr, q)
			Expect(fx.edges[1].refusedCalls()).To(BeNumerically(">", refusedBefore), "fixture premise: the pass met the outage")
			lost := condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).NotTo(Equal(metav1.ConditionTrue),
				"a record without a roster and without a listing never manufactures a loss: %s", condString(lost))
			Expect(lost.Status).To(Equal(metav1.ConditionUnknown),
				"B1_TARGET_OBSERVATION (unmeasured): with the pending restart's plane unreadable and no roster to count, "+
					"QuorumLost must read Unknown, not the previous verdict; got %s (Reconcile returned err=%v)", condString(lost), err)
			Expect(lost.Reason).To(Equal(reasonQuorumEvidenceIncomplete))
			healthy := condOn(rr, q, conditionQuorumHealthy)
			Expect(healthy).NotTo(BeNil())
			Expect(healthy.Status).To(Equal(metav1.ConditionUnknown), "health is not implied either: %s", condString(healthy))
			saneRequeue(res, err)
			expectHeld(fx, rr, q, raw, false)

			By("the plane answers again and voters 2 and 3 serve: fresh evidence clears the verdict, the record holds")
			fx.edges[1].setDown(false)
			fx.etcd.serving = map[uint64]bool{2: true, 3: true}
			fx.etcd.leader = 2
			_, err = pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			lost = condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).To(HaveField("Status", metav1.ConditionFalse), "%s", condString(lost))
			Expect(lost.Reason).To(Equal("QuorumIntact"))
			expectHeld(fx, rr, q, raw, false)

			By("member 1 returns as the expected voter: the record is released")
			memberBack(fx, q, 1)
			fx.etcd.serving[1] = true
			_, err = pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			_, pending, perr := parseDriftIntent(liveOn(rr, q))
			Expect(perr).NotTo(HaveOccurred())
			Expect(pending).To(BeFalse(), "the proven return releases the record")
			expectHeld(fx, rr, q, "", false)
		})

		// provenLossWithPendingRestart drives one quorum to the I2 state: the
		// first pass commits member 1's restart (its measured roster
		// recorded) and leaves the auto-replacement verdict at prior; then,
		// on a fresh controller with every plane answering, voters 1 and 2
		// are silent — one of the measured three answers, the loss proven
		// independently of any plane outage.
		provenLossWithPendingRestart := func(q, autoReplace, prior string) (*pendingHealthFixture, *EtcdClusterReconciler, string) {
			fx := newFixture(q, 2, map[int]bool{1: true}, autoReplace)
			rr := freshReconciler(fx)
			_, err := pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			intent, pending, perr := parseDriftIntent(liveOn(rr, q))
			Expect(perr).NotTo(HaveOccurred())
			Expect(pending).To(BeTrue(), "fixture premise: the restart is committed")
			Expect(intent.Voters).To(HaveLen(3), "fixture premise: the measured roster is recorded")
			raw := liveOn(rr, q).Annotations[driftIntentAnnotation]
			ar := condOn(rr, q, etcdclusterv1alpha1.ConditionAutoReplacement)
			Expect(ar).NotTo(BeNil())
			Expect(ar.Reason).To(Equal(prior), "fixture premise: the verdict before the loss: %s", condString(ar))
			expectHeld(fx, rr, q, raw, true)

			memberAway(fx, q, 1)
			fx.etcd.serving = map[uint64]bool{3: true}
			fx.etcd.leader = 0
			rr = freshReconciler(fx)
			res, err := pass(rr, q)
			Expect(err).NotTo(HaveOccurred(), "every plane answers: the pending restart's hold is no error")
			lost := condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).To(Equal(metav1.ConditionTrue),
				"fixture premise: one of the measured three answers — an independently proven loss: %s", condString(lost))
			saneRequeue(res, err)
			expectHeld(fx, rr, q, raw, true)
			return fx, rr, raw
		}

		It("I2: publishes PausedQuorumLost, not the prior Idle, under a proven loss with a drift restart pending", func() {
			const q = "phi1"
			fx, rr, raw := provenLossWithPendingRestart(q, "", reasonAutoReplaceIdle)

			ar := condOn(rr, q, etcdclusterv1alpha1.ConditionAutoReplacement)
			Expect(ar).NotTo(BeNil())
			Expect(ar.Reason).To(Equal(reasonPausedQuorumLost),
				"I2_RUNBOOK_REASON: under a proven quorum loss the enabled response must read PausedQuorumLost for the runbook's "+
					"Step 0, even while a drift restart is pending; got %s", condString(ar))
			Expect(ar.Status).To(Equal(metav1.ConditionFalse))
			expectHeld(fx, rr, q, raw, true)

			By("another pass on the same loss: still paused, still no mutation")
			res, err := pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			ar = condOn(rr, q, etcdclusterv1alpha1.ConditionAutoReplacement)
			Expect(ar.Reason).To(Equal(reasonPausedQuorumLost), "I2_RUNBOOK_REASON: the paused verdict holds: %s", condString(ar))
			saneRequeue(res, err)
			expectHeld(fx, rr, q, raw, true)
		})

		It("I2: keeps Disabled under a proven loss with a drift restart pending", func() {
			const q = "phid"
			fx, rr, raw := provenLossWithPendingRestart(q, etcdclusterv1alpha1.AutoReplaceDisabled, reasonAutoReplaceDisabled)

			ar := condOn(rr, q, etcdclusterv1alpha1.ConditionAutoReplacement)
			Expect(ar).NotTo(BeNil())
			Expect(ar.Status).To(Equal(metav1.ConditionFalse))
			Expect(ar.Reason).To(Equal(reasonAutoReplaceDisabled),
				"a disabled response reads Disabled under any quorum verdict: %s", condString(ar))
			expectHeld(fx, rr, q, raw, true)
		})

		It("I2: keeps the Unknown verdict and starts no replacement for an unmeasured pending record", func() {
			const q = "phiu"
			fx := newFixture(q, 2, nil, "")
			rr := freshReconciler(fx)
			_, err := pass(rr, q)
			Expect(err).NotTo(HaveOccurred())
			ar := condOn(rr, q, etcdclusterv1alpha1.ConditionAutoReplacement)
			Expect(ar).NotTo(BeNil())
			Expect(ar.Reason).To(Equal(reasonAutoReplaceIdle), "fixture premise: idle before the window")

			raw := writeUnmeasuredRecord(rr, q)
			podGone(fx, q, 1)
			memberAway(fx, q, 1)
			fx.etcd.serving = map[uint64]bool{}
			fx.etcd.leader = 0
			rr = freshReconciler(fx)
			res, err := pass(rr, q)
			Expect(err).NotTo(HaveOccurred(), "every plane answers: the hold is no error")
			lost := condOn(rr, q, etcdclusterv1alpha1.ConditionQuorumLost)
			Expect(lost).NotTo(BeNil())
			Expect(lost.Status).To(Equal(metav1.ConditionUnknown),
				"an unmeasured record with no listing stays Unknown — never a loss: %s", condString(lost))
			Expect(lost.Reason).To(Equal(reasonQuorumEvidenceIncomplete))
			healthy := condOn(rr, q, conditionQuorumHealthy)
			Expect(healthy).NotTo(BeNil())
			Expect(healthy.Status).To(Equal(metav1.ConditionUnknown), "%s", condString(healthy))
			saneRequeue(res, err)
			expectHeld(fx, rr, q, raw, false)
		})
	})
})
