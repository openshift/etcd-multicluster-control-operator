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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	cmmeta "github.com/cert-manager/cert-manager/pkg/apis/meta/v1"
	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awssts"
	"github.com/openshift/etcd-multicluster-control-operator/internal/tuning"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-member-operator/pkg/effectiveconfig"
)

// The verified destination (#15): the control half of the destination
// contract. A member of a bootstrapped quorum is placed onto a plane only
// behind positive evidence that the plane can run the exact image and
// resolved arguments the member would run, the proof is pinned immutably
// onto the created Member as spec.verifiedArchitectures, and a plane that
// cannot carry the pin is refused. The specs here run the TOP-LEVEL
// Reconcile: the closed bypasses are regressions of whole passes, not of
// the engine's inner calls alone.
//
// Two bypasses this must never regress:
//
//   - an ordinary selected target delta (a gapped plane's replacement,
//     which carries no successor-of record) used to retire its voter
//     before the replacement plane was proven;
//   - a failed membership read used to fall through to the projection and
//     leave a spare shell on an unproven plane, whose existence the next
//     pass then counted as destination permission.

// vdImage is the digest the verified-destination specs run: the image the
// live members serve and the joiners would run.
const vdImage = "quay.io/openshift/origin-etcd@sha256:7777777777777777777777777777777777777777777777777777777777777777"

// vdPEMTypeCertificate is the PEM block type of a certificate, named once
// for the linter's repeated-string check.
const vdPEMTypeCertificate = "CERTIFICATE"

// versionOutputArch renders the fixture version's `etcd --version` output
// reporting a chosen platform on the binary's real `Go OS/Arch: ` line —
// the default release capture with only that line swapped (#15). The
// arm64 capture itself is releaseCapture("5.0.6.arm64.version"), which
// versionOutputArch("linux/arm64") reproduces byte for byte.
func versionOutputArch(osArch string) string {
	return replaceCaptureLine(versionOutput(fixtureVersion), "Go OS/Arch: ", osArch)
}

// memberControllerRef is the controller ownerReference the member
// operator's SetControllerReference stamps on a Member's pod.
func memberControllerRef(m *memberv1alpha1.Member) metav1.OwnerReference {
	return metav1.OwnerReference{
		APIVersion: memberv1alpha1.GroupVersion.String(), Kind: memberKind,
		Name: m.Name, UID: m.UID, Controller: new(true), BlockOwnerDeletion: new(true),
	}
}

// renderMemberPodOn mirrors the member operator's memberPod render onto the
// plane c (#15): the pod is built FROM the Member's own spec — the
// renderer's member-uid annotation, the Member as its controller
// ownerReference, the quorum and member labels, the operand container
// running the member's image with the resolved etcd args of its effective
// configuration, and the nodeSelector the pin/zone/hostname render emits —
// and, when nodeName is set, bound to a Node object carrying the labels the
// scheduler would have matched. nodeName "" leaves the pod unscheduled
// (Pending: a scheduling candidate, not a binding). The mirror builds its
// args from the same vendored pure input (effectiveconfig.Resolve) the
// renderer uses, but it is NOT the member operator's renderer: that lives
// in its internal package and cannot be imported across modules. The Node
// and the binding are fixture-simulated — envtest runs no scheduler, and no
// live scheduling decision is claimed. mutate bends the render for the
// counterexamples.
func renderMemberPodOn(ctx context.Context, c client.Client, m *memberv1alpha1.Member, nodeName string,
	mutate func(*corev1.Pod)) {

	nodeSelector := map[string]string{nodeOSLabel: linuxOS}
	if len(m.Spec.VerifiedArchitectures) == 1 {
		nodeSelector[nodeArchLabel] = m.Spec.VerifiedArchitectures[0]
	}
	if m.Spec.Zone != "" {
		nodeSelector[nodeZoneLabel] = m.Spec.Zone
	}
	if len(m.Spec.VolumeClaimTemplates) == 0 && m.Spec.Advertisement.NodeName != "" {
		nodeSelector[nodeHostLabel] = m.Spec.Advertisement.NodeName
	}
	args := []string{}
	if m.Spec.EffectiveConfig != nil {
		args = append(args, effectiveconfig.Resolve(m.Spec.EffectiveConfig).EtcdArgs()...)
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: m.Namespace, Name: m.Spec.MemberName,
			Labels: map[string]string{
				quorumLabel:                    m.Spec.QuorumName,
				memberLabelKey:                 m.Spec.MemberName,
				"app.kubernetes.io/name":       "etcd-member",
				"app.kubernetes.io/managed-by": "etcd-multicluster-member-operator",
			},
			Annotations: map[string]string{
				memberUIDAnnotation: string(m.UID),
				//nolint:useless-assignment // mirror only: the render's data-wiped marker
				"etcd-multicluster.managed.openshift.io/data-wiped": "true",
			},
			// The member operator's SetControllerReference: the Member is
			// the pod's controller (group, kind, name, UID).
			OwnerReferences: []metav1.OwnerReference{memberControllerRef(m)},
		},
		Spec: corev1.PodSpec{
			NodeSelector: nodeSelector,
			Containers: []corev1.Container{{
				Name: operandContainer, Image: m.Spec.Image, Args: args,
			}},
		},
	}
	if nodeName != "" {
		pod.Spec.NodeName = nodeName
		nodeLabels := map[string]string{
			nodeOSLabel:   linuxOS,
			nodeArchLabel: m.Spec.VerifiedArchitectures[0],
			nodeHostLabel: nodeName,
		}
		if m.Spec.Zone != "" {
			nodeLabels[nodeZoneLabel] = m.Spec.Zone
		}
		Expect(c.Create(ctx, &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: nodeName, Labels: nodeLabels},
		})).To(Succeed())
	}
	if mutate != nil {
		mutate(pod)
	}
	Expect(c.Create(ctx, pod)).To(Succeed())
}

// strippingPlane simulates a data plane whose Member CRD predates
// spec.verifiedArchitectures (#15): the API server prunes the field, so
// whatever is stored there, every read returns the object without it. The
// create path stores the pin; the readback Get strips it — exactly what
// CRD pruning does to an unknown field.
type strippingPlane struct {
	client.Client
}

func (s *strippingPlane) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := s.Client.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	if m, ok := obj.(*memberv1alpha1.Member); ok {
		m.Spec.VerifiedArchitectures = nil
	}
	return nil
}

// swappingPlane simulates a same-name Member being replaced between the
// CREATE and its readback (#15): the first GET after a create of a Member
// answers with a PLANTED different-UID object — carrying the correct pin,
// so only the UID binding can refuse it. Later GETs read what is actually
// stored.
type swappingPlane struct {
	client.Client
	swapped map[string]*memberv1alpha1.Member
	pending map[string]bool
}

func (s *swappingPlane) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if m, ok := obj.(*memberv1alpha1.Member); ok {
		if s.pending == nil {
			s.pending = map[string]bool{}
		}
		s.pending[m.Name] = true
	}
	return s.Client.Create(ctx, obj, opts...)
}

func (s *swappingPlane) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if m, ok := obj.(*memberv1alpha1.Member); ok && s.pending[key.Name] {
		delete(s.pending, key.Name)
		if planted := s.swapped[key.Name]; planted != nil {
			*m = *planted.DeepCopy()
			return nil
		}
	}
	return s.Client.Get(ctx, key, obj, opts...)
}

// installCertManagerAPI registers cert-manager's types with the suite's
// scheme and installs loose CRDs for them into envtest, once: the specs
// here run whole Reconcile passes, which cross the PKI phase, and a helper
// issues the leaves cert-manager would.
var installCertManagerAPI sync.Once

func ensureCertManagerAPI() {
	installCertManagerAPI.Do(func() {
		Expect(certmanagerv1.AddToScheme(scheme.Scheme)).To(Succeed())
		Expect(apiextensionsv1.AddToScheme(scheme.Scheme)).To(Succeed())
		for _, def := range []struct{ plural, kind string }{
			{"certificates", "Certificate"},
			{"issuers", "Issuer"},
		} {
			name := def.plural + ".cert-manager.io"
			crd := &apiextensionsv1.CustomResourceDefinition{
				ObjectMeta: metav1.ObjectMeta{Name: name},
				Spec: apiextensionsv1.CustomResourceDefinitionSpec{
					Group: "cert-manager.io",
					Names: apiextensionsv1.CustomResourceDefinitionNames{
						Plural: def.plural, Kind: def.kind,
					},
					Scope: apiextensionsv1.NamespaceScoped,
					Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
						Name: "v1", Served: true, Storage: true,
						Subresources: &apiextensionsv1.CustomResourceSubresources{
							Status: &apiextensionsv1.CustomResourceSubresourceStatus{},
						},
						Schema: &apiextensionsv1.CustomResourceValidation{
							OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
								Type:                   "object",
								XPreserveUnknownFields: new(true),
							},
						},
					}},
				},
			}
			err := k8sClient.Create(ctx, crd)
			if err == nil {
				continue
			}
			Expect(client.IgnoreAlreadyExists(err)).To(Succeed(), "creating the %s CRD", name)
		}
		// The API server establishes the CRDs asynchronously; wait until the
		// kinds answer before any pass reads them.
		Eventually(func() error {
			var certs certmanagerv1.CertificateList
			return k8sClient.List(ctx, &certs)
		}).Should(Succeed())
	})
}

var _ = Describe("verified destination (#15)", func() {
	ctx := context.Background()

	const (
		vdQuorum     = "vdst"
		vdClientPort = int32(31501)
		vdPeerPort   = int32(31502)
	)

	plane := func(i int) string { return fmt.Sprintf("vdst-dp%d", i) }
	node := func(i int) string { return fmt.Sprintf("vn%d", i) }
	ip := func(i int) string { return fmt.Sprintf("10.14.0.%d", i) }
	podIP := func(i int) string { return fmt.Sprintf("10.244.0.%d", i) }
	clientEp := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), vdClientPort) }
	peerURL := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), vdPeerPort) }
	member := func(i int) string { return memberName(vdQuorum, plane(i)) }
	// spareMember is the name the selector mints on the spare plane (ND11):
	// the ordinary target delta's replacement, with no successor-of record.
	spareMember := func() string { return vdQuorum + "-" + plane(4) + memberSuffixA }
	uid := func(i int) types.UID { return types.UID(fmt.Sprintf("vd-uid-dp%d", i)) }

	var (
		r      *EtcdClusterReconciler
		events *record.FakeRecorder
		remote map[string]client.Client
		q      *etcdclusterv1alpha1.EtcdCluster
	)

	nsName := func() string { return planeNS(fixtureNamespace, vdQuorum) }

	newReconciler := func() *EtcdClusterReconciler {
		cache := newDataplaneCache(testAWSRegion, "")
		cache.buildSTS = func(_ context.Context, cfg awssts.Config) (client.Client, string, error) {
			c, ok := remote[cfg.ClusterName]
			if !ok {
				return nil, "", fmt.Errorf("no such plane %s", cfg.ClusterName)
			}
			return c, "https://" + cfg.ClusterName, nil
		}
		return &EtcdClusterReconciler{
			Client: k8sClient, APIReader: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache, Recorder: events,
			measurements: newMeasurementCache(), flagChecks: newFlagCache(),
			updateGateTimeout: time.Hour, updateGateInterval: 20 * time.Millisecond,
		}
	}

	newPlane := func(i int, objs ...client.Object) *planeClient {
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
		pc := &planeClient{
			Client:        fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(objs...).Build(),
			canaryVersion: fixtureVersion,
		}
		remote["eqo-"+plane(i)] = pc
		return pc
	}

	// gapPlane marks a registered plane not Ready: its member becomes a
	// placement gap and the selector admits a replacement plane.
	gapPlane := func(i int) {
		var dp etcdclusterv1alpha1.Dataplane
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: plane(i)}, &dp)).To(Succeed())
		dp.Status.Conditions = []metav1.Condition{{
			Type: etcdclusterv1alpha1.ConditionDataplaneReady, Status: metav1.ConditionFalse,
			Reason: "NotReady", LastTransitionTime: metav1.Now(),
		}}
		Expect(k8sClient.Status().Update(ctx, &dp)).To(Succeed())
	}

	priorityClass := func(name string) *schedulingv1.PriorityClass {
		return &schedulingv1.PriorityClass{
			ObjectMeta:       metav1.ObjectMeta{Name: name},
			Value:            100,
			PreemptionPolicy: ptrPreemptionNever(),
		}
	}

	// liveMember is a joined, ready, baseline-configured member whose pod
	// proves the configuration it runs (appliedConfigHash), the shape a
	// converged #15 quorum holds.
	liveMember := func(i int, target *memberv1alpha1.MemberEffectiveConfig) *memberv1alpha1.Member {
		return &memberv1alpha1.Member{
			ObjectMeta: metav1.ObjectMeta{Namespace: nsName(), Name: member(i), UID: uid(i)},
			Spec: memberv1alpha1.MemberSpec{
				QuorumName: vdQuorum, MemberName: member(i), Image: vdImage,
				Advertisement:       memberv1alpha1.MemberAdvertisement{NodeName: node(i), Address: ip(i)},
				InitialClusterState: clusterStateExisting,
				InitialCluster:      []memberv1alpha1.MemberPeer{{Name: member(i), PeerURL: peerURL(i)}},
				DataDir:             memberv1alpha1.DefaultDataDir(nsName(), member(i)),
				TLS:                 memberv1alpha1.MemberTLS{CASecretName: vdQuorum + "-ca", CertSecretName: member(i) + "-tls"},
				EffectiveConfig:     target,
			},
			Status: memberv1alpha1.MemberStatus{
				NodeName: node(i), NodeIP: ip(i), PodIP: podIP(i),
				ClientNodePort: vdClientPort, PeerNodePort: vdPeerPort,
				Image: vdImage, EtcdVersion: fixtureVersion,
				AppliedConfigHash: effectiveconfig.Resolve(target).Identity(),
				Conditions: []metav1.Condition{{
					Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
				}},
			},
		}
	}

	healthyProbe := func(ids ...int) *gateProbe {
		g := &gateProbe{fakeCluster: &fakeCluster{}, statuses: map[string]*clientv3.StatusResponse{}}
		for _, i := range ids {
			m := voter(uint64(i), member(i), peerURL(i))
			m.ClientURLs = []string{clientEp(i)}
			g.members = append(g.members, m)
			g.statuses[clientEp(i)] = voterStatus(uint64(i), 3)
		}
		return g
	}

	// convergedProbe is the health probe of the quorum after the spare
	// joined: the survivors plus the promoted replacement, which carries
	// the learner ID the membership fake assigned.
	convergedProbe := func() *gateProbe {
		g := &gateProbe{fakeCluster: &fakeCluster{}, statuses: map[string]*clientv3.StatusResponse{}}
		add := func(id uint64, name string, i int) {
			m := voter(id, name, peerURL(i))
			m.ClientURLs = []string{clientEp(i)}
			g.members = append(g.members, m)
			g.statuses[clientEp(i)] = voterStatus(id, 2)
		}
		add(2, member(2), 2)
		add(3, member(3), 3)
		add(9, spareMember(), 4)
		return g
	}

	// gapMembership is the membership of the gapped quorum: three voters in
	// raft, the retiree's endpoint dead, the survivors answering with their
	// leader. Removals are recorded and applied (#15 CY's gapCluster).
	gapMembership := func() *gapCluster {
		g := &gapCluster{fakeCluster: &fakeCluster{nextLearnr: 9}, statuses: map[string]*clientv3.StatusResponse{}}
		for i := 1; i <= 3; i++ {
			m := voter(uint64(i), member(i), peerURL(i))
			m.ClientURLs = []string{clientEp(i)}
			g.members = append(g.members, m)
		}
		for i := 2; i <= 3; i++ {
			g.statuses[clientEp(i)] = voterStatus(uint64(i), 2)
		}
		return g
	}

	reconcileOnce := func() (reconcile.Result, error) {
		return r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(q)})
	}

	conditionOf := func(t string) *metav1.Condition {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
		return meta.FindStatusCondition(live.Status.Conditions, t)
	}

	membersOn := func(c client.Client) []memberv1alpha1.Member {
		var ms memberv1alpha1.MemberList
		Expect(c.List(ctx, &ms, client.InNamespace(nsName()))).To(Succeed())
		return ms.Items
	}

	probePodsOn := func(c client.Client, kind string) []corev1.Pod {
		var pods corev1.PodList
		Expect(c.List(ctx, &pods, client.InNamespace(nsName()), client.MatchingLabels{canaryLabel: kind})).To(Succeed())
		return pods.Items
	}

	// settleTuningProbe settles the probe pod of one key the way its kubelet
	// would, with the output the spec wants the plane's binary to print.
	settleTuningProbe := func(pc *planeClient, key, output string) {
		pods := probePodsOn(pc, canaryTuningFlags)
		var found *corev1.Pod
		for i := range pods {
			if pods[i].Annotations[canaryImageAnnotation] == key {
				found = &pods[i]
			}
		}
		Expect(found).NotTo(BeNil(), "the probe pod of the key exists")
		found.Status = corev1.PodStatus{
			Phase: corev1.PodSucceeded,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: canaryContainer,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode: 0, Message: output,
				}},
			}},
		}
		Expect(pc.Status().Update(ctx, found)).To(Succeed())
	}

	// settleShell simulates the member operator adopting the shell's
	// workload: the pod is scheduled, the Service published its NodePorts,
	// and the member runs the image it carries.
	settleShell := func(pc *planeClient, name string, i int) {
		var m memberv1alpha1.Member
		Expect(pc.Get(ctx, client.ObjectKey{Namespace: nsName(), Name: name}, &m)).To(Succeed())
		m.Status = memberv1alpha1.MemberStatus{
			PodName:        name,
			NodeName:       node(i),
			NodeIP:         ip(i),
			PodIP:          podIP(i),
			ClientNodePort: vdClientPort,
			PeerNodePort:   vdPeerPort,
			Image:          vdImage,
			EtcdVersion:    fixtureVersion,
			Conditions: []metav1.Condition{{
				Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
			}},
		}
		// The fake plane client does not register the Member status
		// subresource, so the settle writes the whole object — the same
		// convention the update engine's settle func follows.
		Expect(pc.Update(ctx, &m)).To(Succeed())
	}

	// renderMemberPod is renderMemberPodOn on one of this spec's planes.
	renderMemberPod := func(pc *planeClient, m *memberv1alpha1.Member, nodeName string, mutate func(*corev1.Pod)) {
		renderMemberPodOn(ctx, pc, m, nodeName, mutate)
	}

	// liveMemberOn reads the member back off its plane, the way the member
	// operator's render would see it.
	liveMemberOn := func(pc *planeClient, name string) memberv1alpha1.Member {
		var m memberv1alpha1.Member
		Expect(pc.Get(ctx, client.ObjectKey{Namespace: nsName(), Name: name}, &m)).To(Succeed())
		return m
	}

	// satisfyPKI issues the leaves cert-manager would: every Certificate
	// the operator's PKI phase created gets a leaf signed by the quorum CA,
	// covering the SANs its spec names, in the Secret it names, with the
	// Ready condition stamped. Re-issues a leaf whose Secret no longer
	// covers the certificate's IPs (the shell's certificate gains its node
	// IP once its pod is scheduled).
	satisfyPKI := func() {
		var caSecret corev1.Secret
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: q.Namespace, Name: q.Name + "-ca-tls"}, &caSecret)).To(Succeed())
		caBlock, _ := pem.Decode(caSecret.Data[corev1.TLSCertKey])
		caCert, err := x509.ParseCertificate(caBlock.Bytes)
		Expect(err).NotTo(HaveOccurred())
		keyBlock, _ := pem.Decode(caSecret.Data[corev1.TLSPrivateKeyKey])
		caKey, err := x509.ParsePKCS8PrivateKey(keyBlock.Bytes)
		Expect(err).NotTo(HaveOccurred())

		covers := func(cert *certmanagerv1.Certificate) bool {
			var secret corev1.Secret
			if err := k8sClient.Get(ctx, client.ObjectKey{Namespace: cert.Namespace, Name: cert.Spec.SecretName}, &secret); err != nil {
				return false
			}
			block, _ := pem.Decode(secret.Data[corev1.TLSCertKey])
			if block == nil {
				return false
			}
			leaf, err := x509.ParseCertificate(block.Bytes)
			if err != nil || leaf.CheckSignatureFrom(caCert) != nil {
				return false
			}
			for _, raw := range cert.Spec.IPAddresses {
				if !certCoversIP(secret.Data[corev1.TLSCertKey], raw) {
					return false
				}
			}
			return true
		}

		var certs certmanagerv1.CertificateList
		Expect(k8sClient.List(ctx, &certs, client.InNamespace(q.Namespace))).To(Succeed())
		for i := range certs.Items {
			cert := &certs.Items[i]
			if certificateReady(cert) && covers(cert) {
				continue
			}
			leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
			Expect(err).NotTo(HaveOccurred())
			ips := make([]net.IP, 0, len(cert.Spec.IPAddresses))
			for _, raw := range cert.Spec.IPAddresses {
				if ip := net.ParseIP(raw); ip != nil {
					ips = append(ips, ip)
				}
			}
			tmpl := &x509.Certificate{
				SerialNumber: big.NewInt(time.Now().UnixNano()),
				Subject:      pkix.Name{CommonName: cert.Spec.CommonName},
				DNSNames:     cert.Spec.DNSNames,
				IPAddresses:  ips,
				NotBefore:    time.Now().Add(-5 * time.Minute),
				NotAfter:     time.Now().Add(24 * time.Hour),
				KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
				ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
			}
			der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &leafKey.PublicKey, caKey)
			Expect(err).NotTo(HaveOccurred())
			keyDER, err := x509.MarshalPKCS8PrivateKey(leafKey)
			Expect(err).NotTo(HaveOccurred())
			old := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: cert.Namespace, Name: cert.Spec.SecretName}}
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, old))).To(Succeed())
			Expect(k8sClient.Create(ctx, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Namespace: cert.Namespace, Name: cert.Spec.SecretName},
				Type:       corev1.SecretTypeTLS,
				Data: map[string][]byte{
					corev1.TLSCertKey:       pem.EncodeToMemory(&pem.Block{Type: vdPEMTypeCertificate, Bytes: der}),
					corev1.TLSPrivateKeyKey: pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
				},
			})).To(Succeed())
			var live certmanagerv1.Certificate
			Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: cert.Namespace, Name: cert.Name}, &live)).To(Succeed())
			live.Status.Conditions = []certmanagerv1.CertificateCondition{{
				Type: certmanagerv1.CertificateConditionReady, Status: cmmeta.ConditionTrue,
				Reason: "TestIssued", Message: "issued by the spec's quorum CA", LastTransitionTime: new(metav1.Now()),
			}}
			Expect(k8sClient.Status().Update(ctx, &live)).To(Succeed())
		}
	}

	// bootstrap converges a three-member quorum through real Reconcile
	// passes: the spec creates it already applied and converged at the
	// baseline (members carrying the effective configuration they prove
	// running), the first pass creates the PKI objects, satisfyPKI issues
	// the leaves, and the second completes a full healthy steady pass.
	bootstrap := func() {
		ensureCertManagerAPI()
		// The envtest API server runs no garbage collector, so the
		// cert-manager objects a previous spec's same-named quorum owned
		// outlive that quorum — and a stale Ready condition on a surviving
		// Certificate would make the PKI phase skip issuing entirely,
		// leaking one spec's fixture into the next. The debris is purged
		// ahead of the create so every spec stands alone.
		for _, name := range []string{
			member(1), member(2), member(3), spareMember(), q.Name + "-client", q.Name + "-ca-tls",
		} {
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, &certmanagerv1.Certificate{
				ObjectMeta: metav1.ObjectMeta{Namespace: q.Namespace, Name: name},
			}))).To(Succeed())
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Namespace: q.Namespace, Name: name + "-tls"},
			}))).To(Succeed())
		}
		Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: q.Namespace, Name: q.Name + "-ca-tls"},
		}))).To(Succeed())
		current := []etcdclusterv1alpha1.PlacementMember{
			{Name: plane(1), Member: member(1)},
			{Name: plane(2), Member: member(2)},
			{Name: plane(3), Member: member(3)},
		}
		q.Status.Placement.Current = current
		q.Status.Placement.Target = current
		q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionBaseline
		target, err := effectiveTargetOf(q)
		Expect(err).NotTo(HaveOccurred())
		q.Status.AppliedImage = q.Spec.Image
		q.Status.AppliedVersion = q.Spec.DeliveredVersion
		q.Status.Tuning.AppliedConfig = tuning.AppliedOf(target)
		q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: q.Spec.Image, EtcdVersion: fixtureVersion}
		// The apiserver returns a created object with an empty status and the
		// client writes it back into q, so the fixture's status is restored
		// around the create — the same dance persistLegacy performs — before
		// the status subresource write makes it the server's truth.
		st := q.Status.DeepCopy()
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		DeferCleanup(func() { remove(ctx, q) })
		q.Status = *st
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())

		for i := 1; i <= 3; i++ {
			newPlane(i, liveMember(i, target), priorityClass("etcd-multicluster-member"))
		}
		health := healthyProbe(1, 2, 3)
		r.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
			return health, nil
		}
		r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
			[]memberPlacement) (quorumProbe, error) {
			return health, nil
		}

		_, err = reconcileOnce() // creates the CA, issuer and certificates
		Expect(err).NotTo(HaveOccurred())
		satisfyPKI()
		res, err := reconcileOnce() // completes the healthy steady pass
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(requeueSteady), "the fixture quorum is converged and steady")
		Expect(conditionOf(conditionMembersReady).Status).To(Equal(metav1.ConditionTrue))
		Expect(conditionOf(conditionQuorumHealthy).Status).To(Equal(metav1.ConditionTrue))
	}

	BeforeEach(func() {
		remote = map[string]client.Client{}
		events = record.NewFakeRecorder(1000)
		r = newReconciler()
		q = &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: vdQuorum, Namespace: fixtureNamespace, UID: "vd-uid"},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members: 3, Image: vdImage, DeliveredVersion: fixtureDeliveredVersion,
				Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: vipHost},
				Tuning:   etcdclusterv1alpha1.TuningSpec{Maintenance: etcdclusterv1alpha1.MaintenanceDisabled},
			},
		}
	})

	Describe("the ordinary target delta's voter retirement (bypass 1)", func() {
		It("holds the retiree, the spare shell and the learner until the replacement plane is proven", func() {
			bootstrap()
			g := gapMembership()
			r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
				[]memberPlacement) (quorumProbe, error) {
				return g, nil
			}
			gapPlane(1)
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			spare.canaryVersion = "" // the destination probe never settles on its own

			By("the selector admits the spare as the ordinary target delta: no successor-of record exists")
			_, err := reconcileOnce() // creates the spare's certificate; ends at PKI
			Expect(err).NotTo(HaveOccurred())
			satisfyPKI()
			var live etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
			Expect(live.Status.Placement.Target).To(ContainElement(
				etcdclusterv1alpha1.PlacementMember{Name: plane(4), Member: spareMember()}),
				"the spare is admitted into target")

			By("the destination probe pending: no member is removed, no shell projected, no learner admitted")
			res, err := reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).To(Equal(requeuePKI))
			Expect(g.removed).To(BeEmpty(), "the unreachable voter is not retired before its replacement's destination is proven")
			Expect(g.fakeCluster.added).To(BeEmpty(), "no learner is admitted onto an unproven spare")
			Expect(membersOn(spare)).To(BeEmpty(), "no spare shell is projected onto an unproven plane")
			Expect(probePodsOn(spare, canaryTuningFlags)).To(HaveLen(1),
				"the destination is genuinely probed for the image and args the joiner would run")
			sc := conditionOf(conditionScaling)
			Expect(sc).NotTo(BeNil())
			Expect(sc.Status).To(Equal(metav1.ConditionTrue))
			Expect(sc.Reason).To(Equal("AwaitingDestinationProbe"))
			iv := conditionOf(conditionImageVerified)
			Expect(iv).NotTo(BeNil())
			Expect(iv.Status).To(Equal(metav1.ConditionUnknown))
			Expect(iv.Reason).To(Equal(reasonMeasuring))
			// The retiree itself is untouched: its Member and its data stay.
			dp1 := remote["eqo-"+plane(1)].(*planeClient)
			dp1Members := membersOn(dp1)
			names := make([]string, 0, len(dp1Members))
			for _, m := range dp1Members {
				names = append(names, m.Name)
			}
			Expect(names).To(ContainElement(member(1)), "the retiree's Member is not disrupted by the hold")

			By("the probe answered: the shell lands on the proven spare, pinned; the removal waits for its render")
			settleTuningProbe(spare, canaryTuningKey(vdImage, effectiveconfig.Resolve(mustTarget(q)).EtcdArgs()),
				versionOutput(fixtureVersion))
			res, err = reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).To(Equal(requeuePKI))
			shells := membersOn(spare)
			Expect(shells).To(HaveLen(1), "the enforcement gate projects the shell itself: reversible, no raft seat")
			Expect(shells[0].Name).To(Equal(spareMember()))
			Expect(shells[0].Spec.VerifiedArchitectures).To(Equal([]string{memberv1alpha1.ArchAMD64}),
				"the created Member pins exactly the architecture its destination probe's own binary reported")
			Expect(shells[0].Spec.InitialClusterState).To(Equal(clusterStateExisting))
			Expect(shells[0].Annotations).NotTo(HaveKey(successorOfAnnotation),
				"the ordinary target delta carries no successor-of record")
			Expect(g.removed).To(BeEmpty(),
				"the retiree still leaves nothing until the joiner's constraint is proven enforceable")
			Expect(g.fakeCluster.added).To(BeEmpty(), "no learner is admitted")
			sc = conditionOf(conditionScaling)
			Expect(sc).NotTo(BeNil())
			Expect(sc.Reason).To(Equal("AwaitingDestinationEnforcement"))

			By("the member operator rendered and bound the pod: the retiree leaves remove-first")
			shell := liveMemberOn(spare, spareMember())
			renderMemberPod(spare, &shell, node(4), nil)
			_, err = reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			Expect(g.removed).To(Equal([]uint64{1}),
				"the enforceable destination lets the dead retiree leave remove-first")
			Expect(g.fakeCluster.added).To(BeEmpty(),
				"the learner registration still waits for the pod to be scheduled and adopted")

			By("the shell's pod is scheduled and its certificate re-issued: the learner joins the proven destination")
			settleShell(spare, spareMember(), 4)
			_, err = reconcileOnce() // the shell's certificate gains its node IP; ends at PKI
			Expect(err).NotTo(HaveOccurred())
			satisfyPKI()
			r.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
				return convergedProbe(), nil
			}
			res, err = reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			Expect(g.fakeCluster.added).To(Equal([]string{peerURL(4)}),
				"the learner is registered onto the proven destination once its address is adopted")
			Expect(res.RequeueAfter).To(Equal(requeueSteady), "the pass converges: valid homogeneous progress")
			var joined memberv1alpha1.Member
			Expect(spare.Get(ctx, client.ObjectKey{Namespace: nsName(), Name: spareMember()}, &joined)).To(Succeed())
			Expect(joined.Spec.VerifiedArchitectures).To(Equal([]string{memberv1alpha1.ArchAMD64}),
				"the pin is preserved exactly through every republish")
			sc = conditionOf(conditionScaling)
			Expect(sc).NotTo(BeNil())
			Expect(sc.Reason).To(Equal("Completed"))
		})
	})

	Describe("the failed-membership-read fall-through (bypass 2)", func() {
		It("projects no spare shell through a skipped membership phase, and admits no learner", func() {
			bootstrap()
			health := healthyProbe(1, 2, 3)
			unreachable := &unlistable{gateProbe: health}
			r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
				[]memberPlacement) (quorumProbe, error) {
				return unreachable, nil
			}
			gapPlane(1)
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			spare.canaryVersion = ""

			_, err := reconcileOnce() // the spare's certificate; ends at PKI
			Expect(err).NotTo(HaveOccurred())
			satisfyPKI()

			By("the membership read fails: the pass falls through to the projection, which gates the spare itself")
			res, err := reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).To(Equal(requeuePKI))
			Expect(membersOn(spare)).To(BeEmpty(),
				"no spare shell is projected while the membership engine is skipped")
			Expect(probePodsOn(spare, canaryTuningFlags)).To(HaveLen(1),
				"the projection phase probed the destination itself")
			Expect(unreachable.fakeCluster.added).To(BeEmpty(), "no learner is admitted")
			Expect(unreachable.members).To(HaveLen(3), "no member was removed through the skipped phase")

			By("the probe answered: the shell is projected — pinned — but still no learner without a membership read")
			settleTuningProbe(spare, canaryTuningKey(vdImage, effectiveconfig.Resolve(mustTarget(q)).EtcdArgs()),
				versionOutput(fixtureVersion))
			_, err = reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			shells := membersOn(spare)
			Expect(shells).To(HaveLen(1), "the shell lands only after the destination proved itself")
			Expect(shells[0].Spec.VerifiedArchitectures).To(Equal([]string{memberv1alpha1.ArchAMD64}))
			Expect(unreachable.fakeCluster.added).To(BeEmpty(),
				"no learner is admitted while the membership cannot be read")

			By("the membership read answers again: the removal waits for the rendered pod's constraints")
			g := gapMembership()
			r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
				[]memberPlacement) (quorumProbe, error) {
				return g, nil
			}
			_, err = reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			Expect(g.removed).To(BeEmpty(),
				"the dead retiree stays while the joiner's constraint is not yet proven enforceable")
			sc := conditionOf(conditionScaling)
			Expect(sc).NotTo(BeNil())
			Expect(sc.Reason).To(Equal("AwaitingDestinationEnforcement"))

			By("the rendered pod carries the constraints: the retiree leaves; the learner waits for scheduling")
			shell := liveMemberOn(spare, spareMember())
			renderMemberPod(spare, &shell, node(4), nil)
			_, err = reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			Expect(g.removed).To(Equal([]uint64{1}), "the dead retiree leaves once the engine runs again")
			Expect(g.fakeCluster.added).To(BeEmpty(),
				"the learner still waits for the shell's pod to be scheduled and adopted")
		})
	})

	Describe("destination evidence", func() {
		It("does not credit an empty shell as destination permission", func() {
			bootstrap()
			g := gapMembership()
			r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
				[]memberPlacement) (quorumProbe, error) {
				return g, nil
			}
			gapPlane(1)
			target := mustTarget(q)
			// A stray shell the retired bypass left behind: a Member with no
			// advertisement, no bootstrap list, running nothing yet.
			stray := &memberv1alpha1.Member{
				ObjectMeta: metav1.ObjectMeta{Namespace: nsName(), Name: spareMember(), UID: "stray-uid"},
				Spec: memberv1alpha1.MemberSpec{
					QuorumName: vdQuorum, MemberName: spareMember(), Image: vdImage,
					InitialClusterState: clusterStateExisting,
					TLS:                 memberv1alpha1.MemberTLS{CASecretName: vdQuorum + "-ca", CertSecretName: spareMember() + "-tls"},
					EffectiveConfig:     target,
				},
			}
			spare := newPlane(4, stray, priorityClass("etcd-multicluster-member"))
			spare.canaryVersion = ""

			_, err := reconcileOnce() // the stray is the spare's current member; PKI for its certificate
			Expect(err).NotTo(HaveOccurred())
			satisfyPKI()

			By("the shell's existence alone is not destination permission: the plane is probed")
			_, err = reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			Expect(probePodsOn(spare, canaryTuningFlags)).To(HaveLen(1),
				"the plane hosting an empty shell is still probed")
			Expect(g.removed).To(BeEmpty(), "no voter is retired on a shell's say-so")
			Expect(g.fakeCluster.added).To(BeEmpty())

			By("the probe answered: the pinless stray cannot stand at the contract — the removal is refused")
			settleTuningProbe(spare, canaryTuningKey(vdImage, effectiveconfig.Resolve(target).EtcdArgs()),
				versionOutput(fixtureVersion))
			_, err = reconcileOnce()
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("does not carry the verified architectures"),
				"a stray without the pin its evidence produced is refused, never widened")
			Expect(g.removed).To(BeEmpty(), "zero voter removals for a destination that cannot stand at the contract")
			Expect(g.fakeCluster.added).To(BeEmpty(), "zero learner admissions")
			strays := membersOn(spare)
			Expect(strays).To(HaveLen(1))
			Expect(strays[0].Spec.VerifiedArchitectures).To(BeEmpty(),
				"a Member born without a pin never gains one in place: its scheduling policy never changes")
			sc := conditionOf(conditionScaling)
			Expect(sc).NotTo(BeNil())
			Expect(sc.Reason).To(Equal("MembershipError"),
				"the refusal is reported, never silently held as verified placement")
		})

		It("refuses a destination whose probe printed no architecture", func() {
			bootstrap()
			g := gapMembership()
			r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
				[]memberPlacement) (quorumProbe, error) {
				return g, nil
			}
			gapPlane(1)
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			spare.canaryVersion = ""
			_, err := reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			satisfyPKI()
			_, err = reconcileOnce() // the probe is pending
			Expect(err).NotTo(HaveOccurred())

			// The binary executed and accepted the flags, but printed no
			// OS/Arch line: acceptance without an architecture is not
			// verification, and no architecture string is manufactured.
			settleTuningProbe(spare, canaryTuningKey(vdImage, effectiveconfig.Resolve(mustTarget(q)).EtcdArgs()),
				fmt.Sprintf("etcd Version: %s\nGit SHA: c0ffee\n", fixtureVersion))

			_, err = reconcileOnce()
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("not qualified to advertise"))
			iv := conditionOf(conditionImageVerified)
			Expect(iv).NotTo(BeNil())
			Expect(iv.Status).To(Equal(metav1.ConditionFalse))
			Expect(iv.Reason).To(Equal(reasonDestinationArchUnsupported))
			Expect(g.removed).To(BeEmpty(), "no voter is retired for a destination that cannot be verified")
			Expect(membersOn(spare)).To(BeEmpty(), "no member is projected onto the refused plane")
			Expect(g.fakeCluster.added).To(BeEmpty())
		})

		It("refuses a destination whose probe reported an unqualified architecture", func() {
			bootstrap()
			g := gapMembership()
			r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
				[]memberPlacement) (quorumProbe, error) {
				return g, nil
			}
			gapPlane(1)
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			spare.canaryVersion = ""
			_, err := reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			satisfyPKI()
			_, err = reconcileOnce()
			Expect(err).NotTo(HaveOccurred())

			// The plane runs the image on an architecture this operator is
			// not qualified to advertise (ADR-0053): a member pinned to it
			// cannot be expressed, and an unpinned member would silently
			// widen the placement beyond the proof.
			settleTuningProbe(spare, canaryTuningKey(vdImage, effectiveconfig.Resolve(mustTarget(q)).EtcdArgs()),
				versionOutputArch(testUnqualifiedPlatform))

			_, err = reconcileOnce()
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(testUnqualifiedPlatform))
			iv := conditionOf(conditionImageVerified)
			Expect(iv).NotTo(BeNil())
			Expect(iv.Status).To(Equal(metav1.ConditionFalse))
			Expect(iv.Reason).To(Equal(reasonDestinationArchUnsupported))
			Expect(g.removed).To(BeEmpty())
			Expect(membersOn(spare)).To(BeEmpty())
			Expect(g.fakeCluster.added).To(BeEmpty())
		})
	})

	Describe("the rendered binding proof", func() {
		// Each spec drives the real enforcement gate
		// (enforceableDestination) against a standing pinned member on the
		// spare: the member carries the pin the destination probe
		// produced, and the pod and its node are the fixture-mirrored
		// render of memberPod (see renderMemberPod). mutate bends ONE
		// dimension of the render at a time; the positives progress and
		// every negative is a hold — never a widening. envtest runs no
		// scheduler: the node binding is fixture-simulated, and no live
		// scheduling decision is claimed.
		standingMember := func(spare *planeClient, mutate func(*memberv1alpha1.Member)) *memberv1alpha1.Member {
			m := &memberv1alpha1.Member{
				ObjectMeta: metav1.ObjectMeta{Namespace: nsName(), Name: spareMember(), UID: types.UID("uid-standing")},
				Spec: memberv1alpha1.MemberSpec{
					QuorumName: vdQuorum, MemberName: spareMember(), Image: vdImage,
					InitialClusterState:   clusterStateExisting,
					VerifiedArchitectures: []string{memberv1alpha1.ArchAMD64},
					EffectiveConfig:       mustTarget(q),
					TLS:                   memberv1alpha1.MemberTLS{CASecretName: vdQuorum + "-ca", CertSecretName: spareMember() + "-tls"},
				},
			}
			if mutate != nil {
				mutate(m)
			}
			Expect(spare.Create(ctx, m)).To(Succeed())
			return m
		}

		recordSpareEvidence := func() {
			_, err := r.dataplaneClient(ctx, plane(4))
			Expect(err).NotTo(HaveOccurred())
			r.flagChecks.record(planeFlagKey(plane(4), vdImage, effectiveconfig.Resolve(mustTarget(q)).EtcdArgs()),
				flagEvidence{accepted: true, arch: canaryArchAMD64, planeID: r.planeIdentity(plane(4))})
		}

		placementOfSpare := func() memberPlacement {
			return memberPlacement{Quorum: vdQuorum, Member: spareMember(), DataPlane: plane(4)}
		}

		It("admits a proven render and binding", func() {
			bootstrap()
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			recordSpareEvidence()
			m := standingMember(spare, nil)
			renderMemberPod(spare, m, node(4), nil)
			Expect(r.enforceableDestination(ctx, q, placementOfSpare())).To(Succeed(),
				"the renderer's own identity, the exact operand, the hard constraints and the bound node are the proof")
		})

		It("holds on a pod the renderer's identity does not bind to the member", func() {
			bootstrap()
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			recordSpareEvidence()
			m := standingMember(spare, nil)
			renderMemberPod(spare, m, node(4), func(pod *corev1.Pod) {
				pod.Annotations[memberUIDAnnotation] = "uid-someone-else"
			})
			err := r.enforceableDestination(ctx, q, placementOfSpare())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("is not member "+spareMember()+"'s render"),
				"a name, a label or a pin alone never proves a pod")
		})

		It("credits only the pod its Member controls: unknown ownership holds, then the owned render progresses", func() {
			bootstrap()
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			recordSpareEvidence()
			m := standingMember(spare, nil)
			renderMemberPod(spare, m, node(4), nil)
			podKey := client.ObjectKey{Namespace: nsName(), Name: spareMember()}
			setOwners := func(refs []metav1.OwnerReference) {
				var pod corev1.Pod
				Expect(spare.Get(ctx, podKey, &pod)).To(Succeed())
				pod.OwnerReferences = refs
				Expect(spare.Update(ctx, &pod)).To(Succeed())
			}
			owned := memberControllerRef(m)
			notController := owned
			notController.Controller = nil
			otherUID := owned
			otherUID.UID = testPreviousIncarnationUID
			otherName := owned
			otherName.Name = "someone-else"
			otherKind := owned
			otherKind.Kind = "ReplicaSet"
			otherGroup := owned
			otherGroup.APIVersion = "apps/v1"

			for _, tc := range []struct {
				name string
				refs []metav1.OwnerReference
				want string
			}{
				{"unowned", nil, "no controller ownerReference"},
				{"an owner that is not the controller", []metav1.OwnerReference{notController}, "no controller ownerReference"},
				{"another incarnation's UID", []metav1.OwnerReference{otherUID}, testPreviousIncarnationUID},
				{"another Member's name", []metav1.OwnerReference{otherName}, "someone-else"},
				{"another kind", []metav1.OwnerReference{otherKind}, "ReplicaSet"},
				{"another API group", []metav1.OwnerReference{otherGroup}, "apps/v1"},
			} {
				By("holding on " + tc.name)
				setOwners(tc.refs)
				err := r.enforceableDestination(ctx, q, placementOfSpare())
				Expect(err).To(MatchError(errDestinationEnforcement), tc.name)
				Expect(err.Error()).To(ContainSubstring("is not member "+spareMember()+"'s render"), tc.name)
				Expect(err.Error()).To(ContainSubstring(tc.want), tc.name)
				var pod corev1.Pod
				Expect(spare.Get(ctx, podKey, &pod)).To(Succeed(), "an unknown-ownership pod is never deleted (%s)", tc.name)
			}

			By("the Member's own controller reference: the render progresses")
			setOwners([]metav1.OwnerReference{owned})
			Expect(r.enforceableDestination(ctx, q, placementOfSpare())).To(Succeed())
		})

		It("holds on an unscheduled pod: a candidate is not a binding", func() {
			bootstrap()
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			recordSpareEvidence()
			m := standingMember(spare, nil)
			renderMemberPod(spare, m, "", nil)
			err := r.enforceableDestination(ctx, q, placementOfSpare())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("not scheduled to a node yet"))
		})

		It("holds on a node outside the pin, whatever the spec says", func() {
			bootstrap()
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			recordSpareEvidence()
			m := standingMember(spare, nil)
			renderMemberPod(spare, m, node(4), nil)
			// The binding escaped the pin: the node reports another arch.
			var bound corev1.Node
			Expect(spare.Get(ctx, client.ObjectKey{Name: node(4)}, &bound)).To(Succeed())
			bound.Labels[nodeArchLabel] = memberv1alpha1.ArchARM64
			Expect(spare.Update(ctx, &bound)).To(Succeed())
			err := r.enforceableDestination(ctx, q, placementOfSpare())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("outside the pin"))
		})

		It("holds on a wrong-zone node for a zoned member", func() {
			bootstrap()
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			recordSpareEvidence()
			m := standingMember(spare, func(m *memberv1alpha1.Member) { m.Spec.Zone = "z1" })
			renderMemberPod(spare, m, node(4), nil)
			var bound corev1.Node
			Expect(spare.Get(ctx, client.ObjectKey{Name: node(4)}, &bound)).To(Succeed())
			bound.Labels[nodeZoneLabel] = "z2"
			Expect(spare.Update(ctx, &bound)).To(Succeed())
			err := r.enforceableDestination(ctx, q, placementOfSpare())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("not the member's zone"))
		})

		It("holds when a zone-only OR term can sneak past the arch pin", func() {
			bootstrap()
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			recordSpareEvidence()
			m := standingMember(spare, nil)
			// A tampered render: the required affinity's second term carries
			// no arch expression, so a node matching it escapes the pin.
			renderMemberPod(spare, m, node(4), func(pod *corev1.Pod) {
				pod.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{{
							MatchExpressions: []corev1.NodeSelectorRequirement{{
								Key: nodeZoneLabel, Operator: corev1.NodeSelectorOpIn, Values: []string{"anywhere"},
							}},
						}},
					},
				}}
			})
			err := r.enforceableDestination(ctx, q, placementOfSpare())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("does not hard-constrain kubernetes.io/arch"),
				"every OR-alternative must itself hard-place inside the pin")
		})

		It("holds when the operand container runs another image than the member", func() {
			bootstrap()
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			recordSpareEvidence()
			m := standingMember(spare, nil)
			renderMemberPod(spare, m, node(4), func(pod *corev1.Pod) {
				pod.Spec.Containers[0].Image = "quay.io/openshift/origin-etcd@sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
			})
			err := r.enforceableDestination(ctx, q, placementOfSpare())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("not the member's image"),
				"a retargeted or stale render is not the workload that was proven")
		})

		It("holds when the launch args drop a resolved etcd argument", func() {
			bootstrap()
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			recordSpareEvidence()
			m := standingMember(spare, nil)
			renderMemberPod(spare, m, node(4), func(pod *corev1.Pod) {
				resolved := effectiveconfig.Resolve(m.Spec.EffectiveConfig).EtcdArgs()
				pod.Spec.Containers[0].Args = resolved[1:] // drop the first
			})
			err := r.enforceableDestination(ctx, q, placementOfSpare())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("does not launch the resolved etcd argument"))
		})

		It("holds on a terminating or finished pod", func() {
			bootstrap()
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			recordSpareEvidence()
			m := standingMember(spare, nil)
			renderMemberPod(spare, m, node(4), func(pod *corev1.Pod) {
				pod.Status.Phase = corev1.PodFailed
			})
			err := r.enforceableDestination(ctx, q, placementOfSpare())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("terminating or finished"))
		})

		It("holds on an old renderer that stores the pin but does not obey it", func() {
			bootstrap()
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			recordSpareEvidence()
			m := standingMember(spare, nil)
			renderMemberPod(spare, m, node(4), func(pod *corev1.Pod) {
				delete(pod.Spec.NodeSelector, nodeArchLabel)
			})
			err := r.enforceableDestination(ctx, q, placementOfSpare())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("does not render the verified-architecture contract"))
		})

		It("holds on a hostPath member bound off its retained node", func() {
			bootstrap()
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			recordSpareEvidence()
			m := standingMember(spare, func(m *memberv1alpha1.Member) {
				m.Spec.Advertisement = memberv1alpha1.MemberAdvertisement{NodeName: node(9), Address: ip(9)}
			})
			renderMemberPod(spare, m, node(4), nil)
			err := r.enforceableDestination(ctx, q, placementOfSpare())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("not the member's retained hostPath node"))
		})

		It("refuses an empty pin on a tuned quorum: no unconstrained admission", func() {
			bootstrap()
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			// No destination evidence recorded: no proven architecture
			// stands, and an unpinned admission is the silent widening the
			// contract forbids.
			m := standingMember(spare, nil)
			m.Spec.VerifiedArchitectures = nil
			err := r.enforceableDestination(ctx, q, placementOfSpare())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("no proven architecture stands"),
				"an empty pin is a refusal on a tuned quorum, never permission")
		})

		// restartedOnMixedPlane is the evidence a restarted hub holds for the
		// spare: its unconstrained probe landed on an arm64 node of a mixed
		// plane, while the standing shell this hub stamped before the restart
		// pins amd64.
		restartedOnMixedPlane := func() {
			_, err := r.dataplaneClient(ctx, plane(4))
			Expect(err).NotTo(HaveOccurred())
			r.flagChecks.record(planeFlagKey(plane(4), vdImage, effectiveconfig.Resolve(mustTarget(q)).EtcdArgs()),
				flagEvidence{accepted: true, arch: "linux/" + memberv1alpha1.ArchARM64, planeID: r.planeIdentity(plane(4))})
		}

		It("re-proves a stamped shell's own pin with one constrained probe after a restart, never refusing it on the other arch's answer", func() {
			bootstrap()
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			spare.canaryVersion = "" // the constrained probe settles by hand below
			m := standingMember(spare, func(m *memberv1alpha1.Member) { m.Spec.Owner = r.ownerOf(ctx, q) })
			renderMemberPod(spare, m, node(4), nil)
			restartedOnMixedPlane()
			args := effectiveconfig.Resolve(mustTarget(q)).EtcdArgs()

			By("the shell's immutable amd64 pin is re-proven by a probe hard-constrained to amd64")
			Expect(r.enforceableDestination(ctx, q, placementOfSpare())).To(MatchError(errDestinationProbing))
			probes := probePodsOn(spare, canaryTuningFlags)
			Expect(probes).To(HaveLen(1))
			Expect(probes[0].Spec.NodeSelector).To(Equal(map[string]string{
				nodeOSLabel: linuxOS, nodeArchLabel: memberv1alpha1.ArchAMD64,
			}), "the probe can only answer for the shell's own arch")
			Expect(membersOn(spare)).To(HaveLen(1), "the shell stands: nothing deleted or rewritten")
			Expect(spare.actions).To(Equal([]string{actCreate}), "no Member write beyond the fixture's own shell")

			By("the constrained probe reports amd64: the standing render and binding progress, once")
			settleTuningProbe(spare, canaryTuningArchKey(vdImage, args, memberv1alpha1.ArchAMD64),
				versionOutputArch(canaryArchAMD64))
			Expect(r.enforceableDestination(ctx, q, placementOfSpare())).To(Succeed())
			Expect(r.enforceableDestination(ctx, q, placementOfSpare())).To(Succeed())
			Expect(probePodsOn(spare, canaryTuningFlags)).To(HaveLen(1), "the re-proof is bounded: one constrained probe")
		})

		It("refuses a stamped shell whose constrained probe reports another architecture", func() {
			bootstrap()
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			spare.canaryVersion = ""
			m := standingMember(spare, func(m *memberv1alpha1.Member) { m.Spec.Owner = r.ownerOf(ctx, q) })
			renderMemberPod(spare, m, node(4), nil)
			restartedOnMixedPlane()
			args := effectiveconfig.Resolve(mustTarget(q)).EtcdArgs()

			Expect(r.enforceableDestination(ctx, q, placementOfSpare())).To(MatchError(errDestinationProbing))
			settleTuningProbe(spare, canaryTuningArchKey(vdImage, args, memberv1alpha1.ArchAMD64),
				versionOutputArch("linux/"+memberv1alpha1.ArchARM64))
			err := r.enforceableDestination(ctx, q, placementOfSpare())
			Expect(err).To(HaveOccurred())
			Expect(err).NotTo(MatchError(errDestinationProbing))
			Expect(err.Error()).To(ContainSubstring("binary disagree"), "a node label its binary contradicts is a refusal")
			Expect(membersOn(spare)).To(HaveLen(1))
			Expect(spare.actions).To(Equal([]string{actCreate}), "no Member write beyond the fixture's own shell")
		})

		It("never credits a shell this hub did not stamp for the workload: no re-proof, a refusal", func() {
			bootstrap()
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			spare.canaryVersion = ""
			m := standingMember(spare, nil) // no owner: not provably this hub's shell
			renderMemberPod(spare, m, node(4), nil)
			restartedOnMixedPlane()

			err := r.enforceableDestination(ctx, q, placementOfSpare())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("does not carry the verified architectures"))
			Expect(probePodsOn(spare, canaryTuningFlags)).To(BeEmpty(), "an unstamped pin is not a known target constraint")
		})

		It("gates a resumed learner's promotion on the same proof", func() {
			bootstrap()
			// The interrupted growth (#15): the quorum runs two voters while
			// the third member's growth was interrupted mid-flow — its
			// learner entry is already registered in raft, its shell stands
			// on the spare, and no removal is in flight.
			g := &gapCluster{fakeCluster: &fakeCluster{nextLearnr: 21}, statuses: map[string]*clientv3.StatusResponse{}}
			for i := 2; i <= 3; i++ {
				m := voter(uint64(i), member(i), peerURL(i))
				m.ClientURLs = []string{clientEp(i)}
				g.members = append(g.members, m)
				g.statuses[clientEp(i)] = voterStatus(uint64(i), 2)
			}
			learner := voter(9, spareMember(), peerURL(4))
			learner.IsLearner = true
			g.members = append(g.members, learner)
			r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
				[]memberPlacement) (quorumProbe, error) {
				return g, nil
			}
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			recordSpareEvidence()
			standingMember(spare, nil)
			// The placement the interrupted growth left behind: two voters
			// placed, the spare targeted for the third.
			var live etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
			live.Status.Placement.Current = []etcdclusterv1alpha1.PlacementMember{
				{Name: plane(2), Member: member(2)}, {Name: plane(3), Member: member(3)},
			}
			live.Status.Placement.Target = []etcdclusterv1alpha1.PlacementMember{
				{Name: plane(2), Member: member(2)}, {Name: plane(3), Member: member(3)},
				{Name: plane(4), Member: spareMember()},
			}
			Expect(k8sClient.Status().Update(ctx, &live)).To(Succeed())

			By("the resumed learner's destination has no rendered, bound pod: nothing is promoted")
			_, err := reconcileOnce() // the spare's certificate; ends at PKI
			Expect(err).NotTo(HaveOccurred())
			satisfyPKI()
			_, err = reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			sc := conditionOf(conditionScaling)
			Expect(sc).NotTo(BeNil())
			Expect(sc.Reason).To(Equal("AwaitingDestinationEnforcement"),
				"the promotion path is gated exactly like the fresh add")
			promoted := false
			for _, m := range g.members {
				if m.ID == 9 && !m.IsLearner {
					promoted = true
				}
			}
			Expect(promoted).To(BeFalse(), "the learner is not promoted without the proof")

			By("the render and binding proven: the resumed learner is promoted")
			m := liveMemberOn(spare, spareMember())
			renderMemberPod(spare, &m, node(4), nil)
			settleShell(spare, spareMember(), 4)
			_, err = reconcileOnce() // the member's certificate gains its node IP; ends at PKI
			Expect(err).NotTo(HaveOccurred())
			satisfyPKI()
			_, err = reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			promoted = false
			for _, mm := range g.members {
				if mm.ID == 9 && !mm.IsLearner {
					promoted = true
				}
			}
			Expect(promoted).To(BeTrue(), "the proven destination promotes the resumed learner")
		})
	})

	Describe("the in-place step's inherited architecture", func() {
		It("proves a PVC-backed rollback on the inherited arch before its first write, then replaces it on the retained claim", func() {
			// A rollback after a restart on a mixed-arch plane: the pinned
			// PVC-backed predecessor runs vdImage on amd64, and the rollback
			// targets the previously applied image. The only standing evidence
			// for that image is an unconstrained answer from an arm64 node.
			// Before any write, the step proves the target on the inherited
			// amd64 with one constrained probe: while that probe is pending,
			// nothing is latched, deleted, wiped or recorded. Once it answers,
			// the step replaces the member exactly once. The successor keeps
			// the pin and the claim templates, so it remounts the retained
			// claim on the same arch.
			const rollbackImage = "quay.io/openshift/origin-etcd@sha256:8888888888888888888888888888888888888888888888888888888888888888"
			bootstrap()
			target := mustTarget(q)
			args := effectiveconfig.Resolve(target).EtcdArgs()
			const predUID = types.UID("uid-pvc-pred")
			templates := []memberv1alpha1.MemberVolumeClaimTemplate{{Name: testDataClaimName, Spec: &corev1.PersistentVolumeClaimSpec{}}}
			pred := &memberv1alpha1.Member{
				ObjectMeta: metav1.ObjectMeta{Namespace: nsName(), Name: spareMember(), UID: predUID},
				Spec: memberv1alpha1.MemberSpec{
					QuorumName: vdQuorum, MemberName: spareMember(), Image: vdImage,
					InitialClusterState:   clusterStateExisting,
					VerifiedArchitectures: []string{memberv1alpha1.ArchAMD64},
					EffectiveConfig:       target,
					VolumeClaimTemplates:  templates,
					TLS:                   memberv1alpha1.MemberTLS{CASecretName: vdQuorum + "-ca", CertSecretName: spareMember() + "-tls"},
				},
			}
			// The predecessor's own bound data claim: its UID and the volume
			// it is bound to are what the step records as the retained
			// storage a rollback must find again (#15).
			claim := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: nsName(), Name: spareMember() + dataClaimSuffix, UID: "uid-pvc-claim",
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: memberv1alpha1.GroupVersion.String(), Kind: memberKind,
						Name: spareMember(), UID: predUID, Controller: new(true),
					}},
				},
				Spec:   corev1.PersistentVolumeClaimSpec{VolumeName: "pv-vd-spare"},
				Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
			}
			spare := newPlane(4, priorityClass("etcd-multicluster-member"), pred, claim)
			spare.canaryVersion = ""
			renderMemberPod(spare, pred, node(4), nil)
			_, err := r.dataplaneClient(ctx, plane(4))
			Expect(err).NotTo(HaveOccurred())
			r.flagChecks.record(planeFlagKey(plane(4), rollbackImage, args),
				flagEvidence{accepted: true, arch: "linux/" + memberv1alpha1.ArchARM64, planeID: r.planeIdentity(plane(4))})

			By("the pending constrained probe holds the step before its first write")
			err = r.replaceMemberForPatchJudged(ctx, q, spare, plane(4), spareMember(), rollbackImage, target, predUID)
			Expect(err).To(MatchError(errDestinationProbing))
			Expect(err.Error()).To(ContainSubstring("nothing was attached, written or wiped"))
			Expect(spare.actions).To(BeEmpty(), "no latch, no delete, no create")
			standing := liveMemberOn(spare, spareMember())
			Expect(standing.UID).To(Equal(predUID))
			Expect(standing.Spec.RetainData).To(BeFalse())
			var live etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
			_, recorded, perr := parseInPlaceIntent(&live)
			Expect(perr).NotTo(HaveOccurred())
			Expect(recorded).To(BeFalse(), "no intent is recorded for an unqualified step")
			probes := probePodsOn(spare, canaryTuningFlags)
			Expect(probes).To(HaveLen(1))
			Expect(probes[0].Spec.NodeSelector).To(HaveKeyWithValue(nodeArchLabel, memberv1alpha1.ArchAMD64))
			Expect(probes[0].Spec.Containers[0].Image).To(Equal(rollbackImage), "the target image is what is qualified")

			By("the constrained probe proves the inherited arch: the step replaces the member once")
			settleTuningProbe(spare, canaryTuningArchKey(rollbackImage, args, memberv1alpha1.ArchAMD64),
				versionOutputArch(canaryArchAMD64))
			Expect(r.replaceMemberForPatchJudged(ctx, q, spare, plane(4), spareMember(), rollbackImage, target, predUID)).To(Succeed())
			Expect(spare.actions).To(Equal([]string{actPatch, actDelete, actCreate}))
			Expect(spare.retained).To(Equal([]bool{true}), "the latch landed on the judged predecessor")
			successor := liveMemberOn(spare, spareMember())
			Expect(successor.UID).NotTo(Equal(predUID))
			Expect(successor.Annotations).To(HaveKeyWithValue(memberv1alpha1.AnnotationReplacedFrom, string(predUID)))
			Expect(successor.Spec.Image).To(Equal(rollbackImage))
			Expect(successor.Spec.VerifiedArchitectures).To(Equal([]string{memberv1alpha1.ArchAMD64}), "the successor inherits the pin")
			Expect(successor.Spec.VolumeClaimTemplates).To(Equal(templates), "the successor remounts the retained claim")
			Expect(successor.Spec.RetainData).To(BeFalse())
			var kept corev1.PersistentVolumeClaim
			Expect(spare.Get(ctx, client.ObjectKeyFromObject(claim), &kept)).To(Succeed(), "the retained claim is never deleted")
			Expect(probePodsOn(spare, canaryTuningFlags)).To(HaveLen(1), "one constrained probe settled the proof")

			By("the step record carries the predecessor's proven binding and the exact successor UID (B2)")
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
			step, recorded, serr := parseInPlaceStep(&live)
			Expect(serr).NotTo(HaveOccurred())
			Expect(recorded).To(BeTrue())
			Expect(step.SuccessorUID).To(Equal(string(successor.UID)))
			Expect(step.Binding).NotTo(BeNil(), "the forward step captured its proof before the first write")
			Expect(equality.Semantic.DeepEqual(*step.Binding, retainedBinding{
				QuorumUID: string(live.UID), PlaneID: r.planeIdentity(plane(4)),
				Node: node(4), Arch: memberv1alpha1.ArchAMD64, Pin: []string{memberv1alpha1.ArchAMD64},
				Image: vdImage, Config: target,
				ClaimName: spareMember() + dataClaimSuffix, ClaimUID: "uid-pvc-claim", VolumeName: "pv-vd-spare",
			})).To(BeTrue(), "the proof names what the predecessor ran and the storage it held — not the forward target: %+v", *step.Binding)
		})
	})

	// The same-plane replacement of an unpinned founder (#15 B3): founders
	// project without a pin (OD-5), so a predecessor's record is never a
	// tuned successor's pin, and a failed founder's status.image — which
	// outlives its pod — never credits its plane. Every tuned joiner here is
	// created only on its destination probe's own evidence, carries a
	// non-empty pin, and progresses to admission through the production
	// gates.
	Describe("the same-plane replacement of an unpinned founder (B3)", func() {
		// servingCertificate stands in for the issued serving certificate of
		// a member the spec projects outside the PKI phase: the projection
		// copies it onto the plane.
		servingCertificate := func(member string) {
			secret := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Namespace: q.Namespace, Name: member + "-tls"},
				Type:       corev1.SecretTypeTLS,
				Data:       map[string][]byte{corev1.TLSCertKey: []byte("cert"), corev1.TLSPrivateKeyKey: []byte("key")},
			}
			Expect(client.IgnoreAlreadyExists(k8sClient.Create(ctx, secret))).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, secret) })
		}
		// restartOperator is an operator restart: a reconciler with empty
		// probe caches, reading the quorum as the server holds it. The
		// successor's certificate issuance is stubbed (no cert-manager runs
		// for the successor here); everything else is the production path.
		restartOperator := func() {
			r = newReconciler()
			r.ensureSuccessorPKI = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
				[]memberPlacement, memberPlacement) (bool, error) {
				return true, nil
			}
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), q)).To(Succeed())
		}

		It("replaces a failed unpinned founder after a restart: probe, pinned projection and admission, no presence credit", func() {
			bootstrap()
			founderPlane := remote["eqo-"+plane(1)].(*planeClient)
			target := mustTarget(q)
			args := effectiveconfig.Resolve(target).EtcdArgs()

			By("founder 1 fails: its pod is gone, its status.image stays behind")
			founder := liveMemberOn(founderPlane, member(1))
			Expect(founder.Spec.VerifiedArchitectures).To(BeEmpty(), "precondition: founders project unpinned (OD-5)")
			founder.Status.Conditions = []metav1.Condition{{
				Type: updPodRunning, Status: metav1.ConditionFalse, Reason: "PodMissing", LastTransitionTime: metav1.Now(),
			}}
			founder.Status.PodUID = ""
			founder.Status.AppliedConfigHash = ""
			Expect(founderPlane.Update(ctx, &founder)).To(Succeed())
			Expect(founder.Status.Image).To(Equal(vdImage), "precondition: the stale status.image a presence credit used to read")
			founderSpec := founder.Spec.DeepCopy()

			By("an operator restart: no probe evidence survives, and the plane's binary has not answered yet")
			restartOperator()
			founderPlane.canaryVersion = ""
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			pred := placementOfMember(ps, member(1))
			Expect(pred).NotTo(BeNil())
			Expect(pred.Serving).To(BeFalse(), "precondition: the failed founder is not serving")
			successor, err := memberNameFor(vdQuorum, plane(1), []string{member(1)})
			Expect(err).NotTo(HaveOccurred())
			servingCertificate(successor)

			By("the same-plane destination is probed, never credited by the founder's presence")
			_, err = r.createSuccessor(ctx, q, plane(1), pred.Zone, *pred, ps)
			Expect(err).NotTo(HaveOccurred())
			Expect(membersOn(founderPlane)).To(HaveLen(1), "nothing is projected while the destination probe is pending")
			Expect(probePodsOn(founderPlane, canaryTuningFlags)).To(HaveLen(1), "the plane is probed for the successor's workload")

			By("the probe's own binary reports arm64: the successor is projected pinned to exactly that")
			settleTuningProbe(founderPlane, canaryTuningKey(vdImage, args), versionOutputArch("linux/"+memberv1alpha1.ArchARM64))
			_, err = r.createSuccessor(ctx, q, plane(1), pred.Zone, *pred, ps)
			Expect(err).NotTo(HaveOccurred())
			shell := liveMemberOn(founderPlane, successor)
			Expect(shell.Annotations).To(HaveKeyWithValue(successorOfAnnotation, member(1)))
			Expect(shell.Spec.VerifiedArchitectures).To(Equal([]string{memberv1alpha1.ArchARM64}),
				"a tuned joiner never carries an empty pin: it is exactly what the probe reported")
			Expect(shell.Spec.Image).To(Equal(vdImage))
			Expect(equality.Semantic.DeepEqual(shell.Spec.EffectiveConfig, target)).To(BeTrue())
			Expect(liveMemberOn(founderPlane, member(1)).Spec).To(Equal(*founderSpec),
				"the founder's immutable spec is never mutated")

			By("another restart before admission: the shell's own pin is re-proven by one constrained probe")
			restartOperator()
			renderMemberPod(founderPlane, &shell, "vn-successor", nil)
			succ := memberPlacement{Quorum: vdQuorum, Member: successor, DataPlane: plane(1), Zone: pred.Zone, SuccessorOf: member(1)}
			Expect(r.enforceableDestination(ctx, q, succ)).To(MatchError(errDestinationProbing))
			settleTuningProbe(founderPlane, canaryTuningArchKey(vdImage, args, memberv1alpha1.ArchARM64),
				versionOutputArch("linux/"+memberv1alpha1.ArchARM64))

			By("the bound, pinned render is admitted: the replacement can complete")
			Expect(r.enforceableDestination(ctx, q, succ)).To(Succeed())
			Expect(membersOn(founderPlane)).To(HaveLen(2), "the founder and its successor, nothing else")
		})

		It("never credits a pinned shell of an earlier workload revision, and deletes nothing", func() {
			// A shell this hub stamped for an EARLIER configuration revision
			// stands under the joiner's name with an immutable amd64 pin, while
			// the current revision's evidence is arm64. Its pin certifies the
			// workload it was stamped for, never the current one: no re-proof
			// of its pin, a refusal, and the shell is left as it stands.
			bootstrap()
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			spare.canaryVersion = ""
			_, err := r.dataplaneClient(ctx, plane(4))
			Expect(err).NotTo(HaveOccurred())
			target := mustTarget(q)
			r.flagChecks.record(planeFlagKey(plane(4), vdImage, effectiveconfig.Resolve(target).EtcdArgs()),
				flagEvidence{accepted: true, arch: "linux/" + memberv1alpha1.ArchARM64, planeID: r.planeIdentity(plane(4))})
			earlier := target.DeepCopy()
			earlier.BackendQuotaBytes = 4 << 30
			stale := &memberv1alpha1.Member{
				ObjectMeta: metav1.ObjectMeta{Namespace: nsName(), Name: spareMember(), UID: "uid-earlier-revision"},
				Spec: memberv1alpha1.MemberSpec{
					QuorumName: vdQuorum, MemberName: spareMember(), Image: vdImage,
					InitialClusterState:   clusterStateExisting,
					VerifiedArchitectures: []string{memberv1alpha1.ArchAMD64},
					EffectiveConfig:       earlier,
					Owner:                 r.ownerOf(ctx, q),
					TLS:                   memberv1alpha1.MemberTLS{CASecretName: vdQuorum + "-ca", CertSecretName: spareMember() + "-tls"},
				},
			}
			Expect(spare.Create(ctx, stale)).To(Succeed())
			renderMemberPod(spare, stale, node(4), nil)

			err = r.enforceableDestination(ctx, q, memberPlacement{Quorum: vdQuorum, Member: spareMember(), DataPlane: plane(4)})
			Expect(err).To(HaveOccurred())
			Expect(err).NotTo(MatchError(errDestinationProbing))
			Expect(err.Error()).To(ContainSubstring("does not carry the verified architectures"))
			Expect(probePodsOn(spare, canaryTuningFlags)).To(BeEmpty(), "an earlier revision's pin is not re-proven")
			Expect(membersOn(spare)).To(HaveLen(1))
			Expect(liveMemberOn(spare, spareMember()).UID).To(Equal(types.UID("uid-earlier-revision")), "the shell is never deleted or rewritten")
			Expect(spare.actions).To(Equal([]string{actCreate}), "no Member write beyond the fixture's own shell")
		})

		It("pins a zoned joiner to an architecture its own zone offers, never the first plane-wide answer (zone × arch)", func() {
			// A mixed plane: zone z1 offers amd64, zone z2 only arm64. The
			// first plane-wide probe happened to land in z1 and reported
			// amd64. A joiner constrained to z2 is proven by a probe
			// hard-constrained to z2 and pinned to what that probe reports;
			// a z1 joiner without its own zone's evidence is never created.
			bootstrap()
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			spare.canaryVersion = ""
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			target := mustTarget(q)
			args := effectiveconfig.Resolve(target).EtcdArgs()

			By("the first plane-wide probe answers amd64")
			v, err := r.verifyDestinationPlane(ctx, q, ps, plane(4), vdImage, target)
			Expect(err).NotTo(HaveOccurred())
			Expect(v).To(Equal(imageMeasuring))
			settleTuningProbe(spare, canaryTuningKey(vdImage, args), versionOutputArch(canaryArchAMD64))
			v, err = r.verifyDestinationPlane(ctx, q, ps, plane(4), vdImage, target)
			Expect(err).NotTo(HaveOccurred())
			Expect(v).To(Equal(imageVerified))

			const zoneArm = "z2"
			joiner := memberPlacement{Quorum: vdQuorum, Member: spareMember(), DataPlane: plane(4), Zone: zoneArm}
			Expect(r.verifiedArchitecturesFor(target, joiner, plane(4), vdImage)).To(BeEmpty(),
				"the plane-wide amd64 answer never pins a z2 joiner")

			By("the z2 joiner's destination is proven by a probe constrained to z2")
			Expect(r.gateDestination(ctx, q, ps, plane(4), zoneArm)).To(MatchError(errDestinationProbing))
			zoneKey := canaryTuningConstrainedKey(vdImage, args, probeConstraint{zone: zoneArm})
			var zoneProbe *corev1.Pod
			probes := probePodsOn(spare, canaryTuningFlags)
			for i := range probes {
				if probes[i].Annotations[canaryImageAnnotation] == zoneKey {
					zoneProbe = &probes[i]
				}
			}
			Expect(zoneProbe).NotTo(BeNil())
			Expect(zoneProbe.Spec.NodeSelector).To(Equal(map[string]string{nodeOSLabel: linuxOS, nodeZoneLabel: zoneArm}),
				"the probe can only land on a node of the joiner's zone")
			settleTuningProbe(spare, zoneKey, versionOutputArch("linux/"+memberv1alpha1.ArchARM64))
			Expect(r.gateDestination(ctx, q, ps, plane(4), zoneArm)).To(Succeed())
			Expect(r.verifiedArchitecturesFor(target, joiner, plane(4), vdImage)).To(Equal([]string{memberv1alpha1.ArchARM64}))

			By("the z2 joiner is projected pinned to arm64 in z2, and its bound render is admitted")
			servingCertificate(spareMember())
			Expect(r.enforceableDestination(ctx, q, joiner)).To(MatchError(errDestinationEnforcement))
			shell := liveMemberOn(spare, spareMember())
			Expect(shell.Spec.Zone).To(Equal(zoneArm))
			Expect(shell.Spec.VerifiedArchitectures).To(Equal([]string{memberv1alpha1.ArchARM64}))
			renderMemberPod(spare, &shell, node(4), nil)
			Expect(r.enforceableDestination(ctx, q, joiner)).To(Succeed())

			By("a z1 joiner without its own zone's evidence is never created, pinned or not")
			other := vdQuorum + "-" + plane(4) + memberSuffixB
			servingCertificate(other)
			z1 := memberPlacement{Quorum: vdQuorum, Member: other, DataPlane: plane(4), Zone: "z1"}
			err = r.projectMember(ctx, q, etcdclusterv1alpha1.DataplaneReference{Name: plane(4)}, z1, nil, clusterStateExisting, false, "")
			Expect(err).To(MatchError(errDestinationProbing))
			Expect(err.Error()).To(ContainSubstring("nothing was created"))
			var absent memberv1alpha1.Member
			Expect(apierrors.IsNotFound(spare.Get(ctx, client.ObjectKey{Namespace: nsName(), Name: other}, &absent))).To(BeTrue())
			err = r.enforceableDestination(ctx, q, z1)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("no proven architecture stands"))
		})
	})

	Describe("the propagated-field readback (old CRDs)", func() {
		forwardToUnconfirmedShell := func(spare *planeClient) {
			gapPlane(1)
			spare.canaryVersion = "" // the destination probe settles by hand below
			// A claim a previous same-named incarnation retained lives on the
			// plane (#42): owner references stripped, annotated. Nothing the
			// unconfirmed shell causes may adopt, wipe or remove it.
			retained := &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: nsName(), Name: spareMember() + "-data",
					Annotations: map[string]string{
						"etcd-multicluster.managed.openshift.io/retained-for": testPreviousIncarnationUID,
					},
				},
				Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
			}
			Expect(spare.Create(ctx, retained)).To(Succeed())
		}

		retainedClaimIntact := func(spare *planeClient) {
			var claim corev1.PersistentVolumeClaim
			Expect(spare.Get(ctx, client.ObjectKey{Namespace: nsName(), Name: spareMember() + "-data"},
				&claim)).To(Succeed(), "the retained claim is untouched by every refusal")
			Expect(claim.Annotations).To(HaveKeyWithValue(
				"etcd-multicluster.managed.openshift.io/retained-for", testPreviousIncarnationUID))
		}

		It("holds on an unconfirmed pin without deleting any shell, claim or data, then recovers on upgrade", func() {
			bootstrap()
			g := gapMembership()
			r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
				[]memberPlacement) (quorumProbe, error) {
				return g, nil
			}
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			forwardToUnconfirmedShell(spare)
			// The plane's Member API predates the field: every read comes
			// back without it, exactly as CRD pruning behaves.
			inner := spare.Client
			spare.Client = &strippingPlane{Client: inner}

			_, err := reconcileOnce() // the spare's certificate; ends at PKI
			Expect(err).NotTo(HaveOccurred())
			satisfyPKI()
			_, err = reconcileOnce() // the destination probe starts and holds the pass
			Expect(err).NotTo(HaveOccurred())
			settleTuningProbe(spare, canaryTuningKey(vdImage, effectiveconfig.Resolve(mustTarget(q)).EtcdArgs()),
				versionOutput(fixtureVersion))

			By("the probe settled, but the plane drops the pin the projection stamps: the shell is RETAINED, nothing removed, nothing admitted")
			_, err = reconcileOnce()
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("dropped or rewrote spec.verifiedArchitectures"))
			Expect(countEventsFor(recordedEventsFor(r), reasonDestinationContractUnsupported, plane(4))).To(BeNumerically(">=", 1))
			shells := membersOn(spare)
			Expect(shells).To(HaveLen(1),
				"the unconfirmed shell is RETAINED: the operator's retention sweep owns abandoned residue, and a delete here could wipe a claim a previous same-named incarnation retained")
			retainedClaimIntact(spare)
			Expect(g.removed).To(BeEmpty(), "zero voter removals while the destination cannot stand at the contract")
			Expect(g.fakeCluster.added).To(BeEmpty(), "zero learner admissions")

			By("still stripped: the next pass refuses on the member the plane shows without its pin — still deleting nothing")
			_, err = reconcileOnce()
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("does not carry the verified architectures"))
			Expect(membersOn(spare)).To(HaveLen(1), "the retained shell is left exactly where it stands")
			retainedClaimIntact(spare)
			Expect(g.removed).To(BeEmpty())
			Expect(g.fakeCluster.added).To(BeEmpty())

			By("the plane's member-operator is upgraded: the standing shell is confirmed, rendered and bound; the flow completes on it")
			spare.Client = inner
			shell := liveMemberOn(spare, spareMember())
			renderMemberPod(spare, &shell, node(4), nil)
			_, err = reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			Expect(g.removed).To(Equal([]uint64{1}), "the enforceable destination lets the retiree leave")
			settleShell(spare, spareMember(), 4)
			_, err = reconcileOnce() // the shell's certificate gains its node IP; ends at PKI
			Expect(err).NotTo(HaveOccurred())
			satisfyPKI()
			r.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
				return convergedProbe(), nil
			}
			res, err := reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			Expect(g.fakeCluster.added).To(Equal([]string{peerURL(4)}),
				"the learner is admitted once enforcement is proven on the standing member")
			Expect(res.RequeueAfter).To(Equal(requeueSteady), "the positive transition completes")
			retainedClaimIntact(spare)
		})

		It("never credits a same-name Member the readback did not create, and deletes nothing", func() {
			bootstrap()
			g := gapMembership()
			r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
				[]memberPlacement) (quorumProbe, error) {
				return g, nil
			}
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			forwardToUnconfirmedShell(spare)

			// The squatter: a different-UID Member under the same name,
			// carrying the CORRECT pin — a pin match alone must never be
			// credited when the identity is not the one the CREATE admitted.
			squatter := &memberv1alpha1.Member{
				ObjectMeta: metav1.ObjectMeta{Namespace: nsName(), Name: spareMember(), UID: types.UID("uid-squatter")},
				Spec: memberv1alpha1.MemberSpec{
					QuorumName: vdQuorum, MemberName: spareMember(), Image: vdImage,
					VerifiedArchitectures: []string{memberv1alpha1.ArchAMD64},
				},
			}
			spare.Client = &swappingPlane{Client: spare.Client, swapped: map[string]*memberv1alpha1.Member{
				spareMember(): squatter,
			}}

			_, err := reconcileOnce() // the spare's certificate; ends at PKI
			Expect(err).NotTo(HaveOccurred())
			satisfyPKI()
			_, err = reconcileOnce() // the destination probe starts and holds the pass
			Expect(err).NotTo(HaveOccurred())
			settleTuningProbe(spare, canaryTuningKey(vdImage, effectiveconfig.Resolve(mustTarget(q)).EtcdArgs()),
				versionOutput(fixtureVersion))

			By("the readback names another Member: the pin cannot be confirmed and NOTHING is deleted")
			_, err = reconcileOnce()
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("is not the member this pass created"),
				"the UID the CREATE admitted is the only identity the readback may credit")
			// The shell this pass created still stands, and the squatter the
			// readback named was never stored at all: neither incarnation
			// was removed, and the claim a previous incarnation retained is
			// untouched.
			shells := membersOn(spare)
			Expect(shells).To(HaveLen(1))
			Expect(shells[0].Spec.VerifiedArchitectures).To(Equal([]string{memberv1alpha1.ArchAMD64}))
			retainedClaimIntact(spare)
			Expect(g.removed).To(BeEmpty(), "zero voter removals on ambiguous ownership")
			Expect(g.fakeCluster.added).To(BeEmpty(), "zero learner admissions on ambiguous ownership")

			By("the supported recovery: the next pass reads the standing member itself and proceeds")
			spare.Client = spare.Client.(*swappingPlane).Client
			shell := liveMemberOn(spare, spareMember())
			renderMemberPod(spare, &shell, node(4), nil)
			_, err = reconcileOnce()
			Expect(err).NotTo(HaveOccurred())
			Expect(g.removed).To(Equal([]uint64{1}), "the confirmed member recovers the flow")
			retainedClaimIntact(spare)
		})
	})

	Describe("real release output through the destination gate (B1)", func() {
		It("qualifies and pins the architecture the real binary printed, on the flag probe and the version canary alike", func() {
			bootstrap()
			target := mustTarget(q)
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			args := effectiveconfig.Resolve(target).EtcdArgs()

			By("the tuning-flag probe: each plane's pod settles with a verbatim release capture")
			for i, tc := range []struct{ capture, arch string }{
				{"4.20.46.amd64.version", memberv1alpha1.ArchAMD64},
				{"5.0.6.arm64.version", memberv1alpha1.ArchARM64},
			} {
				pc := newPlane(4+i, priorityClass("etcd-multicluster-member"))
				pc.canaryOutput = releaseCapture(tc.capture)
				v, err := r.verifyDestinationPlane(ctx, q, ps, plane(4+i), vdImage, target)
				Expect(err).NotTo(HaveOccurred(), "the %s capture qualifies its plane", tc.capture)
				Expect(v).To(Equal(imageVerified))
				probes := probePodsOn(pc, canaryTuningFlags)
				Expect(probes).To(HaveLen(1))
				Expect(probes[0].Status.ContainerStatuses[0].State.Terminated.Message).To(Equal(releaseCapture(tc.capture)),
					"the gate read the capture from the pod, byte for byte")
				ev, known := r.flagChecks.lookupOn(planeFlagKey(plane(4+i), vdImage, args), r.planeIdentity(plane(4+i)))
				Expect(known).To(BeTrue())
				Expect(ev.arch).To(Equal("linux/" + tc.arch))
				Expect(r.verifiedArchitecturesFor(target, memberPlacement{}, plane(4+i), vdImage)).To(Equal([]string{tc.arch}),
					"the pin is exactly the architecture the binary reported")
			}

			By("the version canary of a legacy destination records the same platform from its capture")
			for i, tc := range []struct{ capture, arch string }{
				{"4.22.27.amd64.version", memberv1alpha1.ArchAMD64},
				{"5.0.4.arm64.version", memberv1alpha1.ArchARM64},
			} {
				pc := newPlane(6+i, priorityClass("etcd-multicluster-member"))
				pc.canaryOutput = releaseCapture(tc.capture)
				v, err := r.verifyDestinationPlane(ctx, q, ps, plane(6+i), vdImage, nil)
				Expect(err).NotTo(HaveOccurred())
				Expect(v).To(Equal(imageMeasuring), "the version canary is created and read on the next pass")
				v, err = r.verifyDestinationPlane(ctx, q, ps, plane(6+i), vdImage, nil)
				Expect(err).NotTo(HaveOccurred(), "the %s capture measures 3.6.16, the quorum's measured version", tc.capture)
				Expect(v).To(Equal(imageVerified))
				ev, known := r.flagChecks.lookupOn(planeFlagKey(plane(6+i), vdImage, nil), r.planeIdentity(plane(6+i)))
				Expect(known).To(BeTrue())
				Expect(ev.arch).To(Equal("linux/" + tc.arch))
			}

			By("a capture in the invented pre-fix format qualifies nothing")
			pc := newPlane(8, priorityClass("etcd-multicluster-member"))
			pc.canaryOutput = strings.Replace(releaseCapture(defaultCapture), "Go OS/Arch: ", "OS/Arch: ", 1)
			v, err := r.verifyDestinationPlane(ctx, q, ps, plane(8), vdImage, target)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("not qualified to advertise"))
			Expect(v).To(Equal(imageRefused))
			Expect(r.verifiedArchitecturesFor(target, memberPlacement{}, plane(8), vdImage)).To(BeEmpty())
		})
	})

	Describe("probe-evidence caching", func() {
		It("reuses acceptance only for the identical image and flags, and re-probes a stale architecture", func() {
			bootstrap()
			spare := newPlane(4)
			spare.canaryVersion = ""
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			target := mustTarget(q)
			key := canaryTuningKey(vdImage, effectiveconfig.Resolve(target).EtcdArgs())

			By("a fresh probe is pending until the plane's binary answers")
			v, err := r.verifyDestinationPlane(ctx, q, ps, plane(4), vdImage, target)
			Expect(err).NotTo(HaveOccurred())
			Expect(v).To(Equal(imageMeasuring))

			By("the probe answered on amd64: verified, and the acceptance is reused without a new probe")
			settleTuningProbe(spare, key, versionOutput(fixtureVersion))
			v, err = r.verifyDestinationPlane(ctx, q, ps, plane(4), vdImage, target)
			Expect(err).NotTo(HaveOccurred())
			Expect(v).To(Equal(imageVerified))
			Expect(probePodsOn(spare, canaryTuningFlags)).To(HaveLen(1))
			v, err = r.verifyDestinationPlane(ctx, q, ps, plane(4), vdImage, target)
			Expect(err).NotTo(HaveOccurred())
			Expect(v).To(Equal(imageVerified))
			Expect(probePodsOn(spare, canaryTuningFlags)).To(HaveLen(1),
				"the identical image and flags reuse the cached acceptance, not a fresh probe")

			By("different flags probe again: the cache keys on the resolved args")
			other := target.DeepCopy()
			other.BackendQuotaBytes = 4 << 30
			otherKey := canaryTuningKey(vdImage, effectiveconfig.Resolve(other).EtcdArgs())
			v, err = r.verifyDestinationPlane(ctx, q, ps, plane(4), vdImage, other)
			Expect(err).NotTo(HaveOccurred())
			Expect(v).To(Equal(imageMeasuring))
			Expect(probePodsOn(spare, canaryTuningFlags)).To(HaveLen(2), "a distinct args key is a cache miss")

			By("the plane's latest probe reported arm64: the amd64 acceptance is stale, never positively reused")
			settleTuningProbe(spare, otherKey, versionOutputArch("linux/arm64"))
			v, err = r.verifyDestinationPlane(ctx, q, ps, plane(4), vdImage, other)
			Expect(err).NotTo(HaveOccurred())
			Expect(v).To(Equal(imageVerified))
			r2 := newReconciler() // the events of the stale discard land on a fresh recorder
			r2.flagChecks = r.flagChecks
			r2.measurements = r.measurements
			v, err = r2.verifyDestinationPlane(ctx, q, ps, plane(4), vdImage, target)
			Expect(err).NotTo(HaveOccurred())
			Expect(v).To(Equal(imageMeasuring),
				"the stale acceptance is discarded and the plane probed again")
			Expect(countEventsFor(recordedEventsFor(r2), reasonDestinationStaleArch, plane(4))).To(Equal(1))
		})
	})

	// A restored founder's growth (#6, #15). A quorum created from a
	// snapshot places ONE founder, which restores the snapshot and comes up
	// healthy with a leader; SnapshotRestored flips True and the quorum grows
	// to spec.members through the membership engine's learner joins. Those
	// joins run behind the destination enforcement gate, which acts on an
	// APPLIED quorum only — and a fresh quorum's applied state is earned by
	// the update phase's fresh-bootstrap path, which a pass reaches only
	// after the membership phase. A real KIND restore stalled exactly there:
	// the pass that completed the restore returned before the update phase,
	// the next pass admitted a joiner, and every pass after it had the gate
	// refuse that joiner ("the destination enforcement gate does not project
	// founding shells") ahead of the only phase that could earn the state.
	//
	// The specs drive whole Reconcile passes over a tuned (Baseline) restore
	// quorum on two planes — the founder's and one spare — with the planes'
	// probe canaries settling the way a kubelet would (planeClient) and
	// cert-manager's leaves issued between passes (satisfyPKI). Every pass is
	// driven explicitly and the bound is a pass count, never a timeout.
	Describe("a restored founder's growth to spec.members (#6, #15)", func() {
		const (
			rgSnapshot   = "s3://" + testBackupBucket + "/restore-growth/1712345678.db"
			rgPresigned  = "https://s3.example/restore-growth/1712345678.db?X-Amz-Signature=fixture"
			rgFounderPod = "vd-pod-uid-dp1"
			rgClass      = "etcd-multicluster-member"
			// rgStall is the refusal the KIND run logged on every pass.
			rgStall = "the destination enforcement gate does not project founding shells"
		)
		// joiner is the member the selector mints on the spare plane 2.
		joiner := func() string { return vdQuorum + "-" + plane(2) + memberSuffixA }

		var (
			founderPlane *planeClient
			sparePlane   *planeClient
			membership   *gateProbe
		)

		// rgSeed shapes the durable state the specs start from.
		type rgSeed struct {
			// restored: the restore-completing pass already ran
			// (SnapshotRestored=True); otherwise the restore is pending and
			// the founder has just come up restored and healthy.
			restored bool
			// target overrides status.placement.target (nil: the founder alone).
			target []etcdclusterv1alpha1.PlacementMember
			// founder bends the founder's Member before it is stored.
			founder func(*memberv1alpha1.Member)
			// status bends the persisted status before it is stored.
			status func(*etcdclusterv1alpha1.EtcdClusterStatus)
			// ordinary seeds an ordinary bootstrap instead of a restore: no
			// spec.restore, no SnapshotRestored condition, and a founder
			// that carries no restore (#15 siblings of the restore stall).
			ordinary bool
			// founders seeds that many founders on planes 1..founders (0: one),
			// each bootstrapped with the whole founding set's list, the spare
			// on the plane after them; placement and raft name them all.
			founders int
		}

		// seed persists a restore quorum created from nothing (the Baseline
		// adoption stamp and the founder pin both landed before the founder
		// was first projected), its founder on plane 1 — restored, ready,
		// proving the configuration it runs — and a Ready spare plane 2 that
		// carries the target priority class and hosts nothing. The founder's
		// one-member raft answers both the membership listing and the health
		// probe. It returns the quorum's canonical effective target. With
		// ordinary, the same founder stands for an ordinary bootstrap.
		seed := func(s rgSeed) *memberv1alpha1.MemberEffectiveConfig {
			ensureCertManagerAPI()
			// The same cross-spec purge bootstrap performs: envtest runs no
			// garbage collector.
			for _, name := range []string{member(1), member(2), member(3), joiner(), q.Name + "-client", q.Name + "-ca-tls"} {
				Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, &certmanagerv1.Certificate{
					ObjectMeta: metav1.ObjectMeta{Namespace: q.Namespace, Name: name},
				}))).To(Succeed())
				Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, &corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Namespace: q.Namespace, Name: name + "-tls"},
				}))).To(Succeed())
			}
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Namespace: q.Namespace, Name: q.Name + "-ca-tls"},
			}))).To(Succeed())

			if !s.ordinary {
				q.Spec.Restore = etcdclusterv1alpha1.RestoreSpec{
					URL: rgSnapshot, S3: etcdclusterv1alpha1.RestoreS3Options{Region: testBackupRegion},
				}
			}
			q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionBaseline
			target := mustTarget(q)
			q.Status.BootstrapTarget = etcdclusterv1alpha1.BootstrapTarget{Image: vdImage, Config: tuning.AppliedOf(target)}
			founders := max(s.founders, 1)
			var founding []etcdclusterv1alpha1.PlacementMember
			for i := 1; i <= founders; i++ {
				founding = append(founding, etcdclusterv1alpha1.PlacementMember{Name: plane(i), Member: member(i)})
			}
			q.Status.Placement.Current = founding
			q.Status.Placement.Target = append([]etcdclusterv1alpha1.PlacementMember{}, founding...)
			if s.target != nil {
				q.Status.Placement.Target = s.target
			}
			restore := metav1.Condition{
				Type: etcdclusterv1alpha1.ConditionSnapshotRestored, Status: metav1.ConditionFalse, Reason: "Restoring",
				Message:            "Restoring the quorum from " + rgSnapshot + " onto its founding member",
				ObservedGeneration: 1, LastTransitionTime: metav1.Now(),
			}
			if s.restored {
				restore.Status, restore.Reason = metav1.ConditionTrue, reasonRestored
				restore.Message = "Restored the quorum from " + rgSnapshot + " onto member " + member(1)
			}
			q.Status.Conditions = []metav1.Condition{restore}
			if s.ordinary {
				q.Status.Conditions = nil
			}
			if s.status != nil {
				s.status(&q.Status)
			}
			st := q.Status.DeepCopy()
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { remove(ctx, q) })
			q.Status = *st
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())

			founder := liveMember(1, target)
			founder.Spec.InitialClusterState = clusterStateNew
			if !s.ordinary {
				founder.Spec.Restore = memberv1alpha1.MemberRestore{SecretName: restoreSecretName}
			}
			founder.Status.PodName = member(1)
			founder.Status.PodUID = rgFounderPod
			if s.founder != nil {
				s.founder(founder)
			}
			var list []memberv1alpha1.MemberPeer
			if founders > 1 {
				for i := 1; i <= founders; i++ {
					list = append(list, memberv1alpha1.MemberPeer{Name: member(i), PeerURL: peerURL(i)})
				}
				founder.Spec.InitialCluster = list
			}
			founderPlane = newPlane(1, founder, priorityClass(rgClass))
			for i := 2; i <= founders; i++ {
				peer := liveMember(i, target)
				peer.Spec.InitialClusterState = clusterStateNew
				peer.Spec.InitialCluster = list
				peer.Status.PodName = member(i)
				peer.Status.PodUID = fmt.Sprintf("vd-pod-uid-dp%d", i)
				newPlane(i, peer, priorityClass(rgClass))
			}
			sparePlane = newPlane(founders+1, priorityClass(rgClass))

			membership = &gateProbe{fakeCluster: &fakeCluster{nextLearnr: 9}, statuses: map[string]*clientv3.StatusResponse{}}
			for i := 1; i <= founders; i++ {
				v := voter(uint64(i), member(i), peerURL(i))
				v.ClientURLs = []string{clientEp(i)}
				membership.members = append(membership.members, v)
				membership.statuses[clientEp(i)] = voterStatus(uint64(i), 1)
			}
			r.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
				return membership, nil
			}
			r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
				[]memberPlacement) (quorumProbe, error) {
				return membership, nil
			}
			// The presigner is faked: no AWS call is made from a spec.
			r.resolveRestoreURL = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (string, error) {
				return rgPresigned, nil
			}
			return target
		}

		// rgPass is what one outer pass returned and left persisted.
		type rgPass struct {
			err     error
			applied string
			planes  []string
		}

		// drive runs up to limit outer Reconcile passes, issuing cert-manager's
		// leaves after each, and stops early once done reports true.
		drive := func(limit int, done func() bool) []rgPass {
			var out []rgPass
			for range limit {
				_, err := reconcileOnce()
				var live etcdclusterv1alpha1.EtcdCluster
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
				planes := make([]string, 0, len(live.Status.Placement.Target))
				for _, pm := range live.Status.Placement.Target {
					planes = append(planes, pm.Name)
				}
				out = append(out, rgPass{err: err, applied: live.Status.AppliedImage, planes: planes})
				satisfyPKI()
				if done != nil && done() {
					break
				}
			}
			return out
		}

		passErrors := func(passes []rgPass) []string {
			var out []string
			for i, p := range passes {
				if p.err != nil {
					out = append(out, fmt.Sprintf("pass %d: %v", i+1, p.err))
				}
			}
			return out
		}

		liveQuorum := func() *etcdclusterv1alpha1.EtcdCluster {
			var live etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
			return &live
		}

		shellOnSpare := func() *memberv1alpha1.Member {
			var m memberv1alpha1.Member
			err := sparePlane.Get(ctx, client.ObjectKey{Namespace: nsName(), Name: joiner()}, &m)
			if apierrors.IsNotFound(err) {
				return nil
			}
			Expect(err).NotTo(HaveOccurred())
			return &m
		}

		// expectEarnedBeforeGrowth: no pass ever published a target beyond
		// the founder while the applied state was unearned.
		expectEarnedBeforeGrowth := func(passes []rgPass) {
			for i, p := range passes {
				if len(p.planes) > 1 {
					Expect(p.applied).To(Equal(vdImage),
						"pass %d published target %v while the founder's applied state was unearned", i+1, p.planes)
				}
			}
		}

		// expectAdmittedBehindTheGate: the joiner's destination was probed for
		// the exact workload, its shell is pinned to what the probe reported,
		// and no learner reached raft before the gate observes its render.
		expectAdmittedBehindTheGate := func(target *memberv1alpha1.MemberEffectiveConfig, passes []rgPass) {
			shell := shellOnSpare()
			Expect(shell).NotTo(BeNil(),
				"RESTORE_GROWTH_STALL: no joiner shell on %s after %d passes (errors: %v)", plane(2), len(passes), passErrors(passes))
			Expect(shell.Spec.VerifiedArchitectures).To(Equal([]string{memberv1alpha1.ArchAMD64}),
				"the shell carries exactly the architecture its destination probe reported")
			Expect(shell.Spec.InitialClusterState).To(Equal(clusterStateExisting))
			Expect(shell.Spec.Image).To(Equal(vdImage))
			Expect(equality.Semantic.DeepEqual(shell.Spec.EffectiveConfig, target)).To(BeTrue())
			Expect(shell.Spec.Restore).To(BeZero(), "a joiner replicates over raft; it never restores the snapshot")
			key := canaryTuningKey(vdImage, effectiveconfig.Resolve(target).EtcdArgs())
			probed := false
			probes := probePodsOn(sparePlane, canaryTuningFlags)
			for i := range probes {
				probed = probed || probes[i].Annotations[canaryImageAnnotation] == key
			}
			Expect(probed).To(BeTrue(), "the destination was probed for the image and args the joiner runs")
			Expect(membership.added).To(BeEmpty(),
				"no learner is registered before the destination proves the joiner's constraint enforceable")
			Expect(membership.members).To(HaveLen(1), "raft still holds the founder alone")
			sc := conditionOf(conditionScaling)
			Expect(sc).NotTo(BeNil())
			Expect(sc.Status).To(Equal(metav1.ConditionTrue))
			Expect(sc.Reason).To(Equal("AwaitingDestinationEnforcement"))
		}

		It("completes the restore, earns the founder's applied state, then admits the first joiner behind the destination gate", func() {
			target := seed(rgSeed{})

			passes := drive(8, func() bool { return shellOnSpare() != nil })

			Expect(passErrors(passes)).To(BeEmpty(),
				"RESTORE_GROWTH_STALL: a pass failed — the membership phase refused the restored quorum's joiner ahead of the phase that earns the applied state")
			live := liveQuorum()
			restored := meta.FindStatusCondition(live.Status.Conditions, etcdclusterv1alpha1.ConditionSnapshotRestored)
			Expect(restored).NotTo(BeNil())
			Expect(restored.Status).To(Equal(metav1.ConditionTrue), "the restore completed")

			By("the founder earned the applied state from what it proves running, before any plane was admitted")
			Expect(live.Status.AppliedImage).To(Equal(vdImage))
			Expect(tuning.Equal(live.Status.Tuning.AppliedConfig, tuning.AppliedOf(target))).To(BeTrue())
			Expect(live.Status.BootstrapTarget.Pinned()).To(BeFalse(), "earning releases the founder pin")
			expectEarnedBeforeGrowth(passes)

			By("the joiner is admitted through the ordinary gates")
			expectAdmittedBehindTheGate(target, passes)

			By("the founder keeps the restore it was born with; the short-lived Secret left its plane")
			f := liveMemberOn(founderPlane, member(1))
			Expect(f.Spec.Restore).To(Equal(memberv1alpha1.MemberRestore{SecretName: restoreSecretName}))
			Expect(f.Spec.Image).To(Equal(vdImage))
			Expect(equality.Semantic.DeepEqual(f.Spec.EffectiveConfig, target)).To(BeTrue())
			var secret corev1.Secret
			Expect(apierrors.IsNotFound(founderPlane.Get(ctx,
				client.ObjectKey{Namespace: nsName(), Name: restoreSecretName}, &secret))).To(BeTrue())
		})

		It("recovers the state an earlier operator stranded: the unrealized admission is withdrawn, the founder earns, then growth resumes", func() {
			// The durable evidence the stalled run left: the restore done, no
			// applied state, the joiner admitted into target but never
			// projected (the gate refused before any shell), and the refusal
			// standing on Scaling.
			stranded := fmt.Sprintf("member %s is absent on Dataplane %s while the quorum has not earned its applied state: %s",
				joiner(), plane(2), rgStall)
			target := seed(rgSeed{
				restored: true,
				target: []etcdclusterv1alpha1.PlacementMember{
					{Name: plane(1), Member: member(1)},
					{Name: plane(2), Member: joiner()},
				},
				status: func(st *etcdclusterv1alpha1.EtcdClusterStatus) {
					st.Conditions = append(st.Conditions, metav1.Condition{
						Type: conditionScaling, Status: metav1.ConditionFalse, Reason: "MembershipError",
						Message: stranded, ObservedGeneration: 1, LastTransitionTime: metav1.Now(),
					})
				},
			})
			Expect(membersOn(sparePlane)).To(BeEmpty(), "premise: the stranded admission never reached its plane")

			passes := drive(8, func() bool { return shellOnSpare() != nil })

			Expect(passErrors(passes)).To(BeEmpty(),
				"RESTORE_GROWTH_STALL: the stranded restore quorum still fails its passes")
			Expect(passes[0].planes).To(Equal([]string{plane(1)}),
				"the first pass withdraws the admission an unearned founder cannot take")
			expectEarnedBeforeGrowth(passes)
			Expect(liveQuorum().Status.AppliedImage).To(Equal(vdImage))
			expectAdmittedBehindTheGate(target, passes)
		})

		It("holds the restored quorum at its founder while the founder does not prove the configuration it runs", func() {
			target := seed(rgSeed{restored: true, founder: func(m *memberv1alpha1.Member) {
				// An older member operator, or a pod not running the current
				// render: no appliedConfigHash proof.
				m.Status.AppliedConfigHash = ""
			}})

			passes := drive(6, nil)

			Expect(passErrors(passes)).To(BeEmpty())
			for i, p := range passes {
				Expect(p.planes).To(Equal([]string{plane(1)}),
					"pass %d: no plane is admitted while the founder's applied state is unearned", i+1)
				Expect(p.applied).To(BeEmpty(), "pass %d: the applied state is never claimed without the founder's proof", i+1)
			}
			live := liveQuorum()
			Expect(live.Status.BootstrapTarget.Pinned()).To(BeTrue(), "the founder pin stands until the bootstrap is earned")
			up := meta.FindStatusCondition(live.Status.Conditions, conditionUpdating)
			Expect(up).NotTo(BeNil())
			Expect(up.Status).To(Equal(metav1.ConditionFalse))
			Expect(up.Reason).To(Equal(reasonAppliedUnproven))
			Expect(membersOn(sparePlane)).To(BeEmpty(), "no shell is projected for growth that is not due")
			Expect(probePodsOn(sparePlane, canaryTuningFlags)).To(BeEmpty(), "no destination is probed for growth that is not due")
			Expect(membership.added).To(BeEmpty())

			By("the destination gate itself still refuses to found a shell on the unearned quorum")
			_, err := r.dataplaneClient(ctx, plane(2))
			Expect(err).NotTo(HaveOccurred())
			r.flagChecks.record(planeFlagKey(plane(2), vdImage, effectiveconfig.Resolve(target).EtcdArgs()),
				flagEvidence{accepted: true, arch: canaryArchAMD64, planeID: r.planeIdentity(plane(2))})
			err = r.enforceableDestination(ctx, live, memberPlacement{Quorum: vdQuorum, Member: joiner(), DataPlane: plane(2)})
			Expect(err).To(HaveOccurred())
			Expect(err).NotTo(MatchError(errDestinationEnforcement))
			Expect(err.Error()).To(ContainSubstring(rgStall))
			Expect(membersOn(sparePlane)).To(BeEmpty(), "the gate projects nothing onto an unapplied quorum")
		})

		It("neither earns nor grows on a restored founder without a serving majority", func() {
			seed(rgSeed{restored: true})
			// The founder answers no listing and no status: there is no
			// serving majority to earn from or to grow.
			membership.listErr = fmt.Errorf("context deadline exceeded: no serving majority answered")
			delete(membership.statuses, clientEp(1))

			passes := drive(4, nil)

			for i, p := range passes {
				if p.err != nil {
					Expect(p.err.Error()).NotTo(ContainSubstring(rgStall), "pass %d", i+1)
				}
				Expect(p.planes).To(Equal([]string{plane(1)}), "pass %d: no plane is admitted without a serving majority", i+1)
				Expect(p.applied).To(BeEmpty(), "pass %d: nothing is earned without a serving majority", i+1)
			}
			hc := conditionOf(conditionQuorumHealthy)
			Expect(hc).NotTo(BeNil(), "the health phase reported the outage")
			Expect(hc.Status).To(Equal(metav1.ConditionFalse))
			Expect(membersOn(sparePlane)).To(BeEmpty())
			Expect(probePodsOn(sparePlane, canaryTuningFlags)).To(BeEmpty())
			Expect(membership.added).To(BeEmpty())
		})

		Describe("an ordinary founder before its bootstrap is earned (#15 siblings)", func() {
			// recordScaling routes the reconciler's management client through
			// the recording boundary (wsMgmt): every EtcdCluster status write
			// is logged with the Scaling condition it carried.
			recordScaling := func() *retireeLog {
				log := &retireeLog{}
				r.Client = &wsMgmt{Client: k8sClient, log: log}
				return log
			}
			// scalingValues are the distinct consecutive Scaling values the
			// logged status writes carried, an absent condition skipped.
			scalingValues := func(log *retireeLog) []string {
				var out []string
				for _, e := range log.all() {
					v, ok := strings.CutPrefix(e, "status-write|scaling=")
					if !ok || v == condAbsent {
						continue
					}
					if len(out) == 0 || out[len(out)-1] != v {
						out = append(out, v)
					}
				}
				return out
			}

			It("holds a raised quorum's growth as one visible hold while the founder has not earned its applied state, then grows once it does", func() {
				// Sibling (a): a tuned quorum founded at one member whose founder
				// runs but does not prove the configuration it runs (an older
				// member operator, a pod not running the current render), then
				// raised to three members.
				q.Spec.Members = 1
				target := seed(rgSeed{ordinary: true, founder: func(m *memberv1alpha1.Member) {
					m.Status.AppliedConfigHash = ""
				}})
				raised := liveQuorum()
				raised.Spec.Members = 3
				Expect(k8sClient.Update(ctx, raised)).To(Succeed())
				log := recordScaling()

				passes := drive(5, nil)

				Expect(passErrors(passes)).To(BeEmpty(),
					"UNEARNED_GROWTH_HOT_LOOP: a pass failed — the membership phase refused a joiner ahead of the phase that earns the applied state")
				for i, p := range passes {
					Expect(p.planes).To(Equal([]string{plane(1)}),
						"pass %d: no growth plane is admitted while the founder's applied state is unearned", i+1)
					Expect(p.applied).To(BeEmpty(), "pass %d: the applied state is never claimed without the founder's proof", i+1)
				}
				sc := conditionOf(conditionScaling)
				Expect(sc).NotTo(BeNil(), "the hold is visible")
				Expect(sc.Status).To(Equal(metav1.ConditionTrue), "the hold reads as a membership change in flight")
				Expect(sc.Reason).To(Equal(reasonAwaitingEarnedBootstrap))
				Expect(sc.Message).To(ContainSubstring("converges on 3 members"))
				Expect(scalingValues(log)).To(Equal([]string{wsCondition(sc)}),
					"the hold is written once and never oscillates; log:\n%s", log.dump())
				up := conditionOf(conditionUpdating)
				Expect(up).NotTo(BeNil(), "the held passes reach the update phase")
				Expect(up.Status).To(Equal(metav1.ConditionFalse))
				Expect(up.Reason).To(Equal(reasonAppliedUnproven), "the update phase names what the earning waits for")
				Expect(membersOn(sparePlane)).To(BeEmpty(), "no shell is projected for growth that is not due")
				Expect(probePodsOn(sparePlane, canaryTuningFlags)).To(BeEmpty(), "no destination is probed for growth that is not due")
				Expect(membership.added).To(BeEmpty())
				Expect(membership.members).To(HaveLen(1))

				By("the founder proves the configuration it runs: the bootstrap is earned, then the first joiner is admitted behind the destination gate")
				f := liveMemberOn(founderPlane, member(1))
				f.Status.AppliedConfigHash = effectiveconfig.Resolve(target).Identity()
				Expect(founderPlane.Update(ctx, &f)).To(Succeed())

				passes = drive(8, func() bool { return shellOnSpare() != nil })

				Expect(passErrors(passes)).To(BeEmpty(),
					"UNEARNED_GROWTH_HOT_LOOP: a pass failed after the founder earned its applied state")
				Expect(liveQuorum().Status.AppliedImage).To(Equal(vdImage))
				expectEarnedBeforeGrowth(passes)
				expectAdmittedBehindTheGate(target, passes)
			})

			It("holds a gapped founder's replacement visibly before the earned bootstrap — and the hold never resolves (documented deadlock)", func() {
				// Sibling (b): a one-member tuned quorum whose founder's plane goes
				// not-Ready before the bootstrap is earned; the founder itself still
				// answers and proves what it runs. A gap's replacement is not
				// growth, so the selector admits one onto the spare. The membership
				// phase holds it (no hot loop, a named condition), and the
				// projection can project the replacement's shell but never adopt
				// it: the pass never reaches the update phase, whose earning needs
				// every settled placement — the replacement included — to be a
				// readable, serving member. So the applied state is never earned
				// and the replacement never joins while the plane stays gapped.
				// This spec records that deadlock as it stands; it is reported,
				// not fixed.
				q.Spec.Members = 1
				seed(rgSeed{ordinary: true})
				sparePlane.canaryVersion = "" // the destination probe settles only when the spec says so
				gapPlane(1)
				log := recordScaling()

				passes := drive(4, nil)

				By("the replacement is admitted and held visibly: no refusal loop, nothing removed, nothing added")
				for i, p := range passes {
					if p.err != nil {
						Expect(p.err.Error()).NotTo(ContainSubstring(rgStall),
							"UNEARNED_REPLACEMENT_HOT_LOOP: pass %d failed on the unapplied refusal", i+1)
					}
					Expect(p.applied).To(BeEmpty(), "pass %d", i+1)
				}
				Expect(passes[len(passes)-1].planes).To(Equal([]string{plane(2)}),
					"premise: the selector admitted the replacement for the gapped founder")
				sc := conditionOf(conditionScaling)
				Expect(sc).NotTo(BeNil())
				Expect(sc.Status).To(Equal(metav1.ConditionTrue))
				Expect(sc.Reason).To(Equal(reasonAwaitingEarnedBootstrap), "the hold is named: %s", wsCondition(sc))
				Expect(scalingValues(log)).To(Equal([]string{wsCondition(sc)}),
					"the hold is written once and never oscillates; log:\n%s", log.dump())
				Expect(membership.added).To(BeEmpty(), "no learner is registered")
				Expect(membership.members).To(HaveLen(1), "raft holds the founder alone: it is never removed")
				Expect(membersOn(sparePlane)).To(BeEmpty(), "no shell lands while the destination probe is pending")
				Expect(probePodsOn(sparePlane, canaryTuningFlags)).To(HaveLen(1),
					"the projection probed the replacement's destination itself")

				By("the destination proves itself: still nothing joins, nothing leaves, nothing is earned")
				settleTuningProbe(sparePlane, canaryTuningKey(vdImage, effectiveconfig.Resolve(mustTarget(q)).EtcdArgs()),
					versionOutput(fixtureVersion))
				passes = drive(4, nil)

				for i, p := range passes {
					if p.err != nil {
						Expect(p.err.Error()).NotTo(ContainSubstring(rgStall),
							"UNEARNED_REPLACEMENT_HOT_LOOP: pass %d failed on the unapplied refusal", i+1)
					}
				}
				if shell := shellOnSpare(); shell != nil {
					// Whatever the projection landed is a pinned joiner, never a
					// founding shell.
					Expect(shell.Spec.InitialClusterState).To(Equal(clusterStateExisting))
					Expect(shell.Spec.VerifiedArchitectures).To(Equal([]string{memberv1alpha1.ArchAMD64}))
				}
				By("DEADLOCK (documented, not fixed): the applied state is never earned and the replacement never joins")
				live := liveQuorum()
				Expect(live.Status.AppliedImage).To(BeEmpty())
				Expect(passes[len(passes)-1].planes).To(Equal([]string{plane(2)}), "the replacement stays admitted")
				Expect(membership.added).To(BeEmpty())
				Expect(membership.members).To(HaveLen(1), "the founder still votes alone")
				sc = conditionOf(conditionScaling)
				Expect(sc).NotTo(BeNil())
				Expect(sc.Reason).To(Equal(reasonAwaitingEarnedBootstrap), "the hold still stands: %s", wsCondition(sc))
				Expect(scalingValues(log)).To(Equal([]string{wsCondition(sc)}), "still written once; log:\n%s", log.dump())
			})

			It("keeps a fresh three-founder tuned quorum at its declared size through founding, then earns normally", func() {
				// OD-5: a fresh tuned quorum's founders are unearned while they
				// bootstrap too; the quorum still converges on spec.members at
				// every founding stage, founding is never held, and the founders
				// earn the applied state on their first healthy pass.
				threePlanes := []etcdclusterv1alpha1.Dataplane{
					dpWith(plane(1), metav1.ConditionTrue, false),
					dpWith(plane(2), metav1.ConditionTrue, false),
					dpWith(plane(3), metav1.ConditionTrue, false),
				}
				By("selection: the founding set is selected at once, at spec.members")
				fresh := q.DeepCopy()
				fresh.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionBaseline
				Expect(fresh.Status.AppliedImage).To(BeEmpty(), "premise: a fresh tuned quorum has not earned its applied state")
				Expect(effectiveDesiredMembers(fresh)).To(Equal(int32(3)), "no target yet: the declaration")
				founding, note, err := selectTarget(fresh, threePlanes, nil)
				Expect(err).NotTo(HaveOccurred())
				Expect(founding).To(HaveLen(3), "the founding set is selected at once")
				Expect(note).To(ContainSubstring("founding"))

				By("founding: the expected size stays three while the founders come up")
				fresh.Status.Placement.Target = founding
				Expect(effectiveDesiredMembers(fresh)).To(Equal(int32(3)), "the published founding set, no founder yet")
				Expect(placementSettled(fresh, threePlanes)).To(BeFalse(), "no founder exists yet")
				fresh.Status.Placement.Current = founding[:2]
				Expect(effectiveDesiredMembers(fresh)).To(Equal(int32(3)), "two founders exist, the third is still founding")
				Expect(placementSettled(fresh, threePlanes)).To(BeFalse())
				fresh.Status.Placement.Current = founding
				Expect(effectiveDesiredMembers(fresh)).To(Equal(int32(3)))
				Expect(placementSettled(fresh, threePlanes)).To(BeTrue(), "every founder exists: settled at three")

				By("the founders bootstrapped and prove what they run: full passes earn the applied state at three, with no hold")
				target := seed(rgSeed{ordinary: true, founders: 3})
				Expect(effectiveDesiredMembers(liveQuorum())).To(Equal(int32(3)), "premise: the unearned founding set is the declaration")
				log := recordScaling()

				passes := drive(4, func() bool { return liveQuorum().Status.AppliedImage != "" })

				Expect(passErrors(passes)).To(BeEmpty())
				live := liveQuorum()
				Expect(live.Status.AppliedImage).To(Equal(vdImage), "the founders earned the applied state")
				Expect(tuning.Equal(live.Status.Tuning.AppliedConfig, tuning.AppliedOf(target))).To(BeTrue())
				for i, p := range passes {
					Expect(p.planes).To(HaveLen(3), "pass %d: the founding set stands", i+1)
				}
				Expect(effectiveDesiredMembers(live)).To(Equal(int32(3)))
				hc := conditionOf(conditionQuorumHealthy)
				if hc != nil {
					Expect(hc.Status).NotTo(Equal(metav1.ConditionFalse),
						"the health floor expects the three founders it has: %s/%s", hc.Reason, hc.Message)
				}
				Expect(scalingValues(log)).To(BeEmpty(), "founding is never held: no Scaling condition is written; log:\n%s", log.dump())
				Expect(membership.added).To(BeEmpty())
				Expect(membership.members).To(HaveLen(3))
			})
		})
	})

	Describe("the pin itself", func() {
		It("preserves the exact verified architectures on republish", func() {
			desired := memberv1alpha1.MemberSpec{QuorumName: "q", MemberName: "m", Image: vdImage}
			pinned := desired
			pinned.VerifiedArchitectures = []string{memberv1alpha1.ArchARM64}
			merged := mergeMemberSpec(desired, pinned, false)
			Expect(merged.VerifiedArchitectures).To(Equal([]string{memberv1alpha1.ArchARM64}),
				"an existing member's pin is republished exactly as it stands")
			merged = mergeMemberSpec(desired, memberv1alpha1.MemberSpec{}, false)
			Expect(merged.VerifiedArchitectures).To(BeEmpty(),
				"a Member born without a pin never gains one in place")
		})
	})
})

// TestAdvertiseArch pins the qualified-architecture normalization (#15,
// ADR-0053): only linux amd64/arm64 are ever advertised, and an output
// without an OS/Arch line — or one control is not qualified for — is never
// accepted as verification. Plain Go test: it needs no envtest.
func TestAdvertiseArch(t *testing.T) {
	for _, tt := range []struct {
		in   string
		want string
		ok   bool
	}{
		{in: canaryArchAMD64, want: memberv1alpha1.ArchAMD64, ok: true},
		{in: "linux/arm64", want: memberv1alpha1.ArchARM64, ok: true},
		{in: " linux/amd64 ", want: memberv1alpha1.ArchAMD64, ok: true},
		{in: testUnqualifiedPlatform}, {in: "linux/s390x"},
		{in: ""}, {in: memberv1alpha1.ArchAMD64}, {in: "darwin/" + memberv1alpha1.ArchAMD64}, {in: "linux/"},
	} {
		got, ok := advertiseArch(tt.in)
		if ok != tt.ok || got != tt.want {
			t.Errorf("advertiseArch(%q) = (%q, %v), want (%q, %v)", tt.in, got, ok, tt.want, tt.ok)
		}
	}
}

// TestVerifiedArchitecturesFor pins the create-time pin resolution (#15):
// the probe's own binary output for the exact plane, image, resolved args
// and — for a zoned member — zone; never a predecessor's record for a tuned
// member; never a manufactured or unqualified architecture; only the
// exact-workload record for a legacy quorum without arguments to probe.
// Plain Go test: it needs no envtest.
func TestVerifiedArchitecturesFor(t *testing.T) {
	q := &etcdclusterv1alpha1.EtcdCluster{}
	q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionBaseline
	target, err := effectiveTargetOf(q)
	if err != nil {
		t.Fatal(err)
	}
	args := effectiveconfig.Resolve(target).EtcdArgs()
	image := "img@sha256:7777"

	r := &EtcdClusterReconciler{flagChecks: newFlagCache()}
	r.flagChecks.record(planeFlagKey("p1", image, args), flagEvidence{accepted: true, arch: canaryArchAMD64})
	if got := r.verifiedArchitecturesFor(target, memberPlacement{}, "p1", image); !equalStrings(got, []string{memberv1alpha1.ArchAMD64}) {
		t.Errorf("probe evidence: got %v, want [amd64]", got)
	}
	// A rejected probe is no pin, and a tuned member inherits nothing (B3):
	// a predecessor's record — pinned or, like an unpinned founder's, empty —
	// is not affirmative evidence for a new immutable pin.
	r.flagChecks.record(planeFlagKey("p2", image, args), flagEvidence{accepted: false, arch: canaryArchAMD64})
	sameWorkload := memberPlacement{
		RunningImage: image, EffectiveConfig: target,
		VerifiedArchitectures: []string{memberv1alpha1.ArchARM64},
	}
	if got := r.verifiedArchitecturesFor(target, sameWorkload, "p2", image); len(got) != 0 {
		t.Errorf("rejected probe: got %v, want none — a tuned pin is never inherited from a record", got)
	}
	if got := r.verifiedArchitecturesFor(target, sameWorkload, "p4", image); len(got) != 0 {
		t.Errorf("no probe: got %v, want none — the predecessor's record is not evidence", got)
	}
	// A zoned member takes its pin only from its own zone's constrained
	// probe (B3): the plane-wide answer may name an arch another zone offers.
	zoned := memberPlacement{Zone: "z2"}
	if got := r.verifiedArchitecturesFor(target, zoned, "p1", image); len(got) != 0 {
		t.Errorf("zoned member with only a plane-wide answer: got %v, want none", got)
	}
	r.flagChecks.recordConstrained(constrainedFlagKey("p1", image, args, probeConstraint{zone: "z1"}),
		flagEvidence{accepted: true, arch: canaryArchAMD64})
	r.flagChecks.recordConstrained(constrainedFlagKey("p1", image, args, probeConstraint{zone: "z2"}),
		flagEvidence{accepted: true, arch: "linux/" + memberv1alpha1.ArchARM64})
	if got := r.verifiedArchitecturesFor(target, zoned, "p1", image); !equalStrings(got, []string{memberv1alpha1.ArchARM64}) {
		t.Errorf("zone z2: got %v, want its own zone's [arm64], never z1's amd64", got)
	}
	if got := r.verifiedArchitecturesFor(target, memberPlacement{Zone: "z1"}, "p1", image); !equalStrings(got, []string{memberv1alpha1.ArchAMD64}) {
		t.Errorf("zone z1: got %v, want [amd64]", got)
	}
	// A predecessor's record never certifies another image (#15).
	if got := r.verifiedArchitecturesFor(target, sameWorkload, "p2", "img@sha256:8888"); len(got) != 0 {
		t.Errorf("another image: got %v, want none — a predecessor certifies its own workload only", got)
	}
	// Unqualified evidence is never pinned and nothing is manufactured.
	r.flagChecks.record(planeFlagKey("p3", image, args), flagEvidence{accepted: true, arch: testUnqualifiedPlatform})
	if got := r.verifiedArchitecturesFor(target, memberPlacement{}, "p3", image); len(got) != 0 {
		t.Errorf("unqualified arch: got %v, want none", got)
	}
	// A different image or args is a cache miss: the record decides.
	if got := r.verifiedArchitecturesFor(target, sameWorkload, "p1", "img@sha256:8888"); len(got) != 0 {
		t.Errorf("cache miss across images: got %v, want none", got)
	}
	// A legacy quorum probes no arguments: only the exact-workload record.
	legacyRecord := memberPlacement{
		RunningImage: image, EffectiveConfig: nil,
		VerifiedArchitectures: []string{memberv1alpha1.ArchARM64},
	}
	if got := r.verifiedArchitecturesFor(nil, legacyRecord, "p1", image); !equalStrings(got, []string{memberv1alpha1.ArchARM64}) {
		t.Errorf("legacy record: got %v, want [arm64]", got)
	}
	if got := r.verifiedArchitecturesFor(nil, memberPlacement{}, "p1", image); len(got) != 0 {
		t.Errorf("legacy without a record: got %v, want none", got)
	}
}

// TestFlagEvidencePlaneIdentity pins the data-plane identity binding of
// probe evidence (#15): an answer gathered on one resolved plane identity
// — a kubeconfig rotation can re-point a display name at another cluster —
// is never reused for another, and an unresolved identity never reuses a
// resolved plane's answer. Plain Go test: it needs no envtest.
func TestFlagEvidencePlaneIdentity(t *testing.T) {
	c := newFlagCache()
	c.record("key", flagEvidence{accepted: true, arch: canaryArchAMD64, planeID: "sts:role@old-cluster"})
	if _, known := c.lookupOn("key", "sts:role@new-cluster"); known {
		t.Fatal("evidence gathered on another plane identity must not be reused")
	}
	if _, known := c.lookupOn("key", ""); known {
		t.Fatal("an unresolved plane identity must not reuse a resolved plane's evidence")
	}
	if ev, known := c.lookupOn("key", "sts:role@old-cluster"); !known || !ev.accepted {
		t.Fatal("the matching identity is reused")
	}
	// The plain lookup stays identity-blind for the recording side's own
	// bookkeeping (stale-arch tracking): only the gating reads compare.
	if _, known := c.lookup("key"); !known {
		t.Fatal("the raw lookup still answers for bookkeeping")
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
