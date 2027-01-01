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

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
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

// gapCluster drives the membership engine's removal paths: a fakeCluster
// whose per-endpoint status answers make the dead retiree unreachable and
// the survivors led, and whose MemberRemove records and applies the
// removals it serves (#15 CY).
type gapCluster struct {
	*fakeCluster
	statuses map[string]*clientv3.StatusResponse
	removed  []uint64
}

func (g *gapCluster) Status(_ context.Context, ep string) (*clientv3.StatusResponse, error) {
	if st, ok := g.statuses[ep]; ok {
		return st, nil
	}
	return nil, fmt.Errorf("endpoint %s unreachable", ep)
}

func (g *gapCluster) MemberRemove(_ context.Context, id uint64) (*clientv3.MemberRemoveResponse, error) {
	g.removed = append(g.removed, id)
	kept := g.members[:0]
	for _, m := range g.members {
		if m.ID != id {
			kept = append(kept, m)
		}
	}
	g.members = kept
	return &clientv3.MemberRemoveResponse{}, nil
}

// mustTarget resolves the canonical effective target of a test quorum, for
// the call sites that need the same resolution the engine computes.
func mustTarget(q *etcdclusterv1alpha1.EtcdCluster) *memberv1alpha1.MemberEffectiveConfig {
	target, err := effectiveTargetOf(q)
	Expect(err).NotTo(HaveOccurred())
	return target
}

// tunNextImage is the second image digest the tuning specs move a quorum
// onto: an image-only edit, and one coalesced with a TLS edit (#15 RC).
const tunNextImage = "quay.io/openshift/origin-etcd@sha256:6666666666666666666666666666666666666666666666666666666666666666"

// The tuning resolution and adoption (#15): the durable discriminator, the
// projection of the resolved effective configuration, the fresh-claim
// sizing, and the guards that block an unsafe roll before any member is
// disturbed.
var _ = Describe("quorum tuning (#15)", func() {
	ctx := context.Background()

	const (
		tunQuorum     = "tun"
		tunClientPort = int32(31001)
		tunPeerPort   = int32(31002)
		tunImage      = "quay.io/openshift/origin-etcd@sha256:5555555555555555555555555555555555555555555555555555555555555555"
	)

	plane := func(i int) string { return fmt.Sprintf("tun-dp%d", i) }
	node := func(i int) string { return fmt.Sprintf("tn%d", i) }
	ip := func(i int) string { return fmt.Sprintf("10.13.0.%d", i) }
	clientEp := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), tunClientPort) }
	peerURL := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), tunPeerPort) }
	member := func(i int) string { return memberName(tunQuorum, plane(i)) }
	uid := func(i int) types.UID { return types.UID(fmt.Sprintf("tun-uid-dp%d", i)) }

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
		}
	}

	BeforeEach(func() {
		remote = map[string]client.Client{}
		events = record.NewFakeRecorder(200)
		r = newReconciler()
		q = &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: tunQuorum, Namespace: fixtureNamespace, UID: "tun-uid"},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members: 3, Image: tunImage, DeliveredVersion: fixtureDeliveredVersion,
				Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: "tun-vip.quorum.local"},
			},
		}
	})

	ns := func() string { return planeNS(fixtureNamespace, tunQuorum) }

	// newPlane registers Dataplane i (Ready) and its fake plane; objs are
	// seeded on the plane.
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
		entry := etcdclusterv1alpha1.PlacementMember{Name: plane(i), Member: member(i)}
		q.Status.Placement.Target = append(q.Status.Placement.Target, entry)
		q.Status.Placement.Current = append(q.Status.Placement.Current, entry)
		// canaryVersion settles both canary kinds the moment they are
		// created: the plane accepts the image's flags (#15 RC).
		pc := &planeClient{
			Client:        fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(objs...).Build(),
			canaryVersion: fixtureVersion,
		}
		remote["eqo-"+plane(i)] = pc
		return pc
	}

	priorityClass := func(name string) *schedulingv1.PriorityClass {
		return &schedulingv1.PriorityClass{
			ObjectMeta:       metav1.ObjectMeta{Name: name},
			Value:            100,
			PreemptionPolicy: ptrPreemptionNever(),
		}
	}

	// boundClaim is the member's bound data claim as the plane would hold
	// it: the <member>-data claim, bound, owned by the Member through a
	// controller reference (the member operator's own shape), with the
	// given capacity.
	boundClaim := func(i int, size string) *corev1.PersistentVolumeClaim {
		return &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: ns(), Name: member(i) + "-data",
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: testOwnerAPIVersion,
					Kind:       memberKind,
					Name:       member(i),
					UID:        uid(i),
					Controller: new(true),
				}},
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse(size)},
				},
			},
			Status: corev1.PersistentVolumeClaimStatus{
				Phase:    corev1.ClaimBound,
				Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse(size)},
			},
		}
	}

	// liveMember is a joined, ready hostPath member on the given image.
	liveMember := func(i int, image string) *memberv1alpha1.Member {
		m := &memberv1alpha1.Member{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns(), Name: member(i), UID: uid(i)},
			Spec: memberv1alpha1.MemberSpec{
				QuorumName: tunQuorum, MemberName: member(i), Image: image,
				Advertisement:       memberv1alpha1.MemberAdvertisement{NodeName: node(i), Address: ip(i)},
				InitialClusterState: clusterStateExisting,
				InitialCluster:      []memberv1alpha1.MemberPeer{{Name: member(i), PeerURL: peerURL(i)}},
				ClientPort:          2379, PeerPort: 2380,
				DataDir: "/var/lib/kubelet/etcd-multicluster/" + tunQuorum + "/" + member(i),
				TLS:     memberv1alpha1.MemberTLS{CASecretName: tunQuorum + "-ca", CertSecretName: member(i) + "-tls"},
			},
			Status: memberv1alpha1.MemberStatus{
				NodeName: node(i), NodeIP: ip(i),
				ClientNodePort: tunClientPort, PeerNodePort: tunPeerPort, Image: image, EtcdVersion: fixtureVersion,
				Conditions: []metav1.Condition{{
					Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
				}},
			},
		}
		return m
	}

	// persist creates the quorum carrying the given applied state, the way
	// a pre-#15 bootstrapped quorum looks to a post-#15 operator.
	persistLegacy := func() {
		st := q.Status.DeepCopy()
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		DeferCleanup(func() { remove(ctx, q) })
		q.Status = *st
		q.Status.AppliedImage = q.Spec.Image
		q.Status.AppliedVersion = q.Spec.DeliveredVersion
		q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: q.Spec.Image, EtcdVersion: fixtureVersion}
		q.Status.KnownDataplanes = nil
		for _, pm := range q.Status.Placement.Target {
			q.Status.KnownDataplanes = append(q.Status.KnownDataplanes, etcdclusterv1alpha1.DataplaneReference{Name: pm.Name})
		}
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
		Expect(r.adoptTuning(ctx, q)).To(Succeed())
	}

	// adoptOf reads the durable adoption stamp off the server.
	adoptOf := func() string {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
		return live.Status.Tuning.Adoption
	}

	healthyProbe := func() *gateProbe {
		g := &gateProbe{fakeCluster: &fakeCluster{}, statuses: map[string]*clientv3.StatusResponse{}}
		for i := 1; i <= 3; i++ {
			m := voter(uint64(i), member(i), peerURL(i))
			m.ClientURLs = []string{clientEp(i)}
			g.members = append(g.members, m)
			g.statuses[clientEp(i)] = voterStatus(uint64(i), 3)
		}
		return g
	}

	// runUpdate runs one update pass over the built status, probing the
	// healthy quorum, and returns the pass's result and built status.
	runUpdate := func() (ctrl.Result, *etcdclusterv1alpha1.EtcdClusterStatus, error) {
		probe := healthyProbe()
		r.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
			return probe, nil
		}
		st := &etcdclusterv1alpha1.EtcdClusterStatus{}
		for i := 1; i <= 3; i++ {
			st.MemberStatuses = append(st.MemberStatuses, etcdclusterv1alpha1.MemberStatus{
				Name: member(i), DataPlane: plane(i), ClientEndpoint: clientEp(i), ServerVersion: fixtureVersion,
			})
			st.Endpoints = append(st.Endpoints, clientEp(i))
		}
		ps, err := r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		res, err := r.reconcileUpdate(ctx, q, ps, st)
		return res, st, err
	}

	// adopt sets spec.tuning the way a user's edit reaches the reconciler:
	// through the API server. A pass's own status writes return the
	// server's whole object, so an in-memory-only spec edit would be
	// clobbered by the first status write of the pass.
	adopt := func(t etcdclusterv1alpha1.TuningSpec) {
		q.Spec.Tuning = t
		Expect(k8sClient.Update(ctx, q)).To(Succeed())
	}

	// memberAt reads a member's live state off its plane.
	memberAt := func(i int) *memberv1alpha1.Member {
		var m memberv1alpha1.Member
		Expect(remote["eqo-"+plane(i)].Get(ctx, client.ObjectKey{Namespace: ns(), Name: member(i)}, &m)).To(Succeed())
		return &m
	}

	Describe("the adoption discriminator", func() {
		It("stamps Baseline on a quorum this operator takes from nothing", func() {
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })

			Expect(r.adoptTuning(ctx, q)).To(Succeed())
			Expect(adoptOf()).To(Equal(etcdclusterv1alpha1.TuningAdoptionBaseline))
			// Stamped once: a second pass is a no-op.
			q.Status.Tuning.Adoption = ""
			Expect(r.adoptTuning(ctx, q)).To(Succeed())
			Expect(adoptOf()).To(Equal(etcdclusterv1alpha1.TuningAdoptionBaseline))
		})

		It("stamps Legacy on a quorum that already carries members, conservatively", func() {
			newPlane(1, liveMember(1, tunImage))
			persistLegacy()

			Expect(adoptOf()).To(Equal(etcdclusterv1alpha1.TuningAdoptionLegacy),
				"an applied image is durable proof the quorum predates the contract")
		})

		It("resolves nil for a legacy quorum and the baseline for a fresh one", func() {
			// Unstamped, never projected: the baseline a first pass will
			// stamp and project.
			target, err := effectiveTargetOf(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(target).NotTo(BeNil())
			Expect(target.BackendQuotaBytes).To(Equal(int64(8589934592)))

			// An old object with no usable proof of freshness resolves
			// legacy — never a member count, only durable state.
			q.Status.AppliedImage = tunImage
			target, err = effectiveTargetOf(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(target).To(BeNil(), "a legacy quorum keeps its legacy render")

			// Explicit adoption: any set tuning field adopts it.
			q.Spec.Tuning.LogLevel = testLogLevelDebug
			target, err = effectiveTargetOf(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(target.LogLevel).To(Equal(testLogLevelDebug))

			// A stamped baseline quorum resolves the baseline even with an
			// empty spec.
			q.Spec.Tuning = etcdclusterv1alpha1.TuningSpec{}
			q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionBaseline
			target, err = effectiveTargetOf(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(target.LogLevel).To(Equal(testLogLevelNormal))
		})

		It("never infers legacy from an empty observed member set", func() {
			// A bootstrapped quorum whose placement history is intact
			// resolves legacy even while no member is readable this pass —
			// the discriminator is durable state, not an observation.
			q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionLegacy
			q.Status.KnownMembers = []etcdclusterv1alpha1.KnownMember{{MemberName: member(1), DataPlane: plane(1)}}
			target, err := effectiveTargetOf(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(target).To(BeNil())
		})
	})

	Describe("enrollment isolation and durability (#15 RC)", func() {
		// The workload resolution of a legacy quorum must be nil-safe and
		// isolated from the maintenance election, and an enrollment that
		// completed must never revert to the legacy render.
		It("keeps a maintenance-only legacy quorum's workload untouched", func() {
			q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionLegacy
			q.Spec.Tuning.Maintenance = etcdclusterv1alpha1.MaintenanceAutomatic

			target, err := effectiveTargetOf(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(target).To(BeNil(), "maintenance alone adopts no workload: the legacy render stands")
			// The election is separate: the maintenance the same spec asks
			// for is automatic.
			Expect(tuning.MaintenanceOf(q)).To(Equal(etcdclusterv1alpha1.MaintenanceAutomatic))
		})

		It("keeps an enrolled legacy quorum adopted after the workload fields are cleared", func() {
			q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionLegacy
			// An enrollment that completed: the applied configuration a
			// finished roll recorded.
			enrolled, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{
				BackendQuota: ptrQuantity("2Gi"),
			})
			Expect(err).NotTo(HaveOccurred())
			q.Status.Tuning.AppliedConfig = tuning.AppliedOf(enrolled)

			// The user clears every workload field: the quorum must resolve
			// the baseline, never revert to the legacy nil.
			q.Spec.Tuning = etcdclusterv1alpha1.TuningSpec{}
			target, err := effectiveTargetOf(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(target).NotTo(BeNil(), "an enrollment is durable: clearing the fields does not revert to legacy")
			Expect(target.BackendQuotaBytes).To(Equal(int64(8589934592)),
				"the omitted quota resolves the baseline, which cannot be below the applied one")
			Expect(target.TLSMinVersion).To(Equal(effectiveconfig.TLSMinVersion12))
		})

		It("keeps a workload-adopted legacy quorum adopted before the roll completes", func() {
			q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionLegacy
			q.Spec.Tuning.SnapshotCount = 5000

			target, err := effectiveTargetOf(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(target).NotTo(BeNil())
			Expect(target.SnapshotCount).To(Equal(int32(5000)))
		})

		It("keeps an unadopted legacy quorum's workload nil with no dereference", func() {
			q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionLegacy
			q.Spec.Tuning.Maintenance = etcdclusterv1alpha1.MaintenanceDisabled

			target, err := effectiveTargetOf(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(target).To(BeNil())
			// The nil flows through every consumer without a dereference:
			// the classification, the declared side and the applied render
			// all take the legacy path.
			dec := declaredOf(q, target)
			Expect(dec.Config.Configured()).To(BeFalse())
			Expect(tuning.AppliedOf(target).Configured()).To(BeFalse())
		})
	})

	Describe("projecting the effective configuration", func() {
		hubSecrets := func(member string) {
			for _, name := range []string{tunQuorum + "-ca-tls", member + "-tls"} {
				// Idempotent: the sizing rows project several members and
				// the quorum's CA secret is shared by all of them.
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
					_ = k8sClient.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fixtureNamespace}})
				})
			}
		}

		project := func(templates []memberv1alpha1.MemberVolumeClaimTemplate) memberv1alpha1.MemberSpec {
			hubSecrets(member(1))
			// The enrollment pin persists status when a legacy quorum's first
			// configured member is projected (#15 RC): the quorum must exist
			// on the server the way every reconciled quorum does.
			if q.ResourceVersion == "" {
				st := q.Status.DeepCopy()
				Expect(k8sClient.Create(ctx, q)).To(Succeed())
				DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
				q.Status = *st
			}
			pc := fake.NewClientBuilder().WithScheme(remoteScheme()).Build()
			remote["eqo-"+plane(1)] = pc
			p := memberPlacement{Quorum: tunQuorum, Member: member(1), DataPlane: plane(1)}
			Expect(r.projectMemberOn(ctx, q, pc, etcdclusterv1alpha1.DataplaneReference{Name: plane(1)},
				p, nil, clusterStateNew, false, "", templates)).To(Succeed())
			var m memberv1alpha1.Member
			Expect(pc.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: member(1)}, &m)).To(Succeed())
			return m.Spec
		}

		claimTemplates := func(size string) []memberv1alpha1.MemberVolumeClaimTemplate {
			return []memberv1alpha1.MemberVolumeClaimTemplate{{
				Name: testDataClaimName,
				Spec: &corev1.PersistentVolumeClaimSpec{
					AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse(size)},
					},
				},
			}}
		}

		It("stamps the resolved baseline on a fresh quorum's member", func() {
			q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionBaseline
			spec := project(nil)
			Expect(spec.EffectiveConfig).NotTo(BeNil())
			Expect(spec.EffectiveConfig.BackendQuotaBytes).To(Equal(int64(8589934592)))
			Expect(spec.EffectiveConfig.SnapshotCount).To(Equal(int32(10000)))
			Expect(spec.EffectiveConfig.CPURequestMillis).To(Equal(int32(300)))
			Expect(spec.EffectiveConfig.MemoryRequestBytes).To(Equal(int64(629145600)))
			Expect(spec.EffectiveConfig.PriorityClassName).To(Equal("etcd-multicluster-member"))
			Expect(spec.EffectiveConfig.LogLevel).To(Equal(testLogLevelNormal))
			Expect(spec.EffectiveConfig.MetricsLevel).To(Equal("Extensive"))
			Expect(spec.EffectiveConfig.TLSMinVersion).To(Equal(effectiveconfig.TLSMinVersion12))
		})

		It("resolves the user's overrides on a baseline quorum", func() {
			q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionBaseline
			q.Spec.Tuning.LogLevel = testLogLevelDebug
			spec := project(nil)
			Expect(spec.EffectiveConfig.LogLevel).To(Equal(testLogLevelDebug))
			Expect(spec.EffectiveConfig.SnapshotCount).To(Equal(int32(10000)), "unset fields keep the baseline")
		})

		It("projects no configuration on a legacy quorum", func() {
			q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionLegacy
			spec := project(nil)
			Expect(spec.EffectiveConfig).To(BeNil(), "the legacy render stands byte for byte")
		})

		It("projects the resolved configuration on a legacy quorum the user adopted", func() {
			q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionLegacy
			q.Spec.Tuning.Resources.CPURequest = ptrQuantity("500m")
			spec := project(nil)
			Expect(spec.EffectiveConfig).NotTo(BeNil())
			Expect(spec.EffectiveConfig.CPURequestMillis).To(Equal(int32(500)))
		})

		It("sizes a fresh data claim to the largest of template, floor and twice the quota", func() {
			q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionBaseline
			spec := project(claimTemplates("8Gi"))
			Expect(spec.VolumeClaimTemplates[0].Spec.Resources.Requests.Storage().String()).To(Equal("16Gi"),
				"the baseline 8 GiB quota doubles an 8Gi template")

			spec = project(claimTemplates("32Gi"))
			Expect(spec.VolumeClaimTemplates[0].Spec.Resources.Requests.Storage().String()).To(Equal("32Gi"),
				"a template larger than every floor keeps its size")

			q.Spec.Tuning.MinimumDataVolumeSize = ptrQuantity("20Gi")
			spec = project(claimTemplates("8Gi"))
			Expect(spec.VolumeClaimTemplates[0].Spec.Resources.Requests.Storage().String()).To(Equal("20Gi"),
				"the quorum floor wins when it is the largest")
		})

		It("keeps a legacy quorum's templates verbatim", func() {
			q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionLegacy
			spec := project(claimTemplates("8Gi"))
			Expect(spec.VolumeClaimTemplates[0].Spec.Resources.Requests.Storage().String()).To(Equal("8Gi"),
				"no effective configuration, no resize: the legacy render stands")
		})

		It("refuses to project a data claim whose template limit undercuts the required request", func() {
			// The projected request — the largest of template, floor and
			// twice the quota — must never exceed the template's own
			// storage limit: a member creation that would fail at the API
			// server blocks in advance, with the reason (#15 RC).
			q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionBaseline
			templates := claimTemplates("8Gi")
			templates[0].Spec.Resources.Limits = corev1.ResourceList{
				corev1.ResourceStorage: resource.MustParse("8Gi"),
			}
			hubSecrets(member(1))
			pc := fake.NewClientBuilder().WithScheme(remoteScheme()).Build()
			remote["eqo-"+plane(1)] = pc
			p := memberPlacement{Quorum: tunQuorum, Member: member(1), DataPlane: plane(1)}
			err := r.projectMemberOn(ctx, q, pc, etcdclusterv1alpha1.DataplaneReference{Name: plane(1)},
				p, nil, clusterStateNew, false, "", templates)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("storage limit"))
			var m memberv1alpha1.Member
			Expect(pc.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: member(1)}, &m)).
				NotTo(Succeed(), "no Member is created against a claim that cannot be requested")
		})

		It("keeps the configuration a Member was born with when merging specs", func() {
			born := &memberv1alpha1.MemberEffectiveConfig{LogLevel: testLogLevelDebug}
			got := mergeMemberSpec(memberv1alpha1.MemberSpec{
				EffectiveConfig: &memberv1alpha1.MemberEffectiveConfig{LogLevel: testLogLevelNormal},
			}, memberv1alpha1.MemberSpec{EffectiveConfig: born}, false)
			Expect(got.EffectiveConfig).To(Equal(born), "the field is immutable for a member's life")

			got = mergeMemberSpec(memberv1alpha1.MemberSpec{
				EffectiveConfig: &memberv1alpha1.MemberEffectiveConfig{LogLevel: testLogLevelNormal},
			}, memberv1alpha1.MemberSpec{}, false)
			Expect(got.EffectiveConfig).To(BeNil(), "a Member born before the field never gains one in place")
		})
	})

	// earning the applied state (#15 RC): a fresh quorum's applied state is
	// recorded from what its serving voters prove they run — never from the
	// spec — and a pass whose live members diverge from the declaration
	// never fast-paths noUpdate.
	Describe("earning the applied state", func() {
		var settle func(*memberv1alpha1.Member)

		BeforeEach(func() {
			// settle reports a created successor ready on its own image and
			// PROVING the configuration it runs, the way the RM member
			// operator does: the appliedConfigHash of its resolved spec.
			settle = func(m *memberv1alpha1.Member) {
				m.Status.Image = m.Spec.Image
				m.Status.NodeName = m.Spec.Advertisement.NodeName
				m.Status.NodeIP = m.Spec.Advertisement.Address
				m.Status.ClientNodePort, m.Status.PeerNodePort = tunClientPort, tunPeerPort
				m.Status.EtcdVersion = fixtureVersion
				m.Status.PodUID = fmt.Sprintf("pod-uid-%s", m.Name)
				m.Status.AppliedConfigHash = effectiveconfig.Resolve(m.Spec.EffectiveConfig).Identity()
				m.Status.Conditions = []metav1.Condition{{
					Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
				}}
			}
		})

		// persistFresh creates a quorum this operator takes from nothing:
		// the adoption stamps Baseline BEFORE anything is placed, the way
		// Reconcile orders the phases. The stamp survives the helper's
		// later status writes.
		persistFresh := func() {
			st := q.Status.DeepCopy()
			q.Status = etcdclusterv1alpha1.EtcdClusterStatus{}
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { remove(ctx, q) })
			Expect(r.adoptTuning(ctx, q)).To(Succeed())
			var stamped etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &stamped)).To(Succeed())
			q.Status = *st
			q.Status.Tuning.Adoption = stamped.Status.Tuning.Adoption
			q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: q.Spec.Image, EtcdVersion: fixtureVersion}
		}

		// provingMembers seeds three settled members that run cfg and prove
		// it, the way the member operator reports a healthy tuned quorum,
		// and persists the placement their planes add.
		provingMembers := func(cfg *memberv1alpha1.MemberEffectiveConfig, prove bool) {
			persistFresh()
			for i := 1; i <= 3; i++ {
				pc := newPlane(i, priorityClass("etcd-multicluster-member"))
				m := liveMember(i, tunImage)
				m.Spec.EffectiveConfig = cfg
				settle(m)
				if !prove {
					m.Status.AppliedConfigHash = "" // an operator predating the proof
				}
				Expect(pc.Create(ctx, m)).To(Succeed())
				pc.settle = settle
			}
			q.Status.KnownDataplanes = nil
			for _, pm := range q.Status.Placement.Target {
				q.Status.KnownDataplanes = append(q.Status.KnownDataplanes, etcdclusterv1alpha1.DataplaneReference{Name: pm.Name})
			}
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
		}

		It("records the bootstrap from the serving voters' proof", func() {
			target := mustTarget(q)
			provingMembers(target, true)

			res, st, err := runUpdate()
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{}))
			Expect(st.AppliedImage).To(Equal(tunImage))
			Expect(st.AppliedVersion).To(Equal(fixtureDeliveredVersion))
			Expect(tuning.Equal(st.Tuning.AppliedConfig, tuning.AppliedOf(target))).To(BeTrue(),
				"the applied state is what the voters proved they run")
		})

		It("records the observed bootstrap when the spec moved after founder projection, then rolls", func() {
			// The founders run the configuration they were projected with;
			// the user edited the spec before the first healthy pass. The
			// bootstrap records the OBSERVED configuration — never the new
			// spec — and the next pass converges through the ordinary roll.
			founders, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("400m")},
			})
			Expect(err).NotTo(HaveOccurred())
			provingMembers(founders, true)
			adopt(etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("600m")},
			})
			target := mustTarget(q)

			_, st, err := runUpdate()
			Expect(err).NotTo(HaveOccurred())
			Expect(tuning.Equal(st.Tuning.AppliedConfig, tuning.AppliedOf(founders))).To(BeTrue(),
				"the bootstrap records what the voters run, not the edited spec")
			Expect(tuning.Equal(st.Tuning.AppliedConfig, tuning.AppliedOf(target))).To(BeFalse())

			// The observed applied state reaches the server the way a
			// completed pass persists it; the next pass classifies the
			// distance and rolls.
			q.Status.AppliedImage = st.AppliedImage
			q.Status.AppliedVersion = st.AppliedVersion
			q.Status.Tuning.AppliedConfig = st.Tuning.AppliedConfig
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
			res, _, err := runUpdate()
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}), "the edit rolls after the bootstrap is earned")
			m := memberAt(1)
			Expect(m.Spec.EffectiveConfig).To(Equal(target), "the first member's successor carries the edited target")
		})

		It("never records the bootstrap a member operator without the proof reports", func() {
			provingMembers(mustTarget(q), false)

			res, st, err := runUpdate()
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeueSteady}))
			Expect(st.AppliedImage).To(BeEmpty(), "nothing is claimed")
			var live etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
			Expect(live.Status.AppliedImage).To(BeEmpty())
			c := meta.FindStatusCondition(live.Status.Conditions, conditionUpdating)
			Expect(c).NotTo(BeNil())
			Expect(c.Status).To(Equal(metav1.ConditionFalse))
			Expect(c.Reason).To(Equal(reasonAppliedUnproven))
			Expect(c.Message).To(ContainSubstring("appliedConfigHash"))
		})

		It("clears AppliedUnproven on the first settled pass after the founders proved and earned the state", func() {
			target := mustTarget(q)
			provingMembers(target, false)

			_, st, err := runUpdate()
			Expect(err).NotTo(HaveOccurred())
			Expect(st.AppliedImage).To(BeEmpty(), "premise: nothing is claimed without the proof")

			By("the member operator reports the proof: the bootstrap is earned")
			for i := 1; i <= 3; i++ {
				m := memberAt(i)
				m.Status.AppliedConfigHash = effectiveconfig.Resolve(target).Identity()
				Expect(remote["eqo-"+plane(i)].Update(ctx, m)).To(Succeed())
			}
			_, st, err = runUpdate()
			Expect(err).NotTo(HaveOccurred())
			Expect(st.AppliedImage).To(Equal(tunImage), "premise: the proven bootstrap is earned")
			q.Status.AppliedImage = st.AppliedImage
			q.Status.AppliedVersion = st.AppliedVersion
			q.Status.Tuning.AppliedConfig = st.Tuning.AppliedConfig
			q.Status.BootstrapTarget = st.BootstrapTarget
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())

			By("the next pass is settled and converged: the unproven verdict no longer applies")
			_, _, err = runUpdate()
			Expect(err).NotTo(HaveOccurred())
			var live etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
			c := meta.FindStatusCondition(live.Status.Conditions, conditionUpdating)
			Expect(c).NotTo(BeNil())
			Expect(c.Status).To(Equal(metav1.ConditionFalse))
			Expect(c.Reason).To(Equal("Completed"),
				"STALE_REFUSAL: Updating=False/%s still stands on an earned, converged quorum (%s)", c.Reason, c.Message)
			Expect(c.Message).To(ContainSubstring(reasonAppliedUnproven))
		})

		// legacyFounders seeds a fresh, never-applied LEGACY quorum — no
		// workload fields, no enrollment, so the members render legacy —
		// whose three founders run the given image, ready and reporting it.
		legacyFounders := func(image string) {
			for i := 1; i <= 3; i++ {
				newPlane(i, liveMember(i, image), priorityClass("etcd-multicluster-member"))
			}
			st := q.Status.DeepCopy()
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { remove(ctx, q) })
			q.Status = *st
			q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: image, EtcdVersion: fixtureVersion}
			q.Status.KnownDataplanes = nil
			for _, pm := range q.Status.Placement.Target {
				q.Status.KnownDataplanes = append(q.Status.KnownDataplanes, etcdclusterv1alpha1.DataplaneReference{Name: pm.Name})
			}
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
			Expect(r.adoptTuning(ctx, q)).To(Succeed())
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), q)).To(Succeed())
			Expect(q.Status.Tuning.Adoption).To(Equal(etcdclusterv1alpha1.TuningAdoptionLegacy),
				"precondition: a legacy quorum resolves no effective configuration")
		}

		// editImage moves spec.image the way a user's edit reaches the
		// reconciler, with the edit's own measurement recorded as the roll
		// gate would leave it.
		editImage := func(image string) {
			q.Spec.Image = image
			Expect(k8sClient.Update(ctx, q)).To(Succeed())
			q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: image, EtcdVersion: fixtureVersion}
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
		}

		It("earns a legacy bootstrap from the founders' observed image, never the edited spec", func() {
			// Freshly projected legacy founders run image A; the spec moved
			// to B before the first bootstrap status (#15 RC). The bootstrap
			// records A — the image the founders actually run — and the
			// ordinary roll converges B behind the usual gates; B is never
			// falsely claimed applied.
			const imageB = "quay.io/openshift/origin-etcd@sha256:7777777777777777777777777777777777777777777777777777777777777777"
			legacyFounders(tunImage)
			editImage(imageB)

			res, st, err := runUpdate()
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{}))
			Expect(st.AppliedImage).To(Equal(tunImage),
				"the OBSERVED founder image is recorded, never the edited spec")
			Expect(st.AppliedVersion).To(Equal(fixtureDeliveredVersion))
			Expect(st.Tuning.AppliedConfig.Configured()).To(BeFalse(),
				"a legacy bootstrap proves no configuration")

			By("the earned state reaches the server the way a completed pass persists it; the next pass rolls toward B")
			q.Status.AppliedImage = st.AppliedImage
			q.Status.AppliedVersion = st.AppliedVersion
			q.Status.Tuning.AppliedConfig = st.Tuning.AppliedConfig
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
			res, _, err = runUpdate()
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}),
				"the edit rolls after the bootstrap is earned")
			Expect(memberAt(1).Spec.Image).To(Equal(imageB), "the first founder's successor carries the edited image")
		})

		It("earns a pinned legacy bootstrap from the founders and clears the pin", func() {
			// The founder target was pinned ahead of the first partial
			// projection (#15 RC): the pin names image A with no
			// configuration. The earning records what the founders run and
			// clears the pin — from here the ordinary roll owns convergence.
			const imageB = "quay.io/openshift/origin-etcd@sha256:8888888888888888888888888888888888888888888888888888888888888888"
			legacyFounders(tunImage)
			q.Status.BootstrapTarget = etcdclusterv1alpha1.BootstrapTarget{Image: tunImage}
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
			editImage(imageB)

			res, st, err := runUpdate()
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{}))
			Expect(st.AppliedImage).To(Equal(tunImage),
				"the pinned founders' observed image is recorded, never the edited spec")
			Expect(st.BootstrapTarget.Pinned()).To(BeFalse(), "earning clears the founder pin")
		})

		It("never records the applied image a founder does not report", func() {
			// An old member operator reports no status image: the bootstrap
			// is not earned, no false AppliedImage is claimed, and the pass
			// retries until the founder is observed (#15 RC).
			legacyFounders(tunImage)
			old := memberAt(1)
			old.Status.Image = ""
			Expect(remote["eqo-"+plane(1)].Update(ctx, old)).To(Succeed())

			res, st, err := runUpdate()
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeueSteady}))
			Expect(st.AppliedImage).To(BeEmpty(), "nothing is claimed")
			var live etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
			Expect(live.Status.AppliedImage).To(BeEmpty())
			c := meta.FindStatusCondition(live.Status.Conditions, conditionUpdating)
			Expect(c).NotTo(BeNil())
			Expect(c.Reason).To(Equal(reasonAppliedUnproven))
			Expect(c.Message).To(ContainSubstring("does not report the image"))

			By("a retry after the founder reports its image earns the bootstrap")
			old = memberAt(1)
			old.Status.Image = tunImage
			Expect(remote["eqo-"+plane(1)].Update(ctx, old)).To(Succeed())
			res, st, err = runUpdate()
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{}))
			Expect(st.AppliedImage).To(Equal(tunImage))
		})

		It("does not fast-path noUpdate while a member runs another configuration", func() {
			// A partial roll left one member on a newer configuration; the
			// user reverted the spec to the applied one. The applied state
			// equals the declaration, but the live member does not: the
			// pass converges it instead of claiming completion (#15 RC).
			applied, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("400m")},
			})
			Expect(err).NotTo(HaveOccurred())
			strayed, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("600m")},
			})
			Expect(err).NotTo(HaveOccurred())
			provingMembers(applied, true)
			// One member still runs the strayed configuration.
			strayedMember := memberAt(1)
			strayedMember.Spec.EffectiveConfig = strayed
			strayedMember.Status.AppliedConfigHash = effectiveconfig.Resolve(strayed).Identity()
			Expect(remote["eqo-"+plane(1)].Update(ctx, strayedMember)).To(Succeed())
			// The applied state and the spec agree on `applied`: the
			// quorum is bootstrapped (an earlier roll completed).
			q.Status.AppliedImage = tunImage
			q.Status.AppliedVersion = fixtureDeliveredVersion
			q.Status.Tuning.AppliedConfig = tuning.AppliedOf(applied)
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
			adopt(etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("400m")},
			})

			res, _, err := runUpdate()
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}),
				"a convergence roll runs; the pass does not complete by fast path")
			m := memberAt(1)
			Expect(m.Spec.EffectiveConfig).To(Equal(applied), "the strayed member is replaced back to the declaration")
			for _, i := range []int{2, 3} {
				Expect(memberAt(i).Spec.EffectiveConfig).To(Equal(applied))
			}
		})
	})

	Describe("guarding and rolling a tuning change", func() {
		var settle func(*memberv1alpha1.Member)

		BeforeEach(func() {
			// The member operator renders a created successor's pod from
			// its spec; settle reports it ready on its own image and
			// PROVING the configuration it runs — the appliedConfigHash of
			// its resolved spec, with the live pod's UID — the way the RM
			// member operator does.
			settle = func(m *memberv1alpha1.Member) {
				m.Status.Image = m.Spec.Image
				m.Status.NodeName = m.Spec.Advertisement.NodeName
				m.Status.NodeIP = m.Spec.Advertisement.Address
				m.Status.ClientNodePort, m.Status.PeerNodePort = tunClientPort, tunPeerPort
				m.Status.EtcdVersion = fixtureVersion
				if m.Spec.EffectiveConfig != nil {
					m.Status.PodUID = fmt.Sprintf("pod-uid-%s", m.Name)
					m.Status.AppliedConfigHash = effectiveconfig.Resolve(m.Spec.EffectiveConfig).Identity()
				}
				m.Status.Conditions = []metav1.Condition{{
					Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
				}}
			}
		})

		pvcMember := func(i int) *memberv1alpha1.Member {
			m := liveMember(i, tunImage)
			m.Spec.DataDir = ""
			m.Spec.VolumeClaimTemplates = []memberv1alpha1.MemberVolumeClaimTemplate{{
				Name: testDataClaimName,
				Spec: &corev1.PersistentVolumeClaimSpec{
					AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
					Resources: corev1.VolumeResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("8Gi")},
					},
				},
			}}
			return m
		}

		planes := func(mk func(int) *memberv1alpha1.Member, objs func(int) []client.Object) {
			for i := 1; i <= 3; i++ {
				extra := []client.Object{}
				if objs != nil {
					extra = objs(i)
				}
				pc := newPlane(i, append(extra, mk(i))...)
				pc.settle = settle
			}
			persistLegacy()
		}

		hostPath := func(i int) *memberv1alpha1.Member { return liveMember(i, tunImage) }

		setQuota := func(s string) {
			adopt(etcdclusterv1alpha1.TuningSpec{BackendQuota: ptrQuantity(s)})
		}

		updatingCondition := func() *metav1.Condition {
			var live etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
			return meta.FindStatusCondition(live.Status.Conditions, conditionUpdating)
		}

		// refusedThenSettled runs the refusal's own pass, applies the remedy
		// the way a user's revert (or a fixed plane) reaches the reconciler,
		// and runs the next pass (#15): the quorum runs the declaration with
		// nothing due, so the settled outcome replaces the refusal — and no
		// member is disturbed by either pass.
		refusedThenSettled := func(reason string, remedy func()) {
			_, _, err := runUpdate()
			Expect(err).NotTo(HaveOccurred())
			refused := updatingCondition()
			Expect(refused).NotTo(BeNil())
			Expect(refused.Reason).To(Equal(reason), "premise: the edit is refused")

			remedy()
			_, _, err = runUpdate()
			Expect(err).NotTo(HaveOccurred())
			cond := updatingCondition()
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal("Completed"),
				"STALE_REFUSAL: Updating=False/%s still stands after the quorum settled on the declaration (%s)", reason, cond.Message)
			Expect(cond.Message).To(ContainSubstring(reason), "the settled outcome names the refusal it replaced")
			for i := 1; i <= 3; i++ {
				Expect(remote["eqo-"+plane(i)].(*planeClient).actions).To(BeEmpty(), "no member is disturbed")
			}
		}

		It("rejects a quota reduction, including adopting below the legacy default, touching no member", func() {
			planes(hostPath, nil)
			setQuota("1Gi")

			res, _, err := runUpdate()
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeueSteady}))
			cond := updatingCondition()
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal(reasonQuotaReductionRejected))
			for i := 1; i <= 3; i++ {
				Expect(remote["eqo-"+plane(i)].(*planeClient).actions).To(BeEmpty(), "no member is disturbed")
			}
		})

		It("permits a quota raise on hostPath members without certifying capacity", func() {
			// A fresh no-PVC lab stays viable (#15 RC): its members have no
			// claim to read, so the raise is not blocked on a capacity it
			// cannot prove — and it is never reported as verified either.
			planes(hostPath, func(i int) []client.Object {
				return []client.Object{priorityClass("etcd-multicluster-member")}
			})
			setQuota("8Gi")

			res, _, err := runUpdate()
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}), "the roll starts")
			cond := updatingCondition()
			Expect(cond).NotTo(BeNil())
			Expect(cond.Reason).To(Equal("InPlaceRolling"))
			Expect(cond.Message).NotTo(ContainSubstring(reasonCapacityUnverified))
			Expect(remote["eqo-"+plane(1)].(*planeClient).actions).NotTo(BeEmpty())
		})

		It("blocks a quota raise whose bound claim holds less than twice the quota", func() {
			planes(pvcMember, func(i int) []client.Object { return []client.Object{boundClaim(i, "8Gi")} })
			setQuota("8Gi")

			_, _, err := runUpdate()
			Expect(err).NotTo(HaveOccurred())
			cond := updatingCondition()
			Expect(cond.Reason).To(Equal(reasonInsufficientCapacity))
			Expect(cond.Message).To(ContainSubstring(member(1)))
		})

		It("blocks a quota raise on a claim the member does not own: an orphan never proves capacity", func() {
			planes(pvcMember, func(i int) []client.Object {
				// A same-named claim another Member owns (or nobody owns):
				// bound and big enough, but not this member's.
				claim := boundClaim(i, "32Gi")
				claim.OwnerReferences[0].UID = "someone-elses-uid"
				return []client.Object{claim, priorityClass("etcd-multicluster-member")}
			})
			setQuota("8Gi")

			_, _, err := runUpdate()
			Expect(err).NotTo(HaveOccurred())
			cond := updatingCondition()
			Expect(cond.Reason).To(Equal(reasonCapacityUnverified))
			Expect(cond.Message).To(ContainSubstring("owns"))
			for i := 1; i <= 3; i++ {
				Expect(remote["eqo-"+plane(i)].(*planeClient).actions).To(BeEmpty(), "no member is disturbed")
			}
		})

		It("rejects a TLS lowering a live member already escaped, naming the floor", func() {
			// The quorum's applied state records a TLS 1.3 minimum — a
			// completed roll — and the live members run it. Clearing the
			// workload fields resolves the baseline's 1.2 floor: a lowering
			// the quorum already escaped is rejected with the reason,
			// touching no member (#15 RC).
			planes(pvcMember, func(i int) []client.Object {
				return []client.Object{boundClaim(i, "16Gi"), priorityClass("etcd-multicluster-member")}
			})
			tight, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{
				TLS: etcdclusterv1alpha1.TLSTuningSpec{MinVersion: effectiveconfig.TLSMinVersion13},
			})
			Expect(err).NotTo(HaveOccurred())
			for i := 1; i <= 3; i++ {
				m := memberAt(i)
				m.Spec.EffectiveConfig = tight
				Expect(remote["eqo-"+plane(i)].Update(ctx, m)).To(Succeed())
			}
			q.Status.Tuning.AppliedConfig = tuning.AppliedOf(tight)
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
			// The user clears the workload fields: the baseline's TLS 1.2
			// floor is weaker than what the members run.
			adopt(etcdclusterv1alpha1.TuningSpec{})

			_, _, err = runUpdate()
			Expect(err).NotTo(HaveOccurred())
			cond := updatingCondition()
			Expect(cond).NotTo(BeNil())
			Expect(cond.Reason).To(Equal(reasonTLSDowngradeRejected))
			Expect(cond.Message).To(ContainSubstring(effectiveconfig.TLSMinVersion13))
			for i := 1; i <= 3; i++ {
				Expect(remote["eqo-"+plane(i)].(*planeClient).actions).To(BeEmpty(), "no member is disturbed")
			}
		})

		It("rejects a quota reduction below a partially rolled member's live quota", func() {
			// A partial roll left one member on a higher quota than the
			// applied state records; reverting the spec to the applied
			// value must not silently undo it (#15 RC).
			planes(pvcMember, func(i int) []client.Object {
				return []client.Object{boundClaim(i, "32Gi"), priorityClass("etcd-multicluster-member")}
			})
			raised, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{
				BackendQuota: ptrQuantity("4Gi"),
			})
			Expect(err).NotTo(HaveOccurred())
			m := memberAt(1)
			m.Spec.EffectiveConfig = raised
			Expect(remote["eqo-"+plane(1)].Update(ctx, m)).To(Succeed())
			// The applied state records the lower, pre-roll quota.
			lower, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{})
			Expect(err).NotTo(HaveOccurred())
			applied := tuning.AppliedOf(lower)
			applied.BackendQuota = ptrQuantity("2Gi")
			q.Status.Tuning.AppliedConfig = applied
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
			// The user reverts the spec to the applied quota.
			adopt(etcdclusterv1alpha1.TuningSpec{BackendQuota: ptrQuantity("2Gi")})

			_, _, err = runUpdate()
			Expect(err).NotTo(HaveOccurred())
			cond := updatingCondition()
			Expect(cond.Reason).To(Equal(reasonQuotaReductionRejected))
			Expect(cond.Message).To(ContainSubstring("4294967296"))
			for i := 1; i <= 3; i++ {
				Expect(remote["eqo-"+plane(i)].(*planeClient).actions).To(BeEmpty(), "no member is disturbed")
			}
		})

		Describe("a refusal the declaration no longer earns (#15)", func() {
			It("clears a reverted quota reduction (QuotaReductionRejected) on the next settled pass", func() {
				planes(hostPath, nil)
				setQuota("1Gi")
				refusedThenSettled(reasonQuotaReductionRejected, func() {
					adopt(etcdclusterv1alpha1.TuningSpec{}) // the user reverts the edit
				})
			})

			It("clears a reverted TLS lowering (TLSDowngradeRejected) on the next settled pass", func() {
				planes(pvcMember, func(i int) []client.Object {
					return []client.Object{boundClaim(i, "16Gi"), priorityClass("etcd-multicluster-member")}
				})
				tight, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{
					TLS: etcdclusterv1alpha1.TLSTuningSpec{MinVersion: effectiveconfig.TLSMinVersion13},
				})
				Expect(err).NotTo(HaveOccurred())
				for i := 1; i <= 3; i++ {
					m := memberAt(i)
					m.Spec.EffectiveConfig = tight
					Expect(remote["eqo-"+plane(i)].Update(ctx, m)).To(Succeed())
				}
				q.Status.Tuning.AppliedConfig = tuning.AppliedOf(tight)
				Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
				adopt(etcdclusterv1alpha1.TuningSpec{}) // the baseline's TLS 1.2 floor: a lowering
				refusedThenSettled(reasonTLSDowngradeRejected, func() {
					adopt(etcdclusterv1alpha1.TuningSpec{
						TLS: etcdclusterv1alpha1.TLSTuningSpec{MinVersion: effectiveconfig.TLSMinVersion13},
					})
				})
			})

			It("clears a reverted raise an undersized claim refused (InsufficientCapacity) on the next settled pass", func() {
				planes(pvcMember, func(i int) []client.Object { return []client.Object{boundClaim(i, "8Gi")} })
				setQuota("8Gi")
				refusedThenSettled(reasonInsufficientCapacity, func() {
					adopt(etcdclusterv1alpha1.TuningSpec{})
				})
			})

			It("clears a reverted raise no owned claim could prove (CapacityUnverified) on the next settled pass", func() {
				planes(pvcMember, func(i int) []client.Object {
					claim := boundClaim(i, "32Gi")
					claim.OwnerReferences[0].UID = "someone-elses-uid"
					return []client.Object{claim, priorityClass("etcd-multicluster-member")}
				})
				setQuota("8Gi")
				refusedThenSettled(reasonCapacityUnverified, func() {
					adopt(etcdclusterv1alpha1.TuningSpec{})
				})
			})

			It("clears a reverted priority class a plane did not carry (PriorityClassMissing) on the next settled pass", func() {
				planes(pvcMember, func(i int) []client.Object {
					return []client.Object{boundClaim(i, "16Gi")}
				})
				adopt(etcdclusterv1alpha1.TuningSpec{
					PriorityClassName: "site-etcd-class",
					BackendQuota:      ptrQuantity("2Gi"),
				})
				refusedThenSettled(reasonPriorityClassMissing, func() {
					adopt(etcdclusterv1alpha1.TuningSpec{})
				})
			})

			It("keeps a quota reduction that still applies after an unrelated spec edit", func() {
				planes(hostPath, nil)
				setQuota("1Gi")
				_, _, err := runUpdate()
				Expect(err).NotTo(HaveOccurred())
				Expect(updatingCondition().Reason).To(Equal(reasonQuotaReductionRejected), "premise: the reduction is refused")

				// An unrelated edit: the log level moves, the reduction stays.
				adopt(etcdclusterv1alpha1.TuningSpec{BackendQuota: ptrQuantity("1Gi"), LogLevel: testLogLevelDebug})
				res, _, err := runUpdate()
				Expect(err).NotTo(HaveOccurred())
				Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeueSteady}), "the roll is still blocked")
				cond := updatingCondition()
				Expect(cond).NotTo(BeNil())
				Expect(cond.Status).To(Equal(metav1.ConditionFalse))
				Expect(cond.Reason).To(Equal(reasonQuotaReductionRejected), "the refusal still applies and stands")
				// No member is disturbed. The edit changes the tuning-flag
				// canary's args, so the superseded canary pod (etcd-tuning-*)
				// may be retired; that is the only delete allowed. planeClient
				// records every delete as actDelete but every pod delete also
				// in podDeletes, so a delete beyond the canary pods — a Member
				// or any other object — leaves more actDelete entries than pod
				// deletes. Member creates and patches are never allowed.
				for i := 1; i <= 3; i++ {
					pc := remote["eqo-"+plane(i)].(*planeClient)
					deletes := 0
					for _, a := range pc.actions {
						Expect(a).To(Equal(actDelete), "plane %d: no member is created or patched: %v", i, pc.actions)
						deletes++
					}
					Expect(deletes).To(Equal(len(pc.podDeletes)),
						"plane %d: every delete is a pod delete, never a Member: actions %v, pod deletes %v", i, pc.actions, pc.podDeletes)
					for _, d := range pc.podDeletes {
						Expect(d.name).To(HavePrefix(canaryTuningPrefix),
							"plane %d: only a superseded tuning-flag canary pod is retired, never a member pod", i)
					}
				}
			})

			It("keeps the refusal of a revert under a partially rolled member's higher quota on every pass", func() {
				// The tuning_test partial-roll premise: the applied state and the
				// reverted spec agree on 2 GiB, one member runs 4 GiB. The live
				// distance keeps the pass out of noUpdate, so the refusal is never
				// replaced by a completion the members do not run.
				planes(pvcMember, func(i int) []client.Object {
					return []client.Object{boundClaim(i, "32Gi"), priorityClass("etcd-multicluster-member")}
				})
				raised, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{BackendQuota: ptrQuantity("4Gi")})
				Expect(err).NotTo(HaveOccurred())
				m := memberAt(1)
				m.Spec.EffectiveConfig = raised
				Expect(remote["eqo-"+plane(1)].Update(ctx, m)).To(Succeed())
				lower, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{})
				Expect(err).NotTo(HaveOccurred())
				applied := tuning.AppliedOf(lower)
				applied.BackendQuota = ptrQuantity("2Gi")
				q.Status.Tuning.AppliedConfig = applied
				Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
				adopt(etcdclusterv1alpha1.TuningSpec{BackendQuota: ptrQuantity("2Gi")})

				for pass := 1; pass <= 3; pass++ {
					_, _, err = runUpdate()
					Expect(err).NotTo(HaveOccurred())
					cond := updatingCondition()
					Expect(cond).NotTo(BeNil())
					Expect(cond.Reason).To(Equal(reasonQuotaReductionRejected),
						"pass %d: the refusal stands while a member runs the higher quota", pass)
				}
				for i := 1; i <= 3; i++ {
					Expect(remote["eqo-"+plane(i)].(*planeClient).actions).To(BeEmpty(), "no member is disturbed")
				}
			})
		})

		It("blocks a roll onto a priority class a plane does not carry", func() {
			planes(pvcMember, func(i int) []client.Object {
				return []client.Object{boundClaim(i, "16Gi")}
			})
			// The quota does not move: only the class does.
			adopt(etcdclusterv1alpha1.TuningSpec{
				PriorityClassName: "site-etcd-class",
				BackendQuota:      ptrQuantity("2Gi"),
			})

			_, _, err := runUpdate()
			Expect(err).NotTo(HaveOccurred())
			cond := updatingCondition()
			Expect(cond.Reason).To(Equal(reasonPriorityClassMissing))
			Expect(cond.Message).To(ContainSubstring("site-etcd-class"))
			for i := 1; i <= 3; i++ {
				Expect(remote["eqo-"+plane(i)].(*planeClient).actions).To(BeEmpty())
			}
		})

		It("blocks a roll onto a priority class a plane no longer carries, even unchanged", func() {
			// An image-only roll — the class name did not change — still
			// verifies the class exists on every plane hosting a member:
			// a class deleted after the last roll must never take a voter
			// down (#15 RC). The quorum is a baseline one: its target
			// resolves the member manifests' class.
			q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionBaseline
			planes(pvcMember, func(i int) []client.Object {
				return []client.Object{boundClaim(i, "16Gi")}
			})
			// The image alone moves.
			q.Spec.Image = tunNextImage
			Expect(k8sClient.Update(ctx, q)).To(Succeed())
			q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: q.Spec.Image, EtcdVersion: fixtureVersion}
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())

			_, _, err := runUpdate()
			Expect(err).NotTo(HaveOccurred())
			cond := updatingCondition()
			Expect(cond).NotTo(BeNil())
			Expect(cond.Reason).To(Equal(reasonPriorityClassMissing))
			Expect(cond.Message).To(ContainSubstring("etcd-multicluster-member"))
			for i := 1; i <= 3; i++ {
				Expect(remote["eqo-"+plane(i)].(*planeClient).actions).To(BeEmpty())
			}
		})

		It("blocks a new voter under a quota reduction before any learner is admitted", func() {
			planes(hostPath, nil)
			// A legacy quorum whose members run the 2 GiB binary default:
			// the target's 1 GiB quota is a reduction.
			setQuota("1Gi")

			// The membership phase sees a missing voter: the probe answers
			// a two-voter membership, so the third member is about to be
			// added.
			fc := &fakeCluster{}
			for i := 1; i <= 2; i++ {
				fc.members = append(fc.members, voter(uint64(i), member(i), peerURL(i)))
			}
			r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
				[]memberPlacement) (quorumProbe, error) {
				return fc, nil
			}
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			handled, res, _, err := r.reconcileMembershipPhase(ctx, q, ps)
			Expect(err).NotTo(HaveOccurred())
			Expect(handled).To(BeTrue())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeueSteady}))
			Expect(fc.added).To(BeEmpty(), "no learner is admitted under a refused target")
			var live etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
			c := meta.FindStatusCondition(live.Status.Conditions, conditionScaling)
			Expect(c).NotTo(BeNil())
			Expect(c.Status).To(Equal(metav1.ConditionFalse))
			Expect(c.Reason).To(Equal(reasonQuotaReductionRejected))
		})

		// The membership a spare receives is gated on the spare's own
		// evidence (#15 CY): a learner shell is never projected, a learner
		// never registered, and a dead retiree never removed for a
		// successor whose destination the canary has not proven.
		It("gates the membership a spare receives before its learner is projected or admitted", func() {
			// A running quorum grows onto a spare plane the selector
			// admitted (#15 CY): the membership phase executes BEFORE the
			// update phase, so nothing has verified the spare for the image
			// and args the joiner would run. The destination gate probes the
			// spare first — ensuring the owned fleet namespace without
			// projecting a Member just to bootstrap it — and until the probe
			// answers, no learner shell is projected and no learner is
			// registered.
			// The canary's controller-enforced budget is generous here: the
			// probe is settled by hand between the two passes, and a
			// production pass reads it well inside the real gate budget.
			r.updateGateTimeout = time.Hour
			for _, i := range []int{1, 2} {
				newPlane(i, liveMember(i, tunImage))
			}
			spare := newPlane(4)
			spare.canaryVersion = "" // the probe never settles on its own
			for _, name := range []string{tunQuorum + "-ca-tls", member(4) + "-tls"} {
				secret := &corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fixtureNamespace},
					Data:       map[string][]byte{testCACertKey: []byte("ca"), testCertKey: []byte("crt"), testPrivateKeyFile: []byte("key")},
				}
				Expect(k8sClient.Create(ctx, secret)).To(Succeed())
				DeferCleanup(func() { _ = k8sClient.Delete(ctx, secret) })
			}
			current := []etcdclusterv1alpha1.PlacementMember{
				{Name: plane(1), Member: member(1)}, {Name: plane(2), Member: member(2)},
			}
			q.Status.Placement.Current = current
			q.Status.Placement.Target = append(append([]etcdclusterv1alpha1.PlacementMember{}, current...),
				etcdclusterv1alpha1.PlacementMember{Name: plane(4), Member: member(4)})
			persistLegacy()
			fc := &fakeCluster{nextLearnr: 9}
			for i := 1; i <= 2; i++ {
				fc.members = append(fc.members, voter(uint64(i), member(i), peerURL(i)))
			}
			r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
				[]memberPlacement) (quorumProbe, error) {
				return fc, nil
			}

			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			handled, res, _, err := r.reconcileMembershipPhase(ctx, q, ps)
			Expect(err).NotTo(HaveOccurred())
			Expect(handled).To(BeTrue())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}),
				"the pass waits for the destination probe")
			Expect(fc.added).To(BeEmpty(), "no learner is admitted onto an unproven spare")
			var live etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
			c := meta.FindStatusCondition(live.Status.Conditions, conditionScaling)
			Expect(c).NotTo(BeNil())
			Expect(c.Status).To(Equal(metav1.ConditionTrue))
			Expect(c.Reason).To(Equal("AwaitingDestinationProbe"))

			By("the probe runs in the owned fleet namespace the gate itself created, with no Member projected to bootstrap it")
			nsName := planeNS(fixtureNamespace, tunQuorum)
			var ns corev1.Namespace
			Expect(spare.Get(ctx, client.ObjectKey{Name: nsName}, &ns)).To(Succeed())
			var pods corev1.PodList
			Expect(spare.List(ctx, &pods, client.InNamespace(nsName),
				client.MatchingLabels{canaryLabel: canaryEtcdVersion})).To(Succeed())
			Expect(pods.Items).To(HaveLen(1), "the destination is genuinely probed")
			var members memberv1alpha1.MemberList
			Expect(spare.List(ctx, &members, client.InNamespace(nsName))).To(Succeed())
			Expect(members.Items).To(BeEmpty(), "no Member is projected just to bootstrap the namespace")

			By("once the probe answers, the learner shell is placed onto the proven spare")
			pod := &pods.Items[0]
			pod.Status = corev1.PodStatus{
				Phase: corev1.PodSucceeded,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: canaryContainer,
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
						ExitCode: 0, Message: versionOutput(fixtureVersion),
					}},
				}},
			}
			Expect(spare.Status().Update(ctx, pod)).To(Succeed())

			ps, err = r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			_, _, _, err = r.reconcileMembershipPhase(ctx, q, ps)
			Expect(err).NotTo(HaveOccurred())
			var shell memberv1alpha1.Member
			Expect(spare.Get(ctx, client.ObjectKey{Namespace: nsName, Name: member(4)}, &shell)).To(Succeed(),
				"the shell is projected onto the proven spare")
			Expect(shell.Spec.Image).To(Equal(tunImage))
			Expect(shell.Spec.InitialClusterState).To(Equal(clusterStateExisting))
			Expect(fc.added).To(BeEmpty(),
				"the learner registration still waits for the pod to be scheduled and adopted")
		})

		It("refuses the membership a spare whose probe rejects the tuning flags", func() {
			// A tuned quorum grows onto a spare whose nodes cannot run the
			// flags the joiner would render: the refusal names the spare and
			// nothing is projected or admitted there (#15 CY).
			for _, i := range []int{1, 2} {
				newPlane(i, liveMember(i, tunImage), priorityClass("etcd-multicluster-member"))
			}
			spare := newPlane(4, priorityClass("etcd-multicluster-member"))
			spare.tuningFlagRejected = true
			current := []etcdclusterv1alpha1.PlacementMember{
				{Name: plane(1), Member: member(1)}, {Name: plane(2), Member: member(2)},
			}
			q.Status.Placement.Current = current
			q.Status.Placement.Target = append(append([]etcdclusterv1alpha1.PlacementMember{}, current...),
				etcdclusterv1alpha1.PlacementMember{Name: plane(4), Member: member(4)})
			persistLegacy()
			// The quorum adopted the workload baseline: the joiner would
			// carry a resolved effective configuration.
			q.Spec.Tuning = etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("500m")},
			}
			Expect(k8sClient.Update(ctx, q)).To(Succeed())
			q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionBaseline
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
			fc := &fakeCluster{nextLearnr: 9}
			for i := 1; i <= 2; i++ {
				fc.members = append(fc.members, voter(uint64(i), member(i), peerURL(i)))
			}
			r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
				[]memberPlacement) (quorumProbe, error) {
				return fc, nil
			}

			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			_, _, _, err = r.reconcileMembershipPhase(ctx, q, ps)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(plane(4)), "the refusal names the destination")
			Expect(fc.added).To(BeEmpty(), "no learner is admitted onto a refused spare")
			var members memberv1alpha1.MemberList
			Expect(spare.List(ctx, &members, client.InNamespace(planeNS(fixtureNamespace, tunQuorum)))).To(Succeed())
			Expect(members.Items).To(BeEmpty(), "no Member is projected onto the refused spare")
			var live etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
			c := meta.FindStatusCondition(live.Status.Conditions, conditionImageVerified)
			Expect(c).NotTo(BeNil())
			Expect(c.Status).To(Equal(metav1.ConditionFalse))
			Expect(c.Reason).To(Equal(reasonTuningUnsupported))
			sc := meta.FindStatusCondition(live.Status.Conditions, conditionScaling)
			Expect(sc).NotTo(BeNil())
			Expect(sc.Reason).To(Equal("MembershipError"))
		})

		It("holds a dead retiree's removal while its successor's destination is unproven", func() {
			// The dead-retiree exception removes an unreachable voter so its
			// successor can join (#24): removing it shrinks the quorum for a
			// successor that may never join its destination, so the
			// successor's plane is proven BEFORE the retiree leaves (#15
			// CY). A same-plane successor needs no probe — the retiree
			// itself ran there — but this successor is cross-plane, on a
			// plane in neither current nor target, the shape the successor
			// record carries.
			r.updateGateTimeout = time.Hour
			for i := 1; i <= 3; i++ {
				newPlane(i, liveMember(i, tunImage))
			}
			spare := newPlane(4)
			spare.canaryVersion = "" // the destination probe never settles
			for _, name := range []string{tunQuorum + "-ca-tls", member(4) + "-tls"} {
				secret := &corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fixtureNamespace},
					Data:       map[string][]byte{testCACertKey: []byte("ca"), testCertKey: []byte("crt"), testPrivateKeyFile: []byte("key")},
				}
				Expect(k8sClient.Create(ctx, secret)).To(Succeed())
				DeferCleanup(func() { _ = k8sClient.Delete(ctx, secret) })
			}
			succ := liveMember(4, tunImage)
			succ.Annotations = map[string]string{successorOfAnnotation: member(1)}
			Expect(spare.Create(ctx, succ)).To(Succeed())
			q.Status.Placement.Current = []etcdclusterv1alpha1.PlacementMember{
				{Name: plane(1), Member: member(1)},
				{Name: plane(2), Member: member(2)},
				{Name: plane(3), Member: member(3)},
			}
			q.Status.Placement.Target = []etcdclusterv1alpha1.PlacementMember{
				{Name: plane(2), Member: member(2)},
				{Name: plane(3), Member: member(3)},
			}
			persistLegacy()
			g := &gapCluster{
				fakeCluster: &fakeCluster{nextLearnr: 9},
				statuses:    map[string]*clientv3.StatusResponse{},
			}
			for i := 1; i <= 3; i++ {
				m := voter(uint64(i), member(i), peerURL(i))
				m.ClientURLs = []string{clientEp(i)}
				g.members = append(g.members, m)
			}
			// The retiree is dead; the survivors answer with their leader.
			for i := 2; i <= 3; i++ {
				g.statuses[clientEp(i)] = &clientv3.StatusResponse{
					Version: fixtureVersion, Leader: 2,
					Header: &etcdserverpb.ResponseHeader{MemberId: uint64(i), ClusterId: fixtureClusterID},
				}
			}
			r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
				[]memberPlacement) (quorumProbe, error) {
				return g, nil
			}

			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			handled, res, _, err := r.reconcileMembershipPhase(ctx, q, ps)
			Expect(err).NotTo(HaveOccurred())
			Expect(handled).To(BeTrue())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}),
				"the pass waits for the destination probe")
			Expect(g.removed).To(BeEmpty(),
				"the dead retiree stays in raft while its successor's destination is unproven")
			Expect(g.members).To(HaveLen(3), "the quorum is not shrunk for an unproven successor")
			var holdLive etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &holdLive)).To(Succeed())
			holdCond := meta.FindStatusCondition(holdLive.Status.Conditions, conditionScaling)
			Expect(holdCond).NotTo(BeNil())
			Expect(holdCond.Reason).To(Equal("AwaitingDestinationProbe"))

			By("once the destination is proven, the retiree leaves remove-first")
			var pods corev1.PodList
			Expect(spare.List(ctx, &pods, client.InNamespace(planeNS(fixtureNamespace, tunQuorum)),
				client.MatchingLabels{canaryLabel: canaryEtcdVersion})).To(Succeed())
			Expect(pods.Items).To(HaveLen(1), "the destination probe was created while holding")
			pod := &pods.Items[0]
			pod.Status = corev1.PodStatus{
				Phase: corev1.PodSucceeded,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: canaryContainer,
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
						ExitCode: 0, Message: versionOutput(fixtureVersion),
					}},
				}},
			}
			Expect(spare.Status().Update(ctx, pod)).To(Succeed())

			ps, err = r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			_, _, _, err = r.reconcileMembershipPhase(ctx, q, ps)
			// The removal proceeds; the successor's join then runs its own
			// learner flow against the proven destination.
			Expect(err).NotTo(HaveOccurred())
			Expect(g.removed).To(Equal([]uint64{1}),
				"the proven destination lets the dead retiree leave remove-first")
		})

		It("holds a removal whose surviving evidence is a voter no placement holds, and proceeds once an expected survivor answers", func() {
			// The mutation gate's threshold is the ACTUAL current voting
			// roster minus the actual target (#15 CY): a stray voter the
			// quorum accumulated out-of-band counts in it. But only the
			// answers of the step's expected surviving placements are
			// EVIDENCE: the stray answering is never proof, so with one
			// expected survivor silent the dead retiree's removal holds;
			// once the survivor answers, the shrink completes and the
			// stray is cleaned up after it.
			for i := 1; i <= 3; i++ {
				newPlane(i, liveMember(i, tunImage))
			}
			q.Spec.Members = 1
			q.Status.Placement.Target = []etcdclusterv1alpha1.PlacementMember{
				{Name: plane(3), Member: member(3)},
			}
			persistLegacy()
			g := &gapCluster{
				fakeCluster: &fakeCluster{nextLearnr: 9},
				statuses:    map[string]*clientv3.StatusResponse{},
			}
			// The stray is listed FIRST, so the shrink loop removes it
			// before the retiring seat it would otherwise inflate.
			stray := voter(9, tunQuorum+"-stray", peerURL(9))
			stray.ClientURLs = []string{clientEp(9)}
			g.members = append(g.members, stray)
			for i := 1; i <= 3; i++ {
				m := voter(uint64(i), member(i), peerURL(i))
				m.ClientURLs = []string{clientEp(i)}
				g.members = append(g.members, m)
			}
			answer := func(id int) *clientv3.StatusResponse {
				return &clientv3.StatusResponse{
					Version: fixtureVersion, Leader: 3, // member 3 leads throughout
					Header: &etcdserverpb.ResponseHeader{MemberId: uint64(id), ClusterId: fixtureClusterID},
				}
			}
			g.statuses[clientEp(2)] = answer(2) // the one answering expected survivor
			g.statuses[clientEp(9)] = answer(9) // the stray: answering, but no placement holds it
			r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
				[]memberPlacement) (quorumProbe, error) {
				return g, nil
			}

			By("the stray's answer never proves the quorum the removal leaves")
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			handled, res, _, err := r.reconcileMembershipPhase(ctx, q, ps)
			Expect(err).NotTo(HaveOccurred())
			Expect(handled).To(BeTrue())
			Expect(res.RequeueAfter).To(BeNumerically(">", 0), "the held removal requeues through the backoff")
			Expect(g.removed).To(BeEmpty(),
				"the retiree stays in raft: one expected survivor plus a stray is not a proven majority")
			Expect(g.members).To(HaveLen(4))
			var live etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
			c := meta.FindStatusCondition(live.Status.Conditions, conditionScaling)
			Expect(c).NotTo(BeNil())
			Expect(c.Status).To(Equal(metav1.ConditionTrue))
			Expect(c.Reason).To(Equal(reasonAwaitingHealthyQuorum))
			Expect(c.Message).To(ContainSubstring("answered distinctly"))

			By("the expected survivor answers: the shrink completes and the stray is cleaned up")
			g.statuses[clientEp(3)] = answer(3)
			r.membershipBackoff.reset(clusterKey(q))
			ps, err = r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			handled, _, _, err = r.reconcileMembershipPhase(ctx, q, ps)
			Expect(err).NotTo(HaveOccurred())
			Expect(handled).To(BeFalse(), "the membership converged")
			Expect(g.removed).To(Equal([]uint64{1, 9, 2}),
				"the retiree leaves on the expected survivors' evidence, the stray after it, and the last seat last")
			Expect(g.members).To(HaveLen(1))
		})

		It("never removes the last voter: an empty surviving roster is held, learner or not", func() {
			// A single-voter quorum whose member died between its
			// successor's join and its promotion: the dead-predecessor
			// exception would remove the lone voter so the successor could
			// join, leaving a learner that no quorum can ever promote —
			// the stranded one-voter quorum of ADR-0050. The destination
			// preflight runs FIRST, exactly as for any cross-plane
			// successor; only once the plane is proven does the removal
			// gate run, and its threshold — the actual roster minus the
			// actual target — holds no voter but the target, which is
			// never a valid quorum to mutate (#15 CY).
			r.updateGateTimeout = time.Hour
			newPlane(1, liveMember(1, tunImage))
			cross := liveMember(2, tunImage)
			cross.Annotations = map[string]string{successorOfAnnotation: member(1)}
			spare := newPlane(2, cross)
			// The hub PKI secrets the destination preflight copies.
			for _, name := range []string{tunQuorum + "-ca-tls", member(2) + "-tls"} {
				secret := &corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fixtureNamespace},
					Data:       map[string][]byte{testCACertKey: []byte("ca"), testCertKey: []byte("crt"), testPrivateKeyFile: []byte("key")},
				}
				Expect(k8sClient.Create(ctx, secret)).To(Succeed())
				DeferCleanup(func() { _ = k8sClient.Delete(ctx, secret) })
			}
			current := []etcdclusterv1alpha1.PlacementMember{{Name: plane(1), Member: member(1)}}
			q.Spec.Members = 1
			q.Status.Placement.Current = current
			q.Status.Placement.Target = append([]etcdclusterv1alpha1.PlacementMember{}, current...)
			persistLegacy()
			g := &gapCluster{
				fakeCluster: &fakeCluster{nextLearnr: 9},
				statuses:    map[string]*clientv3.StatusResponse{},
			}
			pred := voter(1, member(1), peerURL(1))
			pred.ClientURLs = []string{clientEp(1)}
			g.members = append(g.members, pred)
			learner := voter(10, member(2), peerURL(2))
			learner.IsLearner = true
			learner.ClientURLs = []string{clientEp(2)}
			g.members = append(g.members, learner)
			// The lone voter is dead; the learner it feeds answers, naming
			// its leader — the answer is attributed, but a learner never
			// votes, so the roster holds only the departing member.
			g.statuses[clientEp(2)] = &clientv3.StatusResponse{
				Version: fixtureVersion, Leader: 1, IsLearner: true,
				Header: &etcdserverpb.ResponseHeader{MemberId: 10, ClusterId: fixtureClusterID},
			}
			r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
				[]memberPlacement) (quorumProbe, error) {
				return g, nil
			}

			By("the normal destination preflight holds the pass first: nothing is removed")
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			handled, res, _, err := r.reconcileMembershipPhase(ctx, q, ps)
			Expect(err).NotTo(HaveOccurred())
			Expect(handled).To(BeTrue())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}), "the pass waits for the destination probe")
			Expect(g.removed).To(BeEmpty(), "the lone voter is not removed behind an unproven destination")

			By("the canary answered: the removal is held by the empty-voter-set rule, nothing promoted")
			var pods corev1.PodList
			Expect(spare.List(ctx, &pods, client.InNamespace(planeNS(fixtureNamespace, tunQuorum)),
				client.MatchingLabels{canaryLabel: canaryEtcdVersion})).To(Succeed())
			Expect(pods.Items).To(HaveLen(1), "the destination probe was created while holding")
			pod := &pods.Items[0]
			pod.Status = corev1.PodStatus{
				Phase: corev1.PodSucceeded,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: canaryContainer,
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
						ExitCode: 0, Message: versionOutput(fixtureVersion),
					}},
				}},
			}
			Expect(spare.Status().Update(ctx, pod)).To(Succeed())

			ps, err = r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			handled, res, _, err = r.reconcileMembershipPhase(ctx, q, ps)
			Expect(err).NotTo(HaveOccurred())
			Expect(handled).To(BeTrue())
			Expect(res.RequeueAfter).To(BeNumerically(">", 0), "the held removal requeues through the backoff")
			Expect(g.removed).To(BeEmpty(),
				"the lone voter stays in raft: removing it would strand the successor's learner with no quorum")
			Expect(g.members).To(HaveLen(2), "the quorum is never emptied")
			Expect(g.members[1].IsLearner).To(BeTrue(), "the successor is never implicitly promoted")
			var live etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
			c := meta.FindStatusCondition(live.Status.Conditions, conditionScaling)
			Expect(c).NotTo(BeNil())
			Expect(c.Status).To(Equal(metav1.ConditionTrue))
			Expect(c.Reason).To(Equal(reasonAwaitingHealthyQuorum))
			Expect(c.Message).To(ContainSubstring("empty voter set"))
		})

		It("shrinks 3 -> 1 one seat at a time, counting the seats that remain for each step", func() {
			// The transitional rule (#15 CY): a 3 -> 1 shrink removes one
			// seat at a time, and the step's survivors are the seats that
			// REMAIN for it — the later target is still a voter now, so
			// its answer legitimately counts — never the final desired
			// placement alone, which would hold the first step forever.
			for i := 1; i <= 3; i++ {
				newPlane(i, liveMember(i, tunImage))
			}
			q.Spec.Members = 1
			q.Status.Placement.Target = []etcdclusterv1alpha1.PlacementMember{
				{Name: plane(3), Member: member(3)},
			}
			persistLegacy()
			g := &gapCluster{
				fakeCluster: &fakeCluster{nextLearnr: 9},
				statuses:    map[string]*clientv3.StatusResponse{},
			}
			for i := 1; i <= 3; i++ {
				m := voter(uint64(i), member(i), peerURL(i))
				m.ClientURLs = []string{clientEp(i)}
				g.members = append(g.members, m)
				g.statuses[clientEp(i)] = &clientv3.StatusResponse{
					Version: fixtureVersion, Leader: 3, // member 3 leads throughout
					Header: &etcdserverpb.ResponseHeader{MemberId: uint64(i), ClusterId: fixtureClusterID},
				}
			}
			r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
				[]memberPlacement) (quorumProbe, error) {
				return g, nil
			}

			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			handled, _, _, err := r.reconcileMembershipPhase(ctx, q, ps)
			Expect(err).NotTo(HaveOccurred())
			Expect(handled).To(BeFalse(), "the membership converged")
			// Step one needs a majority of the two seats it leaves — both
			// answer, the later target included; step two then leaves the
			// lone survivor its own majority.
			Expect(g.removed).To(Equal([]uint64{1, 2}),
				"one seat at a time, in order, each step proven by the seats that remain")
			Expect(g.members).To(HaveLen(1))
		})

		It("refuses a roll onto an image whose binary rejects a tuning flag", func() {
			// A same-semver asset built without a flag fails the preflight
			// on the disposable canary, before any member is disturbed —
			// never by etcd semver alone (#15 RC).
			planes(hostPath, func(i int) []client.Object {
				return []client.Object{priorityClass("etcd-multicluster-member")}
			})
			adopt(etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("500m")},
			})
			for i := 1; i <= 3; i++ {
				remote["eqo-"+plane(i)].(*planeClient).tuningFlagRejected = true
			}

			_, _, err := runUpdate()
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("does not support the tuning policy"))
			Expect(err.Error()).To(ContainSubstring("-bogus-tuning-flag"))
			for i := 1; i <= 3; i++ {
				Expect(remote["eqo-"+plane(i)].(*planeClient).actions).To(BeEmpty(), "no member is disturbed")
			}
			var live etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
			c := meta.FindStatusCondition(live.Status.Conditions, conditionImageVerified)
			Expect(c).NotTo(BeNil())
			Expect(c.Status).To(Equal(metav1.ConditionFalse))
			Expect(c.Reason).To(Equal(reasonTuningUnsupported))
		})

		It("probes no flags for a legacy quorum's image-only roll", func() {
			// The preflight is a pure function of image and args; a legacy
			// quorum carries no configuration and probes nothing.
			planes(hostPath, nil)
			q.Spec.Image = tunNextImage
			Expect(k8sClient.Update(ctx, q)).To(Succeed())
			q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: q.Spec.Image, EtcdVersion: fixtureVersion}
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
			for i := 1; i <= 3; i++ {
				remote["eqo-"+plane(i)].(*planeClient).canaryVersion = ""
			}

			res, _, err := runUpdate()
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}), "the ordinary image roll runs; no flag probe exists")
		})

		It("holds a roll whose priority-class read the plane refuses, never passing silently", func() {
			// The remote control identity holds only get on
			// priorityclasses (#15 RC). A plane refusing that read holds
			// the roll with the error — the roll never proceeds as if the
			// class existed. hostPath members keep the per-voter capacity
			// check out of the way: it is the class read this test holds.
			planes(hostPath, func(i int) []client.Object {
				return []client.Object{priorityClass("etcd-multicluster-member")}
			})
			for i := 1; i <= 3; i++ {
				pc := remote["eqo-"+plane(i)].(*planeClient)
				pc.Client = &forbiddenReads{Client: pc.Client}
			}
			// A config-only roll with an equal quota: the class read is
			// the guard's plane proof.
			applied, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("400m")},
			})
			Expect(err).NotTo(HaveOccurred())
			q.Status.Tuning.AppliedConfig = tuning.AppliedOf(applied)
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
			adopt(etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("500m")},
			})

			_, _, err = runUpdate()
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("reading the priority class"))
			Expect(err.Error()).To(ContainSubstring("lacks the get verb"))
			for i := 1; i <= 3; i++ {
				Expect(remote["eqo-"+plane(i)].(*planeClient).actions).To(BeEmpty(), "no member is disturbed")
			}
		})

		It("holds a quota raise whose data-claim read the plane refuses, never certifying capacity", func() {
			planes(pvcMember, func(i int) []client.Object {
				return []client.Object{boundClaim(i, "16Gi"), priorityClass("etcd-multicluster-member")}
			})
			for i := 1; i <= 3; i++ {
				pc := remote["eqo-"+plane(i)].(*planeClient)
				pc.Client = &forbiddenReads{Client: pc.Client}
			}
			setQuota("8Gi")

			_, _, err := runUpdate()
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("reading the data claim"))
			Expect(err.Error()).To(ContainSubstring("lacks the get verb"))
			for i := 1; i <= 3; i++ {
				Expect(remote["eqo-"+plane(i)].(*planeClient).actions).To(BeEmpty(), "no member is disturbed")
			}
		})

		It("rolls the configuration through data-retaining replacement, successor by successor", func() {
			planes(pvcMember, func(i int) []client.Object {
				return []client.Object{boundClaim(i, "16Gi"), priorityClass("etcd-multicluster-member")}
			})
			// A config-only edit: same image, same delivered rung.
			adopt(etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("500m")},
			})
			target := mustTarget(q)
			Expect(target).NotTo(BeNil(), "the adopted quorum resolves a target")

			res, _, err := runUpdate()
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}), "one member per pass")

			// The first member's successor carries the target
			// configuration; its retained claim and identity stand.
			m := memberAt(1)
			Expect(m.Spec.Image).To(Equal(tunImage), "the image does not move in a config-only roll")
			Expect(m.Spec.EffectiveConfig).To(Equal(target))
			Expect(m.Annotations).To(HaveKey(memberv1alpha1.AnnotationReplacedFrom), "data retained")
			Expect(m.Spec.VolumeClaimTemplates).To(Equal(pvcMember(1).Spec.VolumeClaimTemplates))

			// The in-flight intent carried the target configuration too
			// (#56): a pass that ends mid-step recovers it. The step
			// clears the intent once the successor exists, so only its
			// absence is asserted here — the successor's own spec is the
			// config the intent would have recovered.
			var live etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
			_, ok, err := parseInPlaceIntent(&live)
			Expect(err).NotTo(HaveOccurred())
			Expect(ok).To(BeFalse(), "the step cleared its intent once the successor existed")

			// The other members are untouched this pass.
			for _, i := range []int{2, 3} {
				Expect(memberAt(i).Spec.EffectiveConfig).To(BeNil())
			}
		})

		It("completes a config-only roll whose every member already runs the target", func() {
			planes(pvcMember, func(i int) []client.Object {
				return []client.Object{boundClaim(i, "16Gi"), priorityClass("etcd-multicluster-member")}
			})
			adopt(etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("500m")},
			})
			target := mustTarget(q)
			// Every member already carries the target configuration — and
			// proves it — the state after a completed roll.
			for i := 1; i <= 3; i++ {
				m := pvcMember(i)
				m.Spec.EffectiveConfig = target
				settle(m)
				remote["eqo-"+plane(i)] = &planeClient{
					Client: fake.NewClientBuilder().WithScheme(remoteScheme()).
						WithObjects(m, boundClaim(i, "16Gi"), priorityClass("etcd-multicluster-member")).Build(),
					canaryVersion: fixtureVersion,
				}
			}

			_, st, err := runUpdate()
			Expect(err).NotTo(HaveOccurred())
			Expect(st.Tuning.AppliedConfig.Configured()).To(BeTrue(), "the applied state advances with the roll")
			Expect(tuning.Equal(st.Tuning.AppliedConfig, tuning.AppliedOf(target))).To(BeTrue())
			cond := updatingCondition()
			Expect(cond).NotTo(BeNil())
			Expect(cond.Reason).To(Equal("Completed"))
		})

		It("rolls a failed config step back to the applied configuration", func() {
			// The baseline class a tuned successor's pod depends on: the
			// guard verifies it exists before any step disturbs a voter.
			planes(hostPath, func(i int) []client.Object {
				return []client.Object{priorityClass("etcd-multicluster-member")}
			})
			// The quorum has an applied configuration: an earlier roll
			// completed it (recorded), then the user asked for a new one.
			// The applied state reaches the reconciler through the API
			// server, the way a real pass persisted it.
			applied, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("400m")},
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(applied).NotTo(BeNil())
			q.Status.Tuning.AppliedConfig = tuning.AppliedOf(applied)
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
			for i := 1; i <= 3; i++ {
				m := liveMember(i, tunImage)
				m.Spec.EffectiveConfig = applied
				remote["eqo-"+plane(i)] = &planeClient{
					Client: fake.NewClientBuilder().WithScheme(remoteScheme()).
						WithObjects(m, priorityClass("etcd-multicluster-member")).Build(),
					canaryVersion: fixtureVersion,
				}
			}
			// The plane never settles a successor onto the target: the
			// step's gate can never hold, so the deadline rolls it back.
			adopt(etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("600m")},
			})
			for i := 1; i <= 3; i++ {
				remote["eqo-"+plane(i)].(*planeClient).settle = func(m *memberv1alpha1.Member) {
					m.Status.Image = m.Spec.Image
					m.Status.NodeName = m.Spec.Advertisement.NodeName
					m.Status.NodeIP = m.Spec.Advertisement.Address
					m.Status.ClientNodePort, m.Status.PeerNodePort = tunClientPort, tunPeerPort
					m.Status.EtcdVersion = fixtureVersion
					// No PodRunning condition: the pod never turns ready.
				}
				remote["eqo-"+plane(i)].(*planeClient).age = 2 * time.Hour
			}

			_, _, err = runUpdate()
			Expect(err).NotTo(HaveOccurred())
			_, _, err = runUpdate()
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("health gate failed for " + member(1)))
			m := memberAt(1)
			Expect(m.Spec.EffectiveConfig).To(Equal(applied), "the rollback restores the applied configuration")
			Expect(m.Spec.Image).To(Equal(tunImage))
		})

		It("rolls a step back whose successor never proves the configuration it runs", func() {
			// A successor that is ready but reports no appliedConfigHash —
			// an older member operator, or a render the proof does not
			// cover — never satisfies the gate: the step is rolled back
			// and the applied state does not advance (#15 RC).
			planes(hostPath, func(i int) []client.Object {
				return []client.Object{priorityClass("etcd-multicluster-member")}
			})
			applied, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("400m")},
			})
			Expect(err).NotTo(HaveOccurred())
			q.Status.Tuning.AppliedConfig = tuning.AppliedOf(applied)
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
			for i := 1; i <= 3; i++ {
				m := liveMember(i, tunImage)
				m.Spec.EffectiveConfig = applied
				remote["eqo-"+plane(i)] = &planeClient{
					Client: fake.NewClientBuilder().WithScheme(remoteScheme()).
						WithObjects(m, priorityClass("etcd-multicluster-member")).Build(),
					canaryVersion: fixtureVersion,
				}
			}
			adopt(etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("600m")},
			})
			// The plane settles the successor ready on the target image —
			// with a live pod, but no appliedConfigHash.
			for i := 1; i <= 3; i++ {
				remote["eqo-"+plane(i)].(*planeClient).settle = func(m *memberv1alpha1.Member) {
					m.Status.Image = m.Spec.Image
					m.Status.NodeName = m.Spec.Advertisement.NodeName
					m.Status.NodeIP = m.Spec.Advertisement.Address
					m.Status.ClientNodePort, m.Status.PeerNodePort = tunClientPort, tunPeerPort
					m.Status.EtcdVersion = fixtureVersion
					m.Status.PodUID = fmt.Sprintf("pod-uid-%s", m.Name)
					m.Status.Conditions = []metav1.Condition{{
						Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
					}}
					m.Status.AppliedConfigHash = "" // the proof never arrives
				}
				remote["eqo-"+plane(i)].(*planeClient).age = 2 * time.Hour
			}

			_, _, err = runUpdate()
			Expect(err).NotTo(HaveOccurred())
			_, _, err = runUpdate()
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("health gate failed for " + member(1)))
			Expect(err.Error()).To(ContainSubstring("does not prove"))
			m := memberAt(1)
			Expect(m.Spec.EffectiveConfig).To(Equal(applied), "the rollback restores the applied configuration")
			var live etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
			Expect(tuning.Equal(live.Status.Tuning.AppliedConfig, tuning.AppliedOf(applied))).To(BeTrue(),
				"the applied state never advances on an unproven configuration")
		})

		// The rollback gate (#15 RC): the ACTUAL successor spec a rollback
		// would run is judged before any recovery intent is constructed.
		// Restoring the applied state must never lower the quota or the
		// minimum TLS below, or broaden the explicit suite set beyond, what
		// the quorum's voters already run — a partially rolled member's
		// stronger settings included. An unsafe rollback freezes the member
		// on its target with a durable refusal: nothing is disturbed.
		Describe("gating the rollback's successor spec", func() {
			// seedApplied rolls a failed step toward the given target over a
			// quorum that completed a roll of the given applied policy: the
			// plane never settles the successor, so the step's deadline is
			// what the second pass acts on.
			seedApplied := func(appliedSpec, targetSpec etcdclusterv1alpha1.TuningSpec) (
				*memberv1alpha1.MemberEffectiveConfig, *memberv1alpha1.MemberEffectiveConfig) {

				planes(hostPath, func(i int) []client.Object {
					return []client.Object{priorityClass("etcd-multicluster-member")}
				})
				applied, err := tuning.Resolve(appliedSpec)
				Expect(err).NotTo(HaveOccurred())
				q.Status.Tuning.AppliedConfig = tuning.AppliedOf(applied)
				Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
				for i := 1; i <= 3; i++ {
					m := liveMember(i, tunImage)
					m.Spec.EffectiveConfig = applied
					remote["eqo-"+plane(i)] = &planeClient{
						Client: fake.NewClientBuilder().WithScheme(remoteScheme()).
							WithObjects(m, priorityClass("etcd-multicluster-member")).Build(),
						canaryVersion: fixtureVersion,
					}
				}
				adopt(targetSpec)
				for i := 1; i <= 3; i++ {
					pc := remote["eqo-"+plane(i)].(*planeClient)
					pc.settle = func(m *memberv1alpha1.Member) {
						m.Status.Image = m.Spec.Image
						m.Status.NodeName = m.Spec.Advertisement.NodeName
						m.Status.NodeIP = m.Spec.Advertisement.Address
						m.Status.ClientNodePort, m.Status.PeerNodePort = tunClientPort, tunPeerPort
						m.Status.EtcdVersion = fixtureVersion
						// No PodRunning condition: the pod never turns ready.
					}
					pc.age = 2 * time.Hour
				}
				target, err := tuning.Resolve(targetSpec)
				Expect(err).NotTo(HaveOccurred())
				return applied, target
			}

			freezeAssertions := func(applied, target *memberv1alpha1.MemberEffectiveConfig) {
				_, _, err := runUpdate()
				Expect(err).NotTo(HaveOccurred())
				_, _, err = runUpdate()
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("the rollback is refused"), err.Error())
				m := memberAt(1)
				Expect(m.Spec.EffectiveConfig).To(Equal(target), "the member freezes on its target")
				// No recovery intent was constructed: the successor the
				// first pass created is the last write the plane saw.
				var live etcdclusterv1alpha1.EtcdCluster
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
				_, ok, ierr := parseInPlaceIntent(&live)
				Expect(ierr).NotTo(HaveOccurred())
				Expect(ok).To(BeFalse(), "no recovery intent is constructed for an unsafe rollback")
				cond := updatingCondition()
				Expect(cond).NotTo(BeNil())
				Expect(cond.Status).To(Equal(metav1.ConditionFalse))
				Expect(cond.Reason).To(Equal(reasonRollbackUnsafe))
				Expect(cond.Message).To(ContainSubstring(member(1)))
				Expect(tuning.Equal(live.Status.Tuning.AppliedConfig, tuning.AppliedOf(applied))).To(BeTrue(),
					"the applied state never advances")
				for _, i := range []int{2, 3} {
					Expect(remote["eqo-"+plane(i)].(*planeClient).actions).To(BeEmpty(),
						"the freeze disturbs no other member")
				}
			}

			It("freezes a rollback that would restore a lower quota than a voter already runs", func() {
				applied, target := seedApplied(
					etcdclusterv1alpha1.TuningSpec{BackendQuota: ptrQuantity("2Gi")},
					etcdclusterv1alpha1.TuningSpec{BackendQuota: ptrQuantity("8Gi")})
				freezeAssertions(applied, target)
			})

			It("freezes a rollback that would restore a lower TLS minimum than a voter already runs", func() {
				applied, target := seedApplied(
					etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{MinVersion: effectiveconfig.TLSMinVersion12}},
					etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{MinVersion: effectiveconfig.TLSMinVersion13}})
				freezeAssertions(applied, target)
			})

			It("freezes a rollback that would restore a broader explicit TLS 1.2 suite set", func() {
				applied, target := seedApplied(
					etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
						MinVersion:   effectiveconfig.TLSMinVersion12,
						CipherSuites: []string{"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256", "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384"},
					}},
					etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
						MinVersion:   effectiveconfig.TLSMinVersion12,
						CipherSuites: []string{"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"},
					}})
				freezeAssertions(applied, target)
			})
		})

		// A reverted same-image config step (#15 RC): the user restores the
		// previous (applied) spec while one voter's successor is stuck
		// unready on the new configuration. The declaration now names
		// nothing in flight, so the step is identified by durable evidence
		// — the successor's replaced-from record against the applied state —
		// and the watchdog recovers it through the same data-retaining
		// rollback, without ever undoing a quota or TLS floor.
		Describe("a reverted same-image config step", func() {
			// seenEvents accumulates the events the recorder has been drained
			// of; eventsOf counts those with the reason whose message
			// contains text.
			var seenEvents []string
			eventsOf := func(reason, text string) int {
				for {
					select {
					case e := <-events.Events:
						seenEvents = append(seenEvents, e)
					default:
						return countEventsFor(seenEvents, reason, text)
					}
				}
			}

			// revertStep seeds the quorum at an applied configuration, starts
			// one step toward targetSpec through the actual persisted
			// intent→successor chain, ages the successor past its deadline,
			// and restores the applied spec: the roll the declaration names
			// is over, the step is not.
			revertStep := func(appliedSpec, targetSpec etcdclusterv1alpha1.TuningSpec) *memberv1alpha1.MemberEffectiveConfig {
				planes(hostPath, func(i int) []client.Object {
					return []client.Object{priorityClass("etcd-multicluster-member")}
				})
				applied, err := tuning.Resolve(appliedSpec)
				Expect(err).NotTo(HaveOccurred())
				q.Status.Tuning.AppliedConfig = tuning.AppliedOf(applied)
				Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
				for i := 1; i <= 3; i++ {
					m := liveMember(i, tunImage)
					m.Spec.EffectiveConfig = applied
					remote["eqo-"+plane(i)] = &planeClient{
						Client: fake.NewClientBuilder().WithScheme(remoteScheme()).
							WithObjects(m, priorityClass("etcd-multicluster-member")).Build(),
						canaryVersion: fixtureVersion,
					}
				}
				adopt(targetSpec)
				target, err := tuning.Resolve(targetSpec)
				Expect(err).NotTo(HaveOccurred())
				// The step starts through the persisted intent: member 1's
				// successor is created on the target configuration, aged past
				// its gate budget, and never turns ready — the shape of a
				// resource request no node can satisfy.
				pc := remote["eqo-"+plane(1)].(*planeClient)
				pc.settle = func(m *memberv1alpha1.Member) {
					m.Status.Image = m.Spec.Image
					m.Status.NodeName = m.Spec.Advertisement.NodeName
					m.Status.NodeIP = m.Spec.Advertisement.Address
					m.Status.ClientNodePort, m.Status.PeerNodePort = tunClientPort, tunPeerPort
					m.Status.EtcdVersion = fixtureVersion
					// No PodRunning condition: the pod never turns ready.
				}
				pc.age = 2 * time.Hour
				Expect(r.replaceMemberForPatch(ctx, q, pc, plane(1), member(1), tunImage, target)).To(Succeed())
				// The user restores the previous (applied) spec.
				adopt(appliedSpec)
				return applied
			}

			// runHook runs one pre-gate hook pass the way a reconcile would:
			// fresh placements against the live quorum, through the probe.
			runHook := func() error {
				r.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
					return healthyProbe(), nil
				}
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), q)).To(Succeed())
				ps, err := r.resolvePlacements(ctx, q)
				Expect(err).NotTo(HaveOccurred())
				return r.reconcileInPlaceHook(ctx, q, ps)
			}

			It("recovers the stalled successor although the spec names nothing in flight", func() {
				applied := revertStep(
					etcdclusterv1alpha1.TuningSpec{
						Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("400m")},
					},
					etcdclusterv1alpha1.TuningSpec{
						Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("600m")},
					})

				err := runHook()
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("health gate failed for " + member(1)))
				m := memberAt(1)
				Expect(m.Spec.EffectiveConfig).To(Equal(applied),
					"the watchdog rolls the reverted step back to the applied configuration")
				Expect(m.Spec.Image).To(Equal(tunImage), "the same-image step never moved the image")
				Expect(m.Annotations[memberv1alpha1.AnnotationReplacedFrom]).NotTo(BeEmpty(),
					"the recovery runs through the data-retaining path")
				Expect(eventsOf("MemberRolledBack", member(1))).To(Equal(1))

				By("a later pass does not restart the already recovered voter")
				actions := len(remote["eqo-"+plane(1)].(*planeClient).actions)
				uid := memberAt(1).UID
				Expect(runHook()).To(Succeed(),
					"the recovered successor runs the applied state: no step is in flight")
				Expect(memberAt(1).Spec.EffectiveConfig).To(Equal(applied))
				Expect(memberAt(1).UID).To(Equal(uid), "the recovered voter is not restarted")
				Expect(remote["eqo-"+plane(1)].(*planeClient).actions).To(HaveLen(actions),
					"repeated reconciliation touches nothing")
			})

			It("rolls back only the stalled voter, never the healthy step the spec left behind", func() {
				// The three-voter same-image roll advanced one healthy member
				// (its step completed and gated on the target configuration);
				// the second step's successor never turned ready; the user
				// then restored the desired settings. No cluster-wide applied
				// comparison can tell the completed step from the failed one —
				// both successors sit away from the applied state — so the
				// recovery is anchored to the durable step records and each
				// successor's own health: only the stalled voter is rolled
				// back, the healthy majority and its data are not disturbed,
				// and the ordinary roll converges the straggler once the
				// quorum is healthy again (#15 CY).
				planes(hostPath, func(i int) []client.Object {
					return []client.Object{priorityClass("etcd-multicluster-member")}
				})
				applied, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{
					Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("400m")},
				})
				Expect(err).NotTo(HaveOccurred())
				q.Status.Tuning.AppliedConfig = tuning.AppliedOf(applied)
				Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
				for i := 1; i <= 3; i++ {
					m := liveMember(i, tunImage)
					m.Spec.EffectiveConfig = applied
					settle(m)
					remote["eqo-"+plane(i)] = &planeClient{
						Client: fake.NewClientBuilder().WithScheme(remoteScheme()).
							WithObjects(m, priorityClass("etcd-multicluster-member")).Build(),
						canaryVersion: fixtureVersion,
					}
				}
				targetSpec := etcdclusterv1alpha1.TuningSpec{
					Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("600m")},
				}
				adopt(targetSpec)
				target, err := tuning.Resolve(targetSpec)
				Expect(err).NotTo(HaveOccurred())
				// Step one completed: member 1's successor is healthy on the
				// target configuration, proves it, and is aged past the step
				// deadline — a completed step, not a stalled one.
				pc1 := remote["eqo-"+plane(1)].(*planeClient)
				pc1.settle = settle
				pc1.age = 2 * time.Hour
				Expect(r.replaceMemberForPatch(ctx, q, pc1, plane(1), member(1), tunImage, target)).To(Succeed())
				// Step two stalled: member 2's successor never turned ready.
				pc2 := remote["eqo-"+plane(2)].(*planeClient)
				pc2.settle = func(m *memberv1alpha1.Member) {
					m.Status.Image = m.Spec.Image
					m.Status.NodeName = m.Spec.Advertisement.NodeName
					m.Status.NodeIP = m.Spec.Advertisement.Address
					m.Status.ClientNodePort, m.Status.PeerNodePort = tunClientPort, tunPeerPort
					m.Status.EtcdVersion = fixtureVersion
					// No PodRunning condition: the pod never turns ready.
				}
				pc2.age = 2 * time.Hour
				Expect(r.replaceMemberForPatch(ctx, q, pc2, plane(2), member(2), tunImage, target)).To(Succeed())
				// The user restores the desired settings.
				adopt(etcdclusterv1alpha1.TuningSpec{
					Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("400m")},
				})

				stalledUID := memberAt(2).UID
				// The lifecycle actions (latch, delete, create) are the
				// mutations that matter; the bootstrap-list refresh is the
				// recovery's own idempotent repair of a successor's flags.
				lifecycle := func(pc *planeClient) []string {
					var out []string
					for _, a := range pc.actions {
						if a != actRefresh {
							out = append(out, a)
						}
					}
					return out
				}
				pc3 := remote["eqo-"+plane(3)].(*planeClient)
				life1, life3 := lifecycle(pc1), lifecycle(pc3)
				uid1, uid3 := memberAt(1).UID, memberAt(3).UID

				err = runHook()
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("health gate failed for "+member(2)),
					"the stalled voter is the one recovered, not the healthy advanced one")
				stalled := memberAt(2)
				Expect(stalled.Spec.EffectiveConfig).To(Equal(applied),
					"the stalled voter is rolled back to the applied configuration")
				Expect(stalled.Annotations[memberv1alpha1.AnnotationReplacedFrom]).To(Equal(string(stalledUID)),
					"the recovery is anchored to the stalled successor's own UID")
				healthy := memberAt(1)
				Expect(healthy.Spec.EffectiveConfig).To(Equal(target),
					"the completed step keeps the configuration it was born with")
				Expect(healthy.UID).To(Equal(uid1), "the healthy advanced voter is never replaced")
				Expect(memberAt(3).UID).To(Equal(uid3), "the untouched voter stands")
				Expect(lifecycle(pc1)).To(Equal(life1), "the healthy majority is not disturbed")
				Expect(lifecycle(pc3)).To(Equal(life3))

				By("repeated reconciliation touches nothing")
				life2 := lifecycle(pc2)
				Expect(runHook()).To(Succeed())
				Expect(memberAt(1).UID).To(Equal(uid1))
				Expect(lifecycle(pc1)).To(Equal(life1))
				Expect(lifecycle(pc2)).To(Equal(life2))

				By("normal sequencing resumes: the ordinary roll converges the straggler")
				// The rollback's successor settles ready through the member
				// operator's own report, the way a healthy voter does.
				recovered := memberAt(2)
				settle(recovered)
				Expect(pc2.Update(ctx, recovered)).To(Succeed())
				res, _, err := runUpdate()
				Expect(err).NotTo(HaveOccurred())
				Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}), "a step runs")
				straggler := memberAt(1)
				Expect(straggler.Spec.EffectiveConfig).To(Equal(applied),
					"the straggler is converged through the ordinary gated roll")
				Expect(straggler.UID).NotTo(Equal(uid1), "the step replaced it, one member per pass")
			})

			It("freezes the recovery when the reverted step raised the quota floor", func() {
				// The step raised the backend quota; the successor runs it.
				// Restoring the applied spec would lower the quota below what
				// a voter already runs: the rollback is refused and the
				// member freezes on its target (#15 RC).
				applied, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{
					BackendQuota: ptrQuantity("2Gi"),
				})
				Expect(err).NotTo(HaveOccurred())
				revertStep(
					etcdclusterv1alpha1.TuningSpec{BackendQuota: ptrQuantity("2Gi")},
					etcdclusterv1alpha1.TuningSpec{BackendQuota: ptrQuantity("8Gi")})

				err = runHook()
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("the rollback is refused"))
				m := memberAt(1)
				Expect(m.Spec.EffectiveConfig.BackendQuotaBytes).To(Equal(int64(8589934592)),
					"the member freezes on its target")
				var live etcdclusterv1alpha1.EtcdCluster
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
				_, ok, ierr := parseInPlaceIntent(&live)
				Expect(ierr).NotTo(HaveOccurred())
				Expect(ok).To(BeFalse(), "no recovery intent is constructed for an unsafe rollback")
				cond := updatingCondition()
				Expect(cond).NotTo(BeNil())
				Expect(cond.Reason).To(Equal(reasonRollbackUnsafe))
				Expect(tuning.Equal(live.Status.Tuning.AppliedConfig, tuning.AppliedOf(applied))).To(BeTrue(),
					"the applied state never advances")
			})
		})

		// The TLS floor's suite semantics (#15 RC): subset/intersection, not
		// a mere "some member requires a list" bool. A TLS 1.2 explicit
		// allowlist carries over to a TLS 1.3 target; a broader list and a
		// disjoint floor are refused.
		Describe("the TLS floor's suite semantics", func() {
			const (
				suite128 = "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"
				suite256 = "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384"
			)

			seedRunning := func(cfg *memberv1alpha1.MemberEffectiveConfig) {
				for i := 1; i <= 3; i++ {
					m := hostPath(i)
					m.Spec.EffectiveConfig = cfg
					settle(m)
					pc := newPlane(i, m, priorityClass("etcd-multicluster-member"))
					pc.settle = settle
				}
				persistLegacy()
				q.Status.Tuning.AppliedConfig = tuning.AppliedOf(cfg)
				Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
			}

			It("carries a required TLS 1.2 allowlist over to a TLS 1.3 target", func() {
				running, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
					MinVersion: effectiveconfig.TLSMinVersion12, CipherSuites: []string{suite128},
				}})
				Expect(err).NotTo(HaveOccurred())
				seedRunning(running)
				adopt(etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
					MinVersion: effectiveconfig.TLSMinVersion13,
				}})

				res, _, err := runUpdate()
				Expect(err).NotTo(HaveOccurred())
				Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}),
					"a TLS 1.3 target is not a lowering: the protocol governs its own suites")
				Expect(memberAt(1).Spec.EffectiveConfig.TLSMinVersion).To(Equal(effectiveconfig.TLSMinVersion13))
			})

			It("rejects a target allowlist broader than the required one", func() {
				running, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
					MinVersion: effectiveconfig.TLSMinVersion12, CipherSuites: []string{suite128},
				}})
				Expect(err).NotTo(HaveOccurred())
				seedRunning(running)
				adopt(etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
					MinVersion: effectiveconfig.TLSMinVersion12, CipherSuites: []string{suite128, suite256},
				}})

				_, _, err = runUpdate()
				Expect(err).NotTo(HaveOccurred())
				cond := updatingCondition()
				Expect(cond).NotTo(BeNil())
				Expect(cond.Reason).To(Equal(reasonTLSDowngradeRejected))
				Expect(cond.Message).To(ContainSubstring(suite256), "the suite the policy forbids is named")
				for i := 1; i <= 3; i++ {
					Expect(remote["eqo-"+plane(i)].(*planeClient).actions).To(BeEmpty(), "no member is disturbed")
				}
			})

			It("freezes the roll while the required allowlists are disjoint", func() {
				running, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
					MinVersion: effectiveconfig.TLSMinVersion12, CipherSuites: []string{suite128},
				}})
				Expect(err).NotTo(HaveOccurred())
				seedRunning(running)
				// A partial roll left one member requiring a disjoint list.
				other, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
					MinVersion: effectiveconfig.TLSMinVersion12, CipherSuites: []string{suite256},
				}})
				Expect(err).NotTo(HaveOccurred())
				strayed := memberAt(1)
				strayed.Spec.EffectiveConfig = other
				settle(strayed)
				Expect(remote["eqo-"+plane(1)].Update(ctx, strayed)).To(Succeed())
				adopt(etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
					MinVersion: effectiveconfig.TLSMinVersion12, CipherSuites: []string{suite128},
				}})

				_, _, err = runUpdate()
				Expect(err).NotTo(HaveOccurred())
				cond := updatingCondition()
				Expect(cond).NotTo(BeNil())
				Expect(cond.Reason).To(Equal(reasonTLSRequirementConflict))
				Expect(cond.Message).To(ContainSubstring("disjoint"))
				for i := 1; i <= 3; i++ {
					Expect(remote["eqo-"+plane(i)].(*planeClient).actions).To(BeEmpty(), "no member is disturbed")
				}
			})

			It("keeps the disjoint-allowlist refusal (TLSRequirementConflict) while it applies and clears it once the members run one allowlist", func() {
				// The conflict is about the members, not the spec: no revert can
				// remove it, so it stands on every pass while a member requires
				// the disjoint list, and the remedy is the member realigned.
				running, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
					MinVersion: effectiveconfig.TLSMinVersion12, CipherSuites: []string{suite128},
				}})
				Expect(err).NotTo(HaveOccurred())
				seedRunning(running)
				other, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
					MinVersion: effectiveconfig.TLSMinVersion12, CipherSuites: []string{suite256},
				}})
				Expect(err).NotTo(HaveOccurred())
				strayed := memberAt(1)
				strayed.Spec.EffectiveConfig = other
				settle(strayed)
				Expect(remote["eqo-"+plane(1)].Update(ctx, strayed)).To(Succeed())
				adopt(etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
					MinVersion: effectiveconfig.TLSMinVersion12, CipherSuites: []string{suite128},
				}})

				By("the conflict is refused")
				_, _, err = runUpdate()
				Expect(err).NotTo(HaveOccurred())
				Expect(updatingCondition().Reason).To(Equal(reasonTLSRequirementConflict), "premise: the conflict is refused")

				By("a second pass while it still applies keeps it; once the member runs the quorum's allowlist again, the next settled pass clears it")
				refusedThenSettled(reasonTLSRequirementConflict, func() {
					realigned := memberAt(1)
					realigned.Spec.EffectiveConfig = running
					settle(realigned)
					Expect(remote["eqo-"+plane(1)].Update(ctx, realigned)).To(Succeed())
				})
			})

			It("permits adding a first validated explicit allowlist to a baseline that runs none (Act B)", func() {
				// The harness Act B (#15 RC): a baseline quorum — TLS 1.2
				// minimum, no explicit cipher suites — is changed to the
				// single supported TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256. A
				// member that runs no explicit list is UNRESTRICTED by one,
				// not running the empty permissible set, so the first
				// validated list NARROWS the policy: the roll runs.
				baseline, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{})
				Expect(err).NotTo(HaveOccurred())
				seedRunning(baseline)
				adopt(etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
					MinVersion:   effectiveconfig.TLSMinVersion12,
					CipherSuites: []string{suite128},
				}})

				res, _, err := runUpdate()
				Expect(err).NotTo(HaveOccurred())
				Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}),
					"the roll starts: adding a first explicit list is a narrowing, never a lowering")
				cond := updatingCondition()
				Expect(cond).NotTo(BeNil())
				Expect(cond.Reason).To(Equal("InPlaceRolling"))
				m := memberAt(1)
				Expect(m.Spec.EffectiveConfig.TLSMinVersion).To(Equal(effectiveconfig.TLSMinVersion12))
				Expect(m.Spec.EffectiveConfig.TLSCipherSuites).To(Equal([]string{suite128}),
					"the moved voter runs the new explicit allowlist")
				Expect(memberAt(2).Spec.EffectiveConfig.TLSCipherSuites).To(BeEmpty(),
					"one member per pass still holds")
			})

			It("rejects removing an explicit allowlist the quorum already requires", func() {
				running, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
					MinVersion: effectiveconfig.TLSMinVersion12, CipherSuites: []string{suite128},
				}})
				Expect(err).NotTo(HaveOccurred())
				seedRunning(running)
				// Clearing the explicit list falls back to the Go runtime's
				// defaults, which are broader than the required allowlist.
				adopt(etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
					MinVersion: effectiveconfig.TLSMinVersion12,
				}})

				_, _, err = runUpdate()
				Expect(err).NotTo(HaveOccurred())
				cond := updatingCondition()
				Expect(cond).NotTo(BeNil())
				Expect(cond.Reason).To(Equal(reasonTLSDowngradeRejected))
				for i := 1; i <= 3; i++ {
					Expect(remote["eqo-"+plane(i)].(*planeClient).actions).To(BeEmpty(), "no member is disturbed")
				}
			})

			It("permits a coalesced image and first-allowlist change, measuring the new image first", func() {
				// A coalesced update (#15 RC): the image and the first
				// explicit allowlist arrive in one edit. The image gate
				// measures the new image on the canary before anything moves,
				// then the roll runs both distances together — the narrowed
				// TLS policy never blocks the image change it travels with.
				// The gate budget is stretched so the canary the first pass
				// starts is still within its deadline on the second.
				r.updateGateTimeout = time.Hour
				baseline, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{})
				Expect(err).NotTo(HaveOccurred())
				seedRunning(baseline)
				nextImage := tunNextImage
				q.Spec.Image = nextImage
				adopt(etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
					MinVersion:   effectiveconfig.TLSMinVersion12,
					CipherSuites: []string{suite128},
				}})

				By("the first pass measures the new image; no member moves yet")
				res, _, err := runUpdate()
				Expect(err).NotTo(HaveOccurred())
				Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
				Expect(memberAt(1).Spec.Image).To(Equal(tunImage), "nothing moved before the measurement")

				By("the measured pass starts the roll carrying both distances")
				res, _, err = runUpdate()
				Expect(err).NotTo(HaveOccurred())
				Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
				m := memberAt(1)
				Expect(m.Spec.Image).To(Equal(nextImage))
				Expect(m.Spec.EffectiveConfig.TLSCipherSuites).To(Equal([]string{suite128}))
			})
		})

		// Per-voter capacity (#15 RC): the raise a target asks of EACH voter
		// must be servable by the data volume that voter mounts — not only
		// when the target exceeds the quorum's maximum observed quota.
		Describe("per-voter capacity", func() {
			It("blocks a roll a lower-quota voter's undersized claim cannot serve, even at the maximum observed quota", func() {
				// One high-quota voter plus lower-quota voters with
				// undersized owned bound claims: the target EQUALS the
				// maximum observed quota, so the old max-observed check
				// never fired. The per-voter check blocks before any member
				// is disturbed.
				high, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{BackendQuota: ptrQuantity("8Gi")})
				Expect(err).NotTo(HaveOccurred())
				low, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{BackendQuota: ptrQuantity("2Gi")})
				Expect(err).NotTo(HaveOccurred())
				planes(func(i int) *memberv1alpha1.Member {
					m := pvcMember(i)
					if i == 1 {
						m.Spec.EffectiveConfig = high
					} else {
						m.Spec.EffectiveConfig = low
					}
					settle(m)
					return m
				}, func(i int) []client.Object {
					if i == 1 {
						return []client.Object{boundClaim(i, "32Gi"), priorityClass("etcd-multicluster-member")}
					}
					return []client.Object{boundClaim(i, "4Gi"), priorityClass("etcd-multicluster-member")}
				})
				// The applied state records the pre-roll quota: the raise is
				// still in flight.
				q.Status.Tuning.AppliedConfig = tuning.AppliedOf(low)
				Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
				setQuota("8Gi")

				_, _, err = runUpdate()
				Expect(err).NotTo(HaveOccurred())
				cond := updatingCondition()
				Expect(cond).NotTo(BeNil())
				Expect(cond.Reason).To(Equal(reasonInsufficientCapacity))
				Expect(cond.Message).To(ContainSubstring(member(2)), "the undersized lower-quota voter is named")
				Expect(cond.Message).To(ContainSubstring("16Gi"))
				for i := 1; i <= 3; i++ {
					Expect(remote["eqo-"+plane(i)].(*planeClient).actions).To(BeEmpty(), "no member is disturbed")
				}
			})

			It("never certifies a hostPath member's capacity through a stray same-name claim", func() {
				// A hostPath member's own spec decides: a stray same-name
				// claim — bound, generously sized, owned by the member —
				// proves nothing. The raise is permitted without the claim
				// ever being read as a capacity proof.
				planes(hostPath, func(i int) []client.Object {
					return []client.Object{boundClaim(i, "32Gi"), priorityClass("etcd-multicluster-member")}
				})
				setQuota("8Gi")

				res, _, err := runUpdate()
				Expect(err).NotTo(HaveOccurred())
				Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}), "the roll starts")
				cond := updatingCondition()
				Expect(cond).NotTo(BeNil())
				Expect(cond.Reason).To(Equal("InPlaceRolling"))
				Expect(cond.Message).NotTo(ContainSubstring(reasonCapacityUnverified))
				Expect(remote["eqo-"+plane(1)].(*planeClient).actions).NotTo(BeEmpty())
			})

			It("blocks a learner admission under a quota raise no claim on the plane can serve", func() {
				// A scale plus a raise (#15 RC): before the learner is
				// registered, every retained claim the raise will roll must
				// prove room — the existing voters' and the admitting one's.
				planes(pvcMember, func(i int) []client.Object {
					return []client.Object{boundClaim(i, "4Gi"), priorityClass("etcd-multicluster-member")}
				})
				setQuota("8Gi")
				fc := &fakeCluster{}
				for i := 1; i <= 2; i++ {
					fc.members = append(fc.members, voter(uint64(i), member(i), peerURL(i)))
				}
				r.buildMembershipProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
					[]memberPlacement) (quorumProbe, error) {
					return fc, nil
				}
				ps, err := r.resolvePlacements(ctx, q)
				Expect(err).NotTo(HaveOccurred())
				handled, res, _, err := r.reconcileMembershipPhase(ctx, q, ps)
				Expect(err).NotTo(HaveOccurred())
				Expect(handled).To(BeTrue())
				Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeueSteady}))
				Expect(fc.added).To(BeEmpty(), "no learner is admitted under a raise no claim can serve")
				var live etcdclusterv1alpha1.EtcdCluster
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
				c := meta.FindStatusCondition(live.Status.Conditions, conditionScaling)
				Expect(c).NotTo(BeNil())
				Expect(c.Status).To(Equal(metav1.ConditionFalse))
				Expect(c.Reason).To(Equal(reasonInsufficientCapacity))
			})
		})

		// The enrollment pin (#15 RC): a legacy quorum's workload enrollment
		// is pinned before its first voter change, so a spec that clears
		// partway through it keeps resolving the workload baseline — never
		// the legacy nil fast-path, never a silent undo.
		Describe("the enrollment pin", func() {
			It("keeps an interrupted enrollment resolving the workload when the spec clears partway", func() {
				planes(hostPath, func(i int) []client.Object {
					return []client.Object{priorityClass("etcd-multicluster-member")}
				})
				adopt(etcdclusterv1alpha1.TuningSpec{
					Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("400m")},
				})

				By("the first roll starts: the enrollment is pinned before the member changes")
				res, _, err := runUpdate()
				Expect(err).NotTo(HaveOccurred())
				Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
				var live etcdclusterv1alpha1.EtcdCluster
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
				Expect(live.Status.Tuning.Enrollment).To(Equal(etcdclusterv1alpha1.TuningEnrollmentPinned),
					"the pin is recorded before the first voter change")
				enrolled, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{
					Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("400m")},
				})
				Expect(err).NotTo(HaveOccurred())
				Expect(memberAt(1).Spec.EffectiveConfig).To(Equal(enrolled),
					"the first member moved under the adopted policy")

				By("the user clears the workload fields partway through the enrollment")
				adopt(etcdclusterv1alpha1.TuningSpec{})

				By("the enrollment is durable: the pass keeps resolving the workload baseline")
				res, _, err = runUpdate()
				Expect(err).NotTo(HaveOccurred())
				Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}), "the roll continues; nothing reverts")
				Expect(memberAt(1).Spec.EffectiveConfig).To(Equal(mustTarget(q)),
					"the member converges on the workload baseline, not the legacy nil fast-path")
				Expect(memberAt(3).Spec.EffectiveConfig).To(BeNil(), "one member per pass still holds")
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
				Expect(live.Status.Tuning.Enrollment).To(Equal(etcdclusterv1alpha1.TuningEnrollmentPinned))
			})
		})
	})

	// the observed-configuration gate (#15 RC): a tuned roll advances only
	// on the member's own proof of the running configuration — the
	// appliedConfigHash the RM member operator reports for the live pod of
	// the current render — never on a stale template, a missing pod
	// observation, an aliased endpoint or a duplicate Raft ID.
	Describe("the observed-configuration gate", func() {
		var settle func(*memberv1alpha1.Member)

		BeforeEach(func() {
			settle = func(m *memberv1alpha1.Member) {
				m.Status.Image = m.Spec.Image
				m.Status.NodeName = m.Spec.Advertisement.NodeName
				m.Status.NodeIP = m.Spec.Advertisement.Address
				m.Status.ClientNodePort, m.Status.PeerNodePort = tunClientPort, tunPeerPort
				m.Status.EtcdVersion = fixtureVersion
				if m.Spec.EffectiveConfig != nil {
					m.Status.PodUID = fmt.Sprintf("pod-uid-%s", m.Name)
					m.Status.AppliedConfigHash = effectiveconfig.Resolve(m.Spec.EffectiveConfig).Identity()
				}
				m.Status.Conditions = []metav1.Condition{{
					Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
				}}
			}
		})

		// seed quorums three members that run the tuning's resolved target;
		// the optional mutation breaks the proof each test names.
		seed := func(t etcdclusterv1alpha1.TuningSpec, mutate func(*memberv1alpha1.Member)) *memberv1alpha1.MemberEffectiveConfig {
			cfg, err := tuning.Resolve(t)
			Expect(err).NotTo(HaveOccurred())
			for i := 1; i <= 3; i++ {
				pc := newPlane(i, priorityClass("etcd-multicluster-member"))
				m := liveMember(i, tunImage)
				m.Spec.EffectiveConfig = cfg
				settle(m)
				if mutate != nil {
					mutate(m)
				}
				Expect(pc.Create(ctx, m)).To(Succeed())
				pc.settle = settle
			}
			persistLegacy()
			adopt(t)
			q.Status.Tuning.AppliedConfig = tuning.AppliedOf(cfg)
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
			return cfg
		}

		tuning500m := etcdclusterv1alpha1.TuningSpec{
			Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("500m")},
		}

		observe := func(probe *gateProbe) (bool, string) {
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			for _, cand := range ps {
				if cand.Member == member(1) {
					return r.gateObserve(ctx, q, probe, remote["eqo-"+plane(1)], cand, memberIDsOf(probe.members), tunImage)
				}
			}
			Fail("no placement for member 1")
			return false, ""
		}

		It("is satisfied by a member that proves the target configuration running", func() {
			seed(tuning500m, nil)

			ok, why := observe(healthyProbe())
			Expect(ok).To(BeTrue(), why)
			Expect(why).To(BeEmpty())
		})

		It("is never satisfied by a member operator that reports no proof", func() {
			seed(tuning500m, func(m *memberv1alpha1.Member) { m.Status.AppliedConfigHash = "" })

			ok, why := observe(healthyProbe())
			Expect(ok).To(BeFalse())
			Expect(why).To(ContainSubstring("does not prove the target configuration running"))
		})

		It("is never satisfied by a stale render", func() {
			seed(tuning500m, func(m *memberv1alpha1.Member) {
				m.Status.Conditions = append(m.Status.Conditions, metav1.Condition{
					Type: conditionPodTemplateStale, Status: metav1.ConditionTrue,
					Reason: "TemplateChanged", LastTransitionTime: metav1.Now(),
				})
			})

			ok, why := observe(healthyProbe())
			Expect(ok).To(BeFalse())
			Expect(why).To(ContainSubstring("PodTemplateStale"))
		})

		It("is never satisfied without a live pod observation", func() {
			seed(tuning500m, func(m *memberv1alpha1.Member) { m.Status.PodUID = "" })

			ok, why := observe(healthyProbe())
			Expect(ok).To(BeFalse())
			Expect(why).To(ContainSubstring("podUID"))
		})

		It("is never satisfied by a proof of another configuration", func() {
			other, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("600m")},
			})
			Expect(err).NotTo(HaveOccurred())
			seed(tuning500m, func(m *memberv1alpha1.Member) {
				m.Status.AppliedConfigHash = effectiveconfig.Resolve(other).Identity()
			})

			ok, why := observe(healthyProbe())
			Expect(ok).To(BeFalse())
			Expect(why).To(ContainSubstring("does not prove the target configuration running"))
		})

		It("is never satisfied when two raft members share one client endpoint", func() {
			seed(tuning500m, nil)
			probe := healthyProbe()
			// Members 1 and 2 both advertise member 1's endpoint: the
			// snapshot's answer for it must never stand in for both.
			probe.members[1].ClientURLs = []string{clientEp(1)}

			ok, why := observe(probe)
			Expect(ok).To(BeFalse())
			Expect(why).To(ContainSubstring("share one client endpoint"))
		})

		It("is never satisfied when a Raft ID is not unique", func() {
			seed(tuning500m, nil)
			probe := healthyProbe()
			probe.members[1].ID = probe.members[0].ID // a duplicated ID

			ok, why := observe(probe)
			Expect(ok).To(BeFalse())
			Expect(why).To(ContainSubstring("Raft ID is not unique"))
		})
	})
})

// ptrQuantity is the test-side constructor for a set quantity.
func ptrQuantity(s string) *resource.Quantity {
	q := resource.MustParse(s)
	return &q
}

// ptrPreemptionNever is the non-preempting policy of the test class.
func ptrPreemptionNever() *corev1.PreemptionPolicy {
	policy := corev1.PreemptNever
	return &policy
}

// TestTLSFloorSuiteSemantics pins the TLS floor's subset semantics (#15 RC):
// a member without an explicit cipher-suite list is UNRESTRICTED by one —
// not running the empty permissible set — so a first validated list
// narrows and is permitted; only a floor an explicit list built rejects a
// broader or removed one; the intersection of several voters' lists is the
// required set; and a TLS 1.3 target is never a lowering, whatever the
// floor requires.
func TestTLSFloorSuiteSemantics(t *testing.T) {
	const (
		suite128 = "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"
		suite256 = "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384"
	)
	target := func(min string, suites ...string) *memberv1alpha1.MemberEffectiveConfig {
		return &memberv1alpha1.MemberEffectiveConfig{TLSMinVersion: min, TLSCipherSuites: suites}
	}

	tests := []struct {
		name     string
		merges   [][2]any // min version, suites — folded into the floor in order
		target   *memberv1alpha1.MemberEffectiveConfig
		lowered  bool
		conflict bool
	}{
		{
			name:    "a floor that runs no explicit list permits adding a first one (Act B)",
			merges:  [][2]any{{effectiveconfig.TLSMinVersion12, []string(nil)}},
			target:  target(effectiveconfig.TLSMinVersion12, suite128),
			lowered: false,
		},
		{
			name:    "a floor without a list permits a same-minimum target with none",
			merges:  [][2]any{{effectiveconfig.TLSMinVersion12, []string(nil)}},
			target:  target(effectiveconfig.TLSMinVersion12),
			lowered: false,
		},
		{
			name:    "removing a required list is a lowering",
			merges:  [][2]any{{effectiveconfig.TLSMinVersion12, []string{suite128}}},
			target:  target(effectiveconfig.TLSMinVersion12),
			lowered: true,
		},
		{
			name:    "a list broader than the required one is a lowering",
			merges:  [][2]any{{effectiveconfig.TLSMinVersion12, []string{suite128}}},
			target:  target(effectiveconfig.TLSMinVersion12, suite128, suite256),
			lowered: true,
		},
		{
			name:    "a subset of the required list narrows and is permitted",
			merges:  [][2]any{{effectiveconfig.TLSMinVersion12, []string{suite128, suite256}}},
			target:  target(effectiveconfig.TLSMinVersion12, suite128),
			lowered: false,
		},
		{
			name: "several voters' floors intersect: the intersection is required",
			merges: [][2]any{
				{effectiveconfig.TLSMinVersion12, []string{suite128, suite256}},
				{effectiveconfig.TLSMinVersion12, []string{suite256}},
			},
			target:  target(effectiveconfig.TLSMinVersion12, suite256),
			lowered: false,
		},
		{
			name: "a suite outside the intersection is broader than some voter's floor",
			merges: [][2]any{
				{effectiveconfig.TLSMinVersion12, []string{suite128, suite256}},
				{effectiveconfig.TLSMinVersion12, []string{suite256}},
			},
			target:  target(effectiveconfig.TLSMinVersion12, suite128),
			lowered: true,
		},
		{
			// The guard refuses a disjoint floor through inconsistent()
			// before loweredBy is ever consulted; the isolated answer here
			// only pins that no target sneaks under an empty intersection.
			name: "disjoint required allowlists leave no single legal target",
			merges: [][2]any{
				{effectiveconfig.TLSMinVersion12, []string{suite128}},
				{effectiveconfig.TLSMinVersion12, []string{suite256}},
			},
			target:   target(effectiveconfig.TLSMinVersion12, suite128),
			lowered:  true,
			conflict: true,
		},
		{
			name:    "a TLS 1.3 target carries a required TLS 1.2 allowlist over cleanly",
			merges:  [][2]any{{effectiveconfig.TLSMinVersion12, []string{suite128}}},
			target:  target(effectiveconfig.TLSMinVersion13),
			lowered: false,
		},
		{
			name:    "a TLS 1.3 floor is lowered by any TLS 1.2 target",
			merges:  [][2]any{{effectiveconfig.TLSMinVersion13, []string(nil)}},
			target:  target(effectiveconfig.TLSMinVersion12, suite128),
			lowered: true,
		},
		{
			name:    "a nil target is never judged against the floor",
			merges:  [][2]any{{effectiveconfig.TLSMinVersion12, []string{suite128}}},
			target:  nil,
			lowered: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var floor tlsFloor
			for _, m := range tt.merges {
				floor.merge(m[0].(string), m[1].([]string))
			}
			if got := floor.inconsistent(); got != tt.conflict {
				t.Errorf("inconsistent() = %v, want %v", got, tt.conflict)
			}
			if got := floor.loweredBy(tt.target); got != tt.lowered {
				t.Errorf("loweredBy() = %v, want %v", got, tt.lowered)
			}
		})
	}
}

// remove (the nodeport fixtures' deletion helper) deletes the quorum,
// ignoring a NotFound answer.
