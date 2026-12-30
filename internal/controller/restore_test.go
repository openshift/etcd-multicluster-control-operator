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
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awssts"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// The creation-time snapshot restore of #6 (ADR-0055): a quorum created
// with spec.restore places and restores ONE founding member, then grows to
// spec.members once the restored member is healthy with a leader.
var _ = Describe("creation-time snapshot restore (#6)", func() {
	ctx := context.Background()

	const restoreQuorumName = "restore-q"

	// restoreQuorum builds a 3-member quorum created from an s3 snapshot.
	restoreQuorum := func(name string) *etcdclusterv1alpha1.EtcdCluster {
		return &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fixtureNamespace},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members:          3,
				Image:            fixtureImage,
				DeliveredVersion: fixtureDeliveredVersion,
				Endpoint:         etcdclusterv1alpha1.EndpointSpec{Host: fixtureVIPHost},
				Restore: etcdclusterv1alpha1.RestoreSpec{
					URL: "s3://" + testBackupBucket + "/restore-one/1712345678.db",
					S3:  etcdclusterv1alpha1.RestoreS3Options{Region: testBackupRegion},
				},
			},
		}
	}

	// restored marks the quorum's restore observed done.
	restored := func(q *etcdclusterv1alpha1.EtcdCluster) {
		q.Status.Conditions = append(q.Status.Conditions, metav1.Condition{
			Type: etcdclusterv1alpha1.ConditionSnapshotRestored, Status: metav1.ConditionTrue,
			Reason: reasonRestored, ObservedGeneration: 1, LastTransitionTime: metav1.Now(),
		})
	}

	threeReadyPlanes := []etcdclusterv1alpha1.Dataplane{
		dpWith(fixtureDP1, metav1.ConditionTrue, false),
		dpWith(fixtureDP2, metav1.ConditionTrue, false),
		dpWith(fixtureDP3, metav1.ConditionTrue, false),
	}

	Describe("placement and convergence size", func() {
		It("places only the founding member while the restore is pending", func() {
			q := restoreQuorum(restoreQuorumName)
			Expect(restorePending(q)).To(BeTrue(), "a fresh restore quorum starts pending")
			Expect(effectiveDesiredMembers(q)).To(Equal(int32(1)))

			target, note, err := selectTarget(q, threeReadyPlanes, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(target).To(HaveLen(1), "the founding member is placed alone")
			Expect(target[0].Member).To(Equal(restoreQuorumName + "-" + target[0].Name + "-a"))
			Expect(note).To(ContainSubstring("founding"))
		})

		It("grows to spec.members one plane per pass once the restore is done and the founder earned the applied state", func() {
			q := restoreQuorum(restoreQuorumName)
			restored(q)
			Expect(restorePending(q)).To(BeFalse())
			q.Status.Placement.Current = []etcdclusterv1alpha1.PlacementMember{
				{Name: fixtureDP1, Member: restoreQuorumName + "-" + fixtureDP1 + "-a"},
			}
			q.Status.Placement.Target = q.Status.Placement.Current

			By("restored but not yet earned: the founder stays alone, nothing is admitted")
			Expect(effectiveDesiredMembers(q)).To(Equal(int32(1)),
				"a restored founder earns the applied state before any joiner is admitted (#15)")
			target, note, err := selectTarget(q, threeReadyPlanes, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(target).To(Equal(q.Status.Placement.Current), "no plane is admitted for an unearned founder")
			Expect(note).To(BeEmpty())

			By("the founder earned the applied state: the first pass after it admits one more plane")
			q.Status.AppliedImage = fixtureImage
			Expect(effectiveDesiredMembers(q)).To(Equal(int32(3)))
			target, _, err = selectTarget(q, threeReadyPlanes, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(target).To(HaveLen(2), "growth admits exactly one plane per pass")

			By("the member lands on the admitted plane; the pass after that completes the 1 -> 3 growth")
			q.Status.Placement.Current = target
			q.Status.Placement.Target = target
			target, _, err = selectTarget(q, threeReadyPlanes, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(target).To(HaveLen(3))
		})

		It("never holds an ordinary bootstrap at one member", func() {
			// Only a quorum created from a snapshot converges on its founder
			// alone: an ordinary fresh quorum founds its whole set at once and
			// earns its applied state on the founders' first healthy pass.
			q := restoreQuorum(restoreQuorumName)
			q.Spec.Restore = etcdclusterv1alpha1.RestoreSpec{}
			Expect(q.Status.AppliedImage).To(BeEmpty(), "premise: a fresh, unearned quorum")
			Expect(effectiveDesiredMembers(q)).To(Equal(int32(3)))
			target, _, err := selectTarget(q, threeReadyPlanes, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(target).To(HaveLen(3), "the founding set is selected at once")
		})

		It("counts the restoring quorum's majority and protection against one member", func() {
			// The #24 safety gates read the effective size: a restoring
			// quorum is a 1-member quorum even at spec.members 3, so its
			// lone answering member is its own majority and it is never
			// auto-replaced.
			q := restoreQuorum(restoreQuorumName)
			r := &EtcdClusterReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), Recorder: record.NewFakeRecorder(32)}
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() {
				live := &etcdclusterv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{Name: q.Name, Namespace: q.Namespace}}
				if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(q), live); err == nil {
					live.Finalizers = nil
					_ = k8sClient.Update(ctx, live)
					_ = k8sClient.Delete(ctx, live)
				}
			})

			placement := memberPlacement{
				Quorum: q.Name, Member: q.Name + "-" + fixtureDP1 + "-a", DataPlane: fixtureDP1,
				NodeName: "node-1", NodeIP: "10.90.0.1", ClientNodePort: 32001, PeerNodePort: 32002,
				Exists: true, Bootstrapped: true,
			}
			status := q.Status.DeepCopy()
			status.MemberStatuses = []etcdclusterv1alpha1.MemberStatus{{
				Name: placement.Member, DataPlane: fixtureDP1,
				ClientEndpoint: "https://10.90.0.1:2379", Health: boolToHealth(false),
			}}
			snap := &healthSnapshot{Answering: 1, AnsweringVoters: 1, HasLeader: true, LeaderID: 1, Errors: map[string]string{
				"https://10.90.0.1:2379": testHealthUnreachable,
			}}

			r.reconcileAutoReplacement(ctx, q, []memberPlacement{placement}, status, snap)

			live := &etcdclusterv1alpha1.EtcdCluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), live)).To(Succeed())
			cond := meta.FindStatusCondition(live.Status.Conditions, etcdclusterv1alpha1.ConditionAutoReplacement)
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal(reasonSingleMemberProtected),
				"a restoring quorum is never auto-replaced: its founding member holds the only copy of the restored data")
		})
	})

	Describe("projection", func() {
		var q *etcdclusterv1alpha1.EtcdCluster
		var r *EtcdClusterReconciler
		var remote client.Client
		var presigned []string

		BeforeEach(func() {
			presigned = nil
			q = restoreQuorum(restoreQuorumName)
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() {
				live := &etcdclusterv1alpha1.EtcdCluster{}
				if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(q), live); err == nil {
					live.Finalizers = nil
					_ = k8sClient.Update(ctx, live)
					_ = k8sClient.Delete(ctx, live)
				}
			})
			for _, name := range []string{q.Name + "-ca-tls", q.Name + "-" + fixtureDP1 + "-a-tls"} {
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
			remote = tgbPlaneClient()
			r = &EtcdClusterReconciler{
				Client: k8sClient, Scheme: k8sClient.Scheme(), ClusterID: managementClusterID(),
				Recorder: record.NewFakeRecorder(32),
				resolveRestoreURL: func(_ context.Context, _ *etcdclusterv1alpha1.EtcdCluster) (string, error) {
					url := fmt.Sprintf("https://s3.example/restore-one/1712345678.db?X-Amz-Signature=sig%d", len(presigned))
					presigned = append(presigned, url)
					return url, nil
				},
			}
		})

		project := func() memberv1alpha1.MemberSpec {
			ns := planeNS(fixtureNamespace, q.Name)
			member := q.Name + "-" + fixtureDP1 + "-a"
			p := memberPlacement{Quorum: q.Name, Member: member, DataPlane: fixtureDP1}
			Expect(r.projectMemberOn(ctx, q, remote, etcdclusterv1alpha1.DataplaneReference{Name: fixtureDP1},
				p, nil, clusterStateNew, false, "", nil)).To(Succeed())
			var m memberv1alpha1.Member
			Expect(remote.Get(ctx, client.ObjectKey{Namespace: ns, Name: member}, &m)).To(Succeed())
			return m.Spec
		}

		restoreSecret := func() *corev1.Secret {
			var s corev1.Secret
			Expect(remote.Get(ctx, client.ObjectKey{Namespace: planeNS(fixtureNamespace, q.Name), Name: restoreSecretName}, &s)).To(Succeed())
			return &s
		}

		It("presigns the URL, projects the restore Secret and points the founding Member at it", func() {
			spec := project()

			Expect(spec.Restore).To(Equal(memberv1alpha1.MemberRestore{SecretName: restoreSecretName}))
			Expect(presigned).To(HaveLen(1))
			secret := restoreSecret()
			Expect(string(secret.Data[memberv1alpha1.RestoreSecretURLKey])).To(Equal(presigned[0]),
				"the Secret carries the resolved HTTPS URL the member pod downloads")
		})

		It("re-presigns into the existing Secret on a later pass", func() {
			project()
			project()
			Expect(presigned).To(HaveLen(2), "each pass resolves a fresh short-lived URL")
			Expect(string(restoreSecret().Data[memberv1alpha1.RestoreSecretURLKey])).To(Equal(presigned[1]))
		})

		It("keeps the Member's restore and re-creates nothing once the restore is done", func() {
			By("projecting once while pending")
			spec := project()
			Expect(spec.Restore.SecretName).To(Equal(restoreSecretName))

			By("completing the restore: the short-lived Secret leaves the plane")
			ns := planeNS(fixtureNamespace, q.Name)
			Expect(remote.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
				Name: restoreSecretName, Namespace: ns}})).To(Succeed())
			restored(q)
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())

			By("the next pass neither re-creates the Secret nor strips the restore")
			member := q.Name + "-" + fixtureDP1 + "-a"
			p := memberPlacement{Quorum: q.Name, Member: member, DataPlane: fixtureDP1}
			Expect(r.projectMemberOn(ctx, q, remote, etcdclusterv1alpha1.DataplaneReference{Name: fixtureDP1},
				p, nil, clusterStateNew, false, "", nil)).To(Succeed())

			var secret corev1.Secret
			err := remote.Get(ctx, client.ObjectKey{Namespace: ns, Name: restoreSecretName}, &secret)
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "no fresh Secret is projected after the restore")
			var m memberv1alpha1.Member
			Expect(remote.Get(ctx, client.ObjectKey{Namespace: ns, Name: member}, &m)).To(Succeed())
			Expect(m.Spec.Restore).To(Equal(memberv1alpha1.MemberRestore{SecretName: restoreSecretName}),
				"the founding Member keeps the restore it was born with (immutable on Member)")
			Expect(presigned).To(HaveLen(1), "no URL is resolved once the restore is done")
		})
	})

	Describe("completion", func() {
		It("deletes the Secret, flips SnapshotRestored and never leaks the signature", func() {
			q := restoreQuorum(restoreQuorumName)
			q.Status.Fleet = etcdclusterv1alpha1.FleetStatus{ID: planeNS(fixtureNamespace, restoreQuorumName)}
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() {
				live := &etcdclusterv1alpha1.EtcdCluster{}
				if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(q), live); err == nil {
					live.Finalizers = nil
					_ = k8sClient.Update(ctx, live)
					_ = k8sClient.Delete(ctx, live)
				}
			})

			// The founding member's plane: an STS-auth Dataplane whose
			// client builder returns the fake plane.
			const restorePlane = "restore-dp1"
			remote := tgbPlaneClient()
			ns := planeNS(fixtureNamespace, q.Name)
			Expect(remote.Create(ctx, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: restoreSecretName, Namespace: ns},
				Data: map[string][]byte{
					memberv1alpha1.RestoreSecretURLKey: []byte("https://s3.example/restore-one/1712345678.db?X-Amz-Signature=leak"),
				},
			})).To(Succeed())
			Expect(k8sClient.Create(ctx, &etcdclusterv1alpha1.Dataplane{
				ObjectMeta: metav1.ObjectMeta{Name: restorePlane},
				Spec: etcdclusterv1alpha1.DataplaneSpec{
					STS: etcdclusterv1alpha1.STSAuth{ClusterName: "restore-plane", RoleARN: testRoleARN, Region: testBackupRegion},
				},
			})).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(ctx, &etcdclusterv1alpha1.Dataplane{ObjectMeta: metav1.ObjectMeta{Name: restorePlane}})
			})

			r := &EtcdClusterReconciler{
				Client: k8sClient, Scheme: k8sClient.Scheme(), ClusterID: managementClusterID(),
				Recorder:  record.NewFakeRecorder(32),
				dataplane: newDataplaneCache(testBackupRegion, ""),
			}
			r.dataplane.buildSTS = func(_ context.Context, _ awssts.Config) (client.Client, string, error) {
				return remote, "https://restore-plane.example", nil
			}

			placements := []memberPlacement{{
				Quorum: q.Name, Member: q.Name + "-restore-dp1-a", DataPlane: "restore-dp1",
			}}
			Expect(r.completeSnapshotRestore(ctx, q, placements)).To(Succeed())

			var secret corev1.Secret
			err := remote.Get(ctx, client.ObjectKey{Namespace: ns, Name: restoreSecretName}, &secret)
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the short-lived Secret left the data plane")

			live := &etcdclusterv1alpha1.EtcdCluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), live)).To(Succeed())
			cond := meta.FindStatusCondition(live.Status.Conditions, etcdclusterv1alpha1.ConditionSnapshotRestored)
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionTrue))
			Expect(cond.Reason).To(Equal(reasonRestored))
			Expect(cond.Message).To(ContainSubstring(q.Spec.Restore.URL))
			Expect(cond.Message).NotTo(ContainSubstring("X-Amz-Signature"))
			Expect(cond.Message).NotTo(ContainSubstring("leak"))

			events := recordedEventsFor(r)
			Expect(countEventsFor(events, "SnapshotRestored", "")).To(Equal(1))
			for _, e := range events {
				Expect(e).NotTo(ContainSubstring("X-Amz-Signature"), "no event carries a SigV4 query string")
			}
			Expect(restorePending(live)).To(BeFalse())
			Expect(live.Status.AppliedImage).To(BeEmpty(), "completion records no applied state: the founder earns it")
			Expect(effectiveDesiredMembers(live)).To(Equal(int32(1)),
				"the next pass earns the founder's applied state before the quorum grows")
			live.Status.AppliedImage = fixtureImage
			Expect(effectiveDesiredMembers(live)).To(Equal(int32(3)), "the pass after the earning grows the quorum")
		})

		It("reports the restore pending while it runs", func() {
			q := restoreQuorum(restoreQuorumName)
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
			r := &EtcdClusterReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), Recorder: record.NewFakeRecorder(32)}

			r.reportRestoreInProgress(ctx, q)

			live := &etcdclusterv1alpha1.EtcdCluster{}
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), live)).To(Succeed())
			cond := meta.FindStatusCondition(live.Status.Conditions, etcdclusterv1alpha1.ConditionSnapshotRestored)
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal("Restoring"))
		})

		It("redacts a query string from a restore URL before it reaches a message", func() {
			Expect(redactURL("https://example.com/snap.db?X-Amz-Signature=abc")).To(Equal("https://example.com/snap.db"))
			Expect(redactURL("s3://bucket/key.db")).To(Equal("s3://bucket/key.db"))
		})
	})

	It("keeps the restore a Member was born with when merging specs", func() {
		born := memberv1alpha1.MemberRestore{SecretName: restoreSecretName}
		got := mergeMemberSpec(memberv1alpha1.MemberSpec{}, memberv1alpha1.MemberSpec{Restore: born}, false)
		Expect(got.Restore).To(Equal(born), "spec.restore is immutable for the member's life")

		got = mergeMemberSpec(memberv1alpha1.MemberSpec{Restore: born}, memberv1alpha1.MemberSpec{}, false)
		Expect(got.Restore).To(BeZero(), "a joining member never gains a restore: it replicates over Raft")
	})
})

// restorePresignExpiryIsBounded pins the presign expiry: long enough to
// download a snapshot, short enough to be single-purpose.
var _ = Describe("restore presign expiry", func() {
	It("is 30 minutes", func() {
		Expect(restorePresignExpiry).To(Equal(30 * time.Minute))
	})
})
