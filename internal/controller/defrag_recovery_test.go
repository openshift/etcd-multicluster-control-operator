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

// The #15 defrag recovery cases: a persisted defrag claim is not
// completion. An uncertain outcome — an expired claim, an ambiguous RPC, a
// failed post-action health check — transitions atomically into a durable
// recovery phase carrying the claim's exact lineage. The phase is distinct
// from the cool-down's pacing: while it stands, the top-of-pass gate plus
// the backup, update and maintenance entrypoints hold every disruptive
// action, across restarts and policy OFF→ON/OFF flips, and it is released
// ONLY by a fresh, fully attributed observation of the voting membership
// answering — the affected voter included — never by elapsed time. A
// verified release never blocks the due backup or roll that follows, and
// normal confirmed outcomes cool down without any hold at all. A stale
// completion can never cancel another claim's hold, and no dispatcher ever
// redispatches the ambiguous RPC.

import (
	"context"
	"errors"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	batchv1 "k8s.io/api/batch/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awssts"
	"github.com/openshift/etcd-multicluster-control-operator/internal/tuning"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-member-operator/pkg/effectiveconfig"
)

var _ = Describe("defrag claim recovery (#15)", func() {
	ctx := context.Background()

	const rcvClientPort = int32(31279)

	var (
		rcvCounter int
		rcvName    string
		clock      time.Time
		drv        *fragDriver
		gateDrv    *fragDriver
		events     *record.FakeRecorder
		r          *EtcdClusterReconciler
		ps         []memberPlacement
	)

	// Three voters on three planes, member 3 the leader by default. drv is
	// the maintenance phase's driver (called with the pass's placements);
	// gateDrv the top-of-pass recovery probe's (called without them), so a
	// test can break the recovery evidence without wedging a dispatcher
	// parked on drv's status gate.
	plane := func(i int) string { return fmt.Sprintf("rcv%d-dp%d", rcvCounter, i) }
	node := func(i int) string { return fmt.Sprintf("10.41.0.%d", i) }
	clientEp := func(i int) string { return fmt.Sprintf("https://%s:%d", node(i), rcvClientPort) }
	member := func(i int) string { return memberName(rcvName, plane(i)) }

	fragmented := func(id uint64) *clientv3.StatusResponse {
		return &clientv3.StatusResponse{
			Version: fixtureVersion, DbSize: 1073741824, DbSizeInUse: 536870912, Leader: 3, RaftTerm: fixtureRaftTerm,
			Header: &etcdserverpb.ResponseHeader{MemberId: id, ClusterId: fixtureClusterID, RaftTerm: fixtureRaftTerm},
		}
	}
	healthy := func(id uint64) *clientv3.StatusResponse {
		return &clientv3.StatusResponse{
			Version: fixtureVersion, DbSize: 200 << 20, DbSizeInUse: 190 << 20, Leader: 3, RaftTerm: fixtureRaftTerm,
			Header: &etcdserverpb.ResponseHeader{MemberId: id, ClusterId: fixtureClusterID, RaftTerm: fixtureRaftTerm},
		}
	}

	newPlanes := func() {
		for i := 1; i <= 3; i++ {
			dp := &etcdclusterv1alpha1.Dataplane{
				ObjectMeta: metav1.ObjectMeta{Name: plane(i)},
				Spec:       etcdclusterv1alpha1.DataplaneSpec{STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + plane(i), RoleARN: testRoleARN}},
			}
			Expect(k8sClient.Create(ctx, dp)).To(Succeed())
			dp.Status.Conditions = []metav1.Condition{{
				Type: etcdclusterv1alpha1.ConditionDataplaneReady, Status: metav1.ConditionTrue,
				Reason: testDataplaneReadyReason, LastTransitionTime: metav1.Now(),
			}}
			Expect(k8sClient.Status().Update(ctx, dp)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, dp) })
		}
	}

	rcvQuorum := func(mutate func(*etcdclusterv1alpha1.EtcdCluster)) *etcdclusterv1alpha1.EtcdCluster {
		q := &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: rcvName, Namespace: fixtureNamespace},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members:          3,
				Image:            fixtureImage,
				DeliveredVersion: fixtureDeliveredVersion,
				Endpoint:         etcdclusterv1alpha1.EndpointSpec{Host: "rcv-vip.quorum.local"},
			},
		}
		placement := make([]etcdclusterv1alpha1.PlacementMember, 0, 3)
		for i := 1; i <= 3; i++ {
			placement = append(placement, etcdclusterv1alpha1.PlacementMember{Name: plane(i), Member: member(i)})
		}
		q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionBaseline
		q.Status.Placement.Current = placement
		q.Status.Placement.Target = placement
		if mutate != nil {
			mutate(q)
		}
		wantStatus := q.Status.DeepCopy()
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		q.Status = *wantStatus
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
		DeferCleanup(func() { remove(ctx, q) })
		return q
	}

	// backupQuorum seeds a due S3 backup policy: no snapshot has completed,
	// so one is due the moment nothing holds it.
	backupQuorum := func(mutate func(*etcdclusterv1alpha1.EtcdCluster)) *etcdclusterv1alpha1.EtcdCluster {
		return rcvQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
			q.Spec.Backup = etcdclusterv1alpha1.BackupSpec{
				Storage: etcdclusterv1alpha1.BackupStorageSpec{
					StorageType: etcdclusterv1alpha1.BackupStorageTypeS3,
					S3:          etcdclusterv1alpha1.S3BackupStorage{Bucket: testBackupBucket, Region: testBackupRegion},
				},
			}
			q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: fixtureImage, EtcdVersion: fixtureVersion}
			if mutate != nil {
				mutate(q)
			}
		})
	}

	pendingOf := func(ids ...int) []etcdclusterv1alpha1.MaintenancePendingMember {
		out := make([]etcdclusterv1alpha1.MaintenancePendingMember, 0, len(ids))
		for _, i := range ids {
			out = append(out, etcdclusterv1alpha1.MaintenancePendingMember{
				MemberID: fmt.Sprintf("%x", i), Name: member(i), Endpoint: clientEp(i),
			})
		}
		return out
	}

	// actionFor is a claim as the current dispatcher records it, bound to
	// the cluster its probe attributed the voter to; legacyActionFor is one
	// an earlier operator recorded before the cluster identity was.
	actionFor := func(i int, at time.Time) etcdclusterv1alpha1.MaintenanceAction {
		return etcdclusterv1alpha1.MaintenanceAction{
			MemberID: fmt.Sprintf("%x", i), Name: member(i), Endpoint: clientEp(i),
			StartedAt: &metav1.Time{Time: at}, Deadline: &metav1.Time{Time: at.Add(maintenanceActionTimeout)},
			ClusterID: fmt.Sprintf("%x", fixtureClusterID),
		}
	}
	legacyActionFor := func(i int, at time.Time) etcdclusterv1alpha1.MaintenanceAction {
		a := actionFor(i, at)
		a.ClusterID = ""
		return a
	}

	live := func(q *etcdclusterv1alpha1.EtcdCluster) *etcdclusterv1alpha1.EtcdCluster {
		l := &etcdclusterv1alpha1.EtcdCluster{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), l)).To(Succeed())
		return l
	}
	cond := func(q *etcdclusterv1alpha1.EtcdCluster) *metav1.Condition {
		return meta.FindStatusCondition(live(q).Status.Conditions, etcdclusterv1alpha1.ConditionMaintenanceDefrag)
	}
	maintenance := func(q *etcdclusterv1alpha1.EtcdCluster) etcdclusterv1alpha1.MaintenanceStatus {
		return live(q).Status.Maintenance
	}
	jobCount := func(q *etcdclusterv1alpha1.EtcdCluster) int {
		jobs := &batchv1.JobList{}
		Expect(r.List(ctx, jobs, client.InNamespace(q.Namespace), client.MatchingLabels{backupQuorumLabel: q.Name})).To(Succeed())
		return len(jobs.Items)
	}
	cleanupJobs := func(q *etcdclusterv1alpha1.EtcdCluster) {
		DeferCleanup(func() {
			var leftover batchv1.JobList
			_ = k8sClient.List(ctx, &leftover, client.InNamespace(q.Namespace), client.MatchingLabels{backupQuorumLabel: q.Name})
			for i := range leftover.Items {
				_ = k8sClient.Delete(ctx, &leftover.Items[i])
			}
		})
	}
	// builtStatus is the status a pass would hand the update phase: three
	// settled members reporting the delivered version.
	builtStatus := func() *etcdclusterv1alpha1.EtcdClusterStatus {
		st := &etcdclusterv1alpha1.EtcdClusterStatus{}
		for i := 1; i <= 3; i++ {
			st.MemberStatuses = append(st.MemberStatuses, etcdclusterv1alpha1.MemberStatus{
				Name: member(i), DataPlane: plane(i), ClientEndpoint: clientEp(i), ServerVersion: fixtureVersion,
			})
			st.Endpoints = append(st.Endpoints, clientEp(i))
		}
		return st
	}

	// memberPlanes wires the reconciler's data-plane cache to fake plane
	// clients holding ready members that prove the configuration they run,
	// so the update entrypoint can read the settled set the way a real pass
	// would and the fresh bootstrap it earns is a genuine roll proceeding.
	memberPlanes := func() {
		cfg, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{})
		Expect(err).NotTo(HaveOccurred())
		remote := map[string]client.Client{}
		for i := 1; i <= 3; i++ {
			m := &memberv1alpha1.Member{
				ObjectMeta: metav1.ObjectMeta{Namespace: planeNS(fixtureNamespace, rcvName), Name: member(i)},
				Spec: memberv1alpha1.MemberSpec{
					QuorumName: rcvName, MemberName: member(i), Image: fixtureImage,
					EffectiveConfig: cfg,
				},
				Status: memberv1alpha1.MemberStatus{
					Image: fixtureImage,
					Conditions: []metav1.Condition{{
						Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
					}},
					AppliedConfigHash: effectiveconfig.Resolve(cfg).Identity(),
				},
			}
			remote["eqo-"+plane(i)] = fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(m).Build()
		}
		cache := newDataplaneCache(testAWSRegion, "")
		cache.buildSTS = func(_ context.Context, c awssts.Config) (client.Client, string, error) {
			cli, ok := remote[c.ClusterName]
			if !ok {
				return nil, "", errors.New("no such plane " + c.ClusterName)
			}
			return cli, "https://" + c.ClusterName, nil
		}
		r.dataplane = cache
	}

	// newReconciler is a fresh operator instance: the restart a pass
	// survives with no memory of the last one.
	newReconciler := func() *EtcdClusterReconciler {
		return &EtcdClusterReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(),
			Recorder:       events,
			OperatorImage:  testOperatorImage,
			MaintenanceNow: func() time.Time { return clock },
			buildMaintenanceDriver: func(_ context.Context, _ *etcdclusterv1alpha1.EtcdCluster,
				placements []memberPlacement) (maintenanceDriver, error) {
				if placements == nil {
					gateDrv.built++
					return gateDrv, nil
				}
				drv.built++
				return drv, nil
			},
		}
	}

	reconcileOnce := func(q *etcdclusterv1alpha1.EtcdCluster) (time.Duration, error) {
		return r.reconcileMaintenance(ctx, live(q), ps)
	}

	BeforeEach(func() {
		rcvCounter++
		rcvName = fmt.Sprintf("rcv%d", rcvCounter)
		clock = time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
		drv = &fragDriver{statuses: map[string]*clientv3.StatusResponse{}, defragErr: map[string]error{},
			listHeader: fixtureListHeader()}
		gateDrv = &fragDriver{statuses: map[string]*clientv3.StatusResponse{}, defragErr: map[string]error{},
			listHeader: fixtureListHeader()}
		for i := 1; i <= 3; i++ {
			id := uint64(i)
			m := &etcdserverpb.Member{
				ID: id, Name: member(i), ClientURLs: []string{clientEp(i)},
				PeerURLs: []string{fmt.Sprintf("https://%s:31280", node(i))},
			}
			drv.members = append(drv.members, m)
			gateDrv.members = append(gateDrv.members, m)
			drv.statuses[clientEp(i)] = healthy(id)
			gateDrv.statuses[clientEp(i)] = healthy(id)
		}
		ps = nil
		for i := 1; i <= 3; i++ {
			ps = append(ps, memberPlacement{
				Quorum: rcvName, Member: member(i), DataPlane: plane(i),
				NodeIP: node(i), ClientNodePort: rcvClientPort, PeerNodePort: 31280,
			})
		}
		events = record.NewFakeRecorder(200)
		r = newReconciler()
		// The confirm poll is bounded but generous in production; the fake
		// clock never advances inside it, so shrink it here.
		maintenanceConfirmTimeout = 50 * time.Millisecond
		maintenanceConfirmInterval = 5 * time.Millisecond
		DeferCleanup(func() {
			maintenanceConfirmTimeout = 10 * time.Second
			maintenanceConfirmInterval = time.Second
		})
	})

	It("dispatches nothing and clears nothing once a paused owner's claim was superseded", func() {
		// The owner parks between its claim and its dispatch; while it is
		// gone the deadline passes, another owner resolves the claim, and a
		// newer one is recorded. The paused owner dispatches no RPC and
		// writes no state over the live owner's (#15).
		newPlanes()
		drv.statuses[clientEp(1)] = fragmented(1)
		q := rcvQuorum(nil)

		newer := actionFor(2, clock.Add(maintenanceActionTimeout+time.Minute))
		r.afterMaintenanceClaim = func(ctx context.Context, qq *etcdclusterv1alpha1.EtcdCluster) {
			clock = clock.Add(maintenanceActionTimeout + time.Minute)
			res, handled := r.reconcileMaintenanceGate(ctx, live(q))
			Expect(handled).To(BeFalse(), "the gate resolved the expired claim and released its hold on the quorum's fresh evidence")
			Expect(res.RequeueAfter).To(Equal(time.Duration(0)))
			Expect(maintenance(q).Action.Configured()).To(BeFalse(), "the expired claim was resolved")
			l := live(q)
			l.Status.Maintenance.Action = newer
			Expect(k8sClient.Status().Update(ctx, l)).To(Succeed())
		}
		defer func() { r.afterMaintenanceClaim = nil }()

		wait, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(maintenanceStepRequeue))
		Expect(drv.defrags).To(BeEmpty(), "a superseded claim dispatches no RPC")
		m := maintenance(q)
		Expect(m.Action.MemberID).To(Equal(newer.MemberID), "the newer owner's claim survives")
		Expect(m.Action.StartedAt.Time.Equal(newer.StartedAt.Time)).To(BeTrue())
		Expect(m.Action.Deadline.Time.Equal(newer.Deadline.Time)).To(BeTrue())
		c := cond(q)
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(metav1.ConditionFalse))
		Expect(c.Reason).To(Equal(reasonMaintenanceSuperseded))
	})

	It("cannot clear a newer claim after its own RPC returned", func() {
		// The owner dispatched its defragment and is waiting out the
		// recovery confirmation; while it waits, its deadline passes, the
		// gate resolves the claim, and a newer owner records a new one.
		// The delayed owner's outcome write finds the live claim moved on
		// and lands nothing (#15).
		newPlanes()
		drv.statuses[clientEp(1)] = fragmented(1)
		q := rcvQuorum(nil)

		defragged := make(chan struct{})
		gate := make(chan struct{})
		drv.afterDefrag = func(string) {
			drv.statusGate = gate // the post-RPC health confirmation answers slowly
			close(defragged)
		}
		defer func() { drv.statusGate = nil }()

		type outcome struct {
			wait time.Duration
			err  error
		}
		first := make(chan outcome, 1)
		go func() {
			wait, err := reconcileOnce(q)
			first <- outcome{wait, err}
		}()
		Eventually(defragged).Should(BeClosed(), "the owner dispatched its defragment")
		Expect(drv.defrags).To(Equal([]string{clientEp(1)}))

		By("the deadline passes while the owner is parked in its confirmation")
		clock = clock.Add(maintenanceActionTimeout + time.Minute)
		res, handled := r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeFalse())
		Expect(res.RequeueAfter).To(Equal(time.Duration(0)))
		Expect(maintenance(q).Action.Configured()).To(BeFalse(), "the gate resolved the expired claim")

		By("a newer owner records a fresh claim once the cool-down passed")
		clock = clock.Add(maintenanceCooldown + time.Minute)
		newer := actionFor(2, clock)
		l := live(q)
		l.Status.Maintenance.Action = newer
		Expect(k8sClient.Status().Update(ctx, l)).To(Succeed())

		close(gate)
		out := <-first
		Expect(out.err).NotTo(HaveOccurred())
		Expect(out.wait).To(Equal(maintenanceStepRequeue), "the delayed owner claims nothing further")
		m := maintenance(q)
		Expect(m.Action.MemberID).To(Equal(newer.MemberID), "the newer owner's claim survives the delayed owner's outcome")
		Expect(m.Action.Deadline.Time.Equal(newer.Deadline.Time)).To(BeTrue())
		Expect(drv.defrags).To(HaveLen(1), "no second maintenance RPC follows")
	})

	It("holds every disruptive phase behind an expired claim until the affected voter answers, across restart and policy flips", func() {
		// (a) The claim expired with no recorded outcome, the operator
		// restarted, the policy is disabled, and the only evidence for the
		// affected voter is INCORRECT — its endpoint answers as another
		// voter, and a successful member list must never fake completion.
		// The durable recovery phase holds: no dispatched maintenance, no
		// backup Job, no roll mutation, past the normal cool-down and
		// across an OFF→ON flip.
		newPlanes()
		expired := actionFor(1, clock.Add(-maintenanceActionTimeout-2*time.Minute))
		q := backupQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
			q.Spec.Tuning.Maintenance = etcdclusterv1alpha1.MaintenanceDisabled
			q.Status.Maintenance.Action = expired
		})
		cleanupJobs(q)
		gateDrv.statuses[clientEp(1)] = fragmented(2) // wrong identity: the endpoint answers as voter 2

		By("a restarted operator resolves the expired claim into the recovery phase and holds")
		r = newReconciler()
		res, handled := r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeTrue(), "the pass is held: the evidence is incorrect")
		Expect(res.RequeueAfter).To(Equal(maintenanceStepRequeue), "paced retries, never a blocked worker")
		m := maintenance(q)
		Expect(m.Action.Configured()).To(BeFalse(), "the expired claim is resolved")
		Expect(m.Recovery.Held()).To(BeTrue(), "the uncertain outcome left a durable recovery phase")
		Expect(m.Recovery.MemberID).To(Equal(expired.MemberID))
		Expect(m.Recovery.Name).To(Equal(expired.Name))
		Expect(m.Recovery.Deadline.Time.Equal(expired.Deadline.Time)).To(BeTrue(), "the phase carries the claim's exact lineage")
		Expect(cond(q).Reason).To(Equal(reasonMaintenanceHolding))

		By("no dispatched maintenance, no backup Job, no roll mutation")
		wait, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(time.Duration(0)), "the disabled mode clears the pacing state and dispatches nothing")
		Expect(maintenance(q).Recovery.Held()).To(BeTrue(), "the disabled mode keeps the hold")
		Expect(drv.defrags).To(BeEmpty())
		wait, err = r.reconcileBackup(ctx, live(q))
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(backupActiveRequeue), "the recovery hold holds a due backup")
		Expect(jobCount(q)).To(BeZero())
		st := builtStatus()
		res, err = r.reconcileUpdate(ctx, live(q), ps, st)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(maintenanceStepRequeue), "the recovery hold holds a due roll")
		Expect(st.AppliedImage).To(BeEmpty(), "no roll mutation: the update phase never ran")

		By("past the normal cool-down, still held; the policy flip releases nothing either")
		clock = clock.Add(maintenanceCooldown + time.Minute)
		res, handled = r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeTrue())
		Expect(res.RequeueAfter).To(Equal(maintenanceStepRequeue))
		Expect(maintenance(q).Recovery.Held()).To(BeTrue(), "elapsed time alone never releases the hold")
		l := live(q)
		l.Spec.Tuning.Maintenance = etcdclusterv1alpha1.MaintenanceAutomatic
		Expect(k8sClient.Update(ctx, l)).To(Succeed())
		res, handled = r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeTrue(), "the OFF→ON flip does not release the hold either")
		Expect(res.RequeueAfter).To(Equal(maintenanceStepRequeue))
		Expect(maintenance(q).Recovery.Held()).To(BeTrue())
		wait, err = r.reconcileBackup(ctx, live(q))
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(backupActiveRequeue))
		Expect(jobCount(q)).To(BeZero(), "still no Job")
	})

	It("releases the hold on fresh positive evidence, and exactly one due backup and the roll proceed", func() {
		// (b) The affected voter answers a fresh, fully attributed probe
		// again: only the matching recovery phase is cleared, the expired
		// claim is never redispatched, and the due backup and roll that
		// were held behind it proceed — exactly once each.
		newPlanes()
		expired := actionFor(1, clock.Add(-maintenanceActionTimeout-2*time.Minute))
		q := backupQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
			q.Status.Maintenance.Action = expired
		})
		cleanupJobs(q)
		memberPlanes()
		delete(gateDrv.statuses, clientEp(1)) // incomplete evidence: the voter is silent

		res, handled := r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeTrue(), "precondition: the hold stands while the voter is silent")
		Expect(res.RequeueAfter).To(Equal(maintenanceStepRequeue))
		Expect(maintenance(q).Recovery.Held()).To(BeTrue())

		By("the affected voter answers a fresh, attributed probe again")
		gateDrv.statuses[clientEp(1)] = healthy(1)
		res, handled = r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeFalse(), "the released hold strands nothing")
		Expect(res).To(Equal(ctrl.Result{}))
		m := maintenance(q)
		Expect(m.Recovery.Held()).To(BeFalse(), "only the matching recovery phase was cleared")
		Expect(m.Action.Configured()).To(BeFalse(), "the expired claim is never redispatched")
		Expect(drv.defrags).To(BeEmpty(), "no repeated call for the expired claim")

		By("exactly one due backup proceeds")
		wait, err := r.reconcileBackup(ctx, live(q))
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(time.Duration(0)))
		Expect(jobCount(q)).To(Equal(1))
		wait, err = r.reconcileBackup(ctx, live(q))
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(backupActiveRequeue), "the one Job now in flight holds the next")
		Expect(jobCount(q)).To(Equal(1), "exactly one Job")

		By("the roll proceeds past the released hold: the fresh cluster's delivered state is recorded")
		st := builtStatus()
		res, err = r.reconcileUpdate(ctx, live(q), ps, st)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(ctrl.Result{}))
		Expect(st.AppliedImage).To(Equal(fixtureImage), "the update entrypoint runs again")
	})

	It("never lets a stale completion cancel another claim's hold", func() {
		// (c) A pass paused with one claim's recovery phase reads its copy;
		// while it is gone a newer claim leaves its own hold. The stale
		// pass's release attempt probes fine but clears nothing: the CAS
		// only ever matches the exact phase this pass read — and the stale
		// pass is held, never continued on a copy missing the newer hold.
		newPlanes()
		stale := recoveryFromAction(actionFor(1, clock.Add(-2*time.Minute)))
		q := rcvQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
			q.Status.Maintenance.Recovery = stale
		})
		staleCopy := live(q) // the paused pass's copy, read before the newer claim

		newer := recoveryFromAction(actionFor(2, clock))
		l := live(q)
		l.Status.Maintenance.Recovery = newer
		Expect(k8sClient.Status().Update(ctx, l)).To(Succeed())

		res, handled := r.reconcileMaintenanceGate(ctx, staleCopy)
		Expect(handled).To(BeTrue(), "the stale pass lands nothing over the live owner's hold and does not continue")
		Expect(res.RequeueAfter).To(Equal(maintenanceStepRequeue))
		got := maintenance(q).Recovery
		Expect(got.Held()).To(BeTrue())
		Expect(got.MemberID).To(Equal(newer.MemberID), "the newer claim's hold survives the stale completion")
		Expect(got.Name).To(Equal(newer.Name))
		Expect(got.Deadline.Time.Equal(newer.Deadline.Time)).To(BeTrue())

		By("the next pass judges the live hold on its own evidence and releases exactly it")
		res, handled = r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeFalse())
		Expect(res).To(Equal(ctrl.Result{}))
		Expect(maintenance(q).Recovery.Held()).To(BeFalse())
	})

	It("holds a pass whose cached copy predates a live hold", func() {
		// The informer copy can trail a hold another pass just wrote; the
		// gate confirms a copy showing no maintenance state against the live
		// object, so the stale copy never reaches a disruptive phase.
		newPlanes()
		q := rcvQuorum(nil)
		cached := live(q)
		l := live(q)
		l.Status.Maintenance.Recovery = recoveryFromAction(actionFor(1, clock.Add(-maintenanceActionTimeout-time.Minute)))
		Expect(k8sClient.Status().Update(ctx, l)).To(Succeed())

		res, handled := r.reconcileMaintenanceGate(ctx, cached)
		Expect(handled).To(BeTrue(), "the live hold holds the pass the cache has not caught up with")
		Expect(res.RequeueAfter).To(Equal(maintenanceStepRequeue))
		Expect(maintenance(q).Recovery.Held()).To(BeTrue(), "the confirmation writes nothing")
		Expect(gateDrv.built).To(BeZero(), "no probe is built from the stale copy")
	})

	It("releases nothing while the affected voter's apply loop trails the leader's commit, then exactly once it catches up", func() {
		// Temporal release: the affected voter answering its Status RPC is
		// not enough on its own. Its applied index must reach the commit
		// index the leader reported in the first of two probes; until it
		// does, the hold stands past the cool-down and across a restart,
		// and once it does the hold releases and the due backup proceeds.
		newPlanes()
		q := backupQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
			q.Status.Maintenance.Recovery = recoveryFromAction(actionFor(1, clock.Add(-maintenanceActionTimeout-time.Minute)))
		})
		cleanupJobs(q)
		for i := 1; i <= 3; i++ {
			st := healthy(uint64(i))
			st.RaftIndex, st.RaftAppliedIndex = 120, 120
			gateDrv.statuses[clientEp(i)] = st
		}
		gateDrv.statuses[clientEp(1)].RaftAppliedIndex = 90 // the voter answers, but has not applied

		res, handled := r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeTrue())
		Expect(res.RequeueAfter).To(Equal(maintenanceStepRequeue))
		Expect(cond(q).Reason).To(Equal(reasonMaintenanceHolding))
		Expect(cond(q).Message).To(ContainSubstring("applied index 90"))

		By("past the cool-down and on a restarted operator, still held; no backup Job")
		clock = clock.Add(maintenanceCooldown + time.Minute)
		r = newReconciler()
		res, handled = r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeTrue())
		Expect(res.RequeueAfter).To(Equal(maintenanceStepRequeue))
		Expect(maintenance(q).Recovery.Held()).To(BeTrue())
		wait, err := r.reconcileBackup(ctx, live(q))
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(backupActiveRequeue))
		Expect(jobCount(q)).To(BeZero())

		By("the voter catches up: the hold releases and exactly one due backup proceeds")
		gateDrv.statuses[clientEp(1)].RaftAppliedIndex = 120
		res, handled = r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeFalse())
		Expect(res).To(Equal(ctrl.Result{}))
		Expect(maintenance(q).Recovery.Held()).To(BeFalse())
		wait, err = r.reconcileBackup(ctx, live(q))
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(time.Duration(0)))
		Expect(jobCount(q)).To(Equal(1))
		Expect(drv.defrags).To(BeEmpty(), "no defragment was ever redispatched")
	})

	It("keeps the hold while the affected voter is absent from the membership, until that voter is positively confirmed", func() {
		// This spec previously asserted the opposite: two listings omitting
		// the voter released the hold. Absence is not evidence that the
		// defragment ended (#15), so the hold — and the backup it holds —
		// stands across passes and past the cool-down while the voter is
		// missing, and only the original lineage answering releases it.
		newPlanes()
		q := backupQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
			q.Status.Maintenance.Recovery = recoveryFromAction(actionFor(1, clock.Add(-maintenanceActionTimeout-time.Minute)))
		})
		cleanupJobs(q)
		delete(gateDrv.statuses, clientEp(1)) // the voter is listed but never answers

		res, handled := r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeTrue(), "a listed, silent voter holds the pass")
		Expect(res.RequeueAfter).To(Equal(maintenanceStepRequeue))

		By("two consecutive listings omit the voter: the hold stands, and so does the backup it holds")
		listed := gateDrv.members
		gateDrv.members = listed[1:]
		for range 2 {
			res, handled = r.reconcileMaintenanceGate(ctx, live(q))
			Expect(handled).To(BeTrue(), "absence alone never releases the hold")
			Expect(res.RequeueAfter).To(Equal(maintenanceStepRequeue))
			Expect(maintenance(q).Recovery.Held()).To(BeTrue())
			Expect(cond(q).Reason).To(Equal(reasonMaintenanceHolding))
			Expect(cond(q).Message).To(ContainSubstring("its absence is not evidence that the defragment ended"))
			clock = clock.Add(maintenanceCooldown + time.Minute)
		}
		wait, err := r.reconcileBackup(ctx, live(q))
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(backupActiveRequeue))
		Expect(jobCount(q)).To(BeZero(), "no snapshot interleaves an outcome nobody confirmed")

		By("the original voter — same raft ID, name and cluster — answers again: only then the hold releases")
		gateDrv.members = listed
		gateDrv.statuses[clientEp(1)] = healthy(1)
		res, handled = r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeFalse())
		Expect(res).To(Equal(ctrl.Result{}))
		Expect(maintenance(q).Recovery.Held()).To(BeFalse())
		Expect(drv.defrags).To(BeEmpty())
	})

	It("releases a hold an earlier operator recorded without a cluster identity, never inventing one, and says so", func() {
		// An in-flight intent written before the cluster identity was
		// recorded: the gate resolves it into a hold that carries no
		// identity either, the hold stands until the voter answers, and the
		// release is reported as bound to the raft member ID and name only.
		newPlanes()
		q := backupQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
			q.Status.Maintenance.Action = legacyActionFor(1, clock.Add(-maintenanceActionTimeout-2*time.Minute))
		})
		cleanupJobs(q)
		delete(gateDrv.statuses, clientEp(1))

		res, handled := r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeTrue())
		Expect(res.RequeueAfter).To(Equal(maintenanceStepRequeue))
		m := maintenance(q)
		Expect(m.Recovery.Held()).To(BeTrue())
		Expect(m.Recovery.ClusterID).To(BeEmpty(), "no identity is invented for an older record")
		wait, err := r.reconcileBackup(ctx, live(q))
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(backupActiveRequeue))
		Expect(jobCount(q)).To(BeZero())

		gateDrv.statuses[clientEp(1)] = healthy(1)
		for len(events.Events) > 0 {
			<-events.Events
		}
		res, handled = r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeFalse())
		Expect(res).To(Equal(ctrl.Result{}))
		Expect(maintenance(q).Recovery.Held()).To(BeFalse())
		var seen []string
		for len(events.Events) > 0 {
			seen = append(seen, <-events.Events)
		}
		Expect(seen).To(ContainElement(SatisfyAll(
			HavePrefix("Warning "+reasonMaintenanceRecovered),
			ContainSubstring("bound to the voter's raft member ID and name only"))))
	})

	It("holds when the quorum answering is not the cluster the hold recorded", func() {
		// Every answer is consistent and voter 1 answers under its recorded
		// raft ID and name — but the hold names another cluster: a raft
		// member ID alone is never a global identity, so nothing releases.
		newPlanes()
		q := backupQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
			rec := recoveryFromAction(actionFor(1, clock.Add(-maintenanceActionTimeout-time.Minute)))
			rec.ClusterID = "deadbeef"
			q.Status.Maintenance.Recovery = rec
		})
		cleanupJobs(q)

		res, handled := r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeTrue())
		Expect(res.RequeueAfter).To(Equal(maintenanceStepRequeue))
		Expect(maintenance(q).Recovery.Held()).To(BeTrue())
		Expect(cond(q).Message).To(ContainSubstring("not the cluster deadbeef"))
		wait, err := r.reconcileBackup(ctx, live(q))
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(backupActiveRequeue))
		Expect(jobCount(q)).To(BeZero())
	})

	It("holds when every answer agrees on a cluster the membership listing does not name", func() {
		// Within one poll the status answers agree with one another; the
		// listing's own response header names another cluster. The answers
		// are bound to the listing, so the hold stands.
		newPlanes()
		q := backupQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
			q.Status.Maintenance.Recovery = recoveryFromAction(actionFor(1, clock.Add(-maintenanceActionTimeout-time.Minute)))
		})
		cleanupJobs(q)
		gateDrv.listHeader = &etcdserverpb.ResponseHeader{ClusterId: fixtureClusterID + 1, MemberId: 3, RaftTerm: fixtureRaftTerm}

		res, handled := r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeTrue())
		Expect(res.RequeueAfter).To(Equal(maintenanceStepRequeue))
		Expect(maintenance(q).Recovery.Held()).To(BeTrue())
		Expect(cond(q).Message).To(ContainSubstring("disagree on the cluster the listing named"))
		wait, err := r.reconcileBackup(ctx, live(q))
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(backupActiveRequeue))
		Expect(jobCount(q)).To(BeZero())
	})

	It("refuses a new defrag claim while a live recovery hold stands that the pass did not read", func() {
		// A maintenance pass whose copy predates a hold must never claim a
		// new defragment past it: the claim's compare-and-set reads the live
		// hold and dispatches nothing.
		newPlanes()
		drv.statuses[clientEp(1)] = fragmented(1)
		q := rcvQuorum(nil)
		stale := live(q)
		r.bases.remember(stale) // a tracked pass, as Reconcile's own read starts one
		DeferCleanup(func() { r.bases.forget(stale) })
		l := live(q)
		l.Status.Maintenance.Recovery = recoveryFromAction(actionFor(2, clock.Add(-maintenanceActionTimeout-time.Minute)))
		Expect(k8sClient.Status().Update(ctx, l)).To(Succeed())

		wait, err := r.reconcileMaintenance(ctx, stale, ps)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(maintenanceStepRequeue))
		Expect(drv.defrags).To(BeEmpty(), "no defragment past an unrecovered outcome")
		Expect(maintenance(q).Recovery.Held()).To(BeTrue(), "the stale pass's writes never drop the live hold")
		Expect(maintenance(q).Action.Configured()).To(BeFalse(), "nothing was claimed")
		Expect(cond(q).Reason).To(Equal(reasonMaintenanceHolding), "the claim refused on the live hold itself")
	})

	It("keeps a normal confirmed outcome free of any hold: a due backup proceeds at once", func() {
		// (d) A defragment whose post-action health confirmation held is
		// one thing; one that completed and was confirmed by every voter is
		// another: no recovery phase, no cool-down, and the due backup
		// proceeds independently.
		newPlanes()
		drv.statuses[clientEp(1)] = fragmented(1)
		q := backupQuorum(nil)
		cleanupJobs(q)

		wait, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(maintenanceStepRequeue))
		Expect(drv.defrags).To(Equal([]string{clientEp(1)}))
		m := maintenance(q)
		Expect(m.Action.Configured()).To(BeFalse())
		Expect(m.Recovery.Held()).To(BeFalse(), "a confirmed outcome leaves no recovery phase")
		Expect(m.CooldownUntil).To(BeNil())

		wait, err = r.reconcileBackup(ctx, live(q))
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(time.Duration(0)))
		Expect(jobCount(q)).To(Equal(1), "a due backup proceeds with no hold and no cool-down")
	})

	It("keeps a definite failure's cool-down independent: it paces only the maintenance, never a backup", func() {
		// (d) A genuine etcdserver rejection — the server's permission
		// denial as the vendored client delivers it — proves the defragment
		// did not run: no recovery phase, only the normal cool-down — and a
		// cool-down never blocks a backup (#15).
		newPlanes()
		drv.statuses[clientEp(1)] = fragmented(1)
		drv.defragErr[clientEp(1)] = clientv3.ContextError(ctx, rpctypes.ErrGRPCPermissionDenied)
		q := backupQuorum(nil)
		cleanupJobs(q)

		wait, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(maintenanceCooldown))
		Expect(drv.defrags).To(HaveLen(1))
		m := maintenance(q)
		Expect(m.Action.Configured()).To(BeFalse())
		Expect(m.CooldownUntil).NotTo(BeNil())
		Expect(m.Recovery.Held()).To(BeFalse(), "the server answered: a definite failure leaves no recovery phase")

		wait, err = r.reconcileBackup(ctx, live(q))
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(time.Duration(0)))
		Expect(jobCount(q)).To(Equal(1), "the cool-down never blocks a backup")
	})

	It("holds behind an unconfirmed post-action health check, then resumes the cycle on fresh evidence", func() {
		// The defragment returned but the voters never answered their
		// probes again: the outcome transitions into the durable recovery
		// phase, the phase holds the pass for as long as the affected
		// voter stays unobservable — past the cool-down — and the cycle
		// resumes only on the fresh, fully attributed probe (#15).
		newPlanes()
		drv.statuses[clientEp(1)] = fragmented(1)
		drv.statuses[clientEp(2)] = fragmented(2)
		q := rcvQuorum(nil)
		drv.afterDefrag = func(ep string) {
			delete(drv.statuses, ep)     // the dispatcher's confirmation probe loses the voter
			delete(gateDrv.statuses, ep) // and so does the recovery probe's
		}

		wait, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(maintenanceStepRequeue))
		Expect(drv.defrags).To(Equal([]string{clientEp(1)}))
		m := maintenance(q)
		Expect(m.Action.Configured()).To(BeFalse())
		Expect(m.PendingMembers).To(Equal(pendingOf(2)), "the unconfirmed voter is done, not retried")
		Expect(m.Recovery.Held()).To(BeTrue(), "a failed post-action health check leaves the durable recovery phase")
		Expect(m.Recovery.MemberID).To(Equal("1"))
		Expect(m.Recovery.ClusterID).To(Equal(fmt.Sprintf("%x", fixtureClusterID)),
			"the hold carries the cluster the dispatching probe bound the voter to")
		Expect(m.CooldownUntil).NotTo(BeNil())
		c := cond(q)
		Expect(c.Reason).To(Equal(reasonMaintenanceDefragmenting))
		Expect(c.Message).To(ContainSubstring("have not answered their health probes again yet"))

		By("the gate holds the pass while the affected voter cannot be observed")
		res, handled := r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeTrue())
		Expect(res.RequeueAfter).To(Equal(maintenanceStepRequeue))
		Expect(maintenance(q).Recovery.Held()).To(BeTrue())

		By("past the cool-down the hold stands and no maintenance dispatches")
		clock = clock.Add(maintenanceCooldown + time.Minute)
		wait, err = reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(time.Duration(0)), "the probe fails on the missing voter and nothing dispatches")
		Expect(cond(q).Reason).To(Equal(reasonMaintenanceProbe))
		Expect(drv.defrags).To(HaveLen(1))
		res, handled = r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeTrue())
		Expect(res.RequeueAfter).To(Equal(maintenanceStepRequeue))
		Expect(maintenance(q).Recovery.Held()).To(BeTrue(), "elapsed time alone never releases the hold")

		By("fresh, attributed evidence of every voter releases the hold; the cycle resumes on the fresh probe")
		drv.statuses[clientEp(1)] = healthy(1)
		gateDrv.statuses[clientEp(1)] = healthy(1)
		res, handled = r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeFalse())
		Expect(res).To(Equal(ctrl.Result{}))
		Expect(maintenance(q).Recovery.Held()).To(BeFalse())
		wait, err = reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(maintenanceStepRequeue))
		Expect(drv.defrags).To(Equal([]string{clientEp(1), clientEp(2)}),
			"the cycle resumed on the fresh probe, never the elapsed time alone")
		Expect(maintenance(q).Action.Configured()).To(BeFalse())
	})
})
