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
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
)

// fragDriver answers the maintenance phase's reads and records the
// defragments it served: a fake endpoint driver with a fixed membership
// and per-endpoint status table (#15). A successful defragment collapses
// the endpoint's on-disk size to its in-use size, the way a real one
// reclaims the fragmented share; defragErr pins an error an endpoint's
// defragment returns, afterDefrag runs once a defragment returned, and
// defrags records every attempt, failed ones included. calls records the
// order of every etcd RPC the phase made (#15 RC): the identity specs
// assert that a probe precedes any action and that a refused probe
// dispatches nothing. dispatchedAt records the real instant the last
// defragment was dispatched, and statusGate — when closed over by a
// test's afterDefrag — blocks every Status answer until it is closed: a
// post-RPC health confirmation that answers slowly (#15 CY). listHeader is
// the response header the membership listing answers with — a real etcd
// names its cluster, the member that served the listing and the raft term
// there (#15) — and onList, when set, runs before the n-th listing is
// answered: the deterministic seam between two polls, where a test changes
// the cluster, the term or the roster without sleeping on a race.
type fragDriver struct {
	members      []*etcdserverpb.Member
	listHeader   *etcdserverpb.ResponseHeader
	onList       func(n int)
	lists        int
	statuses     map[string]*clientv3.StatusResponse
	defragErr    map[string]error
	afterDefrag  func(ep string)
	defrags      []string
	calls        []string
	defragCtx    time.Time     // the deadline of the last defragment's context
	defragBudget time.Duration // what remained of that deadline at dispatch
	dispatchedAt time.Time     // the real instant the last defragment was dispatched
	statusGate   chan struct{}
	built        int
}

// fixtureRaftTerm is the raft term the maintenance fixtures' healthy
// quorums report, in every status answer and in the listing header alike:
// a started etcd member always reports a nonzero term (#15).
const fixtureRaftTerm = uint64(7)

// fixtureListHeader is the response header a healthy fixture quorum's
// membership listing carries (#15): the fixture cluster, served by the
// leader (member 3), at the fixture term.
func fixtureListHeader() *etcdserverpb.ResponseHeader {
	return &etcdserverpb.ResponseHeader{ClusterId: fixtureClusterID, MemberId: 3, RaftTerm: fixtureRaftTerm}
}

// fragCallList is the fragDriver call-log entry of a membership listing;
// fragCallStatus and fragCallDefrag name a Status and a Defragment RPC
// against one endpoint (#15 RC).
const fragCallList = "list"

func fragCallStatus(ep string) string { return "status:" + ep }

func fragCallDefrag(ep string) string { return "defrag:" + ep }

func (d *fragDriver) MemberList(context.Context, ...clientv3.OpOption) (*clientv3.MemberListResponse, error) {
	d.calls = append(d.calls, fragCallList)
	d.lists++
	if d.onList != nil {
		d.onList(d.lists)
	}
	return &clientv3.MemberListResponse{Header: d.listHeader, Members: d.members}, nil
}

func (d *fragDriver) Status(_ context.Context, ep string) (*clientv3.StatusResponse, error) {
	d.calls = append(d.calls, fragCallStatus(ep))
	if d.statusGate != nil {
		<-d.statusGate
	}
	if st, ok := d.statuses[ep]; ok {
		return st, nil
	}
	return nil, fmt.Errorf("endpoint %s unreachable", ep)
}

func (d *fragDriver) Defragment(ctx context.Context, ep string) (*clientv3.DefragmentResponse, error) {
	d.calls = append(d.calls, fragCallDefrag(ep))
	d.defrags = append(d.defrags, ep)
	d.dispatchedAt = time.Now()
	if deadline, ok := ctx.Deadline(); ok {
		d.defragCtx = deadline
		d.defragBudget = time.Until(deadline) // measured at dispatch, real time
	}
	if err := d.defragErr[ep]; err != nil {
		return nil, err
	}
	if st, ok := d.statuses[ep]; ok {
		st.DbSize = st.DbSizeInUse
	}
	if d.afterDefrag != nil {
		d.afterDefrag(ep)
	}
	return &clientv3.DefragmentResponse{}, nil
}

func (d *fragDriver) Close() error { return nil }

var _ = Describe("defrag thresholds (#15)", func() {
	const miB = int64(1024 * 1024)

	It("defragments a voter only past both thresholds", func() {
		// 100 MiB on disk, half of it logically used: 50 percent fragmented.
		Expect(defragDue(100*miB, 50*miB)).To(BeTrue())
		// 45.00 percent exactly, at exactly 100 MiB on disk.
		Expect(defragDue(100*miB, 55*miB)).To(BeTrue())
		// Fragmentation rounded up to two decimals crosses the threshold.
		Expect(defragDue(10_000_000_000, 5_500_400_000)).To(BeTrue(), "44.996 percent rounds to 45.00")
		// Below the fragmentation threshold, rounded to two decimals.
		Expect(defragDue(10_000_000_000, 5_501_000_000)).To(BeFalse(), "44.99 percent stays under 45")
		// Any fragmentation under 100 MiB on disk is not worth a defrag.
		Expect(defragDue(100*miB-1, 0)).To(BeFalse())
		// An in-use estimate that reaches the on-disk size is zero fragmentation.
		Expect(defragDue(100*miB, 100*miB)).To(BeFalse())
		Expect(fragmentationPercent(100*miB, 200*miB)).To(Equal(0.0), "never negative")
		Expect(fragmentationPercent(0, 0)).To(Equal(0.0), "never a division by zero")
	})

	It("rounds fragmentation to two decimals", func() {
		Expect(fragmentationPercent(10_000_000_000, 5_500_400_000)).To(Equal(45.0), "44.996 rounds up to 45.00")
		Expect(fragmentationPercent(1000*miB, 50*miB)).To(Equal(95.0))
	})

	It("runs the check every ten minutes, or immediately when none ran yet", func() {
		now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
		Expect(maintenanceCheckDue(nil, now)).To(BeTrue())
		nine := metav1.Time{Time: now.Add(-9*time.Minute - 59*time.Second)}
		Expect(maintenanceCheckDue(&nine, now)).To(BeFalse())
		ten := metav1.Time{Time: now.Add(-10 * time.Minute)}
		Expect(maintenanceCheckDue(&ten, now)).To(BeTrue())
	})
})

var _ = Describe("hub-coordinated defrag maintenance (#15)", func() {
	ctx := context.Background()

	const mtnClientPort = int32(31279)

	var (
		mtnCounter int
		mtnName    string
		clock      time.Time
		drv        *fragDriver
		events     *record.FakeRecorder
		r          *EtcdClusterReconciler
		ps         []memberPlacement
	)

	// Three voters on three planes, member 3 the leader by default: the
	// member names and endpoints the fixtures below share.
	plane := func(i int) string { return fmt.Sprintf("mtn%d-dp%d", mtnCounter, i) }
	node := func(i int) string { return fmt.Sprintf("10.40.0.%d", i) }
	clientEp := func(i int) string { return fmt.Sprintf("https://%s:%d", node(i), mtnClientPort) }
	member := func(i int) string { return memberName(mtnName, plane(i)) }

	// fragmented builds a status answer past both thresholds: a 1 GiB
	// on-disk backend whose logically used half left 50 percent fragmented.
	// healthy answers with a small, compact backend. Both carry the response
	// header a real etcd answers with (#15 RC): the member and cluster
	// identity the probe attributes the answer through.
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

	// makeLeader re-points every voter's answer at a new raft leader.
	makeLeader := func(id uint64) {
		for _, st := range drv.statuses {
			st.Leader = id
		}
	}

	// newPlanes creates the three Ready Dataplanes the placement guard reads.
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

	// mtnQuorum creates a settled baseline HA quorum with the given status
	// mutations applied before the status subresource write.
	mtnQuorum := func(mutate func(*etcdclusterv1alpha1.EtcdCluster)) *etcdclusterv1alpha1.EtcdCluster {
		q := &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: mtnName, Namespace: fixtureNamespace},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members:          3,
				Image:            fixtureImage,
				DeliveredVersion: fixtureDeliveredVersion,
				Endpoint:         etcdclusterv1alpha1.EndpointSpec{Host: "mtn-vip.quorum.local"},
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

	// pendingOf seeds a cycle's pending list.
	pendingOf := func(ids ...int) []etcdclusterv1alpha1.MaintenancePendingMember {
		out := make([]etcdclusterv1alpha1.MaintenancePendingMember, 0, len(ids))
		for _, i := range ids {
			out = append(out, etcdclusterv1alpha1.MaintenancePendingMember{
				MemberID: fmt.Sprintf("%x", i), Name: member(i), Endpoint: clientEp(i),
			})
		}
		return out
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
	drainEvents := func() string {
		var out []string
		for {
			select {
			case e := <-events.Events:
				out = append(out, e)
			default:
				return strings.Join(out, "\n")
			}
		}
	}
	// reconcileOnce runs one maintenance pass against the live object.
	reconcileOnce := func(q *etcdclusterv1alpha1.EtcdCluster) (time.Duration, error) {
		return r.reconcileMaintenance(ctx, live(q), ps)
	}
	// pass advances the fake clock and runs one pass.
	pass := func(q *etcdclusterv1alpha1.EtcdCluster, advance time.Duration) (time.Duration, error) {
		clock = clock.Add(advance)
		return reconcileOnce(q)
	}

	BeforeEach(func() {
		mtnCounter++
		mtnName = fmt.Sprintf("mtn%d", mtnCounter)
		clock = time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
		drv = &fragDriver{
			statuses:   map[string]*clientv3.StatusResponse{},
			defragErr:  map[string]error{},
			listHeader: fixtureListHeader(),
		}
		for i := 1; i <= 3; i++ {
			id := uint64(i)
			drv.members = append(drv.members, &etcdserverpb.Member{
				ID: id, Name: member(i), ClientURLs: []string{clientEp(i)}, PeerURLs: []string{fmt.Sprintf("https://%s:31280", node(i))},
			})
			drv.statuses[clientEp(i)] = healthy(id)
		}
		ps = nil
		for i := 1; i <= 3; i++ {
			ps = append(ps, memberPlacement{
				Quorum: mtnName, Member: member(i), DataPlane: plane(i),
				NodeIP: node(i), ClientNodePort: mtnClientPort, PeerNodePort: 31280,
			})
		}
		events = record.NewFakeRecorder(200)
		r = &EtcdClusterReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(),
			Recorder:       events,
			OperatorImage:  testOperatorImage,
			MaintenanceNow: func() time.Time { return clock },
			buildMaintenanceDriver: func(context.Context, *etcdclusterv1alpha1.EtcdCluster, []memberPlacement) (maintenanceDriver, error) {
				drv.built++
				return drv, nil
			},
		}
		// The confirm poll is bounded but generous in production; the
		// fake clock never advances inside it, so shrink it here.
		maintenanceConfirmTimeout = 50 * time.Millisecond
		maintenanceConfirmInterval = 5 * time.Millisecond
		DeferCleanup(func() {
			maintenanceConfirmTimeout = 10 * time.Second
			maintenanceConfirmInterval = time.Second
		})
	})

	It("checks a due quorum, defragments the fragmented follower and records the cycle", func() {
		newPlanes()
		drv.statuses[clientEp(1)] = fragmented(1)
		q := mtnQuorum(nil)

		wait, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(maintenanceStepRequeue))
		Expect(drv.defrags).To(Equal([]string{clientEp(1)}), "one action per pass, against the voter's own endpoint")

		m := maintenance(q)
		Expect(m.LastCheckTime).NotTo(BeNil())
		Expect(m.PendingMembers).To(BeNil())
		Expect(m.Action.Configured()).To(BeFalse())
		c := cond(q)
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(metav1.ConditionFalse))
		Expect(c.Reason).To(Equal(reasonMaintenanceIdle))
		Expect(drainEvents()).To(SatisfyAll(
			ContainSubstring("DefragStarted"),
			ContainSubstring("DefragSucceeded"),
			ContainSubstring("512Mi")),
			"the reclaimed share of the 1 GiB backend")

		// The cadence holds: an immediate pass probes nothing and defragments nothing.
		built, defrags := drv.built, len(drv.defrags)
		wait, err = pass(q, 0)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(time.Duration(0)))
		Expect(drv.built).To(Equal(built))
		Expect(drv.defrags).To(HaveLen(defrags))
	})

	It("defragments followers first and the leader last, one voter per pass", func() {
		newPlanes()
		for i := 1; i <= 3; i++ {
			drv.statuses[clientEp(i)] = fragmented(uint64(i))
		}
		q := mtnQuorum(nil)

		_, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(drv.defrags).To(Equal([]string{clientEp(1)}))
		Expect(maintenance(q).PendingMembers).To(Equal(pendingOf(2, 3)), "the leader stays last")

		_, err = pass(q, maintenanceStepRequeue)
		Expect(err).NotTo(HaveOccurred())
		Expect(drv.defrags).To(Equal([]string{clientEp(1), clientEp(2)}))

		_, err = pass(q, maintenanceStepRequeue)
		Expect(err).NotTo(HaveOccurred())
		Expect(drv.defrags).To(Equal([]string{clientEp(1), clientEp(2), clientEp(3)}), "the leader defragments last")
		Expect(cond(q).Reason).To(Equal(reasonMaintenanceIdle))
		Expect(maintenance(q).PendingMembers).To(BeNil())
	})

	It("re-orders the cycle when the leadership flips onto a pending voter", func() {
		newPlanes()
		for i := 1; i <= 3; i++ {
			drv.statuses[clientEp(i)] = fragmented(uint64(i))
		}
		q := mtnQuorum(nil)

		_, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(drv.defrags).To(Equal([]string{clientEp(1)}))

		// The leadership moves onto voter 2 between two actions: it must
		// now defragment last, after voter 3.
		makeLeader(2)
		_, err = pass(q, maintenanceStepRequeue)
		Expect(err).NotTo(HaveOccurred())
		Expect(drv.defrags).To(Equal([]string{clientEp(1), clientEp(3)}))

		_, err = pass(q, maintenanceStepRequeue)
		Expect(err).NotTo(HaveOccurred())
		Expect(drv.defrags).To(Equal([]string{clientEp(1), clientEp(3), clientEp(2)}))
	})

	It("drops a pending voter that fell back under the thresholds", func() {
		newPlanes()
		drv.statuses[clientEp(2)] = fragmented(2)
		q := mtnQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
			q.Status.Maintenance.LastCheckTime = &metav1.Time{Time: clock.Add(-time.Minute)}
			q.Status.Maintenance.PendingMembers = pendingOf(1, 2)
		})

		_, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(drv.defrags).To(Equal([]string{clientEp(2)}), "voter 1 no longer qualifies and is never touched")
		Expect(maintenance(q).PendingMembers).To(BeNil())
	})

	It("reports Idle when no voter passes the thresholds", func() {
		newPlanes()
		q := mtnQuorum(nil)

		wait, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(time.Duration(0)))
		Expect(drv.defrags).To(BeEmpty())
		m := maintenance(q)
		Expect(m.LastCheckTime).NotTo(BeNil(), "the check ran")
		Expect(m.PendingMembers).To(BeNil())
		c := cond(q)
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(metav1.ConditionFalse))
		Expect(c.Reason).To(Equal(reasonMaintenanceIdle))
	})

	It("never defragments a single voter", func() {
		q := mtnQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) { q.Spec.Members = 1 })
		drv.statuses[clientEp(1)] = fragmented(1)

		wait, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(time.Duration(0)))
		Expect(drv.built).To(Equal(0), "no driver is built at all")
		Expect(drv.defrags).To(BeEmpty())
		c := cond(q)
		Expect(c).NotTo(BeNil())
		Expect(c.Reason).To(Equal(reasonMaintenanceSingleVoter))
	})

	It("skips an unsettled membership and a leaderless one, acting on neither", func() {
		newPlanes()
		q := mtnQuorum(nil)
		drv.statuses[clientEp(1)] = fragmented(1)

		drv.members = append(drv.members, &etcdserverpb.Member{
			ID: 9, IsLearner: true, ClientURLs: []string{clientEp(1)}, PeerURLs: []string{clientEp(1)},
		})
		_, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(cond(q).Reason).To(Equal(reasonMaintenanceUnsettled))
		Expect(maintenance(q).LastCheckTime).To(BeNil(), "the check never started")

		// A leaderless quorum is skipped the same way: never acted on.
		drv.members = drv.members[:3]
		makeLeader(0)
		_, err = pass(q, time.Minute)
		Expect(err).NotTo(HaveOccurred())
		Expect(cond(q).Reason).To(Equal(reasonMaintenanceNoLeader))
		Expect(drv.defrags).To(BeEmpty())
	})

	It("holds the check while a backup Job is in flight, including one that has not counted a pod yet", func() {
		newPlanes()
		drv.statuses[clientEp(1)] = fragmented(1)
		q := mtnQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
			q.Spec.Backup = etcdclusterv1alpha1.BackupSpec{
				Storage: etcdclusterv1alpha1.BackupStorageSpec{
					StorageType: etcdclusterv1alpha1.BackupStorageTypeS3,
					S3:          etcdclusterv1alpha1.S3BackupStorage{Bucket: testBackupBucket, Region: testBackupRegion},
				},
			}
		})
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name: mtnName + "-bk-active", Namespace: fixtureNamespace,
				Labels: map[string]string{backupQuorumLabel: q.Name},
				// Owned by this quorum the way the backup phase owns its
				// Jobs: the interlock matches the owner UID (#15 RC).
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: testOwnerAPIVersion,
					Kind:       testKindEtcdCluster,
					Name:       q.Name,
					UID:        q.UID,
					Controller: new(true),
				}},
			},
			Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers:    []corev1.Container{{Name: backupSnapshotContainer, Image: fixtureImage}},
			}}},
		}
		Expect(k8sClient.Create(ctx, job)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, job) })

		wait, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(backupActiveRequeue))
		Expect(drv.built).To(Equal(0))
		Expect(drv.defrags).To(BeEmpty())
		c := cond(q)
		Expect(c).NotTo(BeNil())
		Expect(c.Reason).To(Equal(reasonMaintenanceBackup))
		Expect(c.Status).To(Equal(metav1.ConditionFalse), "a skip is never an unhealthy quorum")
	})

	It("holds a due backup while a maintenance action is in flight, and never starves it", func() {
		newPlanes()
		q := mtnQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
			q.Spec.Backup = etcdclusterv1alpha1.BackupSpec{
				Storage: etcdclusterv1alpha1.BackupStorageSpec{
					StorageType: etcdclusterv1alpha1.BackupStorageTypeS3,
					S3:          etcdclusterv1alpha1.S3BackupStorage{Bucket: testBackupBucket, Region: testBackupRegion},
				},
			}
			q.Status.Maintenance.Action = etcdclusterv1alpha1.MaintenanceAction{
				MemberID: "1", Name: member(1), Endpoint: clientEp(1),
				StartedAt: &metav1.Time{Time: clock.Add(-time.Minute)},
				Deadline:  &metav1.Time{Time: clock.Add(maintenanceActionTimeout)},
			}
		})

		// The backup is due (no snapshot has ever completed) but the
		// defragment intent bounds its wait, minutes at most.
		wait, err := r.reconcileBackup(ctx, live(q))
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(backupActiveRequeue))
		jobs := &batchv1.JobList{}
		Expect(r.List(ctx, jobs, client.InNamespace(q.Namespace), client.MatchingLabels{backupQuorumLabel: q.Name})).To(Succeed())
		Expect(jobs.Items).To(BeEmpty(), "no snapshot overlaps a defragment")
		DeferCleanup(func() {
			var leftover batchv1.JobList
			_ = k8sClient.List(ctx, &leftover, client.InNamespace(q.Namespace), client.MatchingLabels{backupQuorumLabel: q.Name})
			for i := range leftover.Items {
				_ = k8sClient.Delete(ctx, &leftover.Items[i])
			}
		})

		By("the intent's deadline passed without an outcome, and the affected voter cannot prove its health")
		clock = clock.Add(maintenanceActionTimeout + time.Minute)
		delete(drv.statuses, clientEp(1))
		res, handled := r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeTrue(), "the pass is held behind the durable recovery hold")
		Expect(res.RequeueAfter).To(Equal(maintenanceStepRequeue))
		m := maintenance(q)
		Expect(m.Action.Configured()).To(BeFalse(), "the expired claim is resolved")
		Expect(m.CooldownUntil).NotTo(BeNil())
		Expect(m.Recovery.Held()).To(BeTrue(), "the uncertain outcome left a durable recovery hold")
		Expect(m.Recovery.MemberID).To(Equal("1"))
		wait, err = r.reconcileBackup(ctx, live(q))
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(backupActiveRequeue), "no snapshot interleaves a defragment whose outcome nobody observed")
		jobs = &batchv1.JobList{}
		Expect(r.List(ctx, jobs, client.InNamespace(q.Namespace), client.MatchingLabels{backupQuorumLabel: q.Name})).To(Succeed())
		Expect(jobs.Items).To(BeEmpty(), "the backup stays held")

		By("past the cool-down the hold stands: elapsed time alone never releases it")
		clock = clock.Add(maintenanceCooldown + time.Minute)
		res, handled = r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeTrue())
		Expect(res.RequeueAfter).To(Equal(maintenanceStepRequeue))
		Expect(maintenance(q).Recovery.Held()).To(BeTrue(), "the hold outlives the cool-down")
		wait, err = r.reconcileBackup(ctx, live(q))
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(backupActiveRequeue))
		jobs = &batchv1.JobList{}
		Expect(r.List(ctx, jobs, client.InNamespace(q.Namespace), client.MatchingLabels{backupQuorumLabel: q.Name})).To(Succeed())
		Expect(jobs.Items).To(BeEmpty(), "still no snapshot")

		By("the affected voter answers a fresh, attributed probe again: the hold releases and the due backup runs")
		drv.statuses[clientEp(1)] = healthy(1)
		res, handled = r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeFalse(), "the released hold strands nothing")
		Expect(res).To(Equal(ctrl.Result{}))
		Expect(maintenance(q).Recovery.Held()).To(BeFalse(), "only the matching recovery phase was cleared")
		_, err = r.reconcileBackup(ctx, live(q))
		Expect(err).NotTo(HaveOccurred())
		jobs = &batchv1.JobList{}
		Expect(r.List(ctx, jobs, client.InNamespace(q.Namespace), client.MatchingLabels{backupQuorumLabel: q.Name})).To(Succeed())
		Expect(jobs.Items).To(HaveLen(1), "the due backup runs once fresh evidence released the hold")
	})

	It("waits out a crashed action's deadline, then cools down without a second RPC", func() {
		newPlanes()
		drv.statuses[clientEp(1)] = fragmented(1)
		q := mtnQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
			q.Status.Maintenance.LastCheckTime = &metav1.Time{Time: clock.Add(-time.Minute)}
			q.Status.Maintenance.PendingMembers = pendingOf(1)
			q.Status.Maintenance.Action = etcdclusterv1alpha1.MaintenanceAction{
				MemberID: "1", Name: member(1), Endpoint: clientEp(1),
				StartedAt: &metav1.Time{Time: clock.Add(-time.Minute)},
				Deadline:  &metav1.Time{Time: clock.Add(4 * time.Minute)},
			}
		})

		// Before the deadline the action may still be running: the pass
		// waits and touches no voter.
		wait, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(4 * time.Minute))
		Expect(drv.built).To(Equal(0))
		c := cond(q)
		Expect(c.Status).To(Equal(metav1.ConditionTrue))
		Expect(c.Reason).To(Equal(reasonMaintenanceDefragmenting))
		Expect(c.Message).To(ContainSubstring("has not reported an outcome"))

		// The deadline passed with no recorded outcome: uncertain. The
		// cycle stops and the quorum cools down — no second RPC.
		wait, err = pass(q, 5*time.Minute)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(maintenanceCooldown))
		Expect(drv.defrags).To(BeEmpty())
		m := maintenance(q)
		Expect(m.Action.Configured()).To(BeFalse())
		Expect(m.PendingMembers).To(BeNil())
		Expect(m.CooldownUntil).NotTo(BeNil())
		Expect(m.CooldownUntil.Time.Unix()).To(Equal(clock.Add(maintenanceCooldown).Unix()))
		c = cond(q)
		Expect(c.Reason).To(Equal(reasonMaintenanceAmbiguous))
		Expect(drainEvents()).To(ContainSubstring(reasonMaintenanceAmbiguous))

		// The cool-down holds every check.
		wait, err = pass(q, time.Minute)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(9 * time.Minute))
		Expect(cond(q).Reason).To(Equal(reasonMaintenanceCooldown))
		Expect(drv.built).To(Equal(0))

		// Once it passed, a fresh check runs — the first driver build.
		_, err = pass(q, maintenanceCooldown)
		Expect(err).NotTo(HaveOccurred())
		Expect(drv.built).To(Equal(1))
		Expect(drv.defrags).To(Equal([]string{clientEp(1)}), "a fresh cycle re-evaluates and acts again")
	})

	It("stops the cycle and cools down after a definitely rejected defragment, with no duplicate attempt", func() {
		// A genuine rejection, as the vendored client delivers it: the
		// server's permission-denied status through clientv3.ContextError —
		// the exact conversion maintenance.Defragment applies (#15).
		newPlanes()
		drv.statuses[clientEp(1)] = fragmented(1)
		drv.defragErr[clientEp(1)] = clientv3.ContextError(ctx, rpctypes.ErrGRPCPermissionDenied)
		q := mtnQuorum(nil)

		wait, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(maintenanceCooldown))
		Expect(drv.defrags).To(HaveLen(1), "the attempt is recorded")
		m := maintenance(q)
		Expect(m.Action.Configured()).To(BeFalse())
		Expect(m.PendingMembers).To(BeNil(), "the cycle stopped")
		Expect(m.CooldownUntil).NotTo(BeNil())
		Expect(m.Recovery.Held()).To(BeFalse(), "the server refused before running: no recovery hold")
		c := cond(q)
		Expect(c.Reason).To(Equal(reasonMaintenanceFailed))
		Expect(drainEvents()).To(ContainSubstring("DefragFailed"))

		// The cool-down holds: no second attempt on the immediate pass.
		wait, err = pass(q, time.Minute)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(maintenanceCooldown - time.Minute))
		Expect(cond(q).Reason).To(Equal(reasonMaintenanceCooldown))
		Expect(drv.defrags).To(HaveLen(1))
	})

	// Neither entry is a genuine rejection (#15): free text that merely
	// starts with "etcdserver:" is not an answer the etcd error table knows,
	// and the server's own request timeout — an EtcdError with code
	// Unavailable, wrapped by an intermediate layer — may have reached the
	// defragment before the answer was lost. Both leave the durable recovery
	// hold, carrying the cluster the claim recorded.
	DescribeTable("holds the outcome of a defragment whose failure is not a genuine rejection",
		func(rpcErr func() error) {
			newPlanes()
			drv.statuses[clientEp(1)] = fragmented(1)
			drv.defragErr[clientEp(1)] = rpcErr()
			q := mtnQuorum(nil)

			wait, err := reconcileOnce(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(wait).To(Equal(maintenanceCooldown))
			Expect(drv.defrags).To(Equal([]string{clientEp(1)}))
			m := maintenance(q)
			Expect(m.Action.Configured()).To(BeFalse())
			Expect(m.Recovery.Held()).To(BeTrue(), "an unknown outcome keeps the hold")
			Expect(m.Recovery.MemberID).To(Equal("1"))
			Expect(m.Recovery.ClusterID).To(Equal(fmt.Sprintf("%x", fixtureClusterID)),
				"the hold carries the cluster the claim's probe bound the voter to")
			Expect(cond(q).Reason).To(Equal(reasonMaintenanceAmbiguous))
		},
		Entry("arbitrary etcdserver-prefixed text", func() error {
			return errors.New("etcdserver: maintenance is busy")
		}),
		Entry("a wrapped server request timeout", func() error {
			return fmt.Errorf("defragmenting: %w", clientv3.ContextError(context.Background(), rpctypes.ErrGRPCTimeout))
		}),
	)

	It("names an ambiguous timeout as such and cools down the same way", func() {
		newPlanes()
		drv.statuses[clientEp(1)] = fragmented(1)
		drv.defragErr[clientEp(1)] = context.DeadlineExceeded
		q := mtnQuorum(nil)

		wait, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(maintenanceCooldown))
		Expect(cond(q).Reason).To(Equal(reasonMaintenanceAmbiguous))
		Expect(drainEvents()).To(ContainSubstring(reasonMaintenanceAmbiguous))
		Expect(drv.defrags).To(HaveLen(1))
	})

	It("bounds the defragment RPC by the persisted deadline's whole-second encoding", func() {
		// The claim's own deadline prediction carries the dispatch
		// instant's fraction of a second; the API server's JSON round trip
		// encodes metav1.Time at whole seconds, so the PERSISTED record
		// that bounds the RPC — the same absolute expiry the in-flight
		// gate reads — sits before it. The RPC's budget is derived from
		// the persisted deadline, never the local prediction (#15 CY):
		// the call always ends with the record that bounds it.
		newPlanes()
		drv.statuses[clientEp(1)] = fragmented(1)
		q := mtnQuorum(nil)

		clock = clock.Add(750 * time.Millisecond) // a fractional dispatch instant
		_, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(drv.defrags).To(Equal([]string{clientEp(1)}))

		persisted := clock.Add(maintenanceActionTimeout).Truncate(time.Second)
		Expect(drv.dispatchedAt).NotTo(BeZero())
		budget := drv.defragCtx.Sub(drv.dispatchedAt)
		// A millisecond of tolerance for the real-time skew between the
		// driver recording its dispatch and the context computing its
		// deadline; the truncated second is what the assertion means.
		Expect(budget).To(BeNumerically("~", persisted.Sub(clock), time.Millisecond),
			"the budget is what remained of the PERSISTED deadline, not of the local prediction")
		Expect(budget).To(BeNumerically("<", maintenanceActionTimeout),
			"the truncated record leaves less than the full timeout")
	})

	It("dispatches nothing when a pause before dispatch leaves too little of the persisted deadline", func() {
		// The window between the claim and the dispatch — the claim's
		// conflict retries, a dispatcher that paused — consumes budget.
		// What remains is measured against the PERSISTED deadline: here
		// the local prediction would still hold 5.5s while the persisted
		// record leaves only 4.75s, below the 5-second floor — so no RPC
		// is sent and the claim resolves like an unobserved dispatch
		// (#15 CY).
		newPlanes()
		drv.statuses[clientEp(1)] = fragmented(1)
		q := mtnQuorum(nil)

		clock = clock.Add(750 * time.Millisecond)
		r.afterMaintenanceClaim = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) {
			clock = clock.Add(4*time.Minute + 54*time.Second + 500*time.Millisecond)
		}
		defer func() { r.afterMaintenanceClaim = nil }()

		wait, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(drv.defrags).To(BeEmpty(), "an RPC that could outlive its bounding record is never sent")
		Expect(wait).To(BeNumerically(">", time.Duration(0)))
		m := maintenance(q)
		Expect(m.Action.Configured()).To(BeFalse(), "the undispatched claim is resolved")
		Expect(m.PendingMembers).To(BeNil(), "the cycle stopped")
		Expect(m.CooldownUntil).NotTo(BeNil())
		Expect(cond(q).Reason).To(Equal(reasonMaintenanceAmbiguous))
		Expect(drainEvents()).To(ContainSubstring("was not dispatched"))
	})

	It("holds a second reconcile behind the unconfirmed defrag until the persisted deadline", func() {
		// The first pass defragmented and is still confirming every
		// voter's health; a second reconcile running against the live
		// object must find the claimed intent and wait out its persisted
		// deadline — never dispatch a second RPC — until the dispatcher
		// records its outcome and clears the claim (#15 CY).
		newPlanes()
		drv.statuses[clientEp(1)] = fragmented(1)
		q := mtnQuorum(nil)

		clock = clock.Add(750 * time.Millisecond)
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
		Eventually(defragged).Should(BeClosed(), "the first pass dispatched its defragment")

		m := maintenance(q)
		Expect(m.Action.Configured()).To(BeTrue(), "the claim is durable on the server")
		persisted := m.Action.Deadline.Time
		Expect(persisted.Sub(clock)).To(Equal(maintenanceActionTimeout-750*time.Millisecond),
			"the server's JSON round trip truncated the deadline to whole seconds")

		second := make(chan outcome, 1)
		go func() {
			wait, err := r.reconcileMaintenance(ctx, live(q), ps)
			second <- outcome{wait, err}
		}()
		select {
		case out := <-second:
			Expect(out.err).NotTo(HaveOccurred())
			Expect(out.wait).To(Equal(persisted.Sub(clock)),
				"the second reconcile waits out the persisted deadline and dispatches nothing")
		case <-time.After(5 * time.Second):
			Fail("the second reconcile never returned while the first was still confirming")
		}
		Expect(drv.defrags).To(HaveLen(1), "no second maintenance RPC follows the unconfirmed one")

		close(gate)
		out := <-first
		Expect(out.err).NotTo(HaveOccurred())
		Expect(maintenance(q).Action.Configured()).To(BeFalse(),
			"the dispatcher's recorded outcome released the hold")
	})

	It("keeps a defragmented voter that has not answered yet out of the cycle's way", func() {
		newPlanes()
		drv.statuses[clientEp(1)] = fragmented(1)
		drv.statuses[clientEp(2)] = fragmented(2)
		q := mtnQuorum(nil)

		// The defragment returns, but the voter stops answering its probe:
		// the cycle reports the recovery wait and lets the health gate hold
		// the next action until the quorum is healthy again.
		drv.afterDefrag = func(ep string) { delete(drv.statuses, ep) }
		_, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(drv.defrags).To(Equal([]string{clientEp(1)}))
		c := cond(q)
		Expect(c.Status).To(Equal(metav1.ConditionTrue))
		Expect(c.Reason).To(Equal(reasonMaintenanceDefragmenting))
		Expect(c.Message).To(ContainSubstring("have not answered their health probes again yet"))
		m := maintenance(q)
		Expect(m.Action.Configured()).To(BeFalse())
		Expect(m.PendingMembers).To(Equal(pendingOf(2)), "the unconfirmed voter is done, not retried")
	})

	It("reports nothing and clears the state when the mode is Disabled", func() {
		newPlanes()
		q := mtnQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
			q.Status.Tuning.Adoption = etcdclusterv1alpha1.TuningAdoptionLegacy
		})

		// A legacy quorum nobody adopted: maintenance off, nothing written.
		wait, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(time.Duration(0)))
		Expect(drv.built).To(Equal(0))
		Expect(cond(q)).To(BeNil())
		Expect(maintenance(q)).To(Equal(etcdclusterv1alpha1.MaintenanceStatus{}))

		// Disabling mid-cycle drops the pending list and the verdict.
		l := live(q)
		l.Spec.Tuning.Maintenance = etcdclusterv1alpha1.MaintenanceAutomatic
		l.Status.Maintenance.LastCheckTime = &metav1.Time{Time: clock}
		l.Status.Maintenance.PendingMembers = pendingOf(1)
		Expect(k8sClient.Update(ctx, l)).To(Succeed())
		Expect(k8sClient.Status().Update(ctx, l)).To(Succeed())
		_, err = reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(drv.defrags).To(BeEmpty())
		Expect(cond(q)).NotTo(BeNil(), "the automatic mode reports its verdicts")

		l = live(q)
		l.Spec.Tuning.Maintenance = etcdclusterv1alpha1.MaintenanceDisabled
		Expect(k8sClient.Update(ctx, l)).To(Succeed())
		_, err = reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(cond(q)).To(BeNil(), "a disabled quorum carries no verdict")
		Expect(maintenance(q)).To(Equal(etcdclusterv1alpha1.MaintenanceStatus{}), "the state is cleared")
		Expect(drainEvents()).To(ContainSubstring("MaintenanceDisabled"))
	})

	It("holds the check behind a still-running backup Job after the backup policy was removed", func() {
		newPlanes()
		drv.statuses[clientEp(1)] = fragmented(1)
		// The backup policy is GONE: spec.backup is empty. A Job from the
		// configured days still runs, and the query is not skipped on the
		// current spec (#15 RC).
		q := mtnQuorum(nil)
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name: mtnName + "-bk-removed", Namespace: fixtureNamespace,
				Labels: map[string]string{backupQuorumLabel: q.Name},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: testOwnerAPIVersion,
					Kind:       testKindEtcdCluster,
					Name:       q.Name,
					UID:        q.UID,
					Controller: new(true),
				}},
			},
			Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers:    []corev1.Container{{Name: backupSnapshotContainer, Image: fixtureImage}},
			}}},
		}
		Expect(k8sClient.Create(ctx, job)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, job) })

		wait, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(backupActiveRequeue))
		Expect(cond(q).Reason).To(Equal(reasonMaintenanceBackup))
		Expect(drv.defrags).To(BeEmpty(), "no defragment races the still-running Job")
	})

	It("ignores a same-labelled Job another quorum incarnation owns", func() {
		newPlanes()
		drv.statuses[clientEp(1)] = fragmented(1)
		q := mtnQuorum(nil)
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name: mtnName + "-bk-foreign", Namespace: fixtureNamespace,
				Labels: map[string]string{backupQuorumLabel: q.Name},
				// Owned by a same-named predecessor incarnation: the label
				// matches, the owner UID does not (#15 RC).
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: testOwnerAPIVersion,
					Kind:       testKindEtcdCluster,
					Name:       q.Name,
					UID:        "an-older-incarnation-uid",
					Controller: new(true),
				}},
			},
			Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers:    []corev1.Container{{Name: backupSnapshotContainer, Image: fixtureImage}},
			}}},
		}
		Expect(k8sClient.Create(ctx, job)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, job) })

		wait, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(maintenanceStepRequeue), "the foreign Job never holds this quorum")
		Expect(drv.defrags).To(Equal([]string{clientEp(1)}))
	})

	It("holds the check behind an unresolved or partially applied configuration change", func() {
		newPlanes()
		drv.statuses[clientEp(1)] = fragmented(1)
		// The image changed but the applied state did not follow: the roll
		// is unresolved — blocked, or partially applied (#15 RC).
		q := mtnQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
			q.Spec.Image = "quay.io/openshift/origin-etcd@sha256:9999999999999999999999999999999999999999999999999999999999999999"
			q.Status.AppliedImage = fixtureImage
			q.Status.AppliedVersion = fixtureDeliveredVersion
		})

		_, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(cond(q).Reason).To(Equal(reasonMaintenanceRoll))
		Expect(drv.built).To(Equal(0), "no voter is probed, let alone defragmented")
		Expect(drv.defrags).To(BeEmpty())
	})

	It("holds the pass behind a crashed action even when the mode is Disabled, then resolves it", func() {
		newPlanes()
		q := mtnQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
			q.Spec.Tuning.Maintenance = etcdclusterv1alpha1.MaintenanceAutomatic
			q.Status.Maintenance.Action = etcdclusterv1alpha1.MaintenanceAction{
				MemberID: "1", Name: member(1), Endpoint: clientEp(1),
				StartedAt: &metav1.Time{Time: clock},
				Deadline:  &metav1.Time{Time: clock.Add(maintenanceActionTimeout)},
			}
		})
		l := live(q)
		l.Spec.Tuning.Maintenance = etcdclusterv1alpha1.MaintenanceDisabled
		Expect(k8sClient.Update(ctx, l)).To(Succeed())

		// Before the deadline the gate holds the whole pass — disabled or
		// not: an action that may still be running is not forgotten by the
		// mode (#15 RC).
		res, handled := r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeTrue())
		Expect(res.RequeueAfter).To(Equal(maintenanceActionTimeout))
		Expect(maintenance(q).Action.Configured()).To(BeTrue(),
			"disabling the maintenance does not prematurely forget an in-flight action")
		c := cond(q)
		Expect(c).NotTo(BeNil())
		Expect(c.Reason).To(Equal(reasonMaintenanceDefragmenting))

		// Past the deadline the outcome is uncertain: a bounded cool-down,
		// and the pass continues behind it.
		clock = clock.Add(maintenanceActionTimeout + time.Minute)
		_, handled = r.reconcileMaintenanceGate(ctx, live(q))
		Expect(handled).To(BeFalse())
		m := maintenance(q)
		Expect(m.Action.Configured()).To(BeFalse())
		Expect(m.CooldownUntil).NotTo(BeNil())
		Expect(cond(q).Reason).To(Equal(reasonMaintenanceAmbiguous))

		// The disabled mode then clears what remains — verdict included —
		// but carries the cool-down across the mode change (#15 RC):
		// flipping the maintenance off and back on never bypasses the
		// hold that keeps a second RPC away from an unobserved one.
		until := m.CooldownUntil
		wait, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(time.Duration(0)))
		cleared := maintenance(q)
		Expect(cleared.Action.Configured()).To(BeFalse())
		Expect(cleared.PendingMembers).To(BeNil())
		Expect(cleared.LastCheckTime).To(BeNil())
		Expect(cleared.CooldownUntil.Unix()).To(Equal(until.Unix()),
			"the cool-down of an uncertain outcome survives the mode change")
		Expect(cond(q)).To(BeNil())
		Expect(drainEvents()).To(SatisfyAll(
			ContainSubstring("MaintenanceDisabled"),
			ContainSubstring("cool-down of an uncertain outcome holds")))
	})

	It("claims the defrag intent through a compare-and-set another owner cannot lose", func() {
		newPlanes()
		// A cycle the pass read: voter 1 is the pending list's head.
		q := mtnQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
			q.Status.Maintenance.LastCheckTime = &metav1.Time{Time: clock.Add(-time.Minute)}
			q.Status.Maintenance.PendingMembers = pendingOf(1, 2)
		})

		// A first claim lands: the action and the narrowed pending list
		// reach the server together.
		action := etcdclusterv1alpha1.MaintenanceAction{
			MemberID: "1", Name: member(1), Endpoint: clientEp(1),
			StartedAt: &metav1.Time{Time: clock},
			Deadline:  &metav1.Time{Time: clock.Add(maintenanceActionTimeout)},
		}
		Expect(r.persistMaintenanceIntent(ctx, live(q), pendingOf(1, 2), pendingOf(2), action)).To(Succeed())
		m := maintenance(q)
		Expect(m.Action.MemberID).To(Equal(action.MemberID))
		Expect(m.Action.Endpoint).To(Equal(action.Endpoint))
		Expect(m.Action.StartedAt.Time.Equal(action.StartedAt.Time)).To(BeTrue())
		Expect(m.Action.Deadline.Time.Equal(action.Deadline.Time)).To(BeTrue())
		Expect(m.PendingMembers).To(Equal(pendingOf(2)))

		// A concurrent owner's stale copy claims the same quorum: the live
		// action is theirs, the claim is refused — never overwritten, not
		// even by a conflict retry's merge.
		stale := live(q)
		stale.Status.Maintenance.Action = etcdclusterv1alpha1.MaintenanceAction{}
		err := r.persistMaintenanceIntent(ctx, stale, pendingOf(1, 2), nil, action)
		Expect(err).To(MatchError(errMaintenanceClaimed))
		Expect(maintenance(q).Action.MemberID).To(Equal(action.MemberID), "the first owner's intent stands")
	})

	It("dials the voter's fresh endpoint, never a stale pending entry's", func() {
		newPlanes()
		// A cycle recorded the voter under an endpoint it has since moved
		// away from; the fresh membership answers on the new one.
		movedEp := "https://10.40.0.9:31279"
		drv.members[0].ClientURLs = []string{movedEp}
		drv.statuses[movedEp] = fragmented(1)
		delete(drv.statuses, clientEp(1))
		q := mtnQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
			q.Status.Maintenance.LastCheckTime = &metav1.Time{Time: clock.Add(-time.Minute)}
			q.Status.Maintenance.PendingMembers = []etcdclusterv1alpha1.MaintenancePendingMember{{
				MemberID: "1", Name: member(1), Endpoint: clientEp(1),
			}}
		})

		_, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(drv.defrags).To(Equal([]string{movedEp}),
			"the defragment dials the fresh endpoint the voter answers on, never the stale pending entry's")
	})

	It("holds the check while a restore is in progress or a move is converging", func() {
		q := mtnQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
			q.Spec.Restore = etcdclusterv1alpha1.RestoreSpec{URL: "https://snapshots.example/one.db"}
		})
		drv.statuses[clientEp(1)] = fragmented(1)

		_, err := reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(drv.built).To(Equal(0))
		Expect(cond(q).Reason).To(Equal(reasonMaintenanceRestoring))

		// The restore is behind it, but the placement is converging
		// through a move: still no check.
		l := live(q)
		l.Spec.Restore = etcdclusterv1alpha1.RestoreSpec{}
		l.Status.Conditions = append(l.Status.Conditions, metav1.Condition{
			Type: etcdclusterv1alpha1.ConditionSnapshotRestored, Status: metav1.ConditionTrue,
			Reason: reasonRestored, LastTransitionTime: metav1.Now(),
		})
		l.Status.Placement.Target = l.Status.Placement.Target[:2]
		Expect(k8sClient.Update(ctx, l)).To(Succeed())
		Expect(k8sClient.Status().Update(ctx, l)).To(Succeed())

		_, err = reconcileOnce(q)
		Expect(err).NotTo(HaveOccurred())
		Expect(drv.built).To(Equal(0))
		Expect(cond(q).Reason).To(Equal(reasonMaintenanceMoving))
		Expect(drv.defrags).To(BeEmpty())
	})

	It("never crosses two quorums' maintenance state", func() {
		newPlanes()
		drv.statuses[clientEp(1)] = fragmented(1)
		q1 := mtnQuorum(nil)

		// A second, healthy quorum with its own planes, driver and state.
		mtnCounter++
		mtnName = fmt.Sprintf("mtn%d", mtnCounter)
		other := &fragDriver{statuses: map[string]*clientv3.StatusResponse{}, listHeader: fixtureListHeader()}
		ps2 := []memberPlacement{}
		for i := 1; i <= 3; i++ {
			other.members = append(other.members, &etcdserverpb.Member{
				ID: uint64(i), Name: member(i), ClientURLs: []string{clientEp(i)},
			})
			other.statuses[clientEp(i)] = healthy(uint64(i))
			ps2 = append(ps2, memberPlacement{
				Quorum: mtnName, Member: member(i), DataPlane: plane(i),
				NodeIP: node(i), ClientNodePort: mtnClientPort, PeerNodePort: 31280,
			})
		}
		newPlanes()
		q2 := mtnQuorum(nil)
		r.buildMaintenanceDriver = func(_ context.Context, qq *etcdclusterv1alpha1.EtcdCluster, _ []memberPlacement) (maintenanceDriver, error) {
			if qq.Name == q2.Name {
				other.built++
				return other, nil
			}
			drv.built++
			return drv, nil
		}

		_, err := r.reconcileMaintenance(ctx, live(q1), ps)
		Expect(err).NotTo(HaveOccurred())
		Expect(drv.defrags).To(Equal([]string{clientEp(1)}))

		_, err = r.reconcileMaintenance(ctx, live(q2), ps2)
		Expect(err).NotTo(HaveOccurred())
		Expect(other.defrags).To(BeEmpty(), "the second quorum's own membership decides")
		Expect(maintenance(q2).LastCheckTime).NotTo(BeNil(), "its own check ran")
		Expect(maintenance(q2).PendingMembers).To(BeNil())
		Expect(maintenance(q1).PendingMembers).To(BeNil(), "the first quorum's cycle completed")
	})

	// The endpoint-identity verdicts (#15 RC): every answer is attributed
	// through its response header — the actual response, never the fake's
	// member table — and an answer that cannot be attributed rejects the
	// whole probe before anything is dispatched.
	Context("voter identity (#15 RC)", func() {
		BeforeEach(func() {
			newPlanes()
		})

		It("refuses to act when a voter's URL answers as another voter", func() {
			// Two distinct URLs reply as member 1: voter 2's endpoint is
			// shadowed by member 1's answer — a different URL returning the
			// same voter is not that voter answering.
			drv.statuses[clientEp(1)] = fragmented(1)
			drv.statuses[clientEp(2)] = fragmented(1)
			q := mtnQuorum(nil)

			_, err := reconcileOnce(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(cond(q).Reason).To(Equal(reasonMaintenanceIdentity))
			Expect(cond(q).Message).To(ContainSubstring("answered as raft member 1, not 2"))
			Expect(drv.defrags).To(BeEmpty(), "no defragment runs on answers nobody can attribute")
			m := maintenance(q)
			Expect(m.LastCheckTime).To(BeNil(), "the check never recorded a verdict")
			Expect(m.PendingMembers).To(BeNil())
			// The probe stops at the first answer it cannot attribute: the
			// third voter is never even probed, and no action follows.
			Expect(drv.calls).To(Equal([]string{fragCallList, fragCallStatus(clientEp(1)), fragCallStatus(clientEp(2))}))
		})

		It("refuses an answer without identity, whatever the fake's member table says", func() {
			// The pre-#15-RC fake shape: an answer with no response header.
			// The verdict reads the ACTUAL response, so an answer that names
			// no member is rejected even though the membership lists one.
			drv.statuses[clientEp(1)] = fragmented(1)
			drv.statuses[clientEp(2)] = &clientv3.StatusResponse{
				Version: fixtureVersion, DbSize: 1073741824, DbSizeInUse: 536870912, Leader: 3,
			}
			q := mtnQuorum(nil)

			_, err := reconcileOnce(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(cond(q).Reason).To(Equal(reasonMaintenanceIdentity))
			Expect(cond(q).Message).To(ContainSubstring("carries no member identity"))
			Expect(drv.defrags).To(BeEmpty())
			Expect(maintenance(q).LastCheckTime).To(BeNil())
		})

		It("refuses to act when the voters disagree on the cluster identity", func() {
			for i := 1; i <= 3; i++ {
				drv.statuses[clientEp(i)] = fragmented(uint64(i))
			}
			drv.statuses[clientEp(2)].Header.ClusterId = 0xdeadbeef
			q := mtnQuorum(nil)

			_, err := reconcileOnce(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(cond(q).Reason).To(Equal(reasonMaintenanceIdentity))
			Expect(cond(q).Message).To(ContainSubstring("disagree on the cluster"))
			Expect(drv.defrags).To(BeEmpty())
			Expect(maintenance(q).LastCheckTime).To(BeNil())
		})

		It("refuses an answer that carries no cluster identity", func() {
			for i := 1; i <= 3; i++ {
				drv.statuses[clientEp(i)] = fragmented(uint64(i))
			}
			drv.statuses[clientEp(2)].Header.ClusterId = 0
			q := mtnQuorum(nil)

			_, err := reconcileOnce(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(cond(q).Reason).To(Equal(reasonMaintenanceIdentity))
			Expect(cond(q).Message).To(ContainSubstring("carries no cluster identity"))
			Expect(drv.defrags).To(BeEmpty())
		})

		It("refuses to act when the voters disagree on the current leader", func() {
			for i := 1; i <= 3; i++ {
				drv.statuses[clientEp(i)] = fragmented(uint64(i))
			}
			drv.statuses[clientEp(2)].Leader = 1 // voter 2 names another leader
			q := mtnQuorum(nil)

			_, err := reconcileOnce(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(cond(q).Reason).To(Equal(reasonMaintenanceIdentity))
			Expect(cond(q).Message).To(ContainSubstring("disagree on the current leader"))
			Expect(drv.defrags).To(BeEmpty())
			Expect(maintenance(q).LastCheckTime).To(BeNil())
		})

		It("refuses to act when the voters disagree on the raft term", func() {
			for i := 1; i <= 3; i++ {
				drv.statuses[clientEp(i)] = fragmented(uint64(i))
			}
			drv.statuses[clientEp(1)].RaftTerm = 5 // mid-election: terms diverge
			q := mtnQuorum(nil)

			_, err := reconcileOnce(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(cond(q).Reason).To(Equal(reasonMaintenanceIdentity))
			Expect(cond(q).Message).To(ContainSubstring("disagree on the raft term"))
			Expect(drv.defrags).To(BeEmpty())
			Expect(maintenance(q).LastCheckTime).To(BeNil())
		})

		It("requires every voter's positive identity again once a cool-down passed", func() {
			// A cool-down that already passed re-opens the check — but the
			// fresh probe must positively attribute every voter's answer
			// before another action: here voter 2's endpoint answers as
			// member 1, and nothing is dispatched.
			drv.statuses[clientEp(1)] = fragmented(1)
			drv.statuses[clientEp(2)] = fragmented(1)
			q := mtnQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
				q.Status.Maintenance.CooldownUntil = &metav1.Time{Time: clock.Add(-time.Minute)}
			})

			_, err := reconcileOnce(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(cond(q).Reason).To(Equal(reasonMaintenanceIdentity))
			Expect(drv.defrags).To(BeEmpty())
			Expect(maintenance(q).LastCheckTime).To(BeNil())
		})

		It("confirms every voter after an action and holds the cycle on an unattributable answer", func() {
			drv.statuses[clientEp(1)] = fragmented(1)
			drv.statuses[clientEp(2)] = fragmented(2)
			q := mtnQuorum(nil)

			// The defragment returns, but a second voter's answer stops
			// being attributable afterwards: the recovery poll of ALL
			// voters never confirms, and the cycle waits for health.
			drv.afterDefrag = func(string) {
				drv.statuses[clientEp(2)] = &clientv3.StatusResponse{Version: fixtureVersion, Leader: 3}
			}
			_, err := reconcileOnce(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(drv.defrags).To(Equal([]string{clientEp(1)}))
			c := cond(q)
			Expect(c.Reason).To(Equal(reasonMaintenanceDefragmenting))
			Expect(c.Message).To(ContainSubstring("have not answered their health probes again yet"))
			Expect(maintenance(q).PendingMembers).To(Equal(pendingOf(2)))
		})
	})

	// The claim's live-state checks (#15 RC): the dispatch is gated on the
	// LIVE object's policy and holds, not the pass's copy of them.
	Context("claim live-state checks (#15 RC)", func() {
		BeforeEach(func() {
			newPlanes()
		})

		It("refuses the claim when the live mode changed under the pass", func() {
			q := mtnQuorum(nil)
			stale := live(q) // this copy still reads the automatic mode

			l := live(q)
			l.Spec.Tuning.Maintenance = etcdclusterv1alpha1.MaintenanceDisabled
			Expect(k8sClient.Update(ctx, l)).To(Succeed())

			action := etcdclusterv1alpha1.MaintenanceAction{
				MemberID: "1", Name: member(1), Endpoint: clientEp(1),
				StartedAt: &metav1.Time{Time: clock}, Deadline: &metav1.Time{Time: clock.Add(maintenanceActionTimeout)},
			}
			err := r.persistMaintenanceIntent(ctx, stale, pendingOf(1), nil, action)
			Expect(errors.Is(err, errMaintenanceModeChanged)).To(BeTrue())
			Expect(maintenance(q).Action.Configured()).To(BeFalse(), "nothing was claimed against a disabled live mode")
		})

		It("refuses the claim while the live quorum is behind a cool-down", func() {
			q := mtnQuorum(nil)
			stale := live(q) // this copy predates the cool-down

			l := live(q)
			l.Status.Maintenance.CooldownUntil = &metav1.Time{Time: clock.Add(maintenanceCooldown)}
			Expect(k8sClient.Status().Update(ctx, l)).To(Succeed())

			action := etcdclusterv1alpha1.MaintenanceAction{
				MemberID: "1", Name: member(1), Endpoint: clientEp(1),
				StartedAt: &metav1.Time{Time: clock}, Deadline: &metav1.Time{Time: clock.Add(maintenanceActionTimeout)},
			}
			err := r.persistMaintenanceIntent(ctx, stale, pendingOf(1), nil, action)
			Expect(errors.Is(err, errMaintenanceCooling)).To(BeTrue())
			Expect(maintenance(q).Action.Configured()).To(BeFalse(), "a cool-down another pass recorded is never bypassed")
		})

		It("never loses a winning claim to a stale cycle write racing it", func() {
			q := mtnQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
				q.Status.Maintenance.LastCheckTime = &metav1.Time{Time: clock.Add(-time.Minute)}
				q.Status.Maintenance.PendingMembers = pendingOf(1, 2, 3)
			})

			// Pass B reads the quorum — its status base — then pass A
			// claims the intent at a later resourceVersion.
			staleB := live(q)
			r.bases.remember(staleB)
			action := etcdclusterv1alpha1.MaintenanceAction{
				MemberID: "1", Name: member(1), Endpoint: clientEp(1),
				StartedAt: &metav1.Time{Time: clock}, Deadline: &metav1.Time{Time: clock.Add(maintenanceActionTimeout)},
			}
			Expect(r.persistMaintenanceIntent(ctx, live(q), pendingOf(1, 2, 3), pendingOf(2, 3), action)).To(Succeed())

			// Pass B, unaware, records an ordinary cycle update — and an
			// unrelated status observation — from its stale copy. The write
			// conflicts and retries as a three-way merge: B's own change
			// lands, but the maintenance state keeps A's claim — a stale
			// write never resets it.
			staleB.Status.ObservedGeneration = 99
			staleB.Status.Maintenance.LastCheckTime = &metav1.Time{Time: clock}
			staleB.Status.Maintenance.PendingMembers = pendingOf(1, 2, 3)
			Expect(r.persistStatus(ctx, staleB)).To(Succeed())

			liveA := live(q)
			Expect(liveA.Status.ObservedGeneration).To(Equal(int64(99)), "the stale pass's unrelated observation still lands")
			m := liveA.Status.Maintenance
			Expect(m.Action.MemberID).To(Equal(action.MemberID), "the winning claim never vanishes")
			Expect(m.PendingMembers).To(Equal(pendingOf(2, 3)), "the claim's narrowed queue stands")
			Expect(m.LastCheckTime.Time.Equal(clock.Add(-time.Minute))).To(BeTrue(),
				"the stale cycle update was dropped, never re-applied")

			// And the stale pass cannot claim either: exactly one owner
			// ever dispatches, and the in-flight action holds the next one.
			err := r.persistMaintenanceIntent(ctx, staleB, pendingOf(1, 2, 3), nil, action)
			Expect(err).To(MatchError(errMaintenanceClaimed))
			wait, err := reconcileOnce(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(wait).To(Equal(maintenanceActionTimeout))
			Expect(drv.built).To(Equal(0), "the in-flight intent owns the pass; no driver is built")
			Expect(drv.defrags).To(BeEmpty(), "the action is never dispatched twice")
		})

		It("never reclaims a completed cycle after another owner finished it", func() {
			// A stale pass paused before its claim, holding the cycle as it
			// read it. Another owner then drove the WHOLE cycle to
			// completion — after the completion, not merely a simultaneous
			// claim attempt, the stale owner's compare-and-set must find the
			// live state moved on and dispatch nothing (#15 RC).
			for i := 1; i <= 2; i++ {
				drv.statuses[clientEp(i)] = fragmented(uint64(i))
			}
			q := mtnQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
				q.Status.Maintenance.LastCheckTime = &metav1.Time{Time: clock.Add(-time.Minute)}
				q.Status.Maintenance.PendingMembers = pendingOf(1, 2)
			})
			stale := live(q) // the pass's copy, paused before its claim
			action := etcdclusterv1alpha1.MaintenanceAction{
				MemberID: "1", Name: member(1), Endpoint: clientEp(1),
				StartedAt: &metav1.Time{Time: clock}, Deadline: &metav1.Time{Time: clock.Add(maintenanceActionTimeout)},
			}

			By("another owner completes the cycle, one voter per pass")
			_, err := reconcileOnce(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(drv.defrags).To(Equal([]string{clientEp(1)}))
			clock = clock.Add(maintenanceStepRequeue)
			_, err = reconcileOnce(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(drv.defrags).To(Equal([]string{clientEp(1), clientEp(2)}))
			m := maintenance(q)
			Expect(m.Action.Configured()).To(BeFalse(), "the cycle completed")
			Expect(m.PendingMembers).To(BeNil())
			defrags := len(drv.defrags)

			By("the stale pass resumes: its claim is refused, nothing is re-dispatched")
			err = r.persistMaintenanceIntent(ctx, stale, pendingOf(1, 2), pendingOf(2), action)
			Expect(errors.Is(err, errMaintenanceStaleCycle)).To(BeTrue(),
				"the live pending selection is no longer the one the stale pass read")
			Expect(maintenance(q).Action.Configured()).To(BeFalse(), "the stale claim wrote nothing")
			Expect(drv.defrags).To(HaveLen(defrags), "no repeated RPC")

			By("and again after a NEWER cycle started: the cycle identity moved on too")
			clock = clock.Add(maintenanceCheckInterval + time.Minute)
			drv.statuses[clientEp(1)] = fragmented(1) // the voter fragmented again
			_, err = reconcileOnce(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(drv.defrags).To(HaveLen(defrags+1), "the newer cycle's own dispatch")
			newer := maintenance(q)
			Expect(newer.LastCheckTime.Time.Equal(stale.Status.Maintenance.LastCheckTime.Time)).To(BeFalse(),
				"precondition: a newer cycle recorded its own check time")

			err = r.persistMaintenanceIntent(ctx, stale, pendingOf(1, 2), pendingOf(2), action)
			Expect(errors.Is(err, errMaintenanceStaleCycle)).To(BeTrue(),
				"the live cycle identity is no longer the one the stale pass read")
			Expect(maintenance(q).Action.Configured()).To(BeFalse())
			Expect(drv.defrags).To(HaveLen(defrags+1), "still no repeated RPC from the stale pass")
		})
	})

	// The deadline and cool-down bounds (#15 RC): the RPC's budget derives
	// from the persisted deadline, and the cool-down starts from the
	// observed outcome.
	Context("deadline and cool-down bounds (#15 RC)", func() {
		BeforeEach(func() {
			newPlanes()
		})

		It("bounds the defragment RPC by the persisted deadline, not a fresh full timeout", func() {
			drv.statuses[clientEp(1)] = fragmented(1)
			q := mtnQuorum(nil)

			// Every maintenance clock read advances the fake clock two
			// minutes: the claim persists its deadline first, and the
			// dispatch — a later read — must bound the RPC by THAT deadline,
			// never a fresh five-minute budget from its own moment.
			var claimedDeadline time.Time
			drv.afterDefrag = func(string) {
				a := live(q).Status.Maintenance.Action
				Expect(a.Configured()).To(BeTrue(), "the intent is on the server while the RPC runs")
				claimedDeadline = a.Deadline.Time
			}
			calls := 0
			base := clock
			r.MaintenanceNow = func() time.Time {
				t := base.Add(time.Duration(calls) * 2 * time.Minute)
				calls++
				return t
			}

			_, err := reconcileOnce(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(drv.defrags).To(Equal([]string{clientEp(1)}))
			Expect(claimedDeadline).NotTo(BeZero())
			// The claim read the clock at base+2m, the budget read it at
			// base+4m: three minutes remained of the persisted five-minute
			// deadline, and that — never a fresh full timeout — is the
			// budget the RPC ran under.
			Expect(claimedDeadline.Unix()).To(Equal(base.Add(7*time.Minute).Unix()),
				"the deadline is bounded from the claim, the closest point to the actual dispatch")
			Expect(drv.defragBudget).To(BeNumerically("~", 3*time.Minute, time.Minute),
				"the RPC's budget is what remained of the persisted deadline, not a fresh full timeout")
		})

		It("dispatches nothing when too little of the persisted deadline remains", func() {
			// Every maintenance clock read advances all but one second of the
			// action budget: by the dispatch, only that second remains of the
			// PERSISTED deadline. An RPC that could outlive the record
			// bounding it is never sent — no five-second floor exceeds the
			// deadline — and the claim resolves to a cool-down instead (#15
			// RC).
			drv.statuses[clientEp(1)] = fragmented(1)
			q := mtnQuorum(nil)
			calls := 0
			base := clock
			r.MaintenanceNow = func() time.Time {
				t := base.Add(time.Duration(calls) * (maintenanceActionTimeout - time.Second))
				calls++
				return t
			}

			wait, err := reconcileOnce(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(drv.defrags).To(BeEmpty(), "no defragment RPC is dispatched at all")
			m := maintenance(q)
			Expect(m.Action.Configured()).To(BeFalse(), "the claim is resolved, never left dangling")
			Expect(m.PendingMembers).To(BeNil(), "the cycle stopped")
			Expect(m.CooldownUntil).NotTo(BeNil(), "the quorum cools down from the undispatched claim")
			c := cond(q)
			Expect(c).NotTo(BeNil())
			Expect(c.Status).To(Equal(metav1.ConditionFalse))
			Expect(c.Reason).To(Equal(reasonMaintenanceAmbiguous))
			Expect(c.Message).To(ContainSubstring("was not dispatched"))
			Expect(wait).To(BeNumerically(">", 0), "the pass waits out the cool-down")
			Expect(drainEvents()).To(ContainSubstring("was not dispatched"))
		})

		It("names an uncertain transport failure ambiguous and cools down from the observed outcome", func() {
			drv.statuses[clientEp(1)] = fragmented(1)
			drv.defragErr[clientEp(1)] = errors.New("connection reset by peer")
			q := mtnQuorum(nil)

			// The clock advances a minute per read: the cool-down must
			// start from the observed outcome — after the call returned —
			// never from the pre-probe time the pass opened with.
			calls := 0
			base := clock
			r.MaintenanceNow = func() time.Time {
				t := base.Add(time.Duration(calls) * time.Minute)
				calls++
				return t
			}

			wait, err := reconcileOnce(q)
			Expect(err).NotTo(HaveOccurred())
			c := cond(q)
			Expect(c.Reason).To(Equal(reasonMaintenanceAmbiguous),
				"a transport failure never proves the defragment did not run")
			Expect(drainEvents()).To(ContainSubstring(reasonMaintenanceAmbiguous))
			m := maintenance(q)
			// The pass opened at base, dispatched at base+1m and observed
			// the failure at base+3m: the cool-down starts from the
			// OBSERVED outcome — never the pre-probe time the pass opened
			// with (base, ten minutes earlier than this).
			Expect(m.CooldownUntil.Unix()).To(Equal(base.Add(3*time.Minute+maintenanceCooldown).Unix()),
				"the cool-down starts from the observed outcome, not the pre-probe time")
			Expect(wait).To(Equal(9*time.Minute),
				"the returned requeue is the actual remaining cool-down")
			Expect(m.PendingMembers).To(BeNil(), "the cycle stopped")
		})

		It("carries a cool-down across disable, re-enable and a placement transition", func() {
			q := mtnQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
				q.Status.Maintenance.CooldownUntil = &metav1.Time{Time: clock.Add(maintenanceCooldown)}
				q.Status.Maintenance.LastCheckTime = &metav1.Time{Time: clock.Add(-time.Minute)}
				q.Status.Maintenance.PendingMembers = pendingOf(1)
			})

			By("disabling the maintenance: the state clears, the cool-down stays")
			l := live(q)
			l.Spec.Tuning.Maintenance = etcdclusterv1alpha1.MaintenanceDisabled
			Expect(k8sClient.Update(ctx, l)).To(Succeed())
			_, err := reconcileOnce(q)
			Expect(err).NotTo(HaveOccurred())
			m := maintenance(q)
			Expect(m.PendingMembers).To(BeNil())
			Expect(m.LastCheckTime).To(BeNil())
			Expect(m.CooldownUntil).NotTo(BeNil(), "the cool-down survives the mode change")
			Expect(cond(q)).To(BeNil(), "a disabled quorum carries no verdict")

			By("a placement move converging while disabled: the cool-down is not erased either")
			l = live(q)
			l.Status.Placement.Target = l.Status.Placement.Target[:2]
			Expect(k8sClient.Status().Update(ctx, l)).To(Succeed())
			_, err = reconcileOnce(q)
			Expect(err).NotTo(HaveOccurred())
			Expect(maintenance(q).CooldownUntil).NotTo(BeNil())

			By("re-enabling before the cool-down passed: still held, no check, no action")
			l = live(q)
			l.Spec.Tuning.Maintenance = etcdclusterv1alpha1.MaintenanceAutomatic
			Expect(k8sClient.Update(ctx, l)).To(Succeed())
			l.Status.Placement.Target = append([]etcdclusterv1alpha1.PlacementMember{}, l.Status.Placement.Current...)
			Expect(k8sClient.Status().Update(ctx, l)).To(Succeed())
			wait, err := pass(q, time.Minute)
			Expect(err).NotTo(HaveOccurred())
			Expect(wait).To(Equal(maintenanceCooldown-time.Minute), "the actual remaining cool-down")
			Expect(cond(q).Reason).To(Equal(reasonMaintenanceCooldown))
			Expect(drv.built).To(Equal(0), "the hold outlived the mode flip")
			Expect(drv.defrags).To(BeEmpty())
		})
	})

	// The operational phases' cadence (#15 RC): a requeue the phases ask
	// for is carried with the pass free to continue — the caller returns
	// the actual duration, never the steady-state cadence in its place.
	Context("operational phase cadence (#15 RC)", func() {
		BeforeEach(func() {
			newPlanes()
		})

		It("returns the actual remaining cool-down with the pass free to continue", func() {
			q := mtnQuorum(func(q *etcdclusterv1alpha1.EtcdCluster) {
				q.Status.Maintenance.CooldownUntil = &metav1.Time{Time: clock.Add(7 * time.Minute)}
			})

			res, proceed, err := r.reconcileOperationalPhases(ctx, live(q), ps)
			Expect(err).NotTo(HaveOccurred())
			Expect(proceed).To(BeTrue(), "a cool-down never strands the rest of the pass")
			Expect(res.RequeueAfter).To(Equal(7*time.Minute),
				"the caller must return this duration, not the steady-state cadence")
		})

		It("returns a step's recovery gap after an action", func() {
			drv.statuses[clientEp(1)] = fragmented(1)
			q := mtnQuorum(nil)

			res, proceed, err := r.reconcileOperationalPhases(ctx, live(q), ps)
			Expect(err).NotTo(HaveOccurred())
			Expect(proceed).To(BeTrue())
			Expect(res.RequeueAfter).To(Equal(maintenanceStepRequeue))
			Expect(drv.defrags).To(Equal([]string{clientEp(1)}))
		})
	})
})
