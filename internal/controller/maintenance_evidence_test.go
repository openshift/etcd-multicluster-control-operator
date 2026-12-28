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

// The #15 maintenance evidence specs, pure and envtest-free: what a single
// probe of the voting membership may be attributed to, what two probes must
// agree on before a durable recovery hold may release, how the post-action
// confirmation is bound to the dispatch's cluster, and which defragment
// failures are genuine rejections. The doubles answer the way a real etcd
// does — the listing and every status answer carry a response header naming
// the cluster, the answering member and the raft term — and every change
// between two polls goes through fragDriver.onList, never a sleep.

import (
	"context"
	"errors"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
)

// probeEp is the client URL of voter i in probeFixture.
func probeEp(i int) string { return fmt.Sprintf("https://10.42.0.%d:2379", i) }

// probeName is the member name of voter i in probeFixture; probeForeignName
// is a member name no voter of the fixture carries.
func probeName(i int) string { return fmt.Sprintf("q-dp%d", i) }

const probeForeignName = "q-other"

// probeFixture is a healthy, settled three-voter quorum the pure specs
// drive: member 3 leads, the listing and every answer carry the fixture
// cluster and term, and every voter has applied what it committed.
func probeFixture() *fragDriver {
	d := &fragDriver{
		statuses:   map[string]*clientv3.StatusResponse{},
		defragErr:  map[string]error{},
		listHeader: fixtureListHeader(),
	}
	for i := 1; i <= 3; i++ {
		id := uint64(i)
		d.members = append(d.members, &etcdserverpb.Member{
			ID: id, Name: probeName(i),
			ClientURLs: []string{probeEp(i)}, PeerURLs: []string{fmt.Sprintf("https://10.42.0.%d:2380", i)},
		})
		d.statuses[probeEp(i)] = &clientv3.StatusResponse{
			Version: fixtureVersion, Leader: 3, RaftTerm: fixtureRaftTerm,
			RaftIndex: 120, RaftAppliedIndex: 120, DbSize: 200 << 20, DbSizeInUse: 190 << 20,
			Header: &etcdserverpb.ResponseHeader{MemberId: id, ClusterId: fixtureClusterID, RaftTerm: fixtureRaftTerm},
		}
	}
	return d
}

// heldRecord is the recovery hold of a defragment of voter 1 in
// probeFixture; clusterID "" is a record written before the cluster
// identity was recorded.
func heldRecord(clusterID string) etcdclusterv1alpha1.MaintenanceRecovery {
	at := time.Date(2026, 12, 27, 11, 50, 0, 0, time.UTC)
	return etcdclusterv1alpha1.MaintenanceRecovery{
		MemberID: "1", Name: probeName(1), Endpoint: probeEp(1),
		StartedAt: &metav1.Time{Time: at}, Deadline: &metav1.Time{Time: at.Add(maintenanceActionTimeout)},
		ClusterID: clusterID,
	}
}

var _ = Describe("defragment outcome classification (#15)", func() {
	bg := context.Background()
	cancelled, cancel := context.WithCancel(bg)
	cancel()

	// Every error goes through clientv3.ContextError where the production
	// path does: maintenance.Defragment returns ContextError(ctx, err) for
	// every failed call, so these are the errors the dispatcher actually
	// sees.
	DescribeTable("keeps the hold for every outcome that is not a genuine rejection",
		func(err func() error) {
			Expect(defragAmbiguous(err())).To(BeTrue())
		},
		Entry("the client's own deadline", func() error { return context.DeadlineExceeded }),
		Entry("a wrapped cancellation", func() error { return fmt.Errorf("defragmenting: %w", context.Canceled) }),
		Entry("a gRPC deadline on a context the caller cancelled", func() error {
			return clientv3.ContextError(cancelled, status.Error(codes.DeadlineExceeded, "context deadline exceeded"))
		}),
		Entry("the server's request timeout", func() error { return clientv3.ContextError(bg, rpctypes.ErrGRPCTimeout) }),
		Entry("a wrapped server request timeout", func() error {
			return fmt.Errorf("defragmenting voter: %w", clientv3.ContextError(bg, rpctypes.ErrGRPCTimeout))
		}),
		Entry("a timeout after a leader failure", func() error {
			return clientv3.ContextError(bg, rpctypes.ErrGRPCTimeoutDueToLeaderFail)
		}),
		Entry("a timeout after a lost connection", func() error {
			return clientv3.ContextError(bg, rpctypes.ErrGRPCTimeoutDueToConnectionLost)
		}),
		Entry("the applied-index wait timeout the client leaves unmapped", func() error {
			return clientv3.ContextError(bg, rpctypes.ErrGRPCTimeoutWaitAppliedIndex)
		}),
		Entry("no leader", func() error { return clientv3.ContextError(bg, rpctypes.ErrGRPCNoLeader) }),
		Entry("leader changed", func() error { return clientv3.ContextError(bg, rpctypes.ErrGRPCLeaderChanged) }),
		Entry("server stopped", func() error { return clientv3.ContextError(bg, rpctypes.ErrGRPCStopped) }),
		Entry("unhealthy cluster", func() error { return clientv3.ContextError(bg, rpctypes.ErrGRPCUnhealthy) }),
		Entry("a server-side deadline", func() error { return clientv3.ContextError(bg, rpctypes.ErrGRPCDeadlineExceeded) }),
		Entry("a corrupt cluster", func() error { return clientv3.ContextError(bg, rpctypes.ErrGRPCCorrupt) }),
		Entry("database space exceeded", func() error { return clientv3.ContextError(bg, rpctypes.ErrGRPCNoSpace) }),
		Entry("too many requests", func() error {
			return clientv3.ContextError(bg, rpctypes.ErrGRPCRequestTooManyRequests)
		}),
		Entry("an unknown server failure, as a defragment that failed partway reports", func() error {
			return clientv3.ContextError(bg, status.Error(codes.Unknown, "etcdserver: backend defragment failed"))
		}),
		Entry("arbitrary text with the etcdserver prefix", func() error {
			return errors.New("etcdserver: maintenance is busy")
		}),
		Entry("a transport failure", func() error { return errors.New("connection reset by peer") }),
		Entry("a rejection joined with a cancellation: the unknown wins", func() error {
			return errors.Join(context.Canceled, clientv3.ContextError(bg, rpctypes.ErrGRPCPermissionDenied))
		}),
	)

	DescribeTable("releases the outcome only on a genuine rejection the server answered before running",
		func(err func() error) {
			Expect(defragAmbiguous(err())).To(BeFalse())
		},
		Entry("permission denied", func() error { return clientv3.ContextError(bg, rpctypes.ErrGRPCPermissionDenied) }),
		Entry("an invalid auth token", func() error { return clientv3.ContextError(bg, rpctypes.ErrGRPCInvalidAuthToken) }),
		Entry("authentication failed", func() error { return clientv3.ContextError(bg, rpctypes.ErrGRPCAuthFailed) }),
		Entry("not supported for a learner", func() error {
			return clientv3.ContextError(bg, rpctypes.ErrGRPCNotSupportedForLearner)
		}),
		Entry("not capable", func() error { return clientv3.ContextError(bg, rpctypes.ErrGRPCNotCapable) }),
		Entry("a wrapped permission denial", func() error {
			return fmt.Errorf("defragmenting voter: %w", clientv3.ContextError(bg, rpctypes.ErrGRPCPermissionDenied))
		}),
		Entry("the client-side permission-denied error", func() error { return rpctypes.ErrPermissionDenied }),
	)

	It("reports no ambiguity for no error", func() {
		Expect(defragAmbiguous(nil)).To(BeFalse())
	})
})

var _ = Describe("maintenance probe identity (#15)", func() {
	ctx := context.Background()

	It("binds a settled quorum's answers to the cluster its listing names", func() {
		d := probeFixture()
		p, err := maintenanceVotersOf(ctx, d)
		Expect(err).NotTo(HaveOccurred())
		Expect(p.ClusterID).To(Equal(fixtureClusterID))
		Expect(p.Term).To(Equal(fixtureRaftTerm))
		Expect(p.Leader).To(Equal(uint64(3)))
		Expect(p.Voters).To(HaveLen(3))
	})

	It("refuses answers that agree with one another but not with the listing's cluster", func() {
		// Every status answer names one consistent cluster — within one poll
		// they agree — but the listing the roster came from names another.
		// The answers are bound to the listing, never the reverse.
		d := probeFixture()
		for i := 1; i <= 3; i++ {
			d.statuses[probeEp(i)].Header.ClusterId = 0xfeed
		}
		_, err := maintenanceVotersOf(ctx, d)
		Expect(errors.Is(err, errMaintenanceIdentity)).To(BeTrue())
		Expect(err.Error()).To(ContainSubstring("disagree on the cluster the listing named"))
		Expect(d.calls).To(Equal([]string{fragCallList, fragCallStatus(probeEp(1))}),
			"the first unattributable answer stops the probe")
	})

	DescribeTable("refuses a listing that vouches for nothing",
		func(header *etcdserverpb.ResponseHeader, want string) {
			d := probeFixture()
			d.listHeader = header
			_, err := maintenanceVotersOf(ctx, d)
			Expect(errors.Is(err, errMaintenanceIdentity)).To(BeTrue())
			Expect(err.Error()).To(ContainSubstring(want))
			Expect(d.calls).To(Equal([]string{fragCallList}), "no voter is probed through an unbound roster")
		},
		Entry("no response header", (*etcdserverpb.ResponseHeader)(nil), "carries no cluster identity in its response header"),
		Entry("no cluster identity", &etcdserverpb.ResponseHeader{MemberId: 3, RaftTerm: fixtureRaftTerm},
			"carries no cluster identity in its response header"),
		Entry("no serving member", &etcdserverpb.ResponseHeader{ClusterId: fixtureClusterID, RaftTerm: fixtureRaftTerm},
			"which the listing does not hold"),
		Entry("a serving member the listing does not hold",
			&etcdserverpb.ResponseHeader{ClusterId: fixtureClusterID, MemberId: 9, RaftTerm: fixtureRaftTerm},
			"which the listing does not hold"),
	)

	It("refuses a listing that names one raft member twice", func() {
		d := probeFixture()
		d.members = append(d.members, &etcdserverpb.Member{ID: 2, Name: probeName(4), ClientURLs: []string{probeEp(4)}})
		_, err := maintenanceVotersOf(ctx, d)
		Expect(errors.Is(err, errMaintenanceIdentity)).To(BeTrue())
		Expect(err.Error()).To(ContainSubstring("twice"))
	})

	It("refuses a listing that names one member name twice", func() {
		d := probeFixture()
		d.members = append(d.members, &etcdserverpb.Member{ID: 4, Name: probeName(2), ClientURLs: []string{probeEp(4)}})
		_, err := maintenanceVotersOf(ctx, d)
		Expect(errors.Is(err, errMaintenanceIdentity)).To(BeTrue())
		Expect(err.Error()).To(ContainSubstring("twice"))
	})

	It("refuses a listing that advertises one client URL for two members", func() {
		d := probeFixture()
		d.members[1].ClientURLs = []string{probeEp(2), probeEp(1)}
		_, err := maintenanceVotersOf(ctx, d)
		Expect(errors.Is(err, errMaintenanceIdentity)).To(BeTrue())
		Expect(err.Error()).To(ContainSubstring("advertises the client URL " + probeEp(1)))
	})

	It("refuses an answer that reports no raft term", func() {
		d := probeFixture()
		d.statuses[probeEp(2)].RaftTerm = 0
		_, err := maintenanceVotersOf(ctx, d)
		Expect(errors.Is(err, errMaintenanceIdentity)).To(BeTrue())
		Expect(err.Error()).To(ContainSubstring("reports no raft term"))
	})
})

var _ = Describe("maintenance recovery evidence (#15)", func() {
	ctx := context.Background()

	BeforeEach(func() {
		// The two-probe interval and the confirmation bound are real time;
		// shrink them so the specs stay fast. Neither masks a race: every
		// change between polls goes through onList.
		maintenanceConfirmInterval = 5 * time.Millisecond
		maintenanceConfirmTimeout = 50 * time.Millisecond
		DeferCleanup(func() {
			maintenanceConfirmInterval = time.Second
			maintenanceConfirmTimeout = 10 * time.Second
		})
	})

	recorded := fmt.Sprintf("%x", fixtureClusterID)

	It("releases an idle, healthy quorum's hold on two agreeing probes of the recorded cluster", func() {
		d := probeFixture()
		Expect(maintenanceRecoveryEvidence(ctx, d, heldRecord(recorded))).To(Succeed())
		Expect(d.lists).To(Equal(2), "two fresh probes, never one")
	})

	It("releases an active quorum's hold once the voter applied the leader's earlier commit", func() {
		d := probeFixture()
		d.onList = func(n int) {
			if n == 2 { // the quorum committed more between the polls
				for i := 1; i <= 3; i++ {
					d.statuses[probeEp(i)].RaftIndex = 150
					d.statuses[probeEp(i)].RaftAppliedIndex = 150
				}
				d.statuses[probeEp(1)].RaftAppliedIndex = 125
			}
		}
		Expect(maintenanceRecoveryEvidence(ctx, d, heldRecord(recorded))).To(Succeed())
	})

	It("holds an active quorum while the voter's apply loop trails the leader's earlier commit", func() {
		d := probeFixture()
		d.onList = func(n int) {
			if n == 2 {
				for i := 1; i <= 3; i++ {
					d.statuses[probeEp(i)].RaftIndex = 150
				}
				d.statuses[probeEp(1)].RaftAppliedIndex = 110
			}
		}
		err := maintenanceRecoveryEvidence(ctx, d, heldRecord(recorded))
		Expect(err).To(MatchError(ContainSubstring("applied index 110, behind the 120")))
	})

	It("holds when the cluster identity changes between the two probes", func() {
		d := probeFixture()
		d.onList = func(n int) {
			if n == 2 { // a different, internally consistent cluster answers the second poll
				d.listHeader = &etcdserverpb.ResponseHeader{ClusterId: 0xfeed, MemberId: 3, RaftTerm: fixtureRaftTerm}
				for i := 1; i <= 3; i++ {
					d.statuses[probeEp(i)].Header.ClusterId = 0xfeed
				}
			}
		}
		err := maintenanceRecoveryEvidence(ctx, d, heldRecord(recorded))
		Expect(errors.Is(err, errMaintenanceIdentity)).To(BeTrue())
		Expect(err.Error()).To(ContainSubstring("cluster identity changed"))
	})

	It("holds across a leader restart that bumped the term, and releases on the next settled pair", func() {
		// The leader's process restarted and won again: same leader, a
		// higher term. The pair spans the change, so it is not evidence; the
		// next attempt observes a settled term and releases.
		d := probeFixture()
		d.onList = func(n int) {
			if n == 2 {
				for i := 1; i <= 3; i++ {
					d.statuses[probeEp(i)].RaftTerm = fixtureRaftTerm + 1
				}
			}
		}
		err := maintenanceRecoveryEvidence(ctx, d, heldRecord(recorded))
		Expect(err).To(MatchError(ContainSubstring(fmt.Sprintf("raft term moved from %d to %d", fixtureRaftTerm, fixtureRaftTerm+1))))
		d.onList = nil
		Expect(maintenanceRecoveryEvidence(ctx, d, heldRecord(recorded))).To(Succeed())
	})

	It("holds when the leadership moves between the two probes", func() {
		d := probeFixture()
		d.onList = func(n int) {
			if n == 2 {
				for i := 1; i <= 3; i++ {
					d.statuses[probeEp(i)].Leader = 2
					d.statuses[probeEp(i)].RaftTerm = fixtureRaftTerm + 1
				}
			}
		}
		err := maintenanceRecoveryEvidence(ctx, d, heldRecord(recorded))
		Expect(err).To(MatchError(ContainSubstring("leader moved from 3 to 2")))
	})

	It("holds when the voting roster changes between the two probes", func() {
		d := probeFixture()
		d.onList = func(n int) {
			if n == 2 { // voter 2 was replaced by a new raft member under the same name and URL
				d.members[1] = &etcdserverpb.Member{ID: 4, Name: probeName(2), ClientURLs: []string{probeEp(2)}}
				d.statuses[probeEp(2)].Header.MemberId = 4
			}
		}
		err := maintenanceRecoveryEvidence(ctx, d, heldRecord(recorded))
		Expect(errors.Is(err, errMaintenanceIdentity)).To(BeTrue())
		Expect(err.Error()).To(ContainSubstring("voting roster changed"))
	})

	It("holds when the answering quorum is not the cluster the record names", func() {
		// Every answer is consistent and the raft member ID matches, but the
		// recorded cluster is another one: a raft ID alone is never a global
		// identity, and nothing is credited to the held voter.
		d := probeFixture()
		err := maintenanceRecoveryEvidence(ctx, d, heldRecord("deadbeef"))
		Expect(errors.Is(err, errMaintenanceIdentity)).To(BeTrue())
		Expect(err.Error()).To(ContainSubstring("not the cluster deadbeef"))
	})

	It("holds when the held raft member ID is listed under another name", func() {
		d := probeFixture()
		rec := heldRecord(recorded)
		rec.Name = probeForeignName
		err := maintenanceRecoveryEvidence(ctx, d, rec)
		Expect(errors.Is(err, errMaintenanceIdentity)).To(BeTrue())
		Expect(err.Error()).To(ContainSubstring("not the held voter " + probeForeignName))
	})

	It("never releases on the affected voter's absence, however many listings omit it", func() {
		// The previous criterion released the hold once two listings omitted
		// the voter. Absence is not proof that the defragment ended: the
		// hold stands until the voter itself is positively confirmed.
		d := probeFixture()
		d.members = d.members[1:]
		delete(d.statuses, probeEp(1))
		for range 3 {
			err := maintenanceRecoveryEvidence(ctx, d, heldRecord(recorded))
			Expect(err).To(MatchError(ContainSubstring("its absence is not evidence that the defragment ended")))
		}
	})

	It("holds while a restarted affected voter replays, then releases once it caught up", func() {
		d := probeFixture()
		d.onList = func(n int) {
			if n == 2 { // the voter's process restarted and is replaying its log
				d.statuses[probeEp(1)].RaftAppliedIndex = 30
			}
		}
		err := maintenanceRecoveryEvidence(ctx, d, heldRecord(recorded))
		Expect(err).To(MatchError(ContainSubstring("applied index 30, behind the 120")))
		d.onList = nil
		d.statuses[probeEp(1)].RaftAppliedIndex = 120
		Expect(maintenanceRecoveryEvidence(ctx, d, heldRecord(recorded))).To(Succeed())
	})

	It("releases a record without a cluster identity on the same evidence, and says so as a Warning", func() {
		d := probeFixture()
		legacy := heldRecord("")
		Expect(maintenanceRecoveryEvidence(ctx, d, legacy)).To(Succeed())
		Expect(legacy.ClusterID).To(BeEmpty(), "no identity is filled in after the fact")

		events := record.NewFakeRecorder(2)
		r := &EtcdClusterReconciler{Recorder: events}
		r.recordRecoveryReleased(&etcdclusterv1alpha1.EtcdCluster{}, legacy)
		Expect(<-events.Events).To(SatisfyAll(
			HavePrefix("Warning "+reasonMaintenanceRecovered),
			ContainSubstring("bound to the voter's raft member ID and name only")))
		r.recordRecoveryReleased(&etcdclusterv1alpha1.EtcdCluster{}, heldRecord(recorded))
		Expect(<-events.Events).To(SatisfyAll(
			HavePrefix("Normal "+reasonMaintenanceRecovered),
			ContainSubstring("the recorded cluster "+recorded)))
	})

	// A record the API server would never admit can exist only in memory
	// (#15). It is Held — every reader holds on it — but never Complete, so
	// no evidence is ever judged against it and it is never cleared, even
	// on a perfectly healthy quorum.
	DescribeTable("fails closed on an incomplete hold: refused before any probe, never cleared",
		func(mutate func(*etcdclusterv1alpha1.MaintenanceRecovery)) {
			rec := heldRecord(recorded)
			mutate(&rec)
			Expect(rec.Held()).To(BeTrue(), "a partial record still holds")
			Expect(rec.Complete()).To(BeFalse())

			d := probeFixture()
			err := maintenanceRecoveryEvidence(ctx, d, rec)
			Expect(errors.Is(err, errMaintenanceRecoveryIncomplete)).To(BeTrue())
			Expect(d.calls).To(BeEmpty(), "no probe is bound to a lineage the record does not carry")

			cleared, err := (&EtcdClusterReconciler{}).clearMaintenanceRecovery(ctx, &etcdclusterv1alpha1.EtcdCluster{}, rec)
			Expect(err).To(HaveOccurred())
			Expect(cleared).To(BeFalse(), "an incomplete hold is never released")
		},
		Entry("only a member ID", func(r *etcdclusterv1alpha1.MaintenanceRecovery) {
			*r = etcdclusterv1alpha1.MaintenanceRecovery{MemberID: r.MemberID}
		}),
		Entry("only a cluster identity", func(r *etcdclusterv1alpha1.MaintenanceRecovery) {
			*r = etcdclusterv1alpha1.MaintenanceRecovery{ClusterID: r.ClusterID}
		}),
		Entry("everything but the member ID", func(r *etcdclusterv1alpha1.MaintenanceRecovery) { r.MemberID = "" }),
		Entry("everything but the name", func(r *etcdclusterv1alpha1.MaintenanceRecovery) { r.Name = "" }),
		Entry("everything but the endpoint", func(r *etcdclusterv1alpha1.MaintenanceRecovery) { r.Endpoint = "" }),
		Entry("everything but the dispatch instant", func(r *etcdclusterv1alpha1.MaintenanceRecovery) { r.StartedAt = nil }),
		Entry("everything but the deadline", func(r *etcdclusterv1alpha1.MaintenanceRecovery) { r.Deadline = nil }),
	)

	It("treats only the zero record as no hold, and a complete one with or without a cluster identity as complete", func() {
		Expect(etcdclusterv1alpha1.MaintenanceRecovery{}.Held()).To(BeFalse())
		Expect(heldRecord(recorded).Held()).To(BeTrue())
		Expect(heldRecord(recorded).Complete()).To(BeTrue())
		Expect(heldRecord("").Complete()).To(BeTrue(), "the cluster identity is optional")
	})

	Context("post-action confirmation", func() {
		voter := maintenanceVoter{ID: 1, Name: probeName(1), Endpoint: probeEp(1)}

		It("confirms the defragmented voter in the dispatch's cluster", func() {
			d := probeFixture()
			size, ok := (&EtcdClusterReconciler{}).maintenanceConfirmAll(ctx, d, voter, fixtureClusterID)
			Expect(ok).To(BeTrue())
			Expect(size).To(Equal(int64(200 << 20)))
		})

		It("confirms nothing when another cluster answers", func() {
			d := probeFixture()
			d.listHeader = &etcdserverpb.ResponseHeader{ClusterId: 0xfeed, MemberId: 3, RaftTerm: fixtureRaftTerm}
			for i := 1; i <= 3; i++ {
				d.statuses[probeEp(i)].Header.ClusterId = 0xfeed
			}
			_, ok := (&EtcdClusterReconciler{}).maintenanceConfirmAll(ctx, d, voter, fixtureClusterID)
			Expect(ok).To(BeFalse())
		})

		It("confirms nothing when the raft member ID answers under another name", func() {
			d := probeFixture()
			d.members[0].Name = probeForeignName
			_, ok := (&EtcdClusterReconciler{}).maintenanceConfirmAll(ctx, d, voter, fixtureClusterID)
			Expect(ok).To(BeFalse())
		})
	})
})
