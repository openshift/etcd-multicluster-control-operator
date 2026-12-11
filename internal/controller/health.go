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
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"time"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
)

// healthSnapshot is the quorum state as probed with the client
// certificate (clientv3, pinned to the 3.5 line — it speaks to both 3.5
// and 3.6 servers during mixed-version windows).
type healthSnapshot struct {
	Healthy     bool
	HasLeader   bool
	MemberCount int
	Learners    int
	Unstarted   int
	Versions    map[string]string // endpoint -> server version
	Errors      map[string]string // endpoint -> probe error
}

// etcdCallCtx bounds a single etcd RPC: membership changes can leave
// endpoints dead mid-flight, and clientv3 calls carry no deadline of
// their own — an unbounded call would wedge the reconcile worker.
func etcdCallCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, 5*time.Second)
}

// quorumClient builds a clientv3 connection to the quorum using the
// consumer client certificate, pinned to this pass's endpoints
// (passEndpoints). The persisted status.endpoints are output only — for
// consumers and the VIP watch: a pass that has re-resolved its
// placements never dials the previous pass's view of them, which an
// in-place roll (every NodePort moved) or a failed gate (status not
// persisted) leaves naming dead ports.
func (r *EtcdClusterReconciler) quorumClient(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement) (*clientv3.Client, error) {
	return r.quorumClientFor(ctx, q, passEndpoints(placements))
}

// passEndpoints is the one definition of "the endpoints of this pass":
// the client endpoint of every settled member — adopted, published, and
// neither retiring nor an in-flight successor — read from the Member
// objects this pass resolved. An unadopted member has no endpoint yet
// (memberEndpoint would render https://:0), a retiree's is going away,
// an in-flight successor may still be a learner, which refuses the
// linearizable reads the callers make, and an unreachable member's plane
// (Defect A) will not answer one either — the member is still probed
// through the raft member list's own client URLs for the survivor
// telemetry of #21.
func passEndpoints(placements []memberPlacement) []string {
	settled := make([]memberPlacement, 0, len(placements))
	for _, p := range placements {
		if p.Unreachable {
			continue
		}
		settled = append(settled, p)
	}
	return placementEndpoints(settledPlacements(settled))
}

// placementEndpoints is the client endpoint of every non-retiring
// placement that is adopted and has published its client NodePort, read
// from the Member objects this pass resolved (G12: placements carry each
// Member's live status ports every pass). An in-flight successor is in the
// set: the replacement engine and the drift roll probe through it exactly
// as they did when each read the Member objects again. The update engine
// builds its probes from it, so no roll ever dials the previous pass's
// view of the members.
func placementEndpoints(placements []memberPlacement) []string {
	eps := make([]string, 0, len(placements))
	for _, p := range placements {
		if !p.adopted() || p.ClientNodePort == 0 || p.Retiring {
			continue
		}
		eps = append(eps, memberEndpoint(p))
	}
	return eps
}

// quorumClientFor builds a clientv3 connection pinned to the given
// endpoints — callers with fresh placement data pass those; stale
// status endpoints can include members that no longer exist.
func (r *EtcdClusterReconciler) quorumClientFor(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	endpoints []string) (*clientv3.Client, error) {

	secret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: q.Namespace, Name: clientSecretName(q.Name)}, secret); err != nil {
		return nil, fmt.Errorf("reading client secret: %w", err)
	}
	cert, err := tls.X509KeyPair(secret.Data["tls.crt"], secret.Data["tls.key"])
	if err != nil {
		return nil, fmt.Errorf("loading client keypair: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(secret.Data["ca.crt"]) {
		return nil, fmt.Errorf("parsing client CA bundle")
	}
	if len(endpoints) == 0 {
		return nil, fmt.Errorf("no member endpoints")
	}
	return clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 5 * time.Second,
		TLS: &tls.Config{
			Certificates: []tls.Certificate{cert},
			RootCAs:      pool,
			MinVersion:   tls.VersionTLS12,
		},
	})
}

// probeHealth connects to every member endpoint with the quorum client
// certificate and reports membership + per-endpoint health. Healthy means:
// exactly the expected voters, no learners, no unstarted members, every
// endpoint answering, and a leader present.
func (r *EtcdClusterReconciler) probeHealth(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	expectedMembers int, endpoints []string) (*healthSnapshot, error) {

	cli, err := r.quorumClientFor(ctx, q, endpoints)
	if err != nil {
		return nil, err
	}
	defer func() { _ = cli.Close() }()
	return snapshotOf(ctx, cli, expectedMembers, endpoints)
}

// snapshotOf gathers the quorum snapshot through an explicit probe:
// membership plus every endpoint's status and server version. Split from
// probeHealth so the update engine can probe through its own client (and
// tests through a fake).
func snapshotOf(ctx context.Context, cli quorumProbe, expectedMembers int, endpoints []string) (*healthSnapshot, error) {
	snap := &healthSnapshot{Versions: map[string]string{}, Errors: map[string]string{}}

	cctx, cancel := etcdCallCtx(ctx)
	ml, err := cli.MemberList(cctx)
	cancel()
	if err != nil {
		return nil, fmt.Errorf("listing members: %w", err)
	}
	snap.MemberCount = len(ml.Members)
	for _, m := range ml.Members {
		if m.IsLearner {
			snap.Learners++
		}
		if m.Name == "" {
			snap.Unstarted++
		}
	}

	for _, ep := range endpoints {
		cctx, cancel := etcdCallCtx(ctx)
		st, err := cli.Status(cctx, ep)
		cancel()
		if err != nil {
			snap.Errors[ep] = err.Error()
			continue
		}
		snap.Versions[ep] = st.Version
		if st.Leader != 0 {
			snap.HasLeader = true
		}
	}

	snap.Healthy = snap.MemberCount == expectedMembers &&
		snap.Learners == 0 && snap.Unstarted == 0 &&
		len(snap.Errors) == 0 && snap.HasLeader
	return snap, nil
}

// healthOf returns the health string for the member whose client endpoint
// matches, for status reporting.
func (s *healthSnapshot) healthFor(endpoint string) string {
	if _, ok := s.Errors[endpoint]; ok {
		return "Unhealthy"
	}
	if _, ok := s.Versions[endpoint]; ok {
		return "Healthy"
	}
	return "Unknown"
}

// versionOfMember returns the server version the snapshot observed for a
// raft member, across its advertised client URLs ("" when none answered).
func (s *healthSnapshot) versionOfMember(m *etcdserverpb.Member) string {
	for _, ep := range m.ClientURLs {
		if v, ok := s.Versions[ep]; ok {
			return v
		}
	}
	return ""
}

// memberListEndpoints renders the client URLs etcd itself advertises for
// its members — fresh truth, unlike status endpoints, which a replaced
// member's recreated Service may have already moved (ADR-0030).
func memberListEndpoints(ml *clientv3.MemberListResponse) []string {
	seen := map[string]bool{}
	eps := make([]string, 0, len(ml.Members))
	for _, m := range ml.Members {
		for _, u := range m.ClientURLs {
			if seen[u] {
				continue
			}
			seen[u] = true
			eps = append(eps, u)
		}
	}
	return eps
}
