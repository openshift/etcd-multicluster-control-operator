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
	"slices"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awsnlb"
	"github.com/openshift/etcd-multicluster-control-operator/internal/endpointalloc"
	"github.com/openshift/etcd-multicluster-control-operator/internal/tuning"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

const (
	// finalizerName gates teardown of projected resources on the data
	// planes (ADR-0017: never silently force).
	finalizerName = "etcd-multicluster.managed.openshift.io/cleanup"

	conditionMembersReady  = "MembersReady"
	conditionPKIReady      = "PKIReady"
	conditionQuorumHealthy = "QuorumHealthy"
	conditionScaling       = "Scaling"
	conditionUpdating      = "Updating"
	// conditionDriftRolling reports the coordinated drift roll (#48,
	// ADR-0042 M9): True/DriftRolling while it sequences (or waits out a
	// member's return), False with the reason it holds or completes. The
	// member operator reports the drift itself (PodTemplateStale on the
	// Member); this condition reports the response.
	conditionDriftRolling = "DriftRolling"
	// conditionImageVerified reports the canary's verdict on spec.image
	// (#44, ADR-0042): True/Verified once the measured etcd version
	// parses and clears the observed floor, Unknown while a canary runs,
	// False with the refusing reason. No restart or replacement starts
	// unless it is True.
	conditionImageVerified = "ImageVerified"

	// reasonQuorumEvidenceIncomplete is the Unknown reason of QuorumLost
	// and QuorumHealthy while a drift restart is pending on a record that
	// never measured its voting roster and the membership does not answer
	// for the expected cluster (#68): no majority can be counted, so
	// neither loss nor health is stated.
	reasonQuorumEvidenceIncomplete  = "QuorumEvidenceIncomplete"
	quorumEvidenceIncompleteMessage = "A drift restart is pending on a record without a measured voting roster, " +
		"and the membership does not answer for the expected cluster: neither quorum loss nor health can be " +
		"judged until fresh evidence from the cluster arrives"

	requeuePKI    = 5 * time.Second
	requeueSteady = 30 * time.Second
	// requeueInPlaceRecovery is the poll while an interrupted in-place
	// step's predecessor finishes terminating (#56).
	requeueInPlaceRecovery = 2 * time.Second

	// DefaultMaxConcurrentReconciles is the default of
	// --max-concurrent-reconciles: EtcdClusters reconciled at once (#36).
	DefaultMaxConcurrentReconciles = 8

	// DefaultAutoReplaceHostPathDebounce and DefaultAutoReplacePVCDebounce
	// are the defaults of --auto-replace-hostpath-debounce and
	// --auto-replace-pvc-debounce (#24, OD-1): how long a single failed
	// member must stay failed before the automatic replacement may act —
	// short for a hostPath member whose node is gone (nothing to wait
	// for), long for PVC-backed storage that a rescheduled pod reattaches.
	DefaultAutoReplaceHostPathDebounce = 60 * time.Second
	DefaultAutoReplacePVCDebounce      = 5 * time.Minute
)

// EtcdClusterReconciler reconciles an EtcdCluster object on the management
// cluster: PKI (ADR-0015), projection of Members onto data planes
// (ADR-0014), health aggregation, and controlled updates (ADR-0017).
type EtcdClusterReconciler struct {
	client.Client
	// APIReader bypasses the informer cache for freshest-truth reads —
	// the membership generation guard must not compare a stale snapshot
	// against an equally stale cache (ADR-0019).
	APIReader client.Reader
	// bases holds each in-flight pass's last-seen server status, the base
	// persistStatus merges a conflicted write against.
	bases     statusBases
	Scheme    *runtime.Scheme
	Recorder  record.EventRecorder
	dataplane *dataplaneCache

	// measurements is the digest-keyed etcd-version cache behind the
	// canary (#44, ADR-0042 §6.7 part 3): measurement is a pure function
	// of the image digest, so one entry serves every quorum. In-memory
	// and rebuilt on operator restart by measuring again. Nil-safe: an
	// unset cache reports not-found and the pod-start stamp is the only
	// version source.
	measurements *measurementCache

	// flagChecks is the image-and-args-keyed acceptance cache behind the
	// tuning-flag preflight (#15 RC): acceptance is a pure function of the
	// image and the resolved etcd args, so one entry serves every quorum.
	// In-memory and rebuilt on operator restart by probing again. Nil-
	// safe: an unset cache reports not-found and the probe runs per pass.
	flagChecks *flagCache

	// drift is the in-memory state of the coordinated drift rolls (#48,
	// ADR-0042 §6.7 part 2): the per-quorum restart each is waiting on
	// and the per-member still-stale backoff. Nil-safe: an unset tracker
	// disables both, leaving the one-restart-per-pass discipline.
	drift *driftTracker

	// placementMu serialises placement selection across the reconciler's
	// workers (#53, ADR-0048): one quorum's target is computed from
	// freshly re-read fleet state and persisted before the next
	// selection runs, so a burst of concurrent creations spreads across
	// planes and zones instead of every worker reading the same load.
	// Held only while a selection actually runs — a settled quorum never
	// takes it.
	placementMu sync.Mutex

	// membershipBackoff paces the membership mutations an unhealthy
	// cluster refuses (#31, ADR-0052): per-quorum exponential retry with
	// Scaling held True/AwaitingHealthyQuorum, so a downed member costs
	// one bounded attempt per window instead of a tight loop of
	// "etcdserver: unhealthy cluster" errors. Zero value works.
	membershipBackoff membershipBackoff

	// failures is the in-memory state of the automatic failure response
	// (#24, ADR-0052): when each currently-failing member was first seen
	// failing, the debounce measure of OD-1. Nil-safe: a nil tracker
	// holds every response in its debounce, never acting.
	failures *failureTracker

	// AutoReplaceMode is the operator's --auto-replace-mode (#24, OD-1):
	// the fleet default resolved per quorum as spec.autoreplace's fallback.
	// Empty keeps Enabled.
	AutoReplaceMode string

	// AutoReplaceHostPathDebounce is the operator's
	// --auto-replace-hostpath-debounce (#24, OD-1): how long a hostPath
	// member must stay failed before a same-plane replacement may act.
	// Zero keeps the default.
	AutoReplaceHostPathDebounce time.Duration

	// AutoReplacePVCDebounce is the operator's
	// --auto-replace-pvc-debounce (#24, OD-1): how long a PVC-backed
	// member must stay failed (re-advertise and volume reattach included)
	// before an escalation may act. Zero keeps the default.
	AutoReplacePVCDebounce time.Duration

	// AWSRegion is the operator's --aws-region: the fallback region for
	// Dataplanes whose spec.sts.region is empty (#18, ADR-0035).
	AWSRegion string

	// ClusterID is the management cluster's identity for Member.spec.owner
	// (#53, ADR-0048): the kube-system Namespace metadata.uid, resolved
	// once at startup. Empty when a direct-reconciler test builds the
	// reconciler without one; clusterID then resolves it lazily through
	// the uncached reader on first use.
	ClusterID string

	// clusterIDMu guards ClusterID's lazy resolution across the
	// reconciler's concurrent workers.
	clusterIDMu sync.Mutex

	// AWSSTSRoleARN is the operator's --aws-sts-role-arn: the role assumed
	// for sts-auth Dataplanes that set no per-plane spec.sts.roleARN
	// override (#18, ADR-0035).
	AWSSTSRoleARN string

	// AWSNLB configures the operator-owned NLB pool. Nil (or incomplete)
	// means the aws-nlb endpoint provider is unavailable: quorums that
	// select it report EndpointReady=False/ProviderNotConfigured and
	// crash nothing (ADR-0031).
	AWSNLB *awsnlb.Config
	// NLBClient is the AWS ELB API used by the aws-nlb provider. Nil when
	// AWSNLB is unset; tests inject a fake.
	NLBClient awsnlb.Client

	// MaxConcurrentReconciles is the operator's --max-concurrent-reconciles:
	// how many EtcdClusters reconcile at once (#36). controller-runtime never
	// reconciles one key on two workers, so the state shared BETWEEN quorums is
	// what concurrency exposes: dataplane (dataplaneCache.mu), measurements
	// (measurementCache.mu), drift (driftTracker.mu), the aws-nlb pool
	// (nlbPool.mu and slotMu) and the Recorder (thread-safe). Zero keeps
	// controller-runtime's default of one worker.
	MaxConcurrentReconciles int

	// PlaneLimits is the operator's --dataplane-qps/--dataplane-burst: the
	// client-side rate limit of every data-plane client. Zero keeps the
	// client-go defaults.
	PlaneLimits PlaneLimits

	// PortRange is the operator's --endpoint-port-range: every quorum's
	// client port is assigned from it, for both providers (#36). Zero uses
	// the default range.
	PortRange endpointalloc.PortRange
	// MaxNLBPool is the operator's --aws-nlb-max-pool: the most NLBs the
	// aws-nlb pool may grow to. Zero uses the default.
	MaxNLBPool int
	// nlb is the aws-nlb pool snapshot and per-quorum slot cache, created on
	// first use; its pool lock serialises slot assignment across concurrent
	// reconciles.
	nlb     *nlbPool
	nlbOnce sync.Once

	// updateGateTimeout and updateGateInterval bound one member's health
	// gate during a controlled update; the timeout is also how long an
	// in-place successor has to gate before it is rolled back (ADR-0044
	// D4). Zero uses the package defaults; tests shrink them so a failing
	// gate returns quickly, or stretch the timeout so a fresh successor is
	// never past its deadline.
	updateGateTimeout  time.Duration
	updateGateInterval time.Duration

	scaleGateTimeout   time.Duration
	scaleGateInterval  time.Duration
	patchDeleteTimeout time.Duration

	// updatePortTimeout bounds the in-place step's wait for a successor's
	// Service to publish its peer NodePort. Zero uses peerPortTimeout.
	updatePortTimeout time.Duration

	// buildQuorumProbe builds the update phase's etcd probe. Tests inject
	// a fake so the roll and its gate run without a live quorum; nil
	// builds the clientv3 client from the quorum's client Secret.
	buildQuorumProbe func(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error)

	// healthProbeFor builds the health phase's etcd probe for exactly the
	// endpoint set the pass computed (#68) — the observed settled
	// endpoints plus the last-known ones. Tests inject an endpoint-aware
	// fake through it so the quorum-loss verdicts run against a client
	// that can only reach what it was actually configured to dial; nil
	// keeps the production behavior (the injected test probe when one is
	// set, else the clientv3 client from the quorum's client Secret).
	healthProbeFor func(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
		endpoints []string) (quorumProbe, error)

	// buildMembershipProbe builds the membership engine's etcd probe
	// (ADR-0019): the same client buildQuorumProbe would make, pinned to
	// the pass's endpoints. Tests inject a fake so the engine's learner
	// flows and remove-first exceptions run without a live quorum.
	buildMembershipProbe func(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
		placements []memberPlacement) (quorumProbe, error)

	// buildPinnedProbe builds the drift restart's single-endpoint probe
	// (#68): a normal mTLS client of the quorum whose ONLY endpoint is the
	// returning member's own, so its default linearizable MemberList can
	// be served by that member alone and never silently switches to
	// another voter. No tenant key is read and no permission is expanded
	// beyond the quorum's client certificate. Tests inject a fake so the
	// return proof runs without a live quorum; nil builds the clientv3
	// client from the quorum's client Secret.
	buildPinnedProbe func(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
		endpoint string) (quorumProbe, error)

	// ensureSuccessorPKI issues a replacement successor's serving
	// certificate and reports whether it is ready to project. Tests
	// inject a stub so the replacement roll runs without cert-manager;
	// nil runs the PKI phase over the placements plus the successor's
	// shell.
	ensureSuccessorPKI func(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
		placements []memberPlacement, successor memberPlacement) (bool, error)

	// afterInPlaceDelete runs inside an in-place step once the predecessor
	// is gone and before its successor is created. Tests inject an error to
	// end the pass inside the #56 window; nil does nothing.
	afterInPlaceDelete func(ctx context.Context, member string) error

	// OperatorImage is the operator's own image reference (--operator-image,
	// defaulting to the OPERATOR_IMAGE environment variable): the image the
	// backup Jobs' upload container runs (#6, ADR-0055) — the operator's
	// own binary in its backup-upload subcommand mode, so no third-party
	// backup image enters the fleet. Empty falls back to discovering it
	// from the operator's own Pod through the Downward API; a quorum with
	// spec.backup reports BackupRecent=False while neither works.
	OperatorImage string

	// operatorImageMu guards operatorImageResolved, the image discovered
	// from the operator's own Pod: the reconciler's workers can reach the
	// discovery at the same time, and the Pod is read once per process.
	operatorImageMu       sync.Mutex
	operatorImageResolved string

	// resolveRestoreURL resolves the HTTPS download URL of a quorum's
	// restore snapshot (#6): https:// spec URLs pass through, s3:// URLs are
	// presigned on this cluster. Tests inject a fake; nil runs the
	// awsbackup presigner against spec.restore.s3's credentials.
	resolveRestoreURL func(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) (string, error)

	// BackupNow is the clock the backup phase reads (#6): nil is time.Now;
	// tests inject a deterministic one.
	BackupNow func() time.Time

	// MaintenanceNow is the clock the maintenance phase reads (#15): nil
	// is time.Now; tests inject a deterministic one.
	MaintenanceNow func() time.Time

	// afterMaintenanceClaim runs inside the dispatch path once the defrag
	// intent is claimed on the server and before the RPC's budget is
	// derived (#15 CY): the window the claim's conflict retries consume,
	// simulated in tests by advancing the injected clock. Nil does
	// nothing; it is a test seam, never an operator knob.
	afterMaintenanceClaim func(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster)

	// buildMaintenanceDriver builds the maintenance phase's endpoint
	// driver (#15): the same consumer client certificate the health probe
	// uses, pinned to this pass's settled member endpoints. Tests inject
	// a fake so the defrag cycle runs without a live quorum; nil builds
	// the clientv3 client from the quorum's client Secret.
	buildMaintenanceDriver func(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
		placements []memberPlacement) (maintenanceDriver, error)

	// backupBackoff paces a failed backup Job's retry (#6): per-quorum
	// hold, so a misconfigured bucket never spin-loops Jobs. Zero value
	// works.
	backupBackoff backupBackoff
}

// successorPKIEnsure resolves the successor-certificate hook: the
// injected one when set, else the PKI phase over the placements plus the
// successor's shell — the successor is not a placement entry until its
// Member exists, so the phase must be told about it to issue the
// certificate the projection then copies (#42, ND8).
func (r *EtcdClusterReconciler) successorPKIEnsure(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, successor memberPlacement) (bool, error) {

	if r.ensureSuccessorPKI != nil {
		return r.ensureSuccessorPKI(ctx, q, placements, successor)
	}
	all := append(append([]memberPlacement{}, placements...), successor)
	return r.ensurePKI(ctx, q, all)
}

// +kubebuilder:rbac:groups=etcd-multicluster.managed.openshift.io,resources=etcdclusters,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=etcd-multicluster.managed.openshift.io,resources=etcdclusters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=etcd-multicluster.managed.openshift.io,resources=etcdclusters/finalizers,verbs=update
// +kubebuilder:rbac:groups=etcd-multicluster.managed.openshift.io,resources=dataplanes,verbs=get;list;watch
// +kubebuilder:rbac:groups=cert-manager.io,resources=certificates;issuers,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=secrets,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups="",resources=namespaces,resourceNames=kube-system,verbs=get
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=core,resources=serviceaccounts,verbs=get;list;watch;create
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list

// Reconcile moves the fleet toward the desired quorum, phase-gated:
// validate → data-plane reachability → PKI → (projection → health →
// updates as the following milestones land).
func (r *EtcdClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx).WithValues("etcdcluster", req.NamespacedName)

	var quorum etcdclusterv1alpha1.EtcdCluster
	if err := r.readQuorum(ctx, req.NamespacedName, &quorum); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	defer r.bases.forget(&quorum)

	ctx = logf.IntoContext(ctx, log)
	switch decision := decideWorkflow(workflowFactsFor(&quorum, workflowBeforeResolution)); decision.state {
	case workflowDeleting:
		logWorkflowDecision(ctx, decision)
		return ctrl.Result{}, r.finalize(ctx, &quorum)
	case workflowPaused:
		logWorkflowDecision(ctx, decision)
		r.reconcilePause(ctx, &quorum)
		return ctrl.Result{}, nil
	}
	r.reconcilePause(ctx, &quorum)

	if proceed, res, err := r.gate(ctx, &quorum); !proceed {
		logBlockedWorkflow(ctx)
		return res, err
	}

	// Snapshot restore in progress (#6, ADR-0055): while the founding
	// member has not yet reported healthy with a leader, the restore is
	// visibly pending — the placement, membership and failure-response
	// paths below all converge on one member until it does.
	r.reportRestoreInProgress(ctx, &quorum)

	// Fleet identity (#54, ADR-0049): every fleet-global name this pass may
	// create — the per-quorum namespace on each plane, the AWS target group,
	// the listener tag value — derives from the quorum's identity. An
	// unreadable management-cluster identity would attribute those objects to
	// the wrong hub, so the pass stops before its first write; the identity is
	// published in status.fleet.id for the harness and for operators.
	if !r.fleetIdentityResolved(ctx) {
		logBlockedWorkflow(ctx)
		r.record(&quorum, "Warning", "FleetIdentityUnknown",
			"the management cluster's kube-system Namespace UID is unreadable; refusing to create fleet-global objects")
		return ctrl.Result{}, fmt.Errorf("cannot resolve the management cluster identity for quorum %s/%s: fleet-global names are derived from it (#54, ADR-0049)", quorum.Namespace, quorum.Name)
	}
	r.recordFleetIdentity(ctx, &quorum)

	// Tuning adoption (#15): establish the durable discriminator — Baseline
	// or Legacy — before anything is placed or projected, so every member
	// this pass creates carries the same decision and no later heuristic
	// can flip it.
	if err := r.adoptTuning(ctx, &quorum); err != nil {
		log.Error(err, "Failed to record the tuning adoption")
		return ctrl.Result{}, err
	}

	if proceed, res, err := r.beforeResolution(ctx, &quorum); !proceed {
		return res, err
	}

	targetGroupARN, proceed, res, err := r.reconcileEndpointTier(ctx, &quorum)
	if !proceed {
		logBlockedWorkflow(ctx)
		return res, err
	}

	// Placement (#42, ND3'): the control operator selects the planes and
	// publishes them in status.placement.target before anything acts on
	// them. A refusal with no target leaves nothing to converge on; with
	// one, the quorum keeps serving on the unreplaced planes while the
	// refusal is reported — never shrink a healthy quorum on a guess.
	target, _, err := r.selectPlacement(ctx, &quorum)
	if err != nil {
		r.record(&quorum, "Warning", "PlacementBlocked", err.Error())
		if len(target) == 0 {
			logBlockedWorkflow(ctx)
			setCondition(ctx, r, &quorum, conditionMembersReady, metav1.ConditionFalse, "PlacementBlocked", err.Error())
			return ctrl.Result{RequeueAfter: requeueSteady}, nil
		}
	}

	if err := r.rememberDataplanes(ctx, &quorum); err != nil {
		return ctrl.Result{}, err
	}

	// Resolve data-plane clients and each member's placement: its plane,
	// its member name, its zone under clusterZone, and the node and
	// address it has adopted so far — the union of what exists (current)
	// and what is being converged on (target). No node is selected here
	// (ADR-0036).
	placements, err := r.resolvePlacements(ctx, &quorum)
	if err != nil {
		logBlockedWorkflow(ctx)
		return r.placementFailed(ctx, &quorum, err), nil
	}
	if err := r.rememberMembers(ctx, &quorum, placements); err != nil {
		return ctrl.Result{}, err
	}

	// PKI: per-quorum CA + per-member serving certs (node IP, node name,
	// VIP and pod IP SANs — ADR-0041) +
	// consumer client cert, all issued by cert-manager on this cluster.
	ready, err := r.ensurePKI(ctx, &quorum, placements)
	if err != nil {
		logBlockedWorkflow(ctx)
		log.Error(err, "Failed to ensure PKI")
		setCondition(ctx, r, &quorum, conditionPKIReady, metav1.ConditionFalse, "PKIError", err.Error())
		return ctrl.Result{}, err
	}
	if !ready {
		logBlockedWorkflow(ctx)
		setCondition(ctx, r, &quorum, conditionPKIReady, metav1.ConditionFalse, "Issuing",
			"cert-manager has not finished issuing member and client certificates")
		return ctrl.Result{RequeueAfter: requeuePKI}, nil
	}
	setCondition(ctx, r, &quorum, conditionPKIReady, metav1.ConditionTrue, "Issued",
		"All member and client certificates are ready")

	// Re-advertise (ADR-0036): a member whose pod moved to another node IP is
	// re-adopted — certificate (above), peer URL, projected address — before
	// membership or projection act on stale addresses.
	if err := r.reconcileAddresses(ctx, &quorum, placements); err != nil {
		log.Error(err, "Re-advertise failed")
		return ctrl.Result{RequeueAfter: requeuePKI}, nil
	}

	// Repair joined members' bootstrap lists even while a drift restart
	// holds the rollback watchdog. A rollback ends the pass with its verdict.
	if err := r.reconcileInPlaceHook(ctx, &quorum, placements); err != nil {
		if errors.Is(err, errInPlaceDeleteWaiting) {
			return ctrl.Result{RequeueAfter: patchDeleteInterval}, nil
		}
		log.Error(err, "In-place roll recovery stopped the pass")
		return ctrl.Result{}, err
	}

	facts := workflowFactsFor(&quorum, workflowBeforeMembership)
	if decision := decideWorkflow(facts); decision.op == workflowOpDriftResolve {
		logWorkflowDecision(ctx, decision)
		if err := r.resolvePendingDriftRestart(ctx, &quorum, true); err != nil {
			return ctrl.Result{}, err
		}
	}
	facts = workflowFactsFor(&quorum, workflowBeforeMembership)
	facts.driftChecked = true
	membership := decideWorkflow(facts)
	membershipChanged := false
	if membership.op == workflowOpMembership {
		handled, res, changed, err := r.reconcileMembershipPhase(ctx, &quorum, placements)
		if handled {
			return res, err
		}
		membershipChanged = changed
	}

	// Projection: per-quorum namespace, copied PKI, and the Member
	// CR on every data plane (ADR-0014). A new member is projected as a
	// shell and its pod scheduled; the founding set's addresses are adopted
	// and the bootstrap flags projected together once every pod has a node
	// and every Service its NodePorts (ADR-0030, ADR-0036); until then the
	// members wait.
	ready, err = r.projectMembers(ctx, &quorum, placements, targetGroupARN)
	if err != nil {
		logBlockedWorkflow(ctx)
		log.Error(err, "Failed to project members to data planes")
		setCondition(ctx, r, &quorum, conditionMembersReady, metav1.ConditionFalse, "ProjectionFailed", err.Error())
		return ctrl.Result{}, err
	}
	if !ready {
		setCondition(ctx, r, &quorum, conditionMembersReady, metav1.ConditionFalse, "AwaitingScheduling",
			"Waiting for every member pod to be scheduled and its Service to publish its NodePort, so its node address can be adopted")
	}

	health := healthPhase{status: *quorum.Status.DeepCopy(), bootstrapped: quorum.Status.AppliedImage != ""}
	if ready || health.bootstrapped {
		health = r.observeHealth(ctx, &quorum, placements)
	}
	return r.reconcilePostHealth(ctx, &quorum, placements, &health, !ready, facts.driftPending, membershipChanged)
}

// steadyPass runs at the cadence requested by backup or maintenance, then
// cleans up projections on retired planes once membership has settled.
func (r *EtcdClusterReconciler) steadyPass(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement) (ctrl.Result, error) {

	res, proceed, err := r.reconcileOperationalPhases(ctx, q, placements)
	if !proceed {
		return res, err
	}

	// Steady state: clean up projections left on retired planes. Removal
	// skips namespace deletion when a plane is unreachable; a plane that
	// returns (or a same-size replacement's retired plane) gets cleaned
	// here on a later reconcile (ADR-0021).
	r.cleanupRetiredPlanes(ctx, q)

	if res.RequeueAfter > 0 {
		return res, nil // the operational phase's own cadence wins
	}
	return ctrl.Result{RequeueAfter: requeueSteady}, nil
}

// reconcileOperationalPhases runs the pass's operational phases on a
// healthy steady quorum (#6, #15): the backup first, the hub-coordinated
// defrag maintenance second. The two coordinate in both directions — a
// backup Job in flight, including one the backup phase created moments
// ago in this same pass, holds the maintenance, and a maintenance
// defragment in flight holds a due backup — so a snapshot and a
// defragment never overlap on one quorum, and neither starves the other:
// every hold is bounded. proceed=false carries the requeue the caller
// returns unchanged.
func (r *EtcdClusterReconciler) reconcileOperationalPhases(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement) (ctrl.Result, bool, error) {

	if requeue, err := r.reconcileBackup(ctx, q); err != nil {
		return ctrl.Result{}, false, err
	} else if requeue > 0 {
		return ctrl.Result{RequeueAfter: requeue}, true, nil
	}
	if requeue, err := r.reconcileMaintenance(ctx, q, placements); err != nil {
		return ctrl.Result{}, false, err
	} else if requeue > 0 {
		return ctrl.Result{RequeueAfter: requeue}, true, nil
	}
	return ctrl.Result{}, true, nil
}

// reconcilePause implements the #21 recovery-pause gate: while the
// runbook's per-object annotation is set, the pass reports Paused=True.
// Once the annotation is gone, a carried-true condition flips back to
// False/Active. The workflow decision honors deletion before this report.
func (r *EtcdClusterReconciler) reconcilePause(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) {
	if q.Annotations[memberv1alpha1.AnnotationPaused] != "true" {
		if c := meta.FindStatusCondition(q.Status.Conditions, etcdclusterv1alpha1.ConditionPaused); c != nil && c.Status != metav1.ConditionFalse {
			setCondition(ctx, r, q, etcdclusterv1alpha1.ConditionPaused, metav1.ConditionFalse, "Active",
				"Reconciliation resumed: the pause annotation is no longer set")
		}
		return
	}
	if c := meta.FindStatusCondition(q.Status.Conditions, etcdclusterv1alpha1.ConditionPaused); c == nil || c.Status != metav1.ConditionTrue {
		r.record(q, "Normal", "ReconcilePaused", "Reconciliation paused via annotation for operator recovery")
	}
	setCondition(ctx, r, q, etcdclusterv1alpha1.ConditionPaused, metav1.ConditionTrue, "Paused",
		"Reconciliation paused via annotation for operator recovery; deletion is still honored, and removing the annotation resumes it")
}

// healthPhase is the outcome of the pass's observation, health-gate,
// quorum-loss-floor (#21) and failure-response (#24) phase: the status
// under construction and the probe's verdicts when the pass continues
// (handled=false), or the result to return when a gate ends it.
type healthPhase struct {
	status       etcdclusterv1alpha1.EtcdClusterStatus
	verdict      metav1.Condition
	snap         *healthSnapshot
	probeErr     error
	bootstrapped bool
	allReady     bool
}

// observeHealth reads Members and probes etcd to build the health snapshot
// and status. The workflow dispatch publishes them and acts on its decision.
func (r *EtcdClusterReconciler) observeHealth(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement) healthPhase {

	status := *q.Status.DeepCopy()
	status.ObservedGeneration = q.Generation
	status.ClientSecretName = clientSecretName(q.Name)
	status.MemberStatuses = nil
	status.Endpoints = nil
	status.Placement.Current = nil
	policy := q.Spec.FailureDomainPolicy()
	anchors := map[string]string{}
	observed, allReady := r.observeMembers(ctx, q, placements, policy, &status, anchors)

	// Placement: the observed member placement against spec.failureDomain.
	// A member being retired is excluded from the strict checks — the
	// replacement overlap is the mechanic working, not a violation.
	r.verifyPlacement(q, &status, policy, anchors, observed, placements)

	// The quorum-loss floor's precondition (#21): a cluster that has not
	// yet completed its first healthy pass (AppliedImage == "") is still
	// bootstrapping, never lost. Checking Member.Spec.BootstrapMembers is
	// too early: control projects the bootstrap list before etcd opens its
	// client listener, which would emit a false QuorumLost during creation.
	bootstrapped := q.Status.AppliedImage != ""

	if !allReady && !bootstrapped {
		return healthPhase{status: status}
	}

	// Health gate: probe every member with the quorum client certificate.
	// The endpoint set is this pass's observations plus the last-known
	// client endpoints of members whose planes could not be read (#21),
	// and the expected count carries a same-plane replacement's overlap
	// (#42). While a drift restart is pending (#68), the floor evaluates
	// disruption against the members the quorum actually has — the voting
	// roster recorded on the intent, every placement it still carries
	// (retiring members included), the previous and currently observed
	// addresses, and the live roster the linearizable list names — never
	// the smaller desired set a queued scale-down converges on. Those
	// endpoints configure the probe before its first listing, so the
	// still-serving voters of the not-yet-shrunk roster are found and are
	// not a loss, while a true majority loss is still reported.
	// The members the placement no longer carries — the retirees a queued
	// scale-down dropped from current, which a restarted controller cannot
	// see otherwise — are rediscovered from the remembered placement
	// history and probed too; their silence is no evidence either way.
	expected := expectedMemberCount(q, placements)
	endpoints := probeEndpointsFor(status.Endpoints, q.Status.MemberStatuses)
	var baseline *driftBaseline
	if driftRestartPending(q) {
		baseline = pendingDriftBaseline(q, placements)
		expected = baseline.count
		endpoints = appendUniqueEndpoints(endpoints, baseline.endpoints...)
		for _, ep := range r.rememberedMemberEndpoints(ctx, q, placements) {
			if !slices.Contains(endpoints, ep) {
				endpoints = append(endpoints, ep)
				baseline.optional[ep] = true
			}
		}
	}
	snap, err := r.probeHealth(ctx, q, expected, endpoints, baseline)
	health := healthPhase{status: status, snap: snap, probeErr: err, bootstrapped: bootstrapped, allReady: allReady}
	if err == nil {
		applySnapshotTelemetry(&health.status, snap)
		if bootstrapped {
			health.verdict = observedQuorumCondition(&health.status, snap, placements)
		}
	}
	return health
}

func workflowFactsFor(q *etcdclusterv1alpha1.EtcdCluster, stage workflowStage) workflowFacts {
	_, inPlacePending := q.Annotations[inPlaceIntentAnnotation]
	return workflowFacts{
		stage: stage, deleting: !q.DeletionTimestamp.IsZero(), paused: q.Annotations[memberv1alpha1.AnnotationPaused] == "true",
		maintenanceHeld: maintenanceDisruptionHeld(q), inPlacePending: inPlacePending, driftPending: driftRestartPending(q),
		restorePending: restorePending(q), bootstrapped: q.Status.AppliedImage != "",
	}
}

func maintenanceDisruptionHeld(q *etcdclusterv1alpha1.EtcdCluster) bool {
	return q.Status.Maintenance.Action.Configured() || q.Status.Maintenance.Recovery.Held()
}

// workflowDisruptionHeld checks the standing records, including an unreadable
// drift intent and a partial maintenance recovery record.
func workflowDisruptionHeld(q *etcdclusterv1alpha1.EtcdCluster) (held bool, reason string) {
	if maintenanceDisruptionHeld(q) {
		if q.Status.Maintenance.Action.Configured() {
			return true, reasonMaintenanceDefragmenting
		}
		return true, reasonMaintenanceHolding
	}
	_, pending, err := parseDriftIntent(q)
	switch {
	case err != nil:
		return true, reasonDriftIntentInvalid
	case pending:
		return true, reasonDriftRolling
	default:
		return false, ""
	}
}

func logBlockedWorkflow(ctx context.Context) {
	logWorkflowDecision(ctx, waitForWorkflow(workflowBlocked, 0))
}

func logWorkflowDecision(ctx context.Context, d workflowDecision) {
	logf.FromContext(ctx).V(1).Info("Selected the EtcdCluster workflow action",
		"workflowState", d.state, "workflowAction", d.action, "workflowOp", d.op)
}

func (r *EtcdClusterReconciler) reconcilePostHealth(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, health *healthPhase, awaitingScheduling, membershipHeld, membershipChanged bool) (ctrl.Result, error) {

	r.publishHealthObservation(ctx, q, health, awaitingScheduling)
	status, snap := &health.status, health.snap
	facts := workflowFactsFor(q, workflowAfterHealth)
	facts.awaitingScheduling, facts.membershipHeld, facts.membershipChanged = awaitingScheduling, membershipHeld, membershipChanged
	facts.bootstrapped, facts.allReady, facts.probed = health.bootstrapped, health.allReady, snap != nil
	facts.successorInFlight = successorInFlight(placements)
	facts.autoReplacementEligible = r.autoReplaceMode(q) == etcdclusterv1alpha1.AutoReplaceEnabled &&
		effectiveDesiredMembers(q) >= 3 && !autoReplacementHeld(q, placements)
	if snap != nil {
		facts.healthy, facts.quorumLost, facts.quorumUnknown, facts.rosterUnmeasured =
			snap.Healthy, snap.QuorumLost, snap.QuorumUnknown, snap.RosterUnmeasured
	}

	first := decideWorkflow(facts)
	if snap != nil && first.op != workflowOpAutoReplacement {
		r.evaluateAutoReplacement(ctx, q, placements, status, snap, false)
	}
	for {
		decision := decideWorkflow(facts)
		logWorkflowDecision(ctx, decision)
		switch decision.op {
		case workflowOpAutoReplacement:
			r.reconcileAutoReplacement(ctx, q, placements, status, snap)
		case workflowOpDriveSuccessor:
			if err := r.driveInFlightSuccessor(ctx, q, placements, status); err != nil {
				if requeue := r.reportReplacementWait(ctx, q, err); requeue > 0 {
					decision.requeue = requeue
				} else {
					logf.FromContext(ctx).Error(err, "Failed to drive the in-flight replacement")
				}
			}
			mirrorCondition(q, status, conditionUpdating)
		case workflowOpDriftResolve:
			// Projection may have made return proof available. A late proof
			// ends this pass because membership was skipped. A committed
			// delete can only be retried at the earlier gate.
			if err := r.resolvePendingDriftRestart(ctx, q, false); err != nil {
				return ctrl.Result{}, err
			}
			mirrorCondition(q, status, conditionDriftRolling)
		case workflowOpFinishRestore:
			if err := r.completeSnapshotRestore(ctx, q, placements); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: decision.requeue}, nil
		case workflowOpUpdate:
			res, err := r.reconcileUpdate(ctx, q, placements, status)
			if err != nil || res.RequeueAfter > 0 {
				return res, err
			}
			facts.updateChecked = true
			continue
		case workflowOpDrift:
			res, err := r.reconcileDrift(ctx, q, placements, status)
			if err != nil || res.RequeueAfter > 0 {
				return res, err
			}
			facts.driftRollChecked = true
			continue
		case workflowOpSteady:
			r.publishHealthy(ctx, q, status, snap)
			return r.steadyPass(ctx, q, placements)
		}

		return r.publishHealthWait(ctx, q, placements, health, decision.requeue)
	}
}

func (r *EtcdClusterReconciler) publishHealthObservation(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	health *healthPhase, awaitingScheduling bool) {

	if awaitingScheduling && !health.bootstrapped {
		return
	}
	if health.allReady {
		setCondition(ctx, r, q, conditionMembersReady, metav1.ConditionTrue, "MembersReady",
			"All projected members are running the desired image")
	} else {
		setCondition(ctx, r, q, conditionMembersReady, metav1.ConditionFalse, "MembersStarting",
			"Projected members are not all running the desired image yet")
	}
	mirrorCondition(q, &health.status, conditionMembersReady)
	if health.verdict.Type != "" {
		r.reportQuorumVerdict(ctx, q, &health.status, health.verdict)
	}
}

func (r *EtcdClusterReconciler) publishHealthWait(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, health *healthPhase, requeue time.Duration) (ctrl.Result, error) {

	status, snap := &health.status, health.snap
	switch {
	case health.probeErr != nil:
		logf.FromContext(ctx).Error(health.probeErr, "Failed to probe quorum health")
		q.Status = *status
		setCondition(ctx, r, q, conditionQuorumHealthy, metav1.ConditionFalse, "ProbeError", health.probeErr.Error())
	case snap == nil:
		// The projection or bootstrap gate has already published its verdict.
	case health.bootstrapped && snap.QuorumUnknown && snap.RosterUnmeasured:
		q.Status = *status
		setCondition(ctx, r, q, conditionQuorumHealthy, metav1.ConditionUnknown, reasonQuorumEvidenceIncomplete,
			quorumEvidenceIncompleteMessage)
	case health.bootstrapped && snap.QuorumLost:
		q.Status = *status
		setCondition(ctx, r, q, conditionQuorumHealthy, metav1.ConditionFalse, "QuorumLost", health.verdict.Message)
	case health.bootstrapped && snap.QuorumUnknown:
		q.Status = *status
		setCondition(ctx, r, q, conditionQuorumHealthy, metav1.ConditionUnknown, reasonQuorumUnknown, health.verdict.Message)
	case driftRestartPending(q):
		switch {
		case !health.allReady:
			r.reportDriftReturnWait(ctx, q, status)
		case !snap.Healthy:
			r.reportHeldDrift(ctx, q, placements, status)
			r.publishUnhealthy(ctx, q, status, snap)
			return ctrl.Result{RequeueAfter: requeue}, nil
		}
		r.publishDriftWait(ctx, q, status, snap, placements)
	case !snap.Healthy:
		if health.allReady {
			r.reportHeldDrift(ctx, q, placements, status)
		}
		r.publishUnhealthy(ctx, q, status, snap)
	case health.allReady:
		r.reportSettledDrift(ctx, q, placements, status)
		r.publishHealthy(ctx, q, status, snap)
	default:
		q.Status = *status
		if err := r.persistStatus(ctx, q); err != nil {
			logf.FromContext(ctx).Error(err, "Failed to update EtcdCluster status")
		}
	}

	return ctrl.Result{RequeueAfter: requeue}, nil
}

func (r *EtcdClusterReconciler) publishUnhealthy(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	status *etcdclusterv1alpha1.EtcdClusterStatus, snap *healthSnapshot) {

	q.Status = *status
	setCondition(ctx, r, q, conditionQuorumHealthy, metav1.ConditionFalse, "Unhealthy",
		fmt.Sprintf("memberCount=%d learners=%d unstarted=%d unhealthyEndpoints=%d leader=%v",
			snap.MemberCount, snap.Learners, snap.Unstarted, len(snap.Errors), snap.HasLeader))
}

func (r *EtcdClusterReconciler) reportDriftReturnWait(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	status *etcdclusterv1alpha1.EtcdClusterStatus) {

	intent, _, err := parseDriftIntent(q)
	current := meta.FindStatusCondition(q.Status.Conditions, conditionDriftRolling)
	switch {
	case err != nil:
		setCondition(ctx, r, q, conditionDriftRolling, metav1.ConditionTrue, reasonDriftIntentInvalid,
			"Waiting: the drift-restart intent cannot be read; a human must clear it before any disruption may run")
	case intent != nil && (current == nil || current.Status != metav1.ConditionTrue || current.Reason != reasonDriftTargetUnobservable):
		setCondition(ctx, r, q, conditionDriftRolling, metav1.ConditionTrue, reasonDriftRolling, fmt.Sprintf(
			"Waiting for member %s to return from its drift restart before the next", intent.Member))
	}
	mirrorCondition(q, status, conditionDriftRolling)
}

func (r *EtcdClusterReconciler) publishHealthy(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	status *etcdclusterv1alpha1.EtcdClusterStatus, snap *healthSnapshot) {

	q.Status = *status
	setCondition(ctx, r, q, conditionQuorumHealthy, metav1.ConditionTrue, "Healthy",
		fmt.Sprintf("Quorum of %d members healthy with leader", snap.MemberCount))
}

// autoReplaceMode resolves one quorum's effective auto-replace policy
// (#24, OD-1): spec.autoReplace wins, else the operator's
// --auto-replace-mode, else Enabled.
func (r *EtcdClusterReconciler) autoReplaceMode(q *etcdclusterv1alpha1.EtcdCluster) string {
	if q.Spec.AutoReplace != "" {
		return q.Spec.AutoReplace
	}
	if r.AutoReplaceMode != "" {
		return r.AutoReplaceMode
	}
	return etcdclusterv1alpha1.AutoReplaceEnabled
}

// hostPathDebounce resolves the effective hostPath failure debounce of
// #24 (--auto-replace-hostpath-debounce); zero keeps the default.
func (r *EtcdClusterReconciler) hostPathDebounce() time.Duration {
	if r.AutoReplaceHostPathDebounce > 0 {
		return r.AutoReplaceHostPathDebounce
	}
	return DefaultAutoReplaceHostPathDebounce
}

// pvcDebounce resolves the effective PVC failure debounce of #24
// (--auto-replace-pvc-debounce); zero keeps the default.
func (r *EtcdClusterReconciler) pvcDebounce() time.Duration {
	if r.AutoReplacePVCDebounce > 0 {
		return r.AutoReplacePVCDebounce
	}
	return DefaultAutoReplacePVCDebounce
}

// reconcileMembershipPhase aligns live membership with the target
// placement (ADR-0019): a joining member's pod must not start before its
// learner entry exists. An unreachable quorum (fresh bootstrap or outage)
// leaves the phase skipped — the health gate surfaces real outages.
//
// This phase runs BEFORE the pass's health probe, so its mutation verbs
// (learner registration, promotion, member removal, the retiree and
// dead-predecessor exceptions) are positively gated on the authoritative
// membership listing itself (#15 CY): the client asks for a LINEARIZABLE
// MemberList, which cannot succeed without a serving majority of this
// quorum, and that listing is the same roster the health snapshot
// attributes every per-endpoint answer through. A failed listing skips
// the phase — no membership change runs on a quorum whose voting majority
// cannot be proven. The documented exceptions hold by construction: a
// founding quorum has no raft to list (the founders bootstrap through
// projection, never through a membership verb), a restoring quorum's
// single founding member is its own majority (ADR-0052 D4), and a healthy
// learner promotion only ever runs behind a successful listing.
//
// The mutations an unhealthy cluster refuses are paced by the per-quorum
// exponential backoff of #31 (Defect C): before dialing, an outstanding
// wait is held as Scaling=True/AwaitingHealthyQuorum (written once per
// hold, never oscillated to False), and a refusal reschedules with the
// next ladder delay instead of erroring into the retry storm a failed
// membership write used to cause. Any other failure stands as
// Scaling=False/MembershipError and is returned for controller-runtime's
// rate-limited retry; the attempt is announced as Scaling=True/Scaling
// only when no outcome of the change already stands, and an identical
// error is never rewritten, so a repeated failure writes no status at all
// and Scaling never oscillates (announceMembershipAttempt, #15).
// handled=true carries the pass's result.
//
// The entry check answers whether membership may grow before the
// bootstrap is earned (growthAwaitsEarnedBootstrap, #15): a tuned quorum
// without an applied state holds every admission as
// Scaling=True/AwaitingEarnedBootstrap and returns handled=false, so the
// pass reaches the update phase that earns the state. The destination
// enforcement gate's refusal of an unapplied quorum is therefore never
// reached from this phase; it stays as a defense.
//
// A pending drift restart (#68) skips the whole phase — a shrink would
// remove the voter whose return the restart is still waiting to prove,
// and a grow would add a second disruption: the standing record gates
// every membership mutation, whatever the desired member count or the
// queued scale-down say. The restart was resolved earlier in the pass,
// so the next pass after the proof realigns the membership.
func (r *EtcdClusterReconciler) reconcileMembershipPhase(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement) (handled bool, result ctrl.Result, changed bool, err error) {

	if held, _ := workflowDisruptionHeld(q); held {
		return false, ctrl.Result{}, false, nil
	}
	active := activePlacements(placements)
	if scalingStabilization(q) != nil {
		changed, err := r.reconcileMembership(ctx, q, placements, active)
		return r.finishMembershipPhase(ctx, q, changed, err)
	}
	log := logf.FromContext(ctx)
	key := clusterKey(q)
	drift, err := r.membershipDrift(ctx, q, active)
	if err != nil {
		// The fall-through is safe for founders only (#15): the projection
		// phase below runs the destination gate itself for every member a
		// bootstrapped quorum does not hold yet, so a skipped membership
		// phase can no longer project a spare shell onto an unproven plane
		// and let its existence count as permission on the next pass.
		log.V(1).Info("Skipped the membership phase because the probe was unavailable", "error", err)
		return false, ctrl.Result{}, false, nil
	}
	// Growth waits for the earned bootstrap (#15): a tuned quorum whose
	// applied state is not recorded yet admits no voter. The hold is a
	// named condition written once, and the pass falls through to the
	// update phase — the one phase that can earn the state.
	if r.holdUnearnedGrowth(ctx, q, placements, drift) {
		return false, ctrl.Result{}, false, nil
	}
	if !drift.needsChange() {
		r.withdrawSettledScaling(ctx, q, placements, drift)
		return false, ctrl.Result{}, false, nil
	}
	logWorkflowDecision(ctx, decideWorkflow(workflowFactsFor(q, workflowBeforeMembership)))

	// Tuning admission (#15 RC): no new voter is admitted — a learner
	// registered, or one promoted — under a target the guards refuse: an
	// illegal quota reduction, a TLS lowering, or a priority class the
	// admitting plane does not carry. The refusal blocks the membership
	// phase the same way it blocks a roll, before anything is disturbed.
	target, err := effectiveTargetOf(q)
	if err != nil {
		msg := fmt.Sprintf("the tuning policy does not resolve: %v", err)
		r.record(q, "Warning", "InvalidSpec", msg)
		setCondition(ctx, r, q, conditionScaling, metav1.ConditionFalse, "InvalidSpec", msg)
		return true, ctrl.Result{RequeueAfter: requeueSteady}, false, nil
	}
	admitting := append([]memberPlacement{}, drift.toAdd...)
	for name := range drift.toPromote {
		if p := placementOfMember(placements, name); p != nil {
			admitting = append(admitting, *p)
		}
	}
	blocked, err := r.guardTuningAdmission(ctx, q, placements, target, admitting)
	if err != nil {
		return true, ctrl.Result{}, false, err
	}
	if blocked {
		return true, ctrl.Result{RequeueAfter: requeueSteady}, false, nil
	}
	if wait := r.membershipBackoff.remaining(key); wait > 0 {
		holdMembershipBackoff(ctx, r, q, wait)
		return true, ctrl.Result{RequeueAfter: wait}, false, nil
	}
	announceMembershipAttempt(ctx, r, q,
		fmt.Sprintf("aligning membership with the target placement: %d to add, %d to remove, %d learners to promote",
			len(drift.toAdd), len(drift.toRemove), len(drift.toPromote)))
	changed, err = r.reconcileMembership(ctx, q, placements, active)
	return r.finishMembershipPhase(ctx, q, changed, err)
}

func (r *EtcdClusterReconciler) finishMembershipPhase(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	changed bool, err error) (bool, ctrl.Result, bool, error) {

	key := clusterKey(q)
	if err != nil {
		if errors.Is(err, errScaleWaiting) {
			if errors.Is(err, errScaleStabilizing) {
				setWaitingCondition(ctx, r, q, conditionScaling, reasonScaleStabilizing, "",
					"Waiting for the quorum to stabilize after member removal")
			}
			_, interval := r.scaleGateCadence()
			return true, ctrl.Result{RequeueAfter: interval}, false, nil
		}
		if errors.Is(err, errAwaitingScheduling) {
			setCondition(ctx, r, q, conditionScaling, metav1.ConditionTrue, "AwaitingScheduling",
				"Waiting for a joining member's pod to be scheduled and its Service to publish its peer NodePort")
			return true, ctrl.Result{RequeueAfter: requeuePKI}, false, nil
		}
		if errors.Is(err, errDestinationProbing) {
			setCondition(ctx, r, q, conditionScaling, metav1.ConditionTrue, "AwaitingDestinationProbe",
				"Probing a destination Dataplane with a canary before a member is placed onto it; no learner is projected and no retiree removed until the plane proves it can run what the member would run")
			return true, ctrl.Result{RequeueAfter: requeuePKI}, false, nil
		}
		if errors.Is(err, errDestinationEnforcement) {
			setCondition(ctx, r, q, conditionScaling, metav1.ConditionTrue, "AwaitingDestinationEnforcement",
				"Waiting for a destination Dataplane to prove the joiner's scheduling constraint enforceable: the successor's Member must carry the architectures its evidence pinned and its rendered pod must hard-constrain them; no voter is removed and no learner is admitted until then")
			return true, ctrl.Result{RequeueAfter: requeuePKI}, false, nil
		}
		if errors.Is(err, errMembershipBackoff) {
			delay := r.membershipBackoff.recordFailure(key)
			setCondition(ctx, r, q, conditionScaling, metav1.ConditionTrue, reasonAwaitingHealthyQuorum,
				fmt.Sprintf("membership change refused by an unhealthy quorum (%v); retrying in %s", err, delay))
			return true, ctrl.Result{RequeueAfter: delay}, false, nil
		}
		logf.FromContext(ctx).Error(err, "Membership change failed")
		if scalingStabilization(q) != nil {
			// Keep the checkpoint across error backoff, so a failed
			// stabilization cannot authorize the next membership step.
			if !conditionStands(q, conditionScaling, metav1.ConditionTrue, reasonScaleStabilizing, err.Error()) {
				setCondition(ctx, r, q, conditionScaling, metav1.ConditionTrue, reasonScaleStabilizing, err.Error())
			}
			return true, ctrl.Result{}, false, err
		}
		// One standing outcome per error (#15): a repeated identical
		// failure writes nothing, so no resourceVersion bump re-enqueues
		// the watch and the returned error's rate-limited retry is the
		// only pacing — the same rule holdMembershipBackoff follows.
		if !conditionStands(q, conditionScaling, metav1.ConditionFalse, reasonMembershipError, err.Error()) {
			setCondition(ctx, r, q, conditionScaling, metav1.ConditionFalse, reasonMembershipError, err.Error())
		}
		return true, ctrl.Result{}, false, err
	}
	r.membershipBackoff.reset(key)
	if scalingStabilization(q) != nil {
		if changed {
			setCondition(ctx, r, q, conditionScaling, metav1.ConditionFalse, "Stabilized", "The quorum stabilized after member removal")
		}
		return true, ctrl.Result{RequeueAfter: requeuePKI}, false, nil
	}
	setCondition(ctx, r, q, conditionScaling, metav1.ConditionFalse, "Completed",
		"membership matches the target placement")
	return false, ctrl.Result{}, changed, nil
}

// reasonMembershipError is the Scaling=False reason of a membership change
// that failed with an unclassified error. It is False on purpose: the
// failed change is not in flight, so it holds neither an evacuation
// (notEvacuable) nor the automatic replacement (autoReplacementHeld).
const reasonMembershipError = "MembershipError"

// reasonAwaitingEarnedBootstrap is the Scaling=True reason of a tuned
// quorum whose membership would admit a voter before its bootstrap is
// earned (#15): no learner is registered or promoted until the serving
// voters prove the configuration they run and the update phase records
// the applied state.
const reasonAwaitingEarnedBootstrap = "AwaitingEarnedBootstrap"

// membershipScalingReasons are the Scaling=True reasons only the
// membership phase writes: the holds it leaves standing while a membership
// change is in flight.
var membershipScalingReasons = map[string]bool{
	"Scaling":                        true,
	"AwaitingScheduling":             true,
	reasonAwaitingLearner:            true,
	reasonScaleStabilizing:           true,
	"AwaitingDestinationProbe":       true,
	"AwaitingDestinationEnforcement": true,
	reasonAwaitingHealthyQuorum:      true,
	reasonAwaitingEarnedBootstrap:    true,
}

// growthAwaitsEarnedBootstrap is the one answer to "may this quorum's
// membership grow before its bootstrap is earned?" (#15): no, for a tuned
// quorum whose applied state (status.appliedImage) is not recorded yet.
// The joiner path — the destination enforcement gate, the joiner shell,
// the learner — acts only on an applied quorum, and the applied state is
// earned by the update phase, which a pass reaches only after the
// membership phase; growing first hands the membership phase a joiner it
// must refuse on every pass ahead of the one phase that could earn the
// state. effectiveDesiredMembers reads it to converge such a quorum on its
// founding set — so the health floor expects the founders it has, and the
// selector's size never asks for growth — and the membership phase's entry
// reads it to report the held growth; the selector's growth branch reads
// it as a defense for a quorum without a published target. A legacy
// quorum (no tuning target) is exempt:
// the destination gate passes its joiners untouched and its growth runs
// as it always has. Founders are never held (OD-5): founding is the
// projection phase's own path, and a replacement of a gapped plane is not
// growth. Durable evidence only: the applied image and the tuning
// adoption, never an observation that could flip.
func growthAwaitsEarnedBootstrap(q *etcdclusterv1alpha1.EtcdCluster) bool {
	return q.Status.AppliedImage == "" && tuningSpecAdopted(q)
}

// holdUnearnedGrowth holds the membership phase of a quorum whose growth
// awaits its earned bootstrap (growthAwaitsEarnedBootstrap) whenever there
// is a voter to admit — a member to add or a learner to promote — or the
// declaration (declaredMembers) asks for more members than the founders
// the quorum converges on until it earns the state
// (effectiveDesiredMembers). The hold
// is Scaling=True/AwaitingEarnedBootstrap, written only when it does not
// already stand exactly, and the pass goes on without an error: the
// projection and update phases still run, so the founders earn the state
// and the next pass grows. A pure removal is never held — a member that is
// gone still leaves — and a removal that comes with an admission waits
// with it, as a join-first replacement does. held reports the hold.
func (r *EtcdClusterReconciler) holdUnearnedGrowth(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, drift membershipDrift) (held bool) {

	if !growthAwaitsEarnedBootstrap(q) {
		return false
	}
	// The declaration, not the effective size: while the bootstrap is
	// unearned the effective size is the founding set
	// (effectiveDesiredMembers), and the growth past it is what is held.
	want := int(declaredMembers(q))
	admitting := len(drift.toAdd) > 0 || len(drift.toPromote) > 0
	if !admitting && want <= len(activePlacements(placements)) {
		return false // nothing to grow
	}
	msg := fmt.Sprintf(
		"holding every voter admission until the quorum earns its applied state (the founders serve alone until then; the quorum converges on %d members after): no learner is registered or promoted and no voter is removed for one before its serving voters prove the configuration they run (see Updating)",
		want)
	if !conditionStands(q, conditionScaling, metav1.ConditionTrue, reasonAwaitingEarnedBootstrap, msg) {
		setCondition(ctx, r, q, conditionScaling, metav1.ConditionTrue, reasonAwaitingEarnedBootstrap, msg)
	}
	return true
}

// announceMembershipAttempt writes Scaling=True/Scaling ahead of a
// membership attempt, unless an outcome of the same change already stands
// (#15): a Scaling=True membership hold (the readers see True either way;
// only a different True/Scaling message is rewritten) or a
// Scaling=False/MembershipError a previous attempt left. Rewriting True
// over a standing error and the error back over it on every failed pass
// was the oscillation: two resourceVersion bumps per pass, each one a
// watch event that re-enqueued the quorum ahead of the error's
// rate-limited retry. Over a standing error the readers keep the False
// they read before the attempt: notEvacuable and autoReplacementHeld are
// evaluated by the quorum's own reconcile at the start of a pass (the
// selector) and after this phase (the failure response), never during the
// attempt, so neither changes a decision.
func announceMembershipAttempt(ctx context.Context, r *EtcdClusterReconciler,
	q *etcdclusterv1alpha1.EtcdCluster, msg string) {

	if cond := meta.FindStatusCondition(q.Status.Conditions, conditionScaling); cond != nil {
		if cond.Status == metav1.ConditionTrue && membershipScalingReasons[cond.Reason] &&
			(cond.Reason != "Scaling" || cond.Message == msg) {
			return
		}
		if cond.Status == metav1.ConditionFalse && cond.Reason == reasonMembershipError {
			return
		}
	}
	setCondition(ctx, r, q, conditionScaling, metav1.ConditionTrue, "Scaling", msg)
}

// conditionStands reports whether q already carries exactly this
// condition — status, reason, message and the current generation — so a
// writer that would only repeat it can skip the status write and the
// resourceVersion bump that re-enqueues the watch.
func conditionStands(q *etcdclusterv1alpha1.EtcdCluster, t string, status metav1.ConditionStatus,
	reason, message string) bool {

	c := meta.FindStatusCondition(q.Status.Conditions, t)
	return c != nil && c.Status == status && c.Reason == reason && c.Message == message &&
		c.ObservedGeneration == q.Generation
}

// withdrawSettledScaling clears a Scaling=True hold the membership phase
// left standing once the change it waited on no longer exists: an
// admission withdrawn from target before it reached raft (its destination
// plane healed, the selector dropped it) leaves no drift, and the phase's
// no-change return never revisited the condition, so notEvacuable refused
// every later evacuation with "scaling in progress" and held the
// auto-replacement. The caller has just listed the membership
// linearizably and found nothing to add, promote or remove.
//
// The hold is withdrawn only on positive evidence that the voters ARE the
// settled target: every listed voter matched by its own started name, one
// per active placement and no learner; no retiree, successor, unresolved
// in-place step or unreadable plane, each member projected, bootstrapped
// and serving; target and current naming the same members at the desired
// count; no membership backoff outstanding; and a fresh read of the object
// at the same generation and placement, carrying neither a drift-restart
// nor an in-place intent. Anything short of that keeps the condition as
// it is. Absent, False or non-membership conditions are never written.
func (r *EtcdClusterReconciler) withdrawSettledScaling(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement, drift membershipDrift) {

	cond := meta.FindStatusCondition(q.Status.Conditions, conditionScaling)
	if cond == nil || cond.Status != metav1.ConditionTrue || !membershipScalingReasons[cond.Reason] {
		return
	}
	if !membershipSettled(q, placements, drift) || r.membershipBackoff.remaining(clusterKey(q)) > 0 {
		return
	}
	var live etcdclusterv1alpha1.EtcdCluster
	if err := r.freshReader().Get(ctx, client.ObjectKeyFromObject(q), &live); err != nil {
		logf.FromContext(ctx).V(1).Info("Kept the Scaling condition: the EtcdCluster could not be re-read", "error", err)
		return
	}
	if live.Generation != q.Generation || driftRestartPending(&live) {
		return
	}
	if _, pending, _ := parseInPlaceIntent(&live); pending {
		return
	}
	if !samePlacementSet(live.Status.Placement.Current, q.Status.Placement.Current) ||
		!samePlacementSet(live.Status.Placement.Target, q.Status.Placement.Target) {
		return
	}
	logf.FromContext(ctx).Info("Withdrew stale Scaling condition", "reason", cond.Reason)
	setCondition(ctx, r, q, conditionScaling, metav1.ConditionFalse, "Completed",
		fmt.Sprintf("membership matches the target placement; the stale %s hold was withdrawn", cond.Reason))
}

// membershipSettled reports whether a no-change listing names exactly the
// settled target (withdrawSettledScaling): one started voter per active
// placement, no learner, and every placement a projected, bootstrapped,
// serving member of a target equal to current at the desired count.
func membershipSettled(q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement, drift membershipDrift) bool {
	active := activePlacements(placements)
	if len(active) == 0 || len(active) != len(placements) || len(active) != int(effectiveDesiredMembers(q)) {
		return false
	}
	if drift.needsChange() || drift.learnerCount != 0 || drift.voterCount != len(active) || drift.namedVoters != len(active) {
		return false
	}
	if successorInFlight(placements) {
		return false
	}
	for _, p := range active {
		if p.Unreachable || p.StepUnresolved || !p.Exists || !p.Bootstrapped || !p.Serving {
			return false
		}
	}
	current, target := q.Status.Placement.Current, q.Status.Placement.Target
	return len(current) == len(active) && samePlacementSet(current, target)
}

// samePlacementSet reports whether a and b name the same (plane, member)
// entries, in any order, each exactly once.
func samePlacementSet(a, b []etcdclusterv1alpha1.PlacementMember) bool {
	if len(a) != len(b) {
		return false
	}
	set := make(map[[2]string]bool, len(a))
	for _, pm := range a {
		set[[2]string{pm.Name, pm.Member}] = true
	}
	if len(set) != len(a) {
		return false
	}
	for _, pm := range b {
		k := [2]string{pm.Name, pm.Member}
		if !set[k] {
			return false
		}
		delete(set, k)
	}
	return len(set) == 0
}

// reasonQuorumUnknown is the ConditionQuorumLost reason of an
// undecidable verdict (#15 CY): a majority of endpoints answered but the
// answers cannot be attributed, or they disagree on the current leader —
// never reported as a known loss, never permission to act.
const reasonQuorumUnknown = "QuorumUnknown"

// observedQuorumCondition builds the floor's verdict from this pass's
// evidence. A majority observed from a drift intent's roster establishes
// an intact floor even when the membership listing was unavailable.
func observedQuorumCondition(status *etcdclusterv1alpha1.EtcdClusterStatus,
	snap *healthSnapshot, placements []memberPlacement) metav1.Condition {

	c := metav1.Condition{Type: etcdclusterv1alpha1.ConditionQuorumLost}
	switch {
	case snap.QuorumLost:
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, "QuorumLost", quorumLostMessage(status, snap, placements)
	case snap.QuorumUnknown && snap.RosterUnmeasured:
		c.Status, c.Reason, c.Message = metav1.ConditionUnknown, reasonQuorumEvidenceIncomplete, quorumEvidenceIncompleteMessage
	case snap.QuorumUnknown:
		c.Status, c.Reason, c.Message = metav1.ConditionUnknown, reasonQuorumUnknown, quorumUnknownMessage(status, snap, placements)
	case snap.RosterObserved:
		c.Status, c.Reason = metav1.ConditionFalse, "QuorumIntact"
		c.Message = "A majority of the pending drift restart's recorded voters answers for the recorded cluster with one recorded leader; the membership could not be listed"
	default:
		c.Status, c.Reason = metav1.ConditionFalse, "QuorumIntact"
		c.Message = "The quorum holds a serving majority with a leader"
	}
	return c
}

// reportQuorumVerdict publishes the observed floor and mirrors the condition
// so a later wholesale status assignment keeps it.
func (r *EtcdClusterReconciler) reportQuorumVerdict(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, status *etcdclusterv1alpha1.EtcdClusterStatus, verdict metav1.Condition) {

	if verdict.Status == metav1.ConditionTrue || verdict.Reason == reasonQuorumUnknown {
		r.warnOnTransition(q, verdict.Type, verdict.Status, verdict.Reason, verdict.Reason, verdict.Message)
	}
	setCondition(ctx, r, q, verdict.Type, verdict.Status, verdict.Reason, verdict.Message)
	mirrorCondition(q, status, verdict.Type)
}

// quorumLostMessage composes the #21 report: each answering survivor as
// "<member>@<dataplane> term=<T> index=<I> rev=<R>" from the telemetry
// the probe filled into the member statuses, then each member that
// cannot be reached at all — a plane that could not be read, or an
// endpoint that stayed silent.
func quorumLostMessage(status *etcdclusterv1alpha1.EtcdClusterStatus,
	snap *healthSnapshot, placements []memberPlacement) string {

	return fmt.Sprintf("quorum lost: no majority of %d members answers with a leader; survivors: [%s]; unreachable: [%s]; follow the quorum-loss recovery runbook",
		len(status.MemberStatuses)+countUnplacedUnreachable(placements, status),
		strings.Join(quorumLostSurvivors(status, snap), ", "),
		strings.Join(quorumLostUnreachable(status, snap, placements), ", "))
}

// quorumUnknownMessage composes the Unknown verdict's report (#15 CY): the
// evidence that cannot decide, preserved — the attribution failure, any
// leader disagreement, the learner count the majority basis excluded —
// alongside the same survivor and unreachable enumeration the lost report
// carries, so a human can see both what answered and why the answers
// could not be trusted. The pass holds; the next pass re-probes.
func quorumUnknownMessage(status *etcdclusterv1alpha1.EtcdClusterStatus,
	snap *healthSnapshot, placements []memberPlacement) string {

	why := "the quorum's state cannot be decided from the answers"
	if snap.AttributionErr != nil {
		why = fmt.Sprintf("the answering endpoints cannot be attributed to a voter of this quorum: %v", snap.AttributionErr)
	} else if snap.IdentityErr != nil {
		why = fmt.Sprintf("the answers disagree on the quorum's leadership: %v", snap.IdentityErr)
	}
	learners := ""
	if snap.Learners > 0 {
		learners = fmt.Sprintf("; %d learner answer(s) never count toward the majority", snap.Learners)
	}
	return fmt.Sprintf("quorum state unknown: %s%s; survivors: [%s]; unreachable: [%s]; no action runs on evidence it cannot attribute — the pass waits for the next probe",
		why, learners,
		strings.Join(quorumLostSurvivors(status, snap), ", "),
		strings.Join(quorumLostUnreachable(status, snap, placements), ", "))
}

// publishDriftWait stores the status a pass that waits on a pending drift
// restart (#68) built: this probe's member statuses, endpoints and survivor
// telemetry, written like every other handled branch of the health phase.
// The condition writes before it saved the live object while it still held
// the previous pass's statuses, so assigning the status under construction
// alone would publish nothing. The conditions this phase set on the live
// object are mirrored first so the assignment cannot drop them; the status
// write never touches metadata, and a conflicted retry merges per field
// against the pass's base (mergeStatus), keeping a concurrent maintenance
// owner's state and every condition this pass did not change.
//
// A majority observed only through the restart's recorded roster — the
// listing failed (snap.RosterObserved) — proves the QuorumLost floor
// intact, never health: QuorumHealthy reads Unknown in the same write, the
// value a pass without a listing reported before, so a stale True is never
// left standing as permission to act.
func (r *EtcdClusterReconciler) publishDriftWait(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	status *etcdclusterv1alpha1.EtcdClusterStatus, snap *healthSnapshot, placements []memberPlacement) {

	mirrorCondition(q, status, conditionMembersReady)
	q.Status = *status
	if snap.RosterObserved {
		setCondition(ctx, r, q, conditionQuorumHealthy, metav1.ConditionUnknown, reasonQuorumUnknown,
			rosterObservedHealthMessage(status, snap, placements))
		return
	}
	if err := r.persistStatus(ctx, q); err != nil {
		logf.FromContext(ctx).Error(err, "Failed to update EtcdCluster status")
	}
}

// rosterObservedHealthMessage is the QuorumHealthy message of a pass whose
// QuorumLost floor reads intact only from a pending drift restart's
// recorded roster (#68): the membership could not be listed, so health is
// not stated and nothing acts on it.
func rosterObservedHealthMessage(status *etcdclusterv1alpha1.EtcdClusterStatus,
	snap *healthSnapshot, placements []memberPlacement) string {

	return fmt.Sprintf("quorum health unknown: the membership could not be listed; a majority of the pending drift restart's recorded voters answers with one recorded leader, which keeps the quorum-loss floor intact but is neither proof of health nor permission to act; survivors: [%s]; unreachable: [%s]",
		strings.Join(quorumLostSurvivors(status, snap), ", "),
		strings.Join(quorumLostUnreachable(status, snap, placements), ", "))
}

// quorumLostSurvivors and quorumLostUnreachable enumerate the answering
// survivors and the unreachable members for the lost and unknown reports.
func quorumLostSurvivors(status *etcdclusterv1alpha1.EtcdClusterStatus, snap *healthSnapshot) []string {
	alive := make([]string, 0, len(status.MemberStatuses))
	for i := range status.MemberStatuses {
		ms := &status.MemberStatuses[i]
		if d := snap.Details[ms.ClientEndpoint]; d != nil {
			alive = append(alive, fmt.Sprintf("%s@%s term=%d index=%d rev=%d (etcd %s)",
				ms.Name, ms.DataPlane, d.RaftTerm, d.RaftIndex, d.Revision, d.Version))
		}
	}
	return alive
}

func quorumLostUnreachable(status *etcdclusterv1alpha1.EtcdClusterStatus,
	snap *healthSnapshot, placements []memberPlacement) []string {

	dead := make([]string, 0, len(status.MemberStatuses))
	for i := range status.MemberStatuses {
		ms := &status.MemberStatuses[i]
		if snap.Details[ms.ClientEndpoint] == nil {
			dead = append(dead, fmt.Sprintf("%s@%s (endpoint %s unreachable)",
				ms.Name, ms.DataPlane, ms.ClientEndpoint))
		}
	}
	for _, p := range placements {
		if !p.Unreachable {
			continue
		}
		dead = append(dead, fmt.Sprintf("%s@%s (data plane unreachable; last known address %s)",
			p.Member, p.DataPlane, memberPeerURL(p)))
	}
	return dead
}

// countUnplacedUnreachable counts the unreachable placements no member
// status carries — they belong in the report's member count too.
func countUnplacedUnreachable(placements []memberPlacement, status *etcdclusterv1alpha1.EtcdClusterStatus) int {
	n := 0
	for _, p := range placements {
		if !p.Unreachable || memberStatusOf(status, p.Member) != nil {
			continue
		}
		n++
	}
	return n
}

// beforeResolution runs what must precede placement resolution: every data
// plane the quorum has used is remembered (ADR-0019), then an in-place step a
// previous pass left between its first destructive write and its successor's
// creation is finished or abandoned (recoverInPlaceIntent, #56). While that
// step's predecessor is still terminating the pass ends, so nothing races it.
// proceed=false carries the result to return.
func (r *EtcdClusterReconciler) beforeResolution(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) (bool, ctrl.Result, error) {
	facts := workflowFactsFor(q, workflowBeforeResolution)
	if !facts.maintenanceHeld {
		if res, held := r.confirmMaintenanceClear(ctx, q); held {
			logWorkflowDecision(ctx, waitForWorkflow(workflowHeld, res.RequeueAfter))
			r.observeHeldQuorum(ctx, q)
			return false, res, nil
		}
	}
	decision := decideWorkflow(facts)
	if decision.op == workflowOpMaintenanceGate {
		logWorkflowDecision(ctx, decision)
		if res, held := r.reconcileMaintenanceGate(ctx, q); held {
			r.observeHeldQuorum(ctx, q)
			return false, res, nil
		}
		decision = decideWorkflow(workflowFactsFor(q, workflowBeforeResolution))
	}
	if decision.op != workflowOpInPlaceIntent {
		return true, ctrl.Result{}, nil
	}
	logWorkflowDecision(ctx, decision)
	pinnedHold := false
	requeue, err := r.recoverInPlaceIntentReporting(ctx, q, &pinnedHold)
	if errors.Is(err, errInPlaceDeleteWaiting) {
		return false, ctrl.Result{RequeueAfter: patchDeleteInterval}, nil
	}
	if err != nil {
		logf.FromContext(ctx).Error(err, "Failed to recover an interrupted in-place replacement")
		return false, ctrl.Result{}, err
	}
	if requeue {
		if pinnedHold {
			// A pinned rollback's new delete is held for fresh evidence: the
			// pass ends, but it still reports what the quorum answers now —
			// read-only (observeHeldQuorum).
			r.observeHeldQuorum(ctx, q)
		}
		return false, ctrl.Result{RequeueAfter: requeueInPlaceRecovery}, nil
	}
	return true, ctrl.Result{}, nil
}

// gate runs the gates that must hold before any member work: spec
// validation (terminal until the spec changes), the aws-nlb provider's
// operator-flag requirement, and the finalizer. proceed=false carries the
// result to return: a requeue for the reported-not-failed cases, the bare
// result for an invalid spec.
func (r *EtcdClusterReconciler) gate(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) (bool, ctrl.Result, error) {
	if err := r.validate(q); err != nil {
		r.record(q, "Warning", "InvalidSpec", err.Error())
		setCondition(ctx, r, q, conditionMembersReady, metav1.ConditionFalse, "InvalidSpec", err.Error())
		return false, ctrl.Result{}, nil // terminal until the spec changes
	}

	// The aws-nlb provider is feature-gated on operator flags. A quorum that
	// selects it on an operator started without them is reported, never
	// failed: the CRD and webhook stay provider-agnostic and the same
	// operator binary serves both endpoint tiers (ADR-0031).
	if q.Spec.Endpoint.Provider == etcdclusterv1alpha1.EndpointProviderAWSNLB && !r.awsnlbConfigured() {
		msg := "endpoint provider aws-nlb requires the operator flags --aws-region, --aws-nlb-name, " +
			"--aws-nlb-vpc-id and --aws-nlb-subnets"
		r.record(q, "Warning", "ProviderNotConfigured", msg)
		setCondition(ctx, r, q, etcdclusterv1alpha1.ConditionEndpointReady,
			metav1.ConditionFalse, "ProviderNotConfigured", msg)
		return false, ctrl.Result{RequeueAfter: requeueSteady}, nil
	}

	if err := r.ensureFinalizer(ctx, q); err != nil {
		return false, ctrl.Result{}, err
	}
	return true, ctrl.Result{}, nil
}

// reconcileEndpointTier is the one endpoint step of the pass, for both
// providers: assign the quorum's port (aws-nlb: a slot on the NLB pool and its
// listener and target group; external: a port on the declared VIP host),
// publish status.endpoint, report EndpointReady. It runs first so the
// target-group ARN is known when the TargetGroupBindings are rendered and the
// endpoint host is known when PKI issues the SANs; it releases the pool
// resources when a quorum switches away from aws-nlb (ADR-0031).
// proceed=false carries the result to return.
func (r *EtcdClusterReconciler) reconcileEndpointTier(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) (string, bool, ctrl.Result, error) {
	log := logf.FromContext(ctx)

	isNLB := q.Spec.Endpoint.Provider == etcdclusterv1alpha1.EndpointProviderAWSNLB
	switch {
	case !isNLB && containsString(q.Finalizers, awsnlbFinalizerName):
		// The quorum switched away from aws-nlb: release its bindings,
		// listener and target group so they do not outlive the endpoint tier
		// change.
		r.deleteQuorumTargetGroupBindings(ctx, q)
		if err := r.deleteAWSNLB(ctx, q); err != nil {
			log.Error(err, "Failed to release the aws-nlb endpoint")
			return "", false, ctrl.Result{RequeueAfter: requeueSteady}, nil
		}
		q.Finalizers = removeString(q.Finalizers, awsnlbFinalizerName)
		if err := r.Update(ctx, q); err != nil {
			return "", false, ctrl.Result{}, err
		}
	case isNLB:
		if err := r.ensureAWSNLBFinalizer(ctx, q); err != nil {
			return "", false, ctrl.Result{}, err
		}
	}

	var targetGroupARN string
	var err error
	if isNLB {
		var state awsnlbState
		state, err = r.ensureAWSNLB(ctx, q)
		targetGroupARN = state.TargetGroupARN
	} else {
		err = r.ensureExternalEndpoint(ctx, q)
	}
	if err != nil {
		reason := reasonForEndpointError(q, err)
		log.Error(err, "Failed to reconcile the endpoint", "reason", reason)
		eventReason := reason
		if reason == reasonProviderError && isNLB {
			eventReason = "AWSNLBError"
		}
		r.record(q, "Warning", eventReason, err.Error())
		setCondition(ctx, r, q, etcdclusterv1alpha1.ConditionEndpointReady,
			metav1.ConditionFalse, reason, err.Error())
		return "", false, ctrl.Result{RequeueAfter: requeueSteady}, nil
	}
	return targetGroupARN, true, ctrl.Result{}, nil
}

// observeMembers fills the member statuses and endpoints from the projected
// Members on each data plane, records each member's observed zone and
// advertisement anchor, and reports whether every member runs its own
// desired image: the comparison is against the member's OWN spec, because a
// roll leaves the fleet intentionally mixed-version.
//
// Members being retired are observed too — verifyPlacement needs them to
// recognise the replacement overlap — but they are excluded from the
// statuses, endpoints and readiness the quorum converges on, and from
// status.placement.current: a member leaves current only once its Member
// object is gone, which the membership engine arranges after it is out of
// the raft member list. An in-flight successor is excluded the same way
// (#42, ND8): current lists settled members and stays at spec.members —
// the Member object is the in-flight record — and its readiness is the
// replacement gate's business, never the quorum's. An unreachable plane
// keeps the member's previous current entry: a plane that cannot be read
// is not a placement gap. observed is the full per-member state, retiring
// members and successors included.
func (r *EtcdClusterReconciler) observeMembers(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, policy string, status *etcdclusterv1alpha1.EtcdClusterStatus,
	anchors map[string]string) ([]etcdclusterv1alpha1.MemberStatus, bool) {

	previous := placementPlaneEntries(q.Status.Placement.Current)
	allReady := true
	observed := make([]etcdclusterv1alpha1.MemberStatus, 0, len(placements))
	for _, p := range placements {
		m := etcdclusterv1alpha1.MemberStatus{
			Name:              p.Member,
			DataPlane:         p.DataPlane,
			AdvertisedAddress: p.NodeIP,
			PeerEndpoint:      memberPeerURL(p),
			ClientEndpoint:    memberEndpoint(p),
		}
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		var qm memberv1alpha1.Member
		readErr := error(nil)
		if err == nil {
			readErr = remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: m.Name}, &qm)
		}
		// settled: a member the quorum converges on — neither retiring nor
		// an in-flight successor.
		settled := !p.Retiring && p.SuccessorOf == ""
		switch {
		case err != nil || (readErr != nil && !apierrors.IsNotFound(readErr)):
			// The plane or the Member cannot be read: not ready, and the
			// previous current observation stands (dropping it would read
			// as a gap and move a healthy member).
			if settled {
				allReady = false
				if prev, ok := previous[p.DataPlane]; ok {
					status.Placement.Current = append(status.Placement.Current, prev)
				}
			}
		case readErr != nil:
			// The Member object is gone: the member has left (a retired
			// member whose projection was cleaned, or a member not yet
			// projected).
			if settled {
				allReady = false
			}
		default:
			m.PodStatus = memberPodStatus(&qm)
			m.Zone, anchors[m.Name] = observeZones(ctx, remote, &qm, policy)
			m.ServerVersion = r.memberVersion(&qm)
			if settled {
				if memberReady(&qm) != metav1.ConditionTrue || qm.Status.Image != qm.Spec.Image {
					allReady = false
				}
				status.Placement.Current = append(status.Placement.Current, etcdclusterv1alpha1.PlacementMember{
					Name: p.DataPlane, Member: p.Member, Zone: m.Zone,
				})
				status.MemberStatuses = append(status.MemberStatuses, m)
				status.Endpoints = append(status.Endpoints, m.ClientEndpoint)
			}
		}
		observed = append(observed, m)
	}
	return observed, allReady
}

// memberVersion returns the etcd version one member runs (#44): the
// pod-start stamp (Member.status.etcdVersion, written by the member
// operator's etcd-version init container) when the member's pod has one,
// else the measured version of the image the member reports — the
// digest-measurement fallback of ADR-0042 §6.7 part 3, which serves
// members whose pods predate the stamp.
func (r *EtcdClusterReconciler) memberVersion(qm *memberv1alpha1.Member) string {
	if qm.Status.EtcdVersion != "" {
		return qm.Status.EtcdVersion
	}
	if v, ok := r.measuredEtcdVersionOf(qm.Status.Image); ok {
		return v
	}
	return ""
}

// measuredEtcdVersionOf is the digest-measurement fallback (#44,
// ADR-0042 §6.7 part 3): measurement is a pure function of the image
// digest, so a member whose pod predates the stamp can nonetheless have
// its version answered from the measurement of its own image — a lookup
// in the in-memory digest-keyed cache the canary fills. A digest the
// cache does not know reports not-found; the roll gate lazily measures
// those when it needs the floor.
func (r *EtcdClusterReconciler) measuredEtcdVersionOf(image string) (string, bool) {
	if image == "" {
		return "", false
	}
	return r.measurements.lookup(image)
}

// placementPlaneEntries indexes a placement list by plane name.
func placementPlaneEntries(entries []etcdclusterv1alpha1.PlacementMember) map[string]etcdclusterv1alpha1.PlacementMember {
	byPlane := make(map[string]etcdclusterv1alpha1.PlacementMember, len(entries))
	for _, pm := range entries {
		byPlane[pm.Name] = pm
	}
	return byPlane
}

// placementFailed reports a failure to resolve the plane placements and
// returns the requeue. A plane with no zone left for a new member is a
// policy outcome, not an outage: the member is withheld and the cluster
// stays degraded, visibly, rather than run two members in one zone.
func (r *EtcdClusterReconciler) placementFailed(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster, err error) ctrl.Result {
	log := logf.FromContext(ctx).WithValues("etcdcluster", client.ObjectKeyFromObject(q))
	if noZone, ok := errors.AsType[*noZoneAvailableError](err); ok {
		log.Info("No zone available for a member; withholding it", "plane", noZone.plane, "reason", err.Error())
		r.setPlacementVerified(ctx, q, placementVerdict{metav1.ConditionFalse, reasonNoZone, err.Error()})
		setCondition(ctx, r, q, conditionMembersReady, metav1.ConditionFalse, reasonNoZone, err.Error())
		return ctrl.Result{RequeueAfter: requeueSteady}
	}
	log.Error(err, "Failed to resolve data-plane placements")
	setCondition(ctx, r, q, conditionMembersReady, metav1.ConditionFalse, "DataPlaneUnreachable", err.Error())
	return ctrl.Result{RequeueAfter: requeueSteady}
}

// verifyPlacement evaluates the observed placement into status's
// PlacementVerified condition (the caller persists status) and raises a
// Warning event when the verdict turns False or changes its False reason.
// Members being retired are excluded from the strict checks (see
// evaluatePlacement); the observed list carries them so a replacement
// overlap reports as Replacing, never as a collision.
func (r *EtcdClusterReconciler) verifyPlacement(q *etcdclusterv1alpha1.EtcdCluster,
	status *etcdclusterv1alpha1.EtcdClusterStatus, policy string, anchors map[string]string,
	observed []etcdclusterv1alpha1.MemberStatus, placements []memberPlacement) {

	v := evaluatePlacement(policy, observed, anchors, replacingMembers(placements))
	prev := meta.FindStatusCondition(q.Status.Conditions, etcdclusterv1alpha1.ConditionPlacementVerified)
	meta.SetStatusCondition(&status.Conditions, metav1.Condition{
		Type: etcdclusterv1alpha1.ConditionPlacementVerified, Status: v.status,
		Reason: v.reason, Message: v.message, ObservedGeneration: q.Generation,
	})
	if v.status == metav1.ConditionFalse && (prev == nil || prev.Status != metav1.ConditionFalse || prev.Reason != v.reason) {
		r.record(q, "Warning", v.reason, v.message)
	}
}

// setPlacementVerified persists a PlacementVerified verdict reached before
// the status build (a member that could not be placed).
func (r *EtcdClusterReconciler) setPlacementVerified(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster, v placementVerdict) {
	prev := meta.FindStatusCondition(q.Status.Conditions, etcdclusterv1alpha1.ConditionPlacementVerified)
	if v.status == metav1.ConditionFalse && (prev == nil || prev.Status != metav1.ConditionFalse || prev.Reason != v.reason) {
		r.record(q, "Warning", v.reason, v.message)
	}
	setCondition(ctx, r, q, etcdclusterv1alpha1.ConditionPlacementVerified, v.status, v.reason, v.message)
}

// validate enforces the size grammar (ADR-0019): 1 or 3 members. The
// planes are not validated here — the spec names none since placement
// moved to status (#42, ND3'); the selector enforces plane distinctness
// and the member-name bound.
func (r *EtcdClusterReconciler) validate(q *etcdclusterv1alpha1.EtcdCluster) error {
	if q.Spec.Members != 1 && q.Spec.Members != 3 {
		return fmt.Errorf("spec.members must be 1 or 3 (got %d)", q.Spec.Members)
	}
	if q.Spec.Image == "" {
		return fmt.Errorf("spec.image is required")
	}
	if q.Spec.DeliveredVersion == "" {
		return fmt.Errorf("spec.deliveredVersion is required")
	}
	// The CRD enforces this too; validating here keeps the condition
	// meaningful for objects created before that rule existed.
	if q.Spec.Endpoint.Provider != etcdclusterv1alpha1.EndpointProviderAWSNLB && q.Spec.Endpoint.Host == "" {
		return fmt.Errorf("spec.endpoint.host is required unless spec.endpoint.provider is aws-nlb")
	}
	// The tuning policy (#15): the same resolution the projection and the
	// roll run, fail closed — a quantity that cannot be rendered exactly
	// in the member contract's units, or a value outside its bounds, is a
	// terminal InvalidSpec, never a silent rounding.
	if errs := tuning.Validate(q.Spec.Tuning); len(errs) > 0 {
		return fmt.Errorf("spec.tuning is invalid: %w", errs.ToAggregate())
	}
	return nil
}

func (r *EtcdClusterReconciler) ensureFinalizer(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) error {
	if containsString(q.Finalizers, finalizerName) {
		return nil
	}
	q.Finalizers = append(q.Finalizers, finalizerName)
	return r.Update(ctx, q)
}

func (r *EtcdClusterReconciler) finalize(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) error {
	// Data-plane projection first, then local PKI (cert-manager leaves
	// issued Secrets behind when Certificates are deleted, and would
	// re-issue them while a Certificate still exists — so delete the
	// Certificates/Issuers before the Secrets).
	if err := r.cleanupDataplanes(ctx, q); err != nil {
		return err
	}
	if err := r.cleanupPKI(ctx, q); err != nil {
		return err
	}
	// The pool NLB resources go after the planes' namespaces (and with
	// them the TargetGroupBindings) have been deleted, so the Load
	// Balancer Controllers have deregistered membership first (ADR-0031).
	if containsString(q.Finalizers, awsnlbFinalizerName) {
		if err := r.deleteAWSNLB(ctx, q); err != nil {
			return err
		}
		q.Finalizers = removeString(q.Finalizers, awsnlbFinalizerName)
		return r.Update(ctx, q)
	}
	if containsString(q.Finalizers, finalizerName) {
		q.Finalizers = removeString(q.Finalizers, finalizerName)
		return r.Update(ctx, q)
	}
	return nil
}

func (r *EtcdClusterReconciler) record(q *etcdclusterv1alpha1.EtcdCluster, t, reason, msg string) {
	if r.Recorder != nil {
		r.Recorder.Event(q, t, reason, msg)
	}
}

// holdMembershipBackoff reports the #31 backoff wait as
// Scaling=True/AwaitingHealthyQuorum, writing status only on the first
// pass of the hold: every additional write would bump the resourceVersion
// and re-enqueue the watch, the very oscillation the backoff exists to
// stop. The earned-bootstrap hold and the MembershipError outcome follow
// the same rule (holdUnearnedGrowth, announceMembershipAttempt).
func holdMembershipBackoff(ctx context.Context, r *EtcdClusterReconciler,
	q *etcdclusterv1alpha1.EtcdCluster, wait time.Duration) {

	cond := meta.FindStatusCondition(q.Status.Conditions, conditionScaling)
	if cond != nil && cond.Status == metav1.ConditionTrue && cond.Reason == reasonAwaitingHealthyQuorum {
		return // already holding; no status write, no resourceVersion bump
	}
	setCondition(ctx, r, q, conditionScaling, metav1.ConditionTrue, reasonAwaitingHealthyQuorum,
		fmt.Sprintf("waiting out the membership retry backoff (%s remaining) after an unhealthy-quorum refusal",
			wait.Round(time.Second)))
}

// setCondition sets one condition on q and persists q's status, so the
// reconciler's in-memory copy and the API server agree afterwards.
//
// A status write that loses an optimistic-concurrency conflict must not
// be dropped: the condition would stay at its previous value on the
// server while the in-memory copy already holds the new one, and the
// change-detection below would then skip every later attempt to write
// it. A dropped Updating=False left Updating=True stuck forever, and
// notEvacuable refused every Dataplane evacuation (#7). So a conflict
// re-reads the object and re-applies q's whole status onto it; whatever
// this pass computed wins, which is right because this reconciler is
// the status writer for EtcdCluster.
//
// The write is also not skipped merely because q already carried the
// condition: q may hold a value from an earlier write that failed. It
// is skipped only when the server already has it.
func setCondition(ctx context.Context, r *EtcdClusterReconciler, q *etcdclusterv1alpha1.EtcdCluster,
	t string, status metav1.ConditionStatus, reason, message string) {
	writeCondition(ctx, r, q, metav1.Condition{Type: t, Status: status, Reason: reason, Message: message})
}

func waitingCondition(q *etcdclusterv1alpha1.EtcdCluster, t, reason, prefix string) *metav1.Condition {
	c := meta.FindStatusCondition(q.Status.Conditions, t)
	if c != nil && c.Status == metav1.ConditionTrue && c.Reason == reason && strings.HasPrefix(c.Message, prefix) {
		return c
	}
	return nil
}

// setWaitingCondition records the wait's start even when the condition was
// already True for an earlier phase or another member.
func setWaitingCondition(ctx context.Context, r *EtcdClusterReconciler, q *etcdclusterv1alpha1.EtcdCluster,
	t, reason, prefix, message string) {
	if conditionStands(q, t, metav1.ConditionTrue, reason, message) {
		return
	}
	c := metav1.Condition{Type: t, Status: metav1.ConditionTrue, Reason: reason, Message: message}
	if waitingCondition(q, t, reason, prefix) == nil {
		c.LastTransitionTime = metav1.Now()
	}
	writeCondition(ctx, r, q, c)
}

func writeCondition(ctx context.Context, r *EtcdClusterReconciler, q *etcdclusterv1alpha1.EtcdCluster, c metav1.Condition) {
	c.ObservedGeneration = q.Generation
	meta.SetStatusCondition(&q.Status.Conditions, c)
	if !c.LastTransitionTime.IsZero() {
		meta.FindStatusCondition(q.Status.Conditions, c.Type).LastTransitionTime = c.LastTransitionTime
	}
	if err := r.persistStatus(ctx, q); err != nil {
		logf.FromContext(ctx).Error(err, "Failed to update EtcdCluster condition", "type", c.Type)
	}
}

// persistStatus writes q.Status to the API server, retrying on conflict
// against a fresh copy so a concurrent write (another status update, a
// spec patch by the Dataplane controller, the informer racing ahead)
// cannot discard it. The retry is a three-way merge (mergeStatus) against
// the status this pass last saw on the server: it re-applies only what
// the pass changed, so a pass that started from a stale copy never rolls
// back what another pass wrote since (#36 CP-B). q is left holding the
// server's latest version, which becomes the next write's base.
func (r *EtcdClusterReconciler) persistStatus(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) error {
	want := q.Status.DeepCopy()
	base := r.bases.base(q)
	first := true
	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		if !first {
			var live etcdclusterv1alpha1.EtcdCluster
			if err := r.freshReader().Get(ctx, client.ObjectKeyFromObject(q), &live); err != nil {
				return err
			}
			merged := mergeStatus(base, want, &live.Status)
			if equality.Semantic.DeepEqual(live.Status, merged) {
				*q = live
				return nil // the server already holds exactly this status
			}
			live.Status = merged
			*q = live
		}
		first = false
		return r.Status().Update(ctx, q)
	})
	if err == nil && base != nil {
		r.bases.remember(q)
	}
	return err
}

// readQuorum reads the EtcdCluster a pass works from and remembers its
// status as the base a conflicted status write merges against
// (statusBases). The caller ends the pass with r.bases.forget(q).
func (r *EtcdClusterReconciler) readQuorum(ctx context.Context, key client.ObjectKey, q *etcdclusterv1alpha1.EtcdCluster) error {
	if err := r.Get(ctx, key, q); err != nil {
		return err
	}
	r.bases.remember(q)
	return nil
}

// freshReader returns the uncached API reader when the manager provided
// one, so a conflict retry never re-reads the same stale informer copy
// that caused the conflict.
func (r *EtcdClusterReconciler) freshReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// awsnlbConfigured reports whether the aws-nlb provider is available on
// this operator instance.
func (r *EtcdClusterReconciler) awsnlbConfigured() bool {
	return r.AWSNLB != nil && r.AWSNLB.Configured()
}

func containsString(s []string, v string) bool {
	return slices.Contains(s, v)
}

func removeString(s []string, v string) []string {
	out := s[:0]
	for _, x := range s {
		if x != v {
			out = append(out, x)
		}
	}
	return out
}

// SetupWithManager sets up the controller with the Manager.
func (r *EtcdClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Recorder == nil {
		// core/v1 Events on purpose: the harness asserts records with
		// `kubectl get events`, which reads core/v1 only. The events.k8s.io/v1
		// migration changes that surface and is tracked on #30.
		r.Recorder = mgr.GetEventRecorderFor("etcdcluster-controller") //nolint:staticcheck // EventRecorder v1 migration is #30.
	}
	if r.dataplane == nil {
		r.dataplane = newDataplaneCache(r.AWSRegion, r.AWSSTSRoleARN)
		r.dataplane.limits = r.PlaneLimits
	}
	if r.measurements == nil {
		r.measurements = newMeasurementCache()
	}
	if r.flagChecks == nil {
		r.flagChecks = newFlagCache()
	}
	if r.drift == nil {
		r.drift = newDriftTracker()
	}
	if r.failures == nil {
		r.failures = newFailureTracker()
	}
	if r.APIReader == nil {
		r.APIReader = mgr.GetAPIReader()
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&etcdclusterv1alpha1.EtcdCluster{}).
		Named("etcdcluster").
		WithOptions(r.controllerOptions()).
		Complete(r)
}

// controllerOptions carries --max-concurrent-reconciles to the controller.
func (r *EtcdClusterReconciler) controllerOptions() crcontroller.Options {
	return crcontroller.Options{MaxConcurrentReconciles: r.MaxConcurrentReconciles}
}
