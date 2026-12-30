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
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awsbackup"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// The creation-time snapshot restore of #6 (ADR-0055 amending ADR-0011).
// A quorum created with spec.restore places and restores ONE founding
// member: the control operator presigns the snapshot URL on the
// management cluster (a data plane never sees an AWS credential), projects
// the URL as a short-lived Secret into the quorum's fleet namespace, and
// points the founding Member at it — the member pod's gate script
// downloads the snapshot and restores it into its data directory before
// etcd starts (the member operator's half of the contract). Once the
// founding member reports healthy with a leader, the restore is done: the
// Secret is deleted and SnapshotRestored flips True. The founder then earns
// the quorum's applied state on its next healthy pass exactly as any
// bootstrap's founders do (reconcileFreshBootstrap), and only then does the
// quorum grow to spec.members through the ordinary learner joins of the
// membership engine — whose destination gate admits joiners onto an applied
// quorum only (#15). The restore never spans more than the founding member,
// so a restore quorum is a 1-member quorum until its founder is healthy and
// its applied state earned — never auto-replaced, never shrunk, never
// updated underneath.

const (
	// restoreSecretName is the name of the restore Secret projected into
	// the quorum's fleet namespace on the founding member's data plane.
	// Fixed and namespace-local: the fleet namespace is per-quorum (#54,
	// ADR-0049), so 16 characters always fit the 63-character DNS budget
	// even for a maximal member name.
	restoreSecretName = "restore-snapshot"

	// restorePresignExpiry is the lifetime of the presigned snapshot
	// download URL: long enough for a founding member to download a
	// multi-gigabyte snapshot at first start, short enough that the URL is
	// single-purpose.
	restorePresignExpiry = 30 * time.Minute

	// reasonRestored is the SnapshotRestored=True reason: the founding
	// member restored the snapshot and answered healthy with a leader.
	reasonRestored = "Restored"
)

// restorePending reports whether the quorum still owes its creation-time
// snapshot restore: spec.restore names a snapshot and the restore has not
// been observed done yet (ConditionSnapshotRestored is not True — absent
// counts as pending, so a quorum created with a restore starts pending).
func restorePending(q *etcdclusterv1alpha1.EtcdCluster) bool {
	if q.Spec.Restore.URL == "" {
		return false
	}
	c := meta.FindStatusCondition(q.Status.Conditions, etcdclusterv1alpha1.ConditionSnapshotRestored)
	return c == nil || c.Status != metav1.ConditionTrue
}

// restoreFounderOnly reports whether a quorum created from a snapshot still
// converges on its founding member alone (#6, #15): while the restore is
// pending, and after it until the founder has earned the quorum's applied
// state (status.appliedImage). A restored founder is a fresh bootstrap of
// one: the joiner path — destination gate, shell projection, learner
// admission — acts only on an applied quorum, and the applied state is
// earned by the update phase's fresh-bootstrap path, which a pass reaches
// only after the membership phase. Growing before the founder earned it
// would hand the membership phase a joiner it must refuse on every pass,
// ahead of the one phase that could earn the state, so the quorum would
// never grow. Durable evidence only: the restore condition and the applied
// image, never an observation that could flip. The earned-bootstrap rule
// of effectiveDesiredMembers (growthAwaitsEarnedBootstrap) now converges
// every unearned tuned quorum — a restored one always is — on its
// published founding set; this rule stays because it pins a restore at ONE
// member whatever target it published, and while the restore is pending.
func restoreFounderOnly(q *etcdclusterv1alpha1.EtcdCluster) bool {
	return restorePending(q) || (q.Spec.Restore.URL != "" && q.Status.AppliedImage == "")
}

// declaredMembers is the size the quorum is declared to grow to before
// the earned-bootstrap rule applies: ONE member while a restoring quorum
// converges on its founder (restoreFounderOnly), spec.members otherwise.
// The membership phase's earned-bootstrap hold reports against it.
func declaredMembers(q *etcdclusterv1alpha1.EtcdCluster) int32 {
	if restoreFounderOnly(q) {
		return 1
	}
	return q.Spec.Members
}

// effectiveDesiredMembers is the quorum size the placement, membership,
// health and failure-response paths converge on — one rule for all of
// them:
//
//   - a restoring quorum converges on ONE member while the restore is
//     pending (the founding member must come up restored and healthy
//     before any peer joins its freshly-seeded cluster) and until the
//     restored founder has earned the quorum's applied state
//     (restoreFounderOnly);
//   - a tuned quorum whose growth awaits its earned bootstrap
//     (growthAwaitsEarnedBootstrap, #15) converges on the founding set it
//     already selected — status.placement.target, which the selector
//     publishes whole before any founder is projected and never grows
//     while the bootstrap is unearned — when that is smaller than the
//     declaration. A quorum raised past its founding set before earning
//     its applied state is a quorum of its founders until it earns it: the
//     health floor expects them, a settled placement is theirs, and a lone
//     founder is protected from the failure response. A fresh quorum with
//     no target yet, and every founding set at the declared size, keep
//     spec.members, so founding is never held (OD-5);
//   - spec.members otherwise.
//
// Every spec.members reader that drives convergence goes through here;
// readers that only report or gate on the user's declaration keep reading
// spec.members. Durable evidence only: the restore condition, the applied
// image, the tuning adoption and the published target, never an
// observation that could flip.
func effectiveDesiredMembers(q *etcdclusterv1alpha1.EtcdCluster) int32 {
	want := declaredMembers(q)
	if founded := int32(len(q.Status.Placement.Target)); growthAwaitsEarnedBootstrap(q) && founded > 0 && founded < want {
		return founded
	}
	return want
}

// restoreURL resolves the HTTPS download URL of the quorum's restore
// snapshot: an https:// spec URL is used as-is; an s3:// URL is presigned
// with the management cluster's credentials (spec.restore.s3.credentials
// when set, the operator's ambient IRSA otherwise) for
// restorePresignExpiry. Tests inject r.resolveRestoreURL to fake the
// presigner. The resolved URL carries a SigV4 signature in its query
// string — never log it, never put it in a condition or event message.
func (r *EtcdClusterReconciler) restoreURL(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) (string, error) {
	if r.resolveRestoreURL != nil {
		return r.resolveRestoreURL(ctx, q)
	}
	restore := q.Spec.Restore
	if !strings.HasPrefix(restore.URL, "s3://") {
		return restore.URL, nil
	}
	var payload []byte
	if name := restore.S3.Credentials.Name; name != "" {
		secret := &corev1.Secret{}
		if err := r.Get(ctx, client.ObjectKey{Namespace: q.Namespace, Name: name}, secret); err != nil {
			return "", fmt.Errorf("reading restore credentials secret %s/%s: %w", q.Namespace, name, err)
		}
		payload = secret.Data[awsbackup.CredentialsKey()]
	}
	uploader, err := awsbackup.NewUploader(ctx, awsbackup.Options{
		Region:          restore.S3.Region,
		Endpoint:        restore.S3.Endpoint,
		CredentialsData: payload,
	})
	if err != nil {
		return "", err
	}
	return uploader.PresignGetURL(ctx, restore.URL, restorePresignExpiry)
}

// projectRestore ensures the restore Secret in the quorum's fleet
// namespace on the founding member's data plane and returns the
// MemberRestore pointing the founding Member at it. The Secret carries
// exactly the memberv1alpha1.RestoreSecretURLKey key — the contract key
// the member pod's gate script reads — and is updated in place while the
// restore is pending (a re-presign after an operator restart must reach
// the member before it first starts).
func (r *EtcdClusterReconciler) projectRestore(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	remote client.Client, namespace string) (memberv1alpha1.MemberRestore, error) {

	url, err := r.restoreURL(ctx, q)
	if err != nil {
		return memberv1alpha1.MemberRestore{}, fmt.Errorf("resolving the restore snapshot URL: %w", err)
	}
	desired := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: restoreSecretName, Namespace: namespace},
		Data:       map[string][]byte{memberv1alpha1.RestoreSecretURLKey: []byte(url)},
	}
	var existing corev1.Secret
	err = remote.Get(ctx, client.ObjectKeyFromObject(desired), &existing)
	switch {
	case apierrors.IsNotFound(err):
		if err := remote.Create(ctx, desired); err != nil && !apierrors.IsAlreadyExists(err) {
			return memberv1alpha1.MemberRestore{}, fmt.Errorf("creating restore secret %s/%s: %w", namespace, restoreSecretName, err)
		}
	case err != nil:
		return memberv1alpha1.MemberRestore{}, fmt.Errorf("reading restore secret %s/%s: %w", namespace, restoreSecretName, err)
	case !equality.Semantic.DeepEqual(existing.Data, desired.Data):
		existing.Data = desired.Data
		if err := remote.Update(ctx, &existing); err != nil {
			return memberv1alpha1.MemberRestore{}, fmt.Errorf("updating restore secret %s/%s: %w", namespace, restoreSecretName, err)
		}
	}
	return memberv1alpha1.MemberRestore{SecretName: restoreSecretName}, nil
}

// finishSnapshotRestore completes a pending restore on the pass whose
// health gate the restored founding member cleared, and reports whether
// the quorum should requeue immediately toward spec.members: the next pass
// earns the founder's applied state (restoreFounderOnly keeps the quorum at
// its founder until then), and the growth itself is the ordinary placement
// and learner flows' — one plane admitted per pass. A quorum without a
// pending restore passes straight through.
func (r *EtcdClusterReconciler) finishSnapshotRestore(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement) (bool, error) {

	if !restorePending(q) {
		return false, nil
	}
	if err := r.completeSnapshotRestore(ctx, q, placements); err != nil {
		return false, err
	}
	return q.Spec.Members > 1, nil
}

// reportRestoreInProgress marks the restore pending while it runs: every
// pass that ends before the founding member reports healthy with a leader
// carries SnapshotRestored=False/Restoring, so the state is visible from
// the first pass, not only once the member is up.
func (r *EtcdClusterReconciler) reportRestoreInProgress(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) {
	if !restorePending(q) {
		return
	}
	setCondition(ctx, r, q, etcdclusterv1alpha1.ConditionSnapshotRestored, metav1.ConditionFalse, "Restoring",
		fmt.Sprintf("Restoring the quorum from %s onto its founding member; the quorum grows to %d members once the restore is done",
			redactURL(q.Spec.Restore.URL), q.Spec.Members))
}

// completeSnapshotRestore runs on the first pass whose health gate the
// restored founding member cleared: the snapshot is in the member's data
// directory, etcd is serving with a leader, so the short-lived restore
// Secret is deleted from the data plane (its absence makes the member
// pod's optional mount skip the restore on every later restart) and
// SnapshotRestored flips True. On the passes that follow, the founder earns
// the quorum's applied state and the quorum then grows to spec.members,
// through the ordinary placement and learner flows.
func (r *EtcdClusterReconciler) completeSnapshotRestore(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement) error {

	var founder *memberPlacement
	for i := range placements {
		if !placements[i].Retiring {
			founder = &placements[i]
			break
		}
	}
	if founder == nil {
		// No placement to attribute the restore to: the placement phase
		// owns that failure; nothing to complete here.
		return nil
	}
	remote, err := r.dataplaneClient(ctx, founder.DataPlane)
	if err != nil {
		return fmt.Errorf("resolving the founding member's data plane %s: %w", founder.DataPlane, err)
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Name:      restoreSecretName,
		Namespace: r.fleetNamespace(ctx, q),
	}}
	if err := remote.Delete(ctx, secret); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("deleting the restore secret from data plane %s: %w", founder.DataPlane, err)
	}
	msg := fmt.Sprintf("Restored the quorum from %s onto member %s",
		redactURL(q.Spec.Restore.URL), founder.Member)
	r.record(q, "Normal", "SnapshotRestored", msg)
	setCondition(ctx, r, q, etcdclusterv1alpha1.ConditionSnapshotRestored, metav1.ConditionTrue, reasonRestored, msg)
	logf.FromContext(ctx).Info("Snapshot restore complete", "member", founder.Member, "dataPlane", founder.DataPlane)
	return nil
}

// redactURL strips a URL's query string: presigned download URLs carry
// their SigV4 signature there, which must never reach a log, an event or a
// condition message.
func redactURL(raw string) string {
	if raw, _, found := strings.Cut(raw, "?"); found {
		return raw
	}
	return raw
}
