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
	"encoding/json"
	"fmt"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// inPlaceIntentAnnotation carries, on the EtcdCluster, the in-place step
// that is between its first destructive write and its successor's creation
// (#56): the JSON of an inPlaceIntent. replaceMemberForPatch writes it
// before it latches spec.retainData or deletes the predecessor, and clears
// it once the successor exists; recoverInPlaceIntent finishes whatever a
// pass that ended in between left undone.
const inPlaceIntentAnnotation = "etcd-multicluster.managed.openshift.io/in-place-intent"

// inPlaceIntent is everything a later pass needs to finish an in-place
// replacement without the predecessor: which Member, which predecessor
// (its UID tells the predecessor from an already-created successor), and
// the successor's whole spec — the image the step moves to (spec.image on
// a forward step, status.appliedImage on a rollback), the advertisement
// that pins a hostPath member to its node, and the claim templates the
// member was born with, which the plane's Dataplane may no longer carry.
type inPlaceIntent struct {
	DataPlane      string                    `json:"dataPlane"`
	Namespace      string                    `json:"namespace"`
	Member         string                    `json:"member"`
	PredecessorUID string                    `json:"predecessorUID"`
	TargetImage    string                    `json:"targetImage"`
	Spec           memberv1alpha1.MemberSpec `json:"spec"`
}

// newInPlaceIntent records the replacement of live by a successor of the
// same identity on targetImage. The successor keeps the member's identity —
// name, quorum, advertisement, data dir, zone, claim templates, TLS and
// ports — and carries only the new image. The Service is deliberately not
// retained: a changed NodePort re-adopts through the existing ADR-0030/0036
// path. The bootstrap list is deliberately NOT retained either: etcd
// validates the --initial-cluster member set against the membership
// restored from the retained WAL, and a list saved at the member's own join
// time names members that later replacements retired (and its own previous
// peer port), so the roll refreshes it from the live membership
// (refreshBootstrapList) before the gate opens. The successor is a fresh
// creation, not an in-place mutation, so it carries owner even when the
// predecessor was born before spec.owner existed (#53): the member
// webhook's immutability rule freezes the field only against updates.
func newInPlaceIntent(dataPlane string, live *memberv1alpha1.Member, targetImage string,
	owner memberv1alpha1.MemberOwner) *inPlaceIntent {

	spec := *live.Spec.DeepCopy()
	spec.Owner = owner
	return &inPlaceIntent{
		DataPlane:      dataPlane,
		Namespace:      live.Namespace,
		Member:         live.Name,
		PredecessorUID: string(live.UID),
		TargetImage:    targetImage,
		Spec:           spec,
	}
}

// successorMemberFromIntent is the one constructor of an in-place
// successor, for the step that creates it and for the recovery that
// finishes a step a pass left half done: the saved spec on the target
// image, carrying replaced-from — the predecessor UID the member pod's
// join-wipe keeps the retained data for, and that stepDeadlinePassed and
// MemberUpdated recognise a step's successor by.
func successorMemberFromIntent(intent *inPlaceIntent) *memberv1alpha1.Member {
	successor := &memberv1alpha1.Member{
		ObjectMeta: metav1.ObjectMeta{
			Name:        intent.Member,
			Namespace:   intent.Namespace,
			Annotations: map[string]string{memberv1alpha1.AnnotationReplacedFrom: intent.PredecessorUID},
		},
		Spec: *intent.Spec.DeepCopy(),
	}
	successor.Spec.Image = intent.TargetImage
	successor.Spec.RetainData = false
	successor.Spec.InitialCluster = nil
	return successor
}

// parseInPlaceIntent reads the quorum's in-place intent; ok is false when
// none is recorded.
func parseInPlaceIntent(q *etcdclusterv1alpha1.EtcdCluster) (*inPlaceIntent, bool, error) {
	raw, ok := q.Annotations[inPlaceIntentAnnotation]
	if !ok {
		return nil, false, nil
	}
	var intent inPlaceIntent
	if err := json.Unmarshal([]byte(raw), &intent); err != nil {
		return nil, true, fmt.Errorf("decoding the %s annotation: %w", inPlaceIntentAnnotation, err)
	}
	if intent.DataPlane == "" || intent.Namespace == "" || intent.Member == "" ||
		intent.PredecessorUID == "" || intent.TargetImage == "" {
		return nil, true, fmt.Errorf("the %s annotation is incomplete: dataPlane, namespace, member, "+
			"predecessorUID and targetImage are all required", inPlaceIntentAnnotation)
	}
	return &intent, true, nil
}

// setInPlaceIntent persists intent on the quorum before the step's first
// destructive write; an error means nothing destructive may follow.
func (r *EtcdClusterReconciler) setInPlaceIntent(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	intent *inPlaceIntent) error {

	raw, err := json.Marshal(intent)
	if err != nil {
		return fmt.Errorf("encoding the in-place intent for Member %s: %w", intent.Member, err)
	}
	value := string(raw)
	return r.patchInPlaceIntent(ctx, q, &value)
}

// clearInPlaceIntent removes the quorum's in-place intent; a quorum that
// carries none is left alone.
func (r *EtcdClusterReconciler) clearInPlaceIntent(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) error {
	if _, ok := q.Annotations[inPlaceIntentAnnotation]; !ok {
		return nil
	}
	return r.patchInPlaceIntent(ctx, q, nil)
}

// patchInPlaceIntent writes (value non-nil) or removes (nil) the intent
// annotation with a JSON merge patch of that one key.
func (r *EtcdClusterReconciler) patchInPlaceIntent(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	value *string) error {

	return r.patchQuorumAnnotation(ctx, q, inPlaceIntentAnnotation, value)
}

// patchQuorumAnnotation writes (value non-nil) or removes (nil) one
// metadata annotation on the quorum with a JSON merge patch of that single
// key — the unconditional writer the in-place intent (#56) uses; the
// drift-restart intent goes through swapDriftIntent's compare-and-swap
// instead (drift.go). The patch carries no resourceVersion precondition,
// so it cannot lose an optimistic-concurrency conflict and needs no retry,
// and it touches nothing else on the object.
//
// q is the pass's working copy, and its status may hold changes the pass
// has not persisted yet, so it is never replaced by the patch response:
// only the annotation is mirrored into it (mirrorQuorumMetadata carries
// the resourceVersion rules).
func (r *EtcdClusterReconciler) patchQuorumAnnotation(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	annotation string, value *string) error {

	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"annotations": map[string]*string{annotation: value},
		},
	})
	if err != nil {
		return err
	}
	server := &etcdclusterv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Namespace: q.Namespace, Name: q.Name},
	}
	if err := r.Patch(ctx, server, client.RawPatch(types.MergePatchType, patch)); err != nil {
		return fmt.Errorf("writing the %s annotation on EtcdCluster %s/%s: %w",
			annotation, q.Namespace, q.Name, err)
	}
	r.mirrorQuorumMetadata(q, server, annotation, value)
	return nil
}

// mirrorQuorumMetadata folds a metadata-annotation write's response into
// the pass's working copy q: the annotation itself, and the resourceVersion
// only when the server's status is still the one this pass last saw
// (statusBases) — the next persistStatus then writes without a conflict and
// still clobbers nothing. When another writer moved the status since, the
// stale resourceVersion is kept on purpose: the next status write conflicts
// and takes persistStatus's three-way merge, as it would have without the
// metadata write. Shared by the patch writer (in-place intent) and the CAS
// writer (drift-restart intent).
func (r *EtcdClusterReconciler) mirrorQuorumMetadata(q *etcdclusterv1alpha1.EtcdCluster,
	server *etcdclusterv1alpha1.EtcdCluster, annotation string, value *string) {

	if value == nil {
		delete(q.Annotations, annotation)
	} else {
		if q.Annotations == nil {
			q.Annotations = map[string]string{}
		}
		q.Annotations[annotation] = *value
	}
	if base := r.bases.base(q); base == nil || equality.Semantic.DeepEqual(server.Status, *base) {
		q.ResourceVersion = server.ResourceVersion
	}
}

// recoverInPlaceIntent finishes, or abandons, an in-place step that a pass
// left between persisting its intent and creating its successor — an
// operator restart, a lost API call, an expired context (#56). It runs
// right after rememberDataplanes and before resolvePlacements, so neither
// the projection (which would recreate the Member as a plain shell from
// the Dataplane's current templates, without replaced-from, on spec.image
// even mid-rollback) nor any other phase sees the half-done step. What the
// plane holds under the member's name decides:
//
//   - nothing: the predecessor is gone and its data retained, so the
//     successor is created from the intent, exactly as the step would have,
//     and the pass continues;
//   - a Member with another UID: the step's successor already exists, so
//     the intent is spent and cleared;
//   - the predecessor, neither latched nor deleting: the step never got to
//     its first destructive write, so the intent is cleared and the roll
//     retries the step on its own terms;
//   - the predecessor, latched or deleting: the step is finished up to the
//     delete and requeue is true — the caller ends the pass, because the
//     projection must not race a terminating predecessor; a later pass
//     finds nothing and creates the successor.
//
// An intent that cannot be decoded, or whose Dataplane is gone, can never
// be finished: it is reported and cleared so it cannot wedge the quorum.
//
// The recovery runs before the pass resolves a pending drift restart
// (#68), so it splits on what it writes. While a drift-restart record
// stands — readable or not — the one destructive replay, deleting a live
// latched predecessor, does not run: the predecessor keeps serving and the
// pass continues, so the drift restart can still be proven and released;
// the first pass after that resumes the step at the deletion. Everything
// else still runs, because none of it disrupts a serving member: clearing
// a spent, unlatched or unfinishable intent, waiting out a predecessor
// already terminating, and creating the successor of a predecessor that is
// already gone — which restores a missing member from its retained data,
// where leaving it to the projection would recreate it as a plain shell
// that does not keep that data.
func (r *EtcdClusterReconciler) recoverInPlaceIntent(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) (bool, error) {
	intent, ok, err := parseInPlaceIntent(q)
	if !ok {
		return false, nil
	}
	log := logf.FromContext(ctx)
	if err != nil {
		r.record(q, "Warning", "InPlaceIntentInvalid", fmt.Sprintf("Discarding an unreadable in-place intent: %v", err))
		return false, r.clearInPlaceIntent(ctx, q)
	}
	log = log.WithValues("member", intent.Member, "dataplane", intent.DataPlane, "predecessorUID", intent.PredecessorUID)

	var dp etcdclusterv1alpha1.Dataplane
	if err := r.Get(ctx, client.ObjectKey{Name: intent.DataPlane}, &dp); err != nil {
		if apierrors.IsNotFound(err) {
			log.Info("Discarded the in-place intent of a member whose Dataplane is gone")
			return false, r.clearInPlaceIntent(ctx, q)
		}
		return false, fmt.Errorf("reading Dataplane %s during in-place recovery: %w", intent.DataPlane, err)
	}
	remote, err := r.dataplane.dpClient(ctx, r.freshReader(), &dp)
	if err != nil {
		return false, err
	}

	var live memberv1alpha1.Member
	err = remote.Get(ctx, client.ObjectKey{Namespace: intent.Namespace, Name: intent.Member}, &live)
	switch {
	case apierrors.IsNotFound(err):
		// THE #56 window: the predecessor is gone, its data retained, and no
		// successor was created.
		err := remote.Create(ctx, successorMemberFromIntent(intent))
		if apierrors.IsAlreadyExists(err) {
			// Created since the read: the next pass reads it and clears the
			// intent as spent.
			return true, nil
		}
		if err != nil {
			return false, fmt.Errorf("creating successor Member %s on %s during in-place recovery: %w",
				intent.Member, intent.TargetImage, err)
		}
		log.Info("Recovered an interrupted in-place replacement", "image", intent.TargetImage)
		r.record(q, "Normal", "MemberReplacedInPlace", fmt.Sprintf(
			"Recovered in-place replacement of member %s on %s, data retained (predecessor UID %s)",
			intent.Member, intent.TargetImage, intent.PredecessorUID))
		return false, r.clearInPlaceIntent(ctx, q)
	case err != nil:
		return false, fmt.Errorf("reading Member %s during in-place recovery: %w", intent.Member, err)
	case string(live.UID) != intent.PredecessorUID:
		log.V(1).Info("Cleared a spent in-place intent: the successor exists")
		return false, r.clearInPlaceIntent(ctx, q)
	case !live.Spec.RetainData && live.DeletionTimestamp.IsZero():
		log.Info("Cleared an in-place intent whose step never latched retention; the roll retries the step")
		return false, r.clearInPlaceIntent(ctx, q)
	}

	// The predecessor is latched or terminating: finish the delete, and let
	// a later pass create the successor once the finalizer has released the
	// retained data.
	if !live.DeletionTimestamp.IsZero() {
		log.V(1).Info("Waiting for the in-place predecessor's finalizer to release its retained data")
		return true, nil
	}
	if driftRestartPending(q) {
		log.Info("Held the in-place predecessor's deletion behind a pending drift restart")
		return false, nil
	}
	if err := remote.Delete(ctx, &live); err != nil && !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("deleting Member %s during in-place recovery: %w", intent.Member, err)
	}
	log.Info("Resumed an interrupted in-place replacement at the predecessor's deletion")
	return true, nil
}
