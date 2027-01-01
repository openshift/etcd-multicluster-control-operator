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
	"errors"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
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

// inPlaceStepAnnotation carries, on the EtcdCluster, the durable identity of
// the CURRENT in-place step (#15): the member its successor replaces and the
// predecessor UID the successor's replaced-from annotation names. The intent
// annotation bounds only the window between a step's first destructive write
// and its successor's creation; the step record outlives it — it is written
// together with the intent, before the first destructive write, and stays
// until the successor's gate holds — because a rollback must act on exactly
// the successor of the current step: a previous step's healthy successor that
// merely lacks fresh proof of its configuration is never the recovery's to
// touch, and a stalled member no recorded step identifies is reported, never
// acted on (#15).
const inPlaceStepAnnotation = "etcd-multicluster.managed.openshift.io/in-place-step"

// inPlaceStep is the durable identity of the current in-place step (#15):
// the successor's member name and the predecessor UID its replaced-from
// annotation carries — the pair that identifies the one member a rollback
// may act on, for as long as the step is in flight — plus, once the step
// created it, the successor's exact UID, and, for a pinned member, the
// binding proof the forward step captured from the SERVING predecessor
// before its first destructive write. The last two are the rollback's own
// authority (verifyRollbackAuthority): a pinned successor that never
// scheduled has no binding of its own to prove, so the rollback is bound to
// what the predecessor proved, and to exactly the successor UID the step
// created — never to a successor's labels, a same-name replacement, or a
// timeout alone.
type inPlaceStep struct {
	Member         string `json:"member"`
	PredecessorUID string `json:"predecessorUID"`
	// SuccessorUID is the UID the plane admitted for the successor this
	// step created, recorded from the create's own response (or, after a
	// crash, from the one Member that is exactly the intent's successor).
	SuccessorUID string `json:"successorUID,omitempty"`
	// Binding is the forward step's proof of the predecessor's standing,
	// pinned render; empty for an unpinned (legacy-render) member.
	Binding *retainedBinding `json:"binding,omitempty"`
}

// retainedBinding is the durable proof a pinned in-place step captures from
// its SERVING predecessor before the first destructive write (#15), and the
// only evidence a later rollback of that step may act on: the quorum and
// data-plane identity it was observed under, the node the predecessor's
// render was actually bound to and that node's architecture, the zone, the
// pin, the exact workload the predecessor ran there (image and effective
// configuration — what a rollback restores), and the retained storage: the
// hostPath data dir on that node, or the data claim's name, UID and bound
// volume. A rollback that cannot match every element against the live
// objects is refused, and refused without any write.
type retainedBinding struct {
	QuorumUID  string                                `json:"quorumUID"`
	PlaneID    string                                `json:"planeID"`
	Node       string                                `json:"node"`
	Arch       string                                `json:"arch"`
	Zone       string                                `json:"zone,omitempty"`
	Pin        []string                              `json:"pin"`
	Image      string                                `json:"image"`
	Config     *memberv1alpha1.MemberEffectiveConfig `json:"config,omitempty"`
	DataDir    string                                `json:"dataDir,omitempty"`
	ClaimName  string                                `json:"claimName,omitempty"`
	ClaimUID   string                                `json:"claimUID,omitempty"`
	VolumeName string                                `json:"volumeName,omitempty"`
}

// stepFor renders the step record of an intent: the successor the intent
// will create is identified by its member name and the predecessor UID its
// replaced-from annotation will carry, with the binding proof the intent
// carries.
func stepFor(intent *inPlaceIntent) *inPlaceStep {
	return &inPlaceStep{Member: intent.Member, PredecessorUID: intent.PredecessorUID, Binding: intent.Binding}
}

// stepOwns reports whether qm is the successor the recorded step names: the
// same member, carrying the replaced-from record of the step's predecessor.
// A same-name object without that lineage is not the step's successor — it
// is a replacement nobody recorded, and the watchdog refuses it.
func stepOwns(step *inPlaceStep, qm *memberv1alpha1.Member) bool {
	return qm.Name == step.Member &&
		qm.Annotations[memberv1alpha1.AnnotationReplacedFrom] == step.PredecessorUID
}

// parseInPlaceStep reads the quorum's current-step record; ok is false when
// none is recorded.
func parseInPlaceStep(q *etcdclusterv1alpha1.EtcdCluster) (*inPlaceStep, bool, error) {
	raw, ok := q.Annotations[inPlaceStepAnnotation]
	if !ok {
		return nil, false, nil
	}
	var step inPlaceStep
	if err := json.Unmarshal([]byte(raw), &step); err != nil {
		return nil, true, fmt.Errorf("decoding the %s annotation: %w", inPlaceStepAnnotation, err)
	}
	if step.Member == "" || step.PredecessorUID == "" {
		return nil, true, fmt.Errorf("the %s annotation is incomplete: member and predecessorUID are both required",
			inPlaceStepAnnotation)
	}
	return &step, true, nil
}

// inPlaceIntent is everything a later pass needs to finish an in-place
// replacement without the predecessor: which Member, which predecessor
// (its UID tells the predecessor from an already-created successor), and
// the successor's whole spec — the image the step moves to (spec.image on
// a forward step, status.appliedImage on a rollback), the effective
// configuration it moves to (#15: the canonical target on a forward step,
// the applied configuration on a rollback), the advertisement that pins a
// hostPath member to its node, and the claim templates the member was
// born with, which the plane's Dataplane may no longer carry.
type inPlaceIntent struct {
	DataPlane      string                                `json:"dataPlane"`
	Namespace      string                                `json:"namespace"`
	Member         string                                `json:"member"`
	PredecessorUID string                                `json:"predecessorUID"`
	TargetImage    string                                `json:"targetImage"`
	TargetConfig   *memberv1alpha1.MemberEffectiveConfig `json:"targetConfig,omitempty"`
	Spec           memberv1alpha1.MemberSpec             `json:"spec"`
	// Binding is the pinned step's retained-binding proof (#15), carried
	// into the step record the same patch writes.
	Binding *retainedBinding `json:"binding,omitempty"`
	// RetainedDataOf is set on a ROLLBACK's intent (#15): the UID the failed
	// successor replaced. A failed successor whose pod never ran never
	// re-marked the retained data, which still carries that UID's marker,
	// so the rollback successor carries it (retainedDataOfAnnotation) for
	// the member pod's data wipe to keep that data instead of wiping it.
	RetainedDataOf string `json:"retainedDataOf,omitempty"`
	// LatchedUID is set on a ROLLBACK's intent (#15) once the retention
	// latch is observed on the failed successor it replaces: that exact
	// UID. It is written after the latch and before the delete, so a later
	// pass that finds the name empty can tell a latched-then-deleted failed
	// successor (its data retained) from one that vanished unlatched (its
	// data cleaned as usual), and never recreates a member on the latter.
	// It is the whole proof only for a step that recorded no data claim: a
	// pinned PVC-backed step's recreation is judged on the live claim too
	// (rollbackRetentionProven), which the latch cannot attest.
	LatchedUID string `json:"latchedUID,omitempty"`
}

// rollback reports whether the intent records a rollback (#15): only a
// rollback carries the UID whose retained data its successor keeps.
func (intent *inPlaceIntent) rollback() bool {
	return intent.RetainedDataOf != ""
}

// forwardStepOf is the step record of the FORWARD step a rollback intent
// reverts (#15): its successor — the rollback's predecessor, by UID — and
// the predecessor that successor replaced, with the binding proof. A
// pinned rollback's intent is written only after verifyRollbackAuthority
// matched exactly that record against the live failed successor (its
// member, its replaced-from lineage, its UID and the binding the intent
// carries), so the record is the one the rollback's own intent write
// displaced; it is what lets a rollback that never latched be re-judged on
// the same proof. An unpinned rollback was judged on that exact UID and
// lineage too, so its record names no more than the watchdog acted on.
func forwardStepOf(intent *inPlaceIntent) *inPlaceStep {
	return &inPlaceStep{
		Member:         intent.Member,
		PredecessorUID: intent.RetainedDataOf,
		SuccessorUID:   intent.PredecessorUID,
		Binding:        intent.Binding,
	}
}

// retainedDataOfAnnotation names, on an in-place rollback's successor, the
// UID of the member whose retained data it may also keep (#15): mirrored
// from the member operator's published identifier, read by its data wipe.
const retainedDataOfAnnotation = "etcd-multicluster.managed.openshift.io/retained-data-of"

// newInPlaceIntent records the replacement of live by a successor of the
// same identity on targetImage and targetConfig (#15). The successor keeps
// the member's identity — name, quorum, advertisement, data dir, zone,
// claim templates, TLS and ports — and carries only the new image and
// effective configuration. The Service is deliberately not retained: a
// changed NodePort re-adopts through the existing ADR-0030/0036 path. The
// bootstrap list is deliberately NOT retained either: etcd validates the
// --initial-cluster member set against the membership restored from the
// retained WAL, and a list saved at the member's own join time names
// members that later replacements retired (and its own previous peer
// port), so the roll refreshes it from the live membership
// (refreshBootstrapList) before the gate opens. The successor is a fresh
// creation, not an in-place mutation, so it carries owner even when the
// predecessor was born before spec.owner existed (#53): the member
// webhook's immutability rule freezes the field only against updates.
func newInPlaceIntent(dataPlane string, live *memberv1alpha1.Member, targetImage string,
	targetConfig *memberv1alpha1.MemberEffectiveConfig, owner memberv1alpha1.MemberOwner) *inPlaceIntent {

	spec := *live.Spec.DeepCopy()
	spec.Owner = owner
	return &inPlaceIntent{
		DataPlane:      dataPlane,
		Namespace:      live.Namespace,
		Member:         live.Name,
		PredecessorUID: string(live.UID),
		TargetImage:    targetImage,
		TargetConfig:   targetConfig,
		Spec:           spec,
	}
}

// successorMemberFromIntent is the one constructor of an in-place
// successor, for the step that creates it and for the recovery that
// finishes a step a pass left half done: the saved spec on the target
// image and effective configuration (#15), carrying replaced-from — the
// predecessor UID the member pod's join-wipe keeps the retained data for,
// and that stepDeadlinePassed and MemberUpdated recognise a step's
// successor by. An intent recorded before #15 carried no target
// configuration; its successor's stays unset, which is the legacy render
// the step that recorded it would have created.
func successorMemberFromIntent(intent *inPlaceIntent) *memberv1alpha1.Member {
	successor := &memberv1alpha1.Member{
		ObjectMeta: metav1.ObjectMeta{
			Name:        intent.Member,
			Namespace:   intent.Namespace,
			Annotations: map[string]string{memberv1alpha1.AnnotationReplacedFrom: intent.PredecessorUID},
		},
		Spec: *intent.Spec.DeepCopy(),
	}
	if intent.RetainedDataOf != "" {
		successor.Annotations[retainedDataOfAnnotation] = intent.RetainedDataOf
	}
	successor.Spec.Image = intent.TargetImage
	successor.Spec.EffectiveConfig = intent.TargetConfig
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
// destructive write; an error means nothing destructive may follow. The same
// patch records the step's identity (#15) — the successor the intent will
// create, named by its member and the predecessor UID its replaced-from
// annotation will carry — so the anchor that binds the watchdog's rollback
// to exactly the current step's successor exists before anything destructive
// happens, and a pass that ends anywhere between the write and the successor
// leaves it behind.
func (r *EtcdClusterReconciler) setInPlaceIntent(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	intent *inPlaceIntent) error {

	raw, err := json.Marshal(intent)
	if err != nil {
		return fmt.Errorf("encoding the in-place intent for Member %s: %w", intent.Member, err)
	}
	intentValue := string(raw)
	stepValue, err := json.Marshal(stepFor(intent))
	if err != nil {
		return fmt.Errorf("encoding the in-place step record for Member %s: %w", intent.Member, err)
	}
	step := string(stepValue)
	return r.patchQuorumAnnotations(ctx, q, map[string]*string{
		inPlaceIntentAnnotation: &intentValue,
		inPlaceStepAnnotation:   &step,
	})
}

// recordStepSuccessor completes the step record with the exact UID of the
// successor the step created (#15), keeping the binding proof the intent
// carried: from here on a rollback may act on that UID and on no other
// object under the name. The write is fenced to the quorum this pass holds.
// It runs while the intent is still recorded, so a pass that ends before it
// leaves the intent behind and the recovery records the UID instead.
func (r *EtcdClusterReconciler) recordStepSuccessor(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	intent *inPlaceIntent, successor types.UID) error {

	if successor == "" {
		return fmt.Errorf("the successor Member %s carries no admitted UID: the step record cannot name it", intent.Member)
	}
	step := stepFor(intent)
	step.SuccessorUID = string(successor)
	raw, err := json.Marshal(step)
	if err != nil {
		return fmt.Errorf("encoding the in-place step record for Member %s: %w", intent.Member, err)
	}
	value := string(raw)
	return r.patchQuorumAnnotations(ctx, q, map[string]*string{inPlaceStepAnnotation: &value})
}

// successorMatchesIntent reports whether a Member under the step's name is
// EXACTLY the successor the intent describes (#15): the step's lineage and
// every identity field the intent fixed — quorum, member name, image,
// effective configuration, pin, data dir, zone, claim templates by name and
// owner. Only such an object's UID may be recorded as the step's successor
// after a crash between its create and the record; anything less is not
// attributable and is never named.
func successorMatchesIntent(live *memberv1alpha1.Member, intent *inPlaceIntent) bool {
	want := successorMemberFromIntent(intent)
	if live.Annotations[memberv1alpha1.AnnotationReplacedFrom] != intent.PredecessorUID || live.UID == "" {
		return false
	}
	claims := func(m *memberv1alpha1.Member) []string {
		names := make([]string, 0, len(m.Spec.VolumeClaimTemplates))
		for _, t := range m.Spec.VolumeClaimTemplates {
			names = append(names, t.Name)
		}
		return names
	}
	return live.Spec.QuorumName == want.Spec.QuorumName &&
		live.Spec.MemberName == want.Spec.MemberName &&
		live.Spec.Image == want.Spec.Image &&
		equality.Semantic.DeepEqual(live.Spec.EffectiveConfig, want.Spec.EffectiveConfig) &&
		slices.Equal(live.Spec.VerifiedArchitectures, want.Spec.VerifiedArchitectures) &&
		live.Spec.DataDir == want.Spec.DataDir &&
		live.Spec.Zone == want.Spec.Zone &&
		slices.Equal(claims(live), claims(want)) &&
		equality.Semantic.DeepEqual(live.Spec.Owner, want.Spec.Owner)
}

// recordRollbackLatch completes a rollback's intent with the UID its
// retention latch landed on (#15), before the delete: the evidence a later
// pass needs to recreate the rollback's successor once the name is empty.
// The write is fenced to the quorum this pass holds and to the exact intent
// value it read.
func (r *EtcdClusterReconciler) recordRollbackLatch(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	intent *inPlaceIntent, latched types.UID) error {

	if latched == "" || string(latched) != intent.PredecessorUID {
		return fmt.Errorf("the retention latch of Member %s landed on UID %q, not the rollback's predecessor %s",
			intent.Member, latched, intent.PredecessorUID)
	}
	if intent.LatchedUID == string(latched) {
		return nil
	}
	recorded := *intent
	recorded.LatchedUID = string(latched)
	raw, err := json.Marshal(&recorded)
	if err != nil {
		return fmt.Errorf("encoding the in-place intent for Member %s: %w", intent.Member, err)
	}
	value := string(raw)
	if err := r.swapQuorumAnnotations(ctx, q, map[string]*string{inPlaceIntentAnnotation: &value}); err != nil {
		return err
	}
	intent.LatchedUID = recorded.LatchedUID
	return nil
}

// abandonRollbackIntent unwinds a rollback that never latched its failed
// successor (#15): the rollback's intent goes, and the step record goes
// back to the forward step's (forwardStepOf) — the record the rollback's
// own intent write displaced — so the exact failed successor stays
// anchored with the proof a rollback of it needs, and a same-name object
// of another UID stays refused. Nothing on the plane is touched; the
// watchdog re-judges the failed successor on that proof, with every gate,
// on a later pass. The swap is fenced to the quorum this pass holds and to
// the exact intent and step values it read: another actor's newer record is
// never dropped or overwritten.
func (r *EtcdClusterReconciler) abandonRollbackIntent(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	intent *inPlaceIntent) error {

	raw, err := json.Marshal(forwardStepOf(intent))
	if err != nil {
		return fmt.Errorf("encoding the in-place step record for Member %s: %w", intent.Member, err)
	}
	step := string(raw)
	return r.swapQuorumAnnotations(ctx, q, map[string]*string{
		inPlaceIntentAnnotation: nil,
		inPlaceStepAnnotation:   &step,
	})
}

// clearInPlaceIntent removes the quorum's in-place intent; a quorum that
// carries none is left alone. The step record is deliberately kept: it
// anchors the successor the step created until the successor's gate holds
// (#15).
func (r *EtcdClusterReconciler) clearInPlaceIntent(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) error {
	if _, ok := q.Annotations[inPlaceIntentAnnotation]; !ok {
		return nil
	}
	return r.patchQuorumAnnotations(ctx, q, map[string]*string{inPlaceIntentAnnotation: nil})
}

// clearInPlaceStep removes the quorum's current-step record; a quorum that
// carries none is left alone.
func (r *EtcdClusterReconciler) clearInPlaceStep(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) error {
	if _, ok := q.Annotations[inPlaceStepAnnotation]; !ok {
		return nil
	}
	return r.patchQuorumAnnotations(ctx, q, map[string]*string{inPlaceStepAnnotation: nil})
}

// clearStepAndIntent removes both the intent and the current-step record: a
// step that can never be attributed — an intent that cannot be decoded, a
// Dataplane that is gone, a member whose name neither its predecessor nor
// its successor holds, or a step that never latched retention and will be
// retried on its own terms — leaves no anchor behind either (#15): the
// watchdog never acts on a step it cannot identify.
func (r *EtcdClusterReconciler) clearStepAndIntent(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) error {
	_, hasIntent := q.Annotations[inPlaceIntentAnnotation]
	_, hasStep := q.Annotations[inPlaceStepAnnotation]
	if !hasIntent && !hasStep {
		return nil
	}
	values := map[string]*string{}
	if hasIntent {
		values[inPlaceIntentAnnotation] = nil
	}
	if hasStep {
		values[inPlaceStepAnnotation] = nil
	}
	return r.patchQuorumAnnotations(ctx, q, values)
}

// errQuorumAnnotationsMoved marks an annotation write the server refused
// because the quorum is not the one this pass holds, or a record this pass
// meant to remove is no longer the value it read (#15): a same-name
// replacement EtcdCluster is never annotated, and another actor's newer
// intent or step record is never dropped. The pass ends and the next one
// reads the live object.
var errQuorumAnnotationsMoved = errors.New("the quorum's in-place records are not the ones this pass read")

// patchQuorumAnnotations writes (value non-nil) or removes (nil) the given
// annotation keys, touching nothing else on the object and carrying no
// resourceVersion precondition, so an unrelated status write never makes it
// conflict. Both forms are fenced to the quorum this pass holds (#15):
//
//   - a write is a JSON merge patch that also carries the pass's
//     metadata.uid; uid is immutable, so the server refuses the patch
//     against a same-name replacement instead of annotating it;
//   - a removal is a JSON patch that tests metadata.uid and, for every key,
//     the EXACT value this pass read (or wrote) before removing it: a newer
//     intent or step record another actor wrote since is never dropped.
//
// A refused fence returns errQuorumAnnotationsMoved and mirrors nothing.
//
// q is the pass's working copy, and its status may hold changes the pass
// has not persisted yet, so it is never replaced by the patch response:
// only the annotations are mirrored into it. Its resourceVersion advances to
// the response's only when the server's status is still the one this pass
// last saw (statusBases) — the next persistStatus then writes without a
// conflict and still clobbers nothing. When another writer moved the status
// since, the stale resourceVersion is kept on purpose: the next status write
// conflicts and takes persistStatus's three-way merge, as it would have
// without this patch.
func (r *EtcdClusterReconciler) patchQuorumAnnotations(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	values map[string]*string) error {

	keys := make([]string, 0, len(values))
	removeOnly := true
	for k, v := range values {
		keys = append(keys, k)
		if v != nil {
			removeOnly = false
		}
	}
	slices.Sort(keys)

	var patch client.Patch
	if removeOnly {
		fenced, err := fencedAnnotationPatch(q, keys, values)
		if err != nil || fenced == nil {
			return err
		}
		patch = fenced
	} else {
		metadata := map[string]any{"annotations": values}
		if q.UID != "" {
			metadata["uid"] = string(q.UID)
		}
		raw, err := json.Marshal(map[string]any{"metadata": metadata})
		if err != nil {
			return err
		}
		patch = client.RawPatch(types.MergePatchType, raw)
	}
	return r.applyQuorumAnnotations(ctx, q, keys, values, patch)
}

// swapQuorumAnnotations writes (value non-nil) or removes (nil) the given
// annotation keys as ONE JSON patch fenced like a removal (#15): it tests
// metadata.uid and, for every key this pass read, the EXACT value it read
// before replacing or removing it; a key the pass did not read is added. A
// record another actor wrote or changed since the read is never replaced or
// dropped, and the whole swap lands or none of it does. A refused fence
// returns errQuorumAnnotationsMoved and mirrors nothing.
func (r *EtcdClusterReconciler) swapQuorumAnnotations(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	values map[string]*string) error {

	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	patch, err := fencedAnnotationPatch(q, keys, values)
	if err != nil || patch == nil {
		return err
	}
	return r.applyQuorumAnnotations(ctx, q, keys, values, patch)
}

// fencedAnnotationPatch renders the value-fenced JSON patch of
// patchQuorumAnnotations' removal form and swapQuorumAnnotations: a test of
// metadata.uid, then per key — in keys order — a test of the value the pass
// read followed by its replace (non-nil) or remove (nil), or an add for a
// non-nil value under a key the pass did not read. A nil value under a key
// the pass did not read is nothing of the pass's to remove. A patch that
// would change nothing is nil.
func fencedAnnotationPatch(q *etcdclusterv1alpha1.EtcdCluster, keys []string,
	values map[string]*string) (client.Patch, error) {

	ops := []jsonPatchOp{}
	if q.UID != "" {
		ops = append(ops, jsonPatchOp{Op: jsonPatchTest, Path: "/metadata/uid", Value: new(string(q.UID))})
	}
	changes := 0
	for _, key := range keys {
		value := values[key]
		read, ok := q.Annotations[key]
		path := "/metadata/annotations/" + jsonPointerEscape(key)
		switch {
		case ok && value == nil:
			ops = append(ops,
				jsonPatchOp{Op: jsonPatchTest, Path: path, Value: new(read)},
				jsonPatchOp{Op: jsonPatchRemove, Path: path})
		case ok:
			ops = append(ops,
				jsonPatchOp{Op: jsonPatchTest, Path: path, Value: new(read)},
				jsonPatchOp{Op: jsonPatchReplace, Path: path, Value: value})
		case value != nil:
			if len(q.Annotations) == 0 {
				// Creating the map would replace whatever annotations the
				// server holds now: a fenced write always follows a read of
				// the in-place records it swaps.
				return nil, fmt.Errorf("%w: no annotation was read on EtcdCluster %s/%s to fence the %s write against",
					errQuorumAnnotationsMoved, q.Namespace, q.Name, key)
			}
			ops = append(ops, jsonPatchOp{Op: jsonPatchAdd, Path: path, Value: value})
		default:
			continue // nothing this pass read under the key: nothing of ours to remove
		}
		changes++
	}
	if changes == 0 {
		return nil, nil
	}
	raw, err := json.Marshal(ops)
	if err != nil {
		return nil, err
	}
	return client.RawPatch(types.JSONPatchType, raw), nil
}

// applyQuorumAnnotations sends an annotation patch fenced to the quorum this
// pass holds and mirrors the result into q (patchQuorumAnnotations).
func (r *EtcdClusterReconciler) applyQuorumAnnotations(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	keys []string, values map[string]*string, patch client.Patch) error {

	server := &etcdclusterv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Namespace: q.Namespace, Name: q.Name},
	}
	if err := r.Patch(ctx, server, patch); err != nil {
		if apierrors.IsInvalid(err) || apierrors.IsConflict(err) {
			return fmt.Errorf("%w: writing the %s annotation(s) on EtcdCluster %s/%s: %w",
				errQuorumAnnotationsMoved, strings.Join(keys, ", "), q.Namespace, q.Name, err)
		}
		return fmt.Errorf("writing the %s annotation(s) on EtcdCluster %s/%s: %w",
			strings.Join(keys, ", "), q.Namespace, q.Name, err)
	}
	r.mirrorQuorumAnnotations(q, server, values)
	return nil
}

// mirrorQuorumMetadata folds a single-annotation write's response into the
// pass's working copy q (mirrorQuorumAnnotations): the CAS writer of the
// drift-restart intent (#68, drift.go) uses it.
func (r *EtcdClusterReconciler) mirrorQuorumMetadata(q *etcdclusterv1alpha1.EtcdCluster,
	server *etcdclusterv1alpha1.EtcdCluster, annotation string, value *string) {

	r.mirrorQuorumAnnotations(q, server, map[string]*string{annotation: value})
}

// mirrorQuorumAnnotations folds a metadata-annotation write's response into
// the pass's working copy q: the annotations themselves, and the
// resourceVersion only when the server's status is still the one this pass
// last saw (statusBases) — the next persistStatus then writes without a
// conflict and still clobbers nothing. When another writer moved the status
// since, the stale resourceVersion is kept on purpose: the next status write
// conflicts and takes persistStatus's three-way merge, as it would have
// without the metadata write. Shared by the fenced in-place writers (#15)
// and the drift-restart intent's CAS writer (#68).
func (r *EtcdClusterReconciler) mirrorQuorumAnnotations(q *etcdclusterv1alpha1.EtcdCluster,
	server *etcdclusterv1alpha1.EtcdCluster, values map[string]*string) {

	for key, value := range values {
		if value == nil {
			delete(q.Annotations, key)
		} else {
			if q.Annotations == nil {
				q.Annotations = map[string]string{}
			}
			q.Annotations[key] = *value
		}
	}
	if base := r.bases.base(q); base == nil || equality.Semantic.DeepEqual(server.Status, *base) {
		q.ResourceVersion = server.ResourceVersion
	}
}

// The JSON patch (RFC 6902) operations the annotation fence uses.
const (
	jsonPatchTest    = "test"
	jsonPatchRemove  = "remove"
	jsonPatchReplace = "replace"
	jsonPatchAdd     = "add"
)

// jsonPatchOp is one RFC 6902 operation. Value is a pointer so that a test
// against an empty string still encodes "value":"", while a remove, which
// takes no value, encodes none.
type jsonPatchOp struct {
	Op    string  `json:"op"`
	Path  string  `json:"path"`
	Value *string `json:"value,omitempty"`
}

// jsonPointerEscape renders one JSON-pointer reference token (RFC 6901): an
// annotation key carries a '/', which a JSON patch path must spell "~1".
func jsonPointerEscape(token string) string {
	return strings.ReplaceAll(strings.ReplaceAll(token, "~", "~0"), "/", "~1")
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
//     and the pass continues — for a rollback only on proof the failed
//     successor's data survived (rollbackRetentionProven, #15); without it
//     nothing is created, the hold is reported and requeue is true;
//   - a Member with another UID that carries the step's replaced-from: the
//     step's successor already exists, so the intent is spent and cleared —
//     the step record stays, anchoring the successor until its gate holds
//     (#15);
//   - a Member with another UID that carries no such lineage: the step can
//     never be attributed, so both the intent and the step record are
//     cleared (#15) — a rollback's step record instead goes back to the
//     forward step's, which names the failed successor's exact UID;
//   - the predecessor, neither latched nor deleting: the step never got to
//     its first destructive write, so the intent and the step record are
//     cleared and the roll retries the step on its own terms — a rollback
//     is abandoned the same way, but the forward step's record comes back
//     (abandonRollbackIntent), so the watchdog re-judges the same failed
//     successor on the same proof;
//   - the predecessor, latched or deleting: the step is finished up to the
//     delete and requeue is true — the caller ends the pass, because the
//     projection must not race a terminating predecessor; a later pass
//     finds nothing and creates the successor. A rollback's observed latch
//     is recorded first (recordRollbackLatch). A pinned rollback's NEW
//     delete is held, the intent kept, until fresh evidence stands: the
//     exact latched target on its recorded storage (latchedTargetWhy) and
//     a verified majority of the other voters (replaySurvivorsWhy); a
//     delete already in flight is only waited out.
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
	requeue, err := r.recoverInPlaceIntentReporting(ctx, q, new(bool))
	if errors.Is(err, errInPlaceDeleteWaiting) {
		return true, nil
	}
	return requeue, err
}

// recoverInPlaceIntentReporting is recoverInPlaceIntent that also reports,
// through pinnedHold (never nil), whether the requeue is a pinned
// rollback's NEW delete held for fresh evidence (holdPinnedReplayDelete):
// the one hold after which the pass may still observe the quorum. Every
// other requeue — a terminating predecessor, a delete just dispatched, a
// successor created since the read, an unproven retention — reports false.
func (r *EtcdClusterReconciler) recoverInPlaceIntentReporting(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	pinnedHold *bool) (bool, error) {

	intent, ok, err := parseInPlaceIntent(q)
	if !ok {
		return false, nil
	}
	log := logf.FromContext(ctx)
	if err != nil {
		r.record(q, "Warning", "InPlaceIntentInvalid", fmt.Sprintf("Discarding an unreadable in-place intent: %v", err))
		return false, r.clearStepAndIntent(ctx, q)
	}
	log = log.WithValues("member", intent.Member, "dataplane", intent.DataPlane, "predecessorUID", intent.PredecessorUID)

	var dp etcdclusterv1alpha1.Dataplane
	if err := r.Get(ctx, client.ObjectKey{Name: intent.DataPlane}, &dp); err != nil {
		if apierrors.IsNotFound(err) {
			log.Info("Discarded the in-place intent of a member whose Dataplane is gone")
			return false, r.clearStepAndIntent(ctx, q)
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
		return r.recreateInPlaceSuccessor(ctx, q, remote, intent)
	case err != nil:
		return false, fmt.Errorf("reading Member %s during in-place recovery: %w", intent.Member, err)
	case string(live.UID) != intent.PredecessorUID:
		if live.Annotations[memberv1alpha1.AnnotationReplacedFrom] == intent.PredecessorUID {
			// The step's successor exists: the intent is spent, but the step
			// record stays — it is what identifies the successor as the
			// current step's until the successor's gate holds (#15). A pass
			// that ended between the successor's create and its record left
			// the UID unnamed: it is recorded now, but only for the object
			// that is exactly the intent's successor; anything else stays
			// unnamed, and a rollback of it is refused for want of proof.
			if successorMatchesIntent(&live, intent) {
				if err := r.recordStepSuccessor(ctx, q, intent, live.UID); err != nil {
					return false, err
				}
			} else {
				log.Info("The member's name holds a successor that is not exactly the intent's; its UID is not recorded as the step's",
					"uid", live.UID)
			}
			log.V(1).Info("Cleared a spent in-place intent: the successor exists")
			return false, r.clearInPlaceIntent(ctx, q)
		}
		if intent.rollback() {
			// A rollback whose failed successor was replaced under the name
			// (#15): the rollback goes, and the forward step's record comes
			// back — it names the failed successor's exact UID, so the
			// replacement is refused by it rather than judged without it.
			log.Info("Abandoned an in-place rollback whose failed successor was replaced under the name; the forward step's record is restored",
				"uid", live.UID)
			return false, r.abandonRollbackIntent(ctx, q, intent)
		}
		// The name holds an object that is neither the predecessor nor its
		// successor: the step's outcome can never be attributed to a Member
		// this operator identified, so the anchor goes with the intent — the
		// watchdog never guesses (#15).
		log.Info("Cleared an unattributable in-place intent: the member's name is held by neither its predecessor nor its successor")
		return false, r.clearStepAndIntent(ctx, q)
	case !live.Spec.RetainData && live.DeletionTimestamp.IsZero():
		if intent.rollback() {
			// A rollback interrupted before its retention latch (#15): the
			// exact failed successor still stands, unlatched. Nothing is
			// resumed here — the rollback is abandoned and the forward step's
			// record, which the rollback's intent write displaced, comes back,
			// so the watchdog re-judges this same UID on a later pass with
			// every gate and the step's own binding proof, and acts only if
			// they still hold.
			log.Info("Abandoned an in-place rollback interrupted before its retention latch; the forward step's record is restored for the watchdog to re-judge")
			return false, r.abandonRollbackIntent(ctx, q, intent)
		}
		log.Info("Cleared an in-place intent whose step never latched retention; the roll retries the step")
		return false, r.clearStepAndIntent(ctx, q)
	}

	// A rollback's latch is evidence a later pass needs once the name is
	// empty (#15): recorded before the delete, and only when the latch is
	// observed on exactly the intent's predecessor. A predecessor deleting
	// WITHOUT the latch records nothing — its data is being cleaned.
	if intent.rollback() && live.Spec.RetainData {
		if err := r.recordRollbackLatch(ctx, q, intent, live.UID); err != nil {
			return false, err
		}
	}

	// The predecessor is latched or terminating: finish the delete, and let
	// a later pass create the successor once the finalizer has released the
	// retained data. The delete carries the predecessor's UID as a
	// precondition (#15): a same-name replacement that appeared since the
	// read is never destroyed by a step that judged the object it read.
	if !live.DeletionTimestamp.IsZero() {
		log.V(1).Info("Waiting for the in-place predecessor's finalizer to release its retained data")
		return false, r.inPlaceDeleteWait(&live)
	}
	// The holds run in order, before the one destructive write: a pending
	// drift restart (#68) first — the predecessor keeps serving, nothing is
	// gathered or deleted, and the pass continues so the restart can be
	// proven and released — then a pinned rollback's fresh evidence (#15),
	// gathered only once no restart stands; the delete itself is fenced to
	// the predecessor's UID.
	if held, reason := workflowDisruptionHeld(q); held {
		log.Info("Held the in-place predecessor's deletion", "reason", reason)
		return false, nil
	}
	// A pinned rollback's NEW delete waits for fresh evidence (#15).
	if held, err := r.holdPinnedReplayDelete(ctx, q, remote, intent, &live); err != nil || held {
		*pinnedHold = err == nil // held, with no error: the evidence hold itself
		return held, err
	}
	uid := live.UID
	if err := remote.Delete(ctx, &live, client.Preconditions{UID: &uid}); err != nil && !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("deleting Member %s during in-place recovery: %w", intent.Member, err)
	}
	log.Info("Resumed an interrupted in-place replacement at the predecessor's deletion")
	return true, nil
}

// recreateInPlaceSuccessor finishes THE #56 window of recoverInPlaceIntent:
// the predecessor is gone, its data retained, and no successor was created,
// so the successor is created from the intent exactly as the step would
// have. A rollback's failed successor may also have vanished BEFORE its
// latch (#15) — its data then cleaned as usual — so a rollback's successor
// is created only on proof the data survived (rollbackRetentionProven);
// without it nothing is created, the hold is reported and requeue is true.
// A successor created since the read requeues too: the next pass reads it
// and clears the intent as spent. On a create the step record stays — it
// anchors the successor until its gate holds (#15) and now names the exact
// UID the create admitted — and only the intent is cleared.
func (r *EtcdClusterReconciler) recreateInPlaceSuccessor(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	remote client.Client, intent *inPlaceIntent) (bool, error) {

	if intent.rollback() {
		proven, why, err := r.rollbackRetentionProven(ctx, q, remote, intent)
		if err != nil {
			return false, err
		}
		if !proven {
			msg := fmt.Sprintf(
				"member %s cannot be rolled back to %s yet: its failed successor (UID %s) is gone and %s; nothing was created, and the quorum holds until the retained data is proven or a human resolves the in-place intent",
				intent.Member, intent.TargetImage, intent.PredecessorUID, why)
			r.record(q, "Warning", reasonRollbackUnproven, msg)
			setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, reasonRollbackUnproven, msg)
			return true, nil
		}
	}
	if r.afterInPlaceDelete != nil {
		if err := r.afterInPlaceDelete(ctx, intent.Member); err != nil {
			return false, err
		}
	}
	successor := successorMemberFromIntent(intent)
	err := remote.Create(ctx, successor)
	if apierrors.IsAlreadyExists(err) {
		// Created since the read: the next pass reads it and clears the
		// intent as spent.
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("creating successor Member %s on %s during in-place recovery: %w",
			intent.Member, intent.TargetImage, err)
	}
	logf.FromContext(ctx).WithValues(
		"member", intent.Member, "dataplane", intent.DataPlane, "predecessorUID", intent.PredecessorUID,
	).Info("Recovered an interrupted in-place replacement", "image", intent.TargetImage)
	r.record(q, "Normal", "MemberReplacedInPlace", fmt.Sprintf(
		"Recovered in-place replacement of member %s on %s, data retained (predecessor UID %s)",
		intent.Member, intent.TargetImage, intent.PredecessorUID))
	// The step record stays: it anchors the successor the recovery just
	// created until the successor's gate holds (#15), and it now names
	// the exact UID the create admitted.
	if err := r.recordStepSuccessor(ctx, q, intent, successor.UID); err != nil {
		return false, err
	}
	return false, r.clearInPlaceIntent(ctx, q)
}

// holdPinnedReplayDelete reports whether recoverInPlaceIntent must hold the
// NEW delete of a pinned rollback's latched failed successor (#15); any
// other intent is never held here. That delete is a fresh destructive
// retry, dispatched only on evidence gathered now — the exact target and
// its recorded storage, the recorded quorum and plane (latchedTargetWhy),
// and a verified majority of the other voters (replaySurvivorsWhy).
// Anything less holds the pass with the intent kept: the hold is reported
// and the Updating condition set, held is true, and a later pass retries on
// the evidence it then finds. An error reading that evidence is returned
// with held false.
func (r *EtcdClusterReconciler) holdPinnedReplayDelete(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	remote client.Client, intent *inPlaceIntent, live *memberv1alpha1.Member) (bool, error) {

	if !intent.pinnedRollback() {
		return false, nil
	}
	why, err := r.latchedTargetWhy(ctx, q, remote, intent, live)
	if err != nil {
		return false, err
	}
	if why == "" {
		why = r.replaySurvivorsWhy(ctx, q, intent.Member)
	}
	if why == "" {
		return false, nil
	}
	msg := fmt.Sprintf(
		"member %s cannot be rolled back to %s yet: its latched failed successor (UID %s) is not deleted because %s; nothing was deleted, the rollback's intent is kept, and a later pass deletes it once the evidence stands",
		intent.Member, intent.TargetImage, live.UID, why)
	logf.FromContext(ctx).WithValues(
		"member", intent.Member, "dataplane", intent.DataPlane, "predecessorUID", intent.PredecessorUID,
	).Info("Held the delete of a latched rollback's failed successor", "reason", why)
	r.record(q, "Warning", reasonRollbackUnproven, msg)
	setCondition(ctx, r, q, conditionUpdating, metav1.ConditionFalse, reasonRollbackUnproven, msg)
	return true, nil
}

// rollbackRetentionProven reports whether the data a rollback's successor
// would restart on is proven to have survived its failed successor's
// deletion (#15), read-only; why names what is missing.
//
// A pinned PVC-backed step recorded its data claim, and only the live claim
// can prove it survived: the recorded quorum and plane identity, the same
// claim UID bound to the same volume, not deleting, owned by nobody (the
// member operator's retention clears every owner reference), and carrying
// the retention marker of the failed successor (its finalizer retained it)
// or of the member it replaced (it never adopted it). The recorded latch
// (LatchedUID) is NOT enough for such a step: it records that the failed
// successor's finalizer was asked to retain the claim, but that finalizer
// skips a claim already deleting and releases a member whose claim is gone,
// and a claim recreated under the name since is another volume's binding.
//
// A step that recorded no claim — a pinned hostPath member, an unpinned
// member, an intent written before the binding existed — has no live object
// to observe: the latch recorded on exactly that failed successor is its
// proof, and without it the quorum holds rather than recreate a member on
// data that may have been cleaned.
func (r *EtcdClusterReconciler) rollbackRetentionProven(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	remote client.Client, intent *inPlaceIntent) (bool, string, error) {

	latched := intent.LatchedUID != "" && intent.LatchedUID == intent.PredecessorUID
	b := intent.Binding
	if !b.recordsClaim() {
		if latched {
			return true, "", nil
		}
		return false, "no retention latch on it was recorded and no retained data claim can prove its data survived", nil
	}
	note := "no retention latch on it was recorded"
	if latched {
		note = "its recorded retention latch cannot attest the live data claim"
	}
	if why := bindingIdentityWhy(b, q.UID, r.planeIdentity(intent.DataPlane), intent.DataPlane); why != "" {
		return false, note + ": " + why, nil
	}
	if b.ClaimName == "" || b.ClaimUID == "" || b.VolumeName == "" {
		return false, note + ": the recorded binding names no complete retained data claim", nil
	}
	var claim corev1.PersistentVolumeClaim
	if err := remote.Get(ctx, client.ObjectKey{Namespace: intent.Namespace, Name: b.ClaimName}, &claim); err != nil {
		if apierrors.IsNotFound(err) {
			return false, fmt.Sprintf("%s: the retained data claim %s is gone", note, b.ClaimName), nil
		}
		return false, "", fmt.Errorf("reading data claim %s during in-place recovery: %w", b.ClaimName, err)
	}
	if why := retainedClaimWhy(&claim, b, intent.PredecessorUID, intent.RetainedDataOf); why != "" {
		return false, note + ": " + why, nil
	}
	return true, "", nil
}

// pinnedRollback reports whether the intent records the rollback of a
// pinned step (#15): one that carries the forward step's binding proof.
func (intent *inPlaceIntent) pinnedRollback() bool {
	return intent.rollback() && intent.Binding != nil
}

// recordsClaim reports whether the binding recorded a data claim: any of
// its claim fields set marks a PVC-backed step, whose storage is judged on
// the live claim (an incomplete record is judged too, and fails).
func (b *retainedBinding) recordsClaim() bool {
	return b != nil && (b.ClaimName != "" || b.ClaimUID != "" || b.VolumeName != "")
}

// bindingIdentityWhy judges a recorded binding against the quorum this pass
// holds and the plane identity its client was resolved under now (#15): ""
// when both match, else why not. Evidence observed under another quorum
// object or another plane identity (a re-pointed kubeconfig, another STS
// cluster) is never this step's.
func bindingIdentityWhy(b *retainedBinding, quorumUID types.UID, planeID, plane string) string {
	switch {
	case b.QuorumUID == "" || b.QuorumUID != string(quorumUID):
		return fmt.Sprintf("the binding proof was recorded for quorum UID %q, not %q", b.QuorumUID, quorumUID)
	case b.PlaneID == "" || b.PlaneID != planeID:
		return fmt.Sprintf("the binding proof was observed on plane identity %q, not Dataplane %s's current %q",
			b.PlaneID, plane, planeID)
	}
	return ""
}

// claimIdentityWhy judges a live data claim's identity against the
// recorded one (#15): the same object (UID), bound to the same volume, and
// not deleting. "" when it is.
func claimIdentityWhy(claim *corev1.PersistentVolumeClaim, b *retainedBinding) string {
	switch {
	case string(claim.UID) != b.ClaimUID:
		return fmt.Sprintf("the data claim %s is UID %s, not the retained claim %s", claim.Name, claim.UID, b.ClaimUID)
	case claim.Spec.VolumeName != b.VolumeName || claim.Status.Phase != corev1.ClaimBound:
		return fmt.Sprintf("the data claim %s is bound to %q (%s), not the retained volume %s",
			claim.Name, claim.Spec.VolumeName, claim.Status.Phase, b.VolumeName)
	case !claim.DeletionTimestamp.IsZero():
		return fmt.Sprintf("the data claim %s is being deleted", claim.Name)
	}
	return ""
}

// retainedClaimWhy judges the live data claim of a member whose Member is
// GONE (#15): the recorded claim (claimIdentityWhy), owned by nobody — the
// member operator's retention clears every owner reference, so any owner
// is another holder — and carrying the retention marker of one of
// retainedBy. "" when it stands retained for the step.
func retainedClaimWhy(claim *corev1.PersistentVolumeClaim, b *retainedBinding, retainedBy ...string) string {
	if why := claimIdentityWhy(claim, b); why != "" {
		return why
	}
	if len(claim.OwnerReferences) > 0 {
		return fmt.Sprintf("the data claim %s carries owner references, so it does not stand retained", claim.Name)
	}
	marker := claim.Annotations[retainedFromUIDAnnotation]
	if marker == "" || !slices.Contains(retainedBy, marker) {
		return fmt.Sprintf("the data claim %s carries the retention marker %q, not this step's", claim.Name, marker)
	}
	return ""
}

// latchedTargetWhy judges, read-only, the latched failed successor a pinned
// rollback's replay would delete against the rollback's own record (#15):
// "" when the live Member is exactly that target on exactly the recorded
// storage, else why not. The target is the UID the latch was recorded on,
// carrying the failed successor's lineage; the binding was recorded under
// this quorum and the plane's current identity; and the storage is the
// recorded storage — the hostPath data dir on the recorded node, or the
// recorded claim (UID, volume, bound, not deleting) held for the step:
// controlled by the failed successor, or unowned with the retention marker
// of the member it replaced. A claim that cannot be read is an error; the
// intent is kept either way.
func (r *EtcdClusterReconciler) latchedTargetWhy(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	remote client.Client, intent *inPlaceIntent, live *memberv1alpha1.Member) (string, error) {

	b := intent.Binding
	switch {
	case intent.LatchedUID == "" || intent.LatchedUID != string(live.UID):
		return fmt.Sprintf("the recorded latch names UID %q, not the live %s", intent.LatchedUID, live.UID), nil
	case live.Annotations[memberv1alpha1.AnnotationReplacedFrom] != intent.RetainedDataOf:
		return fmt.Sprintf("the live Member's lineage (replaced-from %q) is not the failed successor's (%s)",
			live.Annotations[memberv1alpha1.AnnotationReplacedFrom], intent.RetainedDataOf), nil
	}
	if why := bindingIdentityWhy(b, q.UID, r.planeIdentity(intent.DataPlane), intent.DataPlane); why != "" {
		return why, nil
	}
	if len(live.Spec.VolumeClaimTemplates) == 0 {
		return hostPathBindingWhy(live, b), nil
	}
	claimName := live.Spec.MemberName + dataClaimSuffix
	if b.ClaimName != claimName || b.ClaimUID == "" || b.VolumeName == "" {
		return fmt.Sprintf("the binding proof records claim %q, not the failed successor's data claim %s", b.ClaimName, claimName), nil
	}
	var claim corev1.PersistentVolumeClaim
	if err := remote.Get(ctx, client.ObjectKey{Namespace: live.Namespace, Name: claimName}, &claim); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Sprintf("its data claim %s is gone", claimName), nil
		}
		return "", fmt.Errorf("reading data claim %s during in-place recovery: %w", claimName, err)
	}
	return heldClaimWhy(&claim, live, b, intent.RetainedDataOf), nil
}

// hostPathBindingWhy judges a claimless member's storage against the
// recorded binding (#15): the recorded data dir on the recorded node, and
// no recorded claim. "" when it matches. This is a comparison of the
// Member's spec with the record, not an observation of the directory: no
// plane object can attest a hostPath directory's contents.
func hostPathBindingWhy(live *memberv1alpha1.Member, b *retainedBinding) string {
	if b.recordsClaim() || b.Node == "" || b.DataDir == "" ||
		live.Spec.Advertisement.NodeName != b.Node || live.Spec.DataDir != b.DataDir {
		return fmt.Sprintf("the retained hostPath storage %s on node %s is not the Member's (%s on node %s)",
			b.DataDir, b.Node, live.Spec.DataDir, live.Spec.Advertisement.NodeName)
	}
	return ""
}

// heldClaimWhy judges the live data claim of a member that still STANDS
// (#15): the recorded claim (claimIdentityWhy), held for the step
// (claimHeldForStep). "" when it is.
func heldClaimWhy(claim *corev1.PersistentVolumeClaim, live *memberv1alpha1.Member, b *retainedBinding,
	predecessorUID string) string {

	if why := claimIdentityWhy(claim, b); why != "" {
		return why
	}
	if !claimHeldForStep(claim, live, predecessorUID) {
		return fmt.Sprintf("the data claim %s is held by neither the failed successor (UID %s) nor the step's retention (predecessor UID %s)",
			claim.Name, live.UID, predecessorUID)
	}
	return ""
}

// replaySurvivorsWhy gathers the fresh quorum evidence a NEW delete of a
// pinned rollback's latched failed successor needs (#15): "" when it
// stands, else why not. It is the mutation evidence gate of a disruptive
// membership change (mutationEvidenceFor): one verified listing binds the
// cluster identity and the target — the member's name to exactly one
// listed voter — and a majority of the OTHER listed voters, judged against
// the verified voting roster (never a desired count), must answer
// distinctly and attributably with one credible leader. Only the quorum's
// recorded placement members other than the target may carry that proof.
// The probe is dialled through the update engine's client (updateProbeFor;
// with no fresh placements this pass, the persisted endpoints are only the
// dial seed — the listing's own advertised endpoints are what is judged).
//
// A lone voter is the exception: when the quorum's placement records the
// target as its only current and target member, the failed successor IS
// the quorum and no other voter exists to confirm — the same single-voter
// distinction the watchdog's lone-voter recovery draws.
func (r *EtcdClusterReconciler) replaySurvivorsWhy(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	member string) string {

	if loneVoterStep(q, member) {
		return ""
	}
	cli, err := r.updateProbeFor(ctx, q, nil)
	if err != nil {
		return fmt.Sprintf("no quorum client could be built to prove the surviving voters (%v)", err)
	}
	defer func() { _ = cli.Close() }()
	cctx, cancel := etcdCallCtx(ctx)
	ml, err := cli.MemberList(cctx)
	cancel()
	if err != nil {
		return fmt.Sprintf("the membership could not be listed to prove the surviving voters (%v)", err)
	}
	id, err := rosterIDOfPlacement(memberPlacement{Member: member}, ml.Members)
	if err != nil {
		return fmt.Sprintf("the member cannot be bound to exactly one listed voter (%v)", err)
	}
	survivors := make([]memberPlacement, 0, len(q.Status.Placement.Current))
	for _, pm := range q.Status.Placement.Current {
		if pm.Member != member {
			survivors = append(survivors, memberPlacement{Member: pm.Member, DataPlane: pm.Name})
		}
	}
	if err := mutationEvidenceFor(ctx, cli, findMemberByID(ml.Members, id), survivors); err != nil {
		return fmt.Sprintf("a majority of the surviving voters is not proven (%v)", err)
	}
	return ""
}

// loneVoterStep reports whether the quorum's placement records member as
// its only current and its only target member: a single-voter quorum whose
// in-place step has no other voter to confirm (#15).
func loneVoterStep(q *etcdclusterv1alpha1.EtcdCluster, member string) bool {
	cur, tgt := q.Status.Placement.Current, q.Status.Placement.Target
	return len(cur) == 1 && cur[0].Member == member && len(tgt) == 1 && tgt[0].Member == member
}
