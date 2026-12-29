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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/version"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-member-operator/pkg/effectiveconfig"
	"github.com/openshift/etcd-multicluster-member-operator/pkg/etcdbinary"
)

// The etcd-version canary (#44, ADR-0042 §6.4): the control operator
// measures the etcd version of an image by executing the image's own etcd
// binary in a short-lived pod on every plane of the quorum's placement,
// through the same plane identity and uncached plane client the
// projection uses. The measurement lands in status.measuredImage and the
// ImageVerified condition; no restart or replacement starts unless the
// verdict is True (M4). The pods carry no owner reference — one cannot
// cross clusters — so cleanup is the controller's: delete on read, sweep
// what no measurement needs, and the plane namespace deletion at finalize
// as the last resort.
const (
	// canaryLabel marks every canary pod the control operator runs on the
	// planes; canaryEtcdVersion is the etcd-version canary's value and
	// canaryTuningFlags the tuning-flag canary's (#15 RC).
	canaryLabel        = "etcd-multicluster.managed.openshift.io/canary"
	canaryEtcdVersion  = "etcd-version"
	canaryTuningFlags  = "etcd-tuning-flags"
	canaryTuningPrefix = "etcd-tuning-"
	// quorumLabel is the member pods' quorum label: the canary carries it
	// too, so a plane's canary is attributable to the quorum and can
	// prefer the nodes already running its members.
	quorumLabel = "etcd-multicluster.managed.openshift.io/cluster"
	// canaryImageAnnotation carries the full image reference a canary pod
	// measures — the key the sweep decides staleness by. The tuning-flag
	// canary carries the image AND the resolved args, joined by unit
	// separator: a probe is a pure function of both (#15 RC).
	canaryImageAnnotation = "etcd-multicluster.managed.openshift.io/canary-image"

	canaryContainer = "etcd-version"
	// canaryCPU and canaryMemory bound the canary's request: measuring
	// `etcd --version` is the whole job.
	canaryCPU    = "10m"
	canaryMemory = "32Mi"
)

// canaryTuningKey is the sweep key of one tuning-flag probe: the image
// reference and the resolved etcd args it renders (#15 RC). The ACCEPTANCE
// cache keys on the plane too (planeFlagKey): a probe's verdict is bound
// to the placement coverage it was gathered on, never reused fleet-wide.
func canaryTuningKey(image string, args []string) string {
	return image + "\x1f" + strings.Join(args, "\x1f")
}

// planeFlagKey is the acceptance-cached key of one plane's tuning-flag
// probe (#15 RC): the image, the resolved args AND the plane. Acceptance
// is a pure function of all three — a digest-pinned reference names a
// multi-arch index, so the binary a plane's node resolves can differ from
// another plane's — which is why one plane's success is never credited to
// the whole fleet: a placement that changes is a cache miss and probes
// again, and the node arch each probe landed on is recorded with the
// answer so the coverage is reportable.
func planeFlagKey(plane, image string, args []string) string {
	return plane + "\x1f" + canaryTuningKey(image, args)
}

// flagEvidence is one plane's cached answer of a tuning-flag probe (#15
// RC): the acceptance and the OS/arch the probe's own binary reported —
// the arch is parsed from the `etcd --version` output the probe captured,
// so the coverage the verdict rests on is recorded fact, never assumed
// from the image reference. planeID binds the answer to the data-plane
// identity it was gathered on (#15): the Dataplane display name alone
// survives a kubeconfig rotation that re-points the same name at another
// cluster, so the resolved client identity — the kubeconfig's
// UID/resourceVersion or the STS role/cluster/endpoint — travels with the
// evidence, and an answer gathered on another identity is never reused.
type flagEvidence struct {
	accepted bool
	arch     string
	planeID  string
}

// flagCache is the in-memory plane → evidence map behind the tuning-flag
// preflight (#15 RC): one entry per plane, image and resolved args, so a
// verdict is bound to the placement coverage it was gathered on — never a
// multi-arch index success reused fleet-wide. A plane that (re)enters the
// placement is a cache miss and probes again; an operator restart loses
// the cache and probes everything again. The boundary is honest: the node
// arch recorded is the one the probe's own binary reported, and a node-arch
// drift INSIDE a plane between probes is not observable without node reads
// the operator does not hold — it is covered by the placement change, the
// per-plane arch record below and the restart re-probes, and never claimed
// beyond that. Nil-safe: an unset cache reports not-found and records
// nothing, degrading to a probe per pass.
type flagCache struct {
	mu       sync.Mutex
	accepted map[string]flagEvidence
	// planes maps a plane to the OS/arch its latest probe's own binary
	// reported (#15 RC): the plane's runtime architecture where known, so
	// an acceptance gathered on another arch is never positively reused —
	// a distinct architecture invalidates a prior success.
	planes map[string]string
	// constrained holds the answers of probes HARD-constrained to a zone,
	// an architecture or both (#15), keyed by constrainedFlagKey. They prove
	// exactly the domain they were constrained to and deliberately never
	// touch planes: a probe that could only land in one domain says nothing
	// about where the plane's unconstrained scheduling lands, so it must
	// never make another key's acceptance look stale.
	constrained map[string]flagEvidence
}

func newFlagCache() *flagCache {
	return &flagCache{
		accepted: map[string]flagEvidence{}, planes: map[string]string{},
		constrained: map[string]flagEvidence{},
	}
}

// probeConstraint is the scheduling domain a tuning-flag probe is
// HARD-constrained to (#15): a zone, an architecture, or both. The zero
// value is the plane's unconstrained probe. A zone-constrained probe can
// only land on a linux node of that zone, so the architecture its own
// binary reports is one that zone actually offers — the evidence a zoned
// member's pin may rest on; an arch-constrained probe proves exactly that
// arch (inside the zone, when one is given).
type probeConstraint struct {
	zone string
	arch string
}

// suffix is the constraint's part of the evidence and sweep keys; empty
// for the unconstrained probe.
func (c probeConstraint) suffix() string {
	s := ""
	if c.zone != "" {
		s += "\x1fzone=" + c.zone
	}
	if c.arch != "" {
		s += "\x1farch=" + c.arch
	}
	return s
}

// nodeSelector is the hard placement the constrained probe's pod carries:
// linux, plus the zone and the arch the constraint names.
func (c probeConstraint) nodeSelector() map[string]string {
	sel := map[string]string{nodeOSLabel: linuxOS}
	if c.zone != "" {
		sel[nodeZoneLabel] = c.zone
	}
	if c.arch != "" {
		sel[nodeArchLabel] = c.arch
	}
	return sel
}

// String names the constraint in messages.
func (c probeConstraint) String() string {
	switch {
	case c.zone != "" && c.arch != "":
		return fmt.Sprintf("zone %s, architecture %s", c.zone, c.arch)
	case c.zone != "":
		return "zone " + c.zone
	default:
		return "architecture " + c.arch
	}
}

// constrainedFlagKey is the acceptance key of a tuning-flag probe
// constrained to c on one plane (#15).
func constrainedFlagKey(plane, image string, args []string, c probeConstraint) string {
	return planeFlagKey(plane, image, args) + c.suffix()
}

// canaryTuningConstrainedKey is the sweep key (the canary-image
// annotation) of a tuning-flag probe constrained to c (#15).
func canaryTuningConstrainedKey(image string, args []string, c probeConstraint) string {
	return canaryTuningKey(image, args) + c.suffix()
}

// canaryTuningArchKey is the sweep key (the canary-image annotation) of a
// tuning-flag probe constrained to one architecture (#15).
func canaryTuningArchKey(image string, args []string, arch string) string {
	return canaryTuningConstrainedKey(image, args, probeConstraint{arch: arch})
}

// lookupConstrainedOn returns a constrained probe's cached answer when it
// was gathered on the given data-plane identity (#15).
func (c *flagCache) lookupConstrainedOn(key, planeID string) (flagEvidence, bool) {
	if c == nil {
		return flagEvidence{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	ev, ok := c.constrained[key]
	if !ok || ev.planeID != planeID {
		return flagEvidence{}, false
	}
	return ev, true
}

// recordConstrained stores a constrained probe's answer (#15); the plane's
// latest unconstrained architecture is left untouched.
func (c *flagCache) recordConstrained(key string, evidence flagEvidence) {
	if c == nil || key == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.constrained == nil {
		c.constrained = map[string]flagEvidence{}
	}
	c.constrained[key] = evidence
}

// lookup returns the plane's cached evidence of the image accepting the
// args, and whether an answer is known at all.
func (c *flagCache) lookup(key string) (flagEvidence, bool) {
	if c == nil {
		return flagEvidence{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	accepted, ok := c.accepted[key]
	return accepted, ok
}

// lookupOn returns the cached evidence only when it was gathered on the
// given data-plane identity (#15): a plane display name can be re-pointed
// at another cluster by a kubeconfig rotation, and an answer another
// cluster's nodes gave is never this plane's proof.
func (c *flagCache) lookupOn(key, planeID string) (flagEvidence, bool) {
	ev, known := c.lookup(key)
	if !known || ev.planeID != planeID {
		return flagEvidence{}, false
	}
	return ev, true
}

// record stores the plane's probe answer for the key and remembers the
// architecture the probe's own binary reported as the plane's latest
// known one.
func (c *flagCache) record(key string, evidence flagEvidence) {
	if c == nil || key == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.accepted[key] = evidence
	if evidence.arch != "" {
		if plane, _, ok := strings.Cut(key, "\x1f"); ok && plane != "" {
			c.planes[plane] = evidence.arch
		}
	}
}

// archOf returns the plane's latest known runtime architecture — the one
// its most recent probe's own binary reported — and whether one is known
// at all (#15 RC).
func (c *flagCache) archOf(plane string) (string, bool) {
	if c == nil || plane == "" {
		return "", false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	arch, ok := c.planes[plane]
	return arch, ok
}

// The ImageVerified reasons (#44, ADR-0042): Measuring while a canary
// runs, Verified once the measurement clears the floor, and the False
// reasons — the canary's own failures and the two policy refusals.
const (
	reasonVerified             = "Verified"
	reasonMeasuring            = "Measuring"
	reasonBelowObservedVersion = "BelowObservedVersion"
	reasonCanaryFailed         = "CanaryFailed"
	reasonCanaryTimedOut       = "CanaryTimedOut"
	reasonImagePullFailed      = "ImagePullFailed"
	reasonUnschedulable        = "Unschedulable"
	reasonOutputUnparseable    = "OutputUnparseable"
	// reasonFloorUnknown is the safety net: no settled member reports a
	// version and none could be measured, so the floor the measured image
	// must clear is unknown — unreachable after allReady, which is why it
	// fails closed rather than guesses.
	reasonFloorUnknown = "FloorUnknown"
	// reasonStampDisagreement is the tamper report (#44, ADR-0042 §6.7
	// part 3): a member's pod-start stamp parses to a different version
	// than the measured version of the same image digest.
	reasonStampDisagreement = "StampDisagreement"
	// reasonTuningUnsupported is the preflight refusal of an image that
	// does not accept the tuning flags the roll would run (#15 RC): a
	// same-semver asset built without a flag fails here, on the disposable
	// canary, before any live Member is disturbed — never by etcd semver
	// alone.
	reasonTuningUnsupported = "TuningUnsupported"
	// reasonDestinationStaleArch is the warning of a destination-plane
	// acceptance discarded (#15 RC): the probe that earned it ran on
	// another architecture than the plane's latest known one, so a fresh
	// probe — not the stale success — decides the projection.
	reasonDestinationStaleArch = "DestinationArchStale"
	// reasonDestinationArchUnsupported is the destination refusal of a probe
	// whose own binary reported no architecture this operator is qualified to
	// advertise (#15, ADR-0053): the plane may run the image, but the
	// verified-architecture contract cannot express the proof, so no new
	// member is placed onto it — never an unconstrained widening.
	reasonDestinationArchUnsupported = "DestinationArchUnsupported"
)

// advertisedArchitectures is the complete set of linux GOARCH values the
// control operator is qualified to advertise in
// Member.spec.verifiedArchitectures (#15, ADR-0053): the member API's
// allowlist is wider, but control only ever pins an architecture its probe
// observed AND its platform has qualified — never a blanket acceptance of
// possible or available hardware. Adding one is a coordinated change: this
// set, the probe's parse and ADR-0053 move together.
var advertisedArchitectures = []string{memberv1alpha1.ArchAMD64, memberv1alpha1.ArchARM64}

// linuxOS is the only operating system the probe's qualification covers
// (#15): the pin's kubernetes.io/os entry and every observed node's OS
// label must say exactly this.
const linuxOS = "linux"

// advertiseArch normalizes the OS/Arch line a probe's own binary printed
// into the one linux GOARCH label control may pin (#15): "linux/amd64"
// becomes "amd64". An output without the line, a non-linux OS, or an
// architecture outside the qualified set reports false — an architecture
// string is never manufactured from an image reference or a guess, and
// evidence that cannot be expressed is never accepted as verification.
func advertiseArch(osArch string) (string, bool) {
	os, arch, ok := strings.Cut(strings.TrimSpace(osArch), "/")
	if !ok || os != linuxOS {
		return "", false
	}
	arch = strings.TrimSpace(arch)
	if !slices.Contains(advertisedArchitectures, arch) {
		return "", false
	}
	return arch, true
}

// measurementCache is the in-memory digest→version map behind the canary
// (#44, ADR-0042 §6.7 part 3): measurement is a pure function of the
// image digest — digest-pinned references name one — so one entry serves
// spec.image lookups and the member-image fallback alike, across
// quorums. Rebuilt on operator restart by measuring again; never
// persisted. Nil-safe: a nil cache reports not-found and records
// nothing, so a reconciler without one degrades to stamps only.
type measurementCache struct {
	mu       sync.Mutex
	versions map[string]string
}

func newMeasurementCache() *measurementCache {
	return &measurementCache{versions: map[string]string{}}
}

// lookup returns the measured etcd version of an image reference.
func (c *measurementCache) lookup(image string) (string, bool) {
	if c == nil {
		return "", false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.versions[image]
	return v, ok
}

// record stores the measured etcd version of an image reference.
func (c *measurementCache) record(image, etcdVersion string) {
	if c == nil || image == "" || etcdVersion == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.versions[image] = etcdVersion
}

// imageVerdict is the roll gate's verdict for one pass (#44).
type imageVerdict int

const (
	// imageVerified: the measured image clears the observed floor — or the
	// gate is silent (steady state). The roll may run.
	imageVerified imageVerdict = iota
	// imageMeasuring: a canary is still running; the pass requeues.
	imageMeasuring
	// imageRefused: ImageVerified=False with the refusing reason; the
	// roll must not run.
	imageRefused
)

// canaryOutcome is one pass's outcome of the canary measurement of one
// image reference.
type canaryOutcome int

const (
	// canaryPending: the pods are still running; the next pass reads them.
	canaryPending canaryOutcome = iota
	// canaryMeasured: every plane's canary succeeded and they agreed.
	canaryMeasured
	// canaryFailed: a pod failed, or the planes disagreed; reason carries
	// the ImageVerified=False reason.
	canaryFailed
)

// canaryMeasurement is the canary's answer for one image: the outcome,
// the measured version (canaryMeasured), the ImageVerified=False reason
// and detail (canaryFailed), and — for an accepted tuning-flag probe —
// the OS/arch the probe's own binary printed in its --version output
// (#15 RC), so the node arch a verdict covers is recorded fact.
type canaryMeasurement struct {
	outcome canaryOutcome
	version string
	reason  string
	detail  string
	arch    string
}

// verifyImage is the roll gate (#44, ADR-0042 M4): no restart or
// replacement starts unless spec.image has been measured by executing it
// and the measured etcd version clears the observed floor — the highest
// version a settled member runs, its pod-start stamp or the measured
// version of its own image digest (§6.7 part 3). The checks run in
// order: measure (start or poll the canaries without blocking), parse,
// compare against the floor, and fail closed on a floor that cannot be
// established. The gate runs whenever the measured image is not the spec
// image and on every pass a roll is due — reporting on a fresh cluster
// and on noUpdate passes, gating in-flight rolls — and is silent in
// steady state: the measurement is a cache hit once made. A refusal
// never aborts an in-flight replacement; the caller holds the record.
func (r *EtcdClusterReconciler) verifyImage(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, rollDue bool) (imageVerdict, error) {

	set := func(status metav1.ConditionStatus, reason, message string) {
		setCondition(ctx, r, q, conditionImageVerified, status, reason, message)
	}

	if q.Status.MeasuredImage.Image == q.Spec.Image && !rollDue {
		return imageVerified, nil // steady state: the gate is silent
	}
	settled := settledPlacements(placements)
	if len(settled) == 0 {
		return imageVerified, nil // nothing placed: nothing to measure on or roll
	}

	// The settled members, read once: their stamps and their images are
	// the floor's inputs and the disagreement check's, and the images the
	// floor still needs measured are the sweep's keep set — a canary for
	// a digest a member still needs is not stale (#44, ADR-0042 §6.7
	// part 3).
	type memberImage struct {
		placement memberPlacement
		stamp     string
		image     string
	}
	members := make([]memberImage, 0, len(settled))
	keep := map[string]bool{q.Spec.Image: true}
	for _, p := range settled {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return imageVerified, fmt.Errorf("resolving the client of Dataplane %s for the image gate: %w", p.DataPlane, err)
		}
		var qm memberv1alpha1.Member
		if err := remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: p.Member}, &qm); err != nil {
			return imageVerified, fmt.Errorf("reading Member %s for the image gate: %w", p.Member, err)
		}
		mi := memberImage{placement: p, stamp: qm.Status.EtcdVersion, image: qm.Status.Image}
		if mi.stamp == "" && mi.image != "" {
			if _, measured := r.measuredEtcdVersionOf(mi.image); !measured {
				keep[mi.image] = true // the floor needs this digest measured
			}
		}
		members = append(members, mi)
	}

	// Sweep leftover canaries no measurement needs (#44): a previous
	// spec's pods, and a finished measurement's stragglers.
	r.sweepCanaries(ctx, q, placements, keep)

	// Check 1 — the measurement of spec.image: start or poll the canaries
	// without blocking; the pass requeues and the next one reads the pods.
	if q.Status.MeasuredImage.Image != q.Spec.Image {
		m := r.measureImage(ctx, q, placements, q.Spec.Image)
		switch m.outcome {
		case canaryPending:
			set(metav1.ConditionUnknown, reasonMeasuring, fmt.Sprintf(
				"Measuring the etcd version of %s with a canary pod on every plane", q.Spec.Image))
			return imageMeasuring, nil
		case canaryFailed:
			set(metav1.ConditionFalse, m.reason, m.detail)
			return imageRefused, nil
		}
		// Measured on every plane and in agreement: record it the way
		// setCondition records a condition — the requeue paths never
		// persist the status under construction, so the measurement must
		// reach the live object on its own.
		r.setMeasuredImage(ctx, q, etcdclusterv1alpha1.MeasuredImage{
			Image: q.Spec.Image, EtcdVersion: m.version,
		})
	}

	// Check 2 — the measured version must parse. The canary's parser
	// already guarantees the X.Y.Z shape, so this is the safety net for a
	// measurement that reached the status any other way.
	measured, ok := version.Parse(q.Status.MeasuredImage.EtcdVersion)
	if !ok {
		set(metav1.ConditionFalse, reasonOutputUnparseable, fmt.Sprintf(
			"The etcd version measured for %s (%q) is not an X.Y.Z version", q.Spec.Image, q.Status.MeasuredImage.EtcdVersion))
		return imageRefused, nil
	}

	// The floor: the highest etcd version a settled member runs — the
	// same values status.memberStatuses carries (observeMembers merges
	// stamp and fallback the same way), read here so a member whose
	// digest is still uncached can be measured through the same canary
	// path first (#44, ADR-0042 §6.7 part 3).
	var floor version.Version
	haveFloor := false
	for _, mi := range members {
		reported := mi.stamp
		if reported == "" {
			if v, measured := r.measuredEtcdVersionOf(mi.image); measured {
				reported = v
			} else {
				// Lazily measure the member's own digest: the floor needs
				// it, and the keep set above has kept its canary alive.
				m := r.measureImage(ctx, q, placements, mi.image)
				switch m.outcome {
				case canaryMeasured:
					reported = m.version
				case canaryPending:
					set(metav1.ConditionUnknown, reasonMeasuring, fmt.Sprintf(
						"Measuring the etcd version of member %s's image %s with a canary pod on every plane",
						mi.placement.Member, mi.image))
					return imageMeasuring, nil
				case canaryFailed:
					set(metav1.ConditionFalse, m.reason, m.detail)
					return imageRefused, nil
				}
			}
		} else if v, measured := r.measuredEtcdVersionOf(mi.image); measured && v != reported {
			// A stamp that disagrees with the measured version of the same
			// digest fails closed (#44, ADR-0042 §6.7 part 3): report the
			// stamp, refuse the roll, emit an event — a tampered or
			// mis-measured image is not a policy question.
			msg := fmt.Sprintf("Member %s stamps etcd %s but its image %s measured %s; reporting the stamp and refusing the roll",
				mi.placement.Member, reported, mi.image, v)
			r.record(q, "Warning", reasonStampDisagreement, msg)
			set(metav1.ConditionFalse, reasonStampDisagreement, msg)
			return imageRefused, nil
		}
		v, ok := version.Parse(reported)
		if !ok {
			// Check 4 (safety net): a member whose version cannot be
			// parsed leaves the floor unknown — never guessed.
			set(metav1.ConditionFalse, reasonFloorUnknown, fmt.Sprintf(
				"Member %s reports an etcd version (%q) that does not parse; the observed floor is unknown",
				mi.placement.Member, reported))
			return imageRefused, nil
		}
		if !haveFloor || floor.Before(v) {
			floor, haveFloor = v, true
		}
	}

	// Check 3 — the measured version must not be below the floor, strict:
	// a patch-level regression counts too (#44, §5).
	if haveFloor && measured.Before(floor) {
		set(metav1.ConditionFalse, reasonBelowObservedVersion, fmt.Sprintf(
			"The etcd version measured for %s (%s) is below the highest version a member runs (%s)",
			q.Spec.Image, measured, floor))
		return imageRefused, nil
	}
	set(metav1.ConditionTrue, reasonVerified, fmt.Sprintf(
		"Measured etcd version %s for %s, at or above the observed floor %s", measured, q.Spec.Image, floor))
	return imageVerified, nil
}

// setMeasuredImage persists the canary's measurement of spec.image on the
// live object (#44): the requeue paths never persist the status under
// construction (the caller's wholesale assignment at the end of a
// completed pass is too late for them), so the measurement writes the
// same way setCondition writes a condition.
func (r *EtcdClusterReconciler) setMeasuredImage(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	m etcdclusterv1alpha1.MeasuredImage) {

	q.Status.MeasuredImage = m
	if err := r.persistStatus(ctx, q); err != nil {
		logf.FromContext(ctx).Error(err, "Failed to persist the measured image", "image", m.Image)
	}
}

// mirrorMeasuredImage copies the persisted measurement into the status
// under construction (#44): a measurement this phase persisted directly
// must survive the caller's wholesale status assignment — the same shape
// as mirrorCondition.
func mirrorMeasuredImage(q *etcdclusterv1alpha1.EtcdCluster, status *etcdclusterv1alpha1.EtcdClusterStatus) {
	if q.Status.MeasuredImage.Image != "" {
		status.MeasuredImage = q.Status.MeasuredImage
	}
}

// measureImage drives the canary measurement of one image reference
// (#44, ADR-0042 §6.4): a short-lived pod per plane of the quorum's
// settled placement, executing the image's own etcd binary with
// etcdbinary.VersionCommand in the quorum's namespace, created through
// the uncached plane client under the operator's plane identity. The pod
// name is derived from the image reference, so an AlreadyExists means a
// previous pass's canary is still running. Every plane's canary must
// succeed and agree; on agreement the version is recorded in the
// digest-keyed cache, the pods are deleted, and the measurement is the
// caller's to persist (spec.image) or to serve as a member's fallback
// lookup. A failed canary is deleted so the retry starts fresh.
func (r *EtcdClusterReconciler) measureImage(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, image string) canaryMeasurement {

	name := canaryPodName(image)
	timeout, _ := r.gateCadence()
	var measured []memberPlacement
	measuredVersion := ""
	pending := false
	for _, p := range settledPlacements(placements) {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return canaryMeasurement{outcome: canaryFailed, reason: reasonCanaryFailed, detail: fmt.Sprintf(
				"Resolving the client of Dataplane %s for the canary of %s: %v", p.DataPlane, image, err)}
		}
		var pod corev1.Pod
		err = remote.Get(ctx, client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: name}, &pod)
		switch {
		case apierrors.IsNotFound(err):
			if err := remote.Create(ctx, canaryPod(q, r.fleetNamespace(ctx, q), image, name)); err != nil && !apierrors.IsAlreadyExists(err) {
				return canaryMeasurement{outcome: canaryFailed, reason: reasonCanaryFailed, detail: fmt.Sprintf(
					"Creating the canary pod for %s on Dataplane %s: %v", image, p.DataPlane, err)}
			}
			// The canary is running now (or a concurrent pass's already
			// is): pending, and the next pass reads it.
			pending = true
			continue
		case err != nil:
			return canaryMeasurement{outcome: canaryFailed, reason: reasonCanaryFailed, detail: fmt.Sprintf(
				"Reading the canary pod for %s on Dataplane %s: %v", image, p.DataPlane, err)}
		}
		if !canaryIsOurs(&pod, image) {
			// A pod under the canary's name that is not the canary: its
			// state decides nothing (#15 RC). It is deleted so the retry
			// measures fresh.
			if err := remote.Delete(ctx, &pod); err != nil && !apierrors.IsNotFound(err) {
				logf.FromContext(ctx).Error(err, "Failed to delete a foreign pod squatting the canary name", "pod", name, "plane", p.DataPlane)
			}
			pending = true
			continue
		}
		m := canaryObservation(&pod, time.Now(), timeout)
		if m.outcome == canaryFailed {
			// The failed canary is deleted so the backoff retry starts
			// fresh (V7): its result has been read.
			if err := remote.Delete(ctx, &pod); err != nil && !apierrors.IsNotFound(err) {
				logf.FromContext(ctx).Error(err, "Failed to delete the failed canary pod", "pod", name, "plane", p.DataPlane)
			}
			return m
		}
		if m.outcome == canaryPending {
			pending = true
			continue
		}
		if measuredVersion != "" && measuredVersion != m.version {
			// Every plane must agree: the same digest reporting different
			// versions is a failed measurement, never a choice. The pods
			// are deleted on every plane — read or not — so the retry
			// starts fresh.
			for _, done := range settledPlacements(placements) {
				if remote, err := r.dataplaneClient(ctx, done.DataPlane); err == nil {
					pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: r.fleetNamespace(ctx, q), Name: name}}
					if err := remote.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
						logf.FromContext(ctx).Error(err, "Failed to delete the canary pod", "pod", name, "plane", done.DataPlane)
					}
				}
			}
			return canaryMeasurement{outcome: canaryFailed, reason: reasonCanaryFailed, detail: fmt.Sprintf(
				"The canaries for %s disagree across planes: %s on %s and %s on %s", image, measuredVersion, measured[0].DataPlane, m.version, p.DataPlane)}
		}
		measuredVersion = m.version
		// Per-plane evidence (#15): the image's own binary executed on this
		// plane and printed its platform. The legacy destination gate and
		// the verified-architecture pin reuse exactly this recorded fact, so
		// a gate that runs after the one-shot pods are deleted still has
		// the proof instead of re-running a canary per member replaced. The
		// data-plane identity it was gathered on travels with it (#15).
		r.flagChecks.record(planeFlagKey(p.DataPlane, image, nil),
			flagEvidence{accepted: true, arch: m.arch, planeID: r.planeIdentity(p.DataPlane)})
		measured = append(measured, p)
	}
	if pending || len(measured) == 0 {
		return canaryMeasurement{outcome: canaryPending}
	}

	// Measured on every plane and in agreement: the pods are deleted
	// (their result has been read) and the digest-keyed cache records the
	// version — one entry serves spec.image and the member-image
	// fallback alike (#44, ADR-0042 §6.7 part 3).
	for _, p := range measured {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			continue // the pod is one-shot and swept on a later pass
		}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: r.fleetNamespace(ctx, q), Name: name}}
		if err := remote.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
			logf.FromContext(ctx).Error(err, "Failed to delete the canary pod", "pod", name, "plane", p.DataPlane)
		}
	}
	r.measurements.record(image, measuredVersion)
	return canaryMeasurement{outcome: canaryMeasured, version: measuredVersion}
}

// verifyTuningFlags is the tuning-capability preflight (#15 RC): before a
// roll disturbs a live Member, the resolved effective configuration's etcd
// flags are functionally accepted by the image the roll would run —
// probed on the disposable canary, never inferred from the measured etcd
// semver alone. A same-semver asset built without one of the flags exits
// non-zero at parse and fails closed here: the roll is refused with the
// rejected flag named, before anything is disturbed. Interoperability
// only — this is a functional acceptance check of the flags the resolver
// already validated, never a probe for crypto weaknesses.
//
// The verdict is bound to the desired image, the resolved args and the
// CURRENT placement (#15 RC): acceptance is cached per plane, never
// fleet-wide — a digest-pinned reference names a multi-arch index, so the
// binary one plane's node resolves can differ from another's, and a
// placement that changes is a cache miss that probes the new plane again.
// The node arch each probe landed on is recorded with the answer, parsed
// from the probe's own `etcd --version` output. An in-flight replacement
// is never aborted by the verdict.
func (r *EtcdClusterReconciler) verifyTuningFlags(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, target *memberv1alpha1.MemberEffectiveConfig) imageVerdict {

	args := effectiveconfig.Resolve(target).EtcdArgs()
	// The planes of the current placement that hold no accepted evidence
	// of this image and args: each of them is probed (again).
	pending := make([]memberPlacement, 0, len(placements))
	probing := make([]string, 0, len(placements))
	for _, p := range settledPlacements(placements) {
		if ev, known := r.flagChecks.lookup(planeFlagKey(p.DataPlane, q.Spec.Image, args)); known {
			if ev.accepted {
				continue
			}
			setCondition(ctx, r, q, conditionImageVerified, metav1.ConditionFalse, reasonTuningUnsupported,
				fmt.Sprintf("The image %s does not accept the tuning flags a member of this quorum would run; a roll would render them unusable", q.Spec.Image))
			return imageRefused
		}
		pending = append(pending, p)
		probing = append(probing, p.DataPlane)
	}
	if len(pending) == 0 {
		return imageVerified // every plane of the current placement accepted
	}
	m := r.measureTuningFlags(ctx, q, pending, q.Spec.Image, args)
	switch m.outcome {
	case canaryPending:
		setCondition(ctx, r, q, conditionImageVerified, metav1.ConditionUnknown, reasonMeasuring, fmt.Sprintf(
			"Probing whether %s accepts the tuning flags a member of this quorum would run, with a canary pod on %s",
			q.Spec.Image, strings.Join(probing, ", ")))
		return imageMeasuring
	case canaryFailed:
		setCondition(ctx, r, q, conditionImageVerified, metav1.ConditionFalse, reasonTuningUnsupported, m.detail)
		return imageRefused
	}
	return imageVerified
}

// verifyDestinationPlane holds a new member's placement until the
// DESTINATION plane carries positive evidence of the image and args that
// member would run (#15 RC, #15 CY): the preflight probes the planes of
// the settled placement, so a spare the selector admits mid-roll — the
// cross-plane gap replacement, a single voter's move to another plane, the
// plane a scale-up grows onto — is a plane no canary ever measured, and
// the in-flight skip would project a learner onto it sight unseen. image
// is what the new member would run (the founder target's image, exactly
// what the projection stamps). A LEGACY destination that already hosts a
// member of this quorum serving the image needs no probe (see
// verifyDestination); a tuned destination is always proven by its probe
// evidence, and an empty shell projected onto the plane proves nothing and
// never credits it. A destination is genuinely probed — the image's
// own binary executes on the destined scheduling domain — and the answer
// is bound to the effective image, the resolved args and the plane, with
// the runtime architecture the probe's own binary reported: an acceptance
// measured on another architecture than the plane's latest known one is
// stale, never positively reused, and the plane is probed again. The
// probe's namespace is ensured first (#15 CY): a fresh spare hosts
// nothing of this quorum yet, and the owned fleet namespace is created
// without projecting a Member just to bootstrap it. A pending probe holds
// the placement (nothing is issued, created or disrupted); a refusal
// refuses it outright.
//
// The probe's coverage boundary is honest: the operator contract carries
// no per-member node selection, so the probe's pod lands anywhere the
// plane schedules it (the preferred affinity to this quorum's nodes is a
// preference, not a constraint) and the acceptance covers the plane with
// the architecture the probe's own binary reported. A heterogeneous
// plane's other architectures are never claimed covered; the acceptance
// is re-probed whenever the plane's latest known architecture changes.
func (r *EtcdClusterReconciler) verifyDestinationPlane(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement,
	plane, image string, target *memberv1alpha1.MemberEffectiveConfig) (imageVerdict, error) {

	return r.verifyDestination(ctx, q, placements, plane, "", image, target)
}

// verifyDestination is verifyDestinationPlane for a new member constrained
// to zone ("" under cluster placement) (#15): a tuned member's pin must be
// an architecture its OWN zone offers, so a zoned destination is proven by
// a probe hard-constrained to that zone (verifyZonedDestination) — a first
// plane-wide probe that happened to land in another zone never constrains
// a later zone to an architecture it cannot schedule.
//
// The presence credit is a LEGACY destination's only (#15): a tuned member
// is created carrying an immutable pin, and the pin may only be declared on
// affirmative evidence for the exact workload, the plane's resolved
// identity, the member's location and a qualified architecture — the
// probe's own report. A same-plane predecessor's presence carries none of
// that (an unpinned founder has no pin to pass on, and its status.image
// outlives its pod), so a tuned destination is always proven by its probe
// evidence, cached or fresh, and never by presence. A legacy member carries
// no pin, and its plane is credited by a member SERVING the exact image
// there: adopted, its pod running (PodRunning) under a reported pod UID —
// never a stale status.image left by a pod that is gone, never an empty
// shell or a name in the target.
func (r *EtcdClusterReconciler) verifyDestination(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement,
	plane, zone, image string, target *memberv1alpha1.MemberEffectiveConfig) (imageVerdict, error) {

	if target == nil {
		for _, p := range settledPlacements(placements) {
			if p.DataPlane == plane && p.Exists && p.adopted() && p.Serving &&
				p.RunningImage == image && p.EffectiveConfig == nil {
				return imageVerified, nil
			}
		}
	}
	dest := memberPlacement{Quorum: q.Name, DataPlane: plane}
	probing := func(detail string) (imageVerdict, error) {
		setCondition(ctx, r, q, conditionImageVerified, metav1.ConditionUnknown, reasonMeasuring, detail)
		return imageMeasuring, nil
	}

	// The probe pod lands in the quorum's fleet namespace, which a fresh
	// spare does not host yet (#15 CY): the owned namespace is ensured
	// before the pod is created — never by projecting a Member to
	// bootstrap it. ensureNamespace is idempotent and ownership-checked.
	remote, err := r.dataplaneClient(ctx, plane)
	if err != nil {
		return imageRefused, fmt.Errorf("resolving the client of the destination Dataplane %s: %w", plane, err)
	}
	if err := ensureNamespace(ctx, remote, q, r.fleetNamespace(ctx, q), plane); err != nil {
		return imageRefused, err
	}

	if target == nil {
		// The per-plane measurement evidence first (#15): a canary that
		// already executed this image on this plane — the roll gate's own
		// measurement, or this gate's earlier pass — is durable evidence,
		// and the one-shot pod it read is gone. Without the record, every
		// gated step of a legacy replacement would re-run a canary. The
		// evidence is bound to the plane's resolved identity (#15): a
		// kubeconfig rotation that re-points the display name at another
		// cluster invalidates it.
		if ev, known := r.flagChecks.lookupOn(planeFlagKey(plane, image, nil), r.planeIdentity(plane)); known && ev.accepted {
			return imageVerified, nil
		}
		// A legacy render carries no flags to probe: the image's own binary
		// must execute on the destination plane — the etcd-version canary.
		m := r.measureImage(ctx, q, []memberPlacement{dest}, image)
		switch m.outcome {
		case canaryPending:
			return probing(fmt.Sprintf(
				"Measuring the etcd version of %s with a canary pod on Dataplane %s, the destination of a new member, before a learner is projected onto it",
				image, plane))
		case canaryFailed:
			setCondition(ctx, r, q, conditionImageVerified, metav1.ConditionFalse, m.reason, m.detail)
			return imageRefused, fmt.Errorf(
				"the destination Dataplane %s cannot run %s: %s; no successor is projected onto it", plane, image, m.detail)
		}
		if v := q.Status.MeasuredImage; v.Image == image && v.EtcdVersion != "" && v.EtcdVersion != m.version {
			msg := fmt.Sprintf("The canaries for %s disagree: Dataplane %s measured etcd %s where the quorum measured %s",
				image, plane, m.version, v.EtcdVersion)
			setCondition(ctx, r, q, conditionImageVerified, metav1.ConditionFalse, reasonCanaryFailed, msg)
			return imageRefused, fmt.Errorf("the destination Dataplane %s: %s", plane, msg)
		}
		return imageVerified, nil
	}

	args := effectiveconfig.Resolve(target).EtcdArgs()
	if zone != "" {
		return r.verifyZonedDestination(ctx, q, plane, zone, image, args)
	}
	key := planeFlagKey(plane, image, args)
	if ev, known := r.flagChecks.lookupOn(key, r.planeIdentity(plane)); known {
		if !ev.accepted {
			msg := fmt.Sprintf(
				"The image %s does not accept the tuning flags a member of this quorum would run; a successor is never projected onto Dataplane %s",
				image, plane)
			setCondition(ctx, r, q, conditionImageVerified, metav1.ConditionFalse, reasonTuningUnsupported, msg)
			return imageRefused, fmt.Errorf("the destination Dataplane %s: %s", plane, msg)
		}
		if _, ok := advertiseArch(ev.arch); !ok {
			// The probe's own binary reported no qualified architecture
			// (#15): the acceptance is real, but the verified-architecture
			// pin it would have to carry cannot be expressed, and a member
			// projected unconstrained there would silently widen the
			// placement beyond the proof. The destination is refused.
			msg := fmt.Sprintf(
				"The probe of %s on Dataplane %s reported %q as its platform, an architecture this operator is not qualified to advertise (qualified: %s); no member is placed onto the plane until its probe reports a qualified architecture",
				image, plane, ev.arch, strings.Join(advertisedArchitectures, ", "))
			setCondition(ctx, r, q, conditionImageVerified, metav1.ConditionFalse, reasonDestinationArchUnsupported, msg)
			return imageRefused, fmt.Errorf("the destination Dataplane %s: %s", plane, msg)
		}
		latest, knownArch := r.flagChecks.archOf(plane)
		if !knownArch || latest == ev.arch {
			return imageVerified, nil // the plane's latest known arch matches the acceptance's
		}
		// A stale architecture (#15 RC): the acceptance was measured on
		// another runtime arch than the plane's latest probe reported, so it
		// is never positively reused. The stale probe's pod is swept so the
		// fresh probe measures the plane as it is now.
		r.record(q, "Warning", reasonDestinationStaleArch, fmt.Sprintf(
			"The tuning-flag acceptance of %s on Dataplane %s was measured on %s while the plane's latest probe reported %s; the stale acceptance is discarded and the plane is probed again",
			image, plane, ev.arch, latest))
		r.sweepDestinationProbe(ctx, q, plane, canaryTuningKey(image, args))
	}
	m := r.measureTuningFlags(ctx, q, []memberPlacement{dest}, image, args)
	switch m.outcome {
	case canaryPending:
		return probing(fmt.Sprintf(
			"Probing whether %s accepts the tuning flags a member of this quorum would run, with a canary pod on Dataplane %s, the destination of a new member, before a learner is projected onto it",
			image, plane))
	case canaryFailed:
		setCondition(ctx, r, q, conditionImageVerified, metav1.ConditionFalse, reasonTuningUnsupported, m.detail)
		return imageRefused, fmt.Errorf(
			"the destination Dataplane %s does not accept the tuning flags of %s: %s; no successor is projected onto it", plane, image, m.detail)
	}
	// A fresh probe's acceptance carries the architecture its own binary
	// printed (#15): one proven viable architecture is enough — the pin
	// records exactly it — but an architecture that cannot be advertised is
	// a refusal, the same as the cached acceptance above.
	if _, ok := advertiseArch(m.arch); !ok {
		msg := fmt.Sprintf(
			"The probe of %s on Dataplane %s reported %q as its platform, an architecture this operator is not qualified to advertise (qualified: %s); no member is placed onto the plane until its probe reports a qualified architecture",
			image, plane, m.arch, strings.Join(advertisedArchitectures, ", "))
		setCondition(ctx, r, q, conditionImageVerified, metav1.ConditionFalse, reasonDestinationArchUnsupported, msg)
		return imageRefused, fmt.Errorf("the destination Dataplane %s: %s", plane, msg)
	}
	return imageVerified, nil
}

// errDestinationProbing holds the membership engine while a destination
// plane's probe has not answered yet (#15 CY): no learner shell is
// projected and no membership is added until the plane proves it can run
// what the new member would run.
var errDestinationProbing = errors.New("probing the destination plane before the member joins it")

// errDestinationEnforcement holds the membership engine while a joiner's
// scheduling constraint is not yet PROVEN enforceable on its destination
// (#15): the shell must exist carrying the pin its destination evidence
// produced, and the member operator's own render of its pod must
// hard-constrain the pinned architectures. No voter is removed and no
// learner is admitted until it is.
var errDestinationEnforcement = errors.New("waiting for the destination to prove the scheduling constraint enforceable")

// The member operator's render contract this package OBSERVES (#15): the
// labels, annotation, operand container and node labels of the member pod.
// The renderer itself lives in the member-operator's internal package and
// cannot be imported across modules without a vendor change; these
// constants mirror its published identifiers and must move with them. They
// are the OBSERVATION side only — no rendering rules are duplicated here.
const (
	// memberUIDAnnotation carries the Member's UID onto the pod the member
	// operator renders: the renderer's own binding of a pod to its Member.
	memberUIDAnnotation = "etcd-multicluster.managed.openshift.io/member-uid"
	// memberLabelKey carries the member pod's member name.
	memberLabelKey = "etcd-multicluster.managed.openshift.io/member"
	// operandContainer is the member pod's etcd container.
	operandContainer = "etcd"
	// The well-known node labels the observed binding is checked against.
	nodeOSLabel     = "kubernetes.io/os"
	nodeArchLabel   = "kubernetes.io/arch"
	nodeZoneLabel   = "topology.kubernetes.io/zone"
	nodeHostLabel   = "kubernetes.io/hostname"
	dataClaimSuffix = "-data"
)

// podSpecEnforcesArch reports whether the member operator's render of this
// pod spec HARD-constrains kubernetes.io/arch to exactly archs and
// kubernetes.io/os to linux (#15): a nodeSelector entry per architecture,
// or required node-affinity terms admitting exactly the pinned set. Every
// OR-alternative of the required affinity must itself hard-place inside the
// pin — a zone-only term admits un-pinned nodes and is not enforcement;
// nil or empty terms, and any operator other than In, are not proof. The
// admitted set must equal the pin exactly: broader is a render that did not
// take the field, narrower is a render that changed it — neither counts.
func podSpecEnforcesArch(pod *corev1.Pod, archs []string) bool {
	if len(archs) == 0 {
		return false // nothing pinned: nothing to enforce
	}
	if pod.Spec.NodeSelector[nodeOSLabel] != linuxOS {
		return false // the render always carries the linux OS entry
	}
	hard := map[string]bool{}
	if arch, ok := pod.Spec.NodeSelector[nodeArchLabel]; ok {
		hard[arch] = true
	}
	var required *corev1.NodeSelector
	if aff := pod.Spec.Affinity; aff != nil && aff.NodeAffinity != nil {
		required = aff.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	}
	if required != nil {
		if len(required.NodeSelectorTerms) == 0 {
			return false // nil/empty terms constrain nothing: not proof
		}
		for _, term := range required.NodeSelectorTerms {
			termArchs := map[string]bool{}
			for _, req := range term.MatchExpressions {
				if req.Key != nodeArchLabel {
					continue
				}
				if req.Operator != corev1.NodeSelectorOpIn {
					return false // an unsupported operator is not proof
				}
				for _, v := range req.Values {
					termArchs[v] = true
				}
			}
			// Every OR-alternative must itself hard-place inside the pin:
			// a term without an arch expression (a zone-only term) admits
			// un-pinned nodes through the back door.
			if len(termArchs) == 0 {
				return false
			}
			for a := range termArchs {
				if !slices.Contains(archs, a) {
					return false // broader than the pin
				}
				hard[a] = true
			}
		}
	}
	if len(hard) != len(archs) {
		return false // narrower than the pin, or no hard constraint at all
	}
	for _, a := range archs {
		if !hard[a] {
			return false
		}
	}
	return true
}

// observeEnforcedBinding observes the member operator's rendered pod and
// the node the scheduler actually bound it to, and reports the first proof
// that does not hold (#15). The pod is proven to be THIS member's render —
// the renderer's own member-uid annotation, the quorum and member labels,
// a nonterminating status and nonempty expected identities — running the
// exact operand image and the resolved etcd args of the member's effective
// configuration; its spec must hard-place the pin; and its ACTUAL binding
// (spec.nodeName, never a scheduling candidate) must sit on a real node
// whose labels satisfy the OS/arch pin, the member's zone and — for a
// hostPath member — the retained hostname the advertisement pins; a
// PVC-backed member's data claim must be the member's own. etcd serving is
// deliberately NOT required: a learner may be admitted the moment the
// binding is proven, before the member serves.
func (r *EtcdClusterReconciler) observeEnforcedBinding(ctx context.Context,
	remote client.Client, ns string, qm *memberv1alpha1.Member, pin []string) error {

	_, err := r.observeBinding(ctx, remote, ns, qm, pin)
	return err
}

// observedBinding is what observeBinding proved about a member's standing
// render (#15): the node the scheduler actually bound the pod to, that
// node's architecture label, and — for a PVC-backed member — the data
// claim's identity and the volume it is bound to. The in-place step
// persists it, before its first destructive write, as the durable proof a
// later rollback is bound to (retainedBinding).
type observedBinding struct {
	node       string
	arch       string
	claimName  string
	claimUID   string
	volumeName string
}

// observeBinding is observeEnforcedBinding returning the proof it observed.
func (r *EtcdClusterReconciler) observeBinding(ctx context.Context,
	remote client.Client, ns string, qm *memberv1alpha1.Member, pin []string) (*observedBinding, error) {

	hold := func(format string, args ...any) (*observedBinding, error) {
		return nil, fmt.Errorf("%w: %s", errDestinationEnforcement, fmt.Sprintf(format, args...))
	}
	member := qm.Spec.MemberName
	if member == "" || qm.UID == "" {
		return hold("member %s carries no established identity to prove its pod against", qm.Name)
	}
	podName := qm.Status.PodName
	if podName == "" {
		podName = member // memberName is the member pod's name (the API contract)
	}
	var pod corev1.Pod
	err := remote.Get(ctx, client.ObjectKey{Namespace: ns, Name: podName}, &pod)
	switch {
	case apierrors.IsNotFound(err):
		return hold("the member operator has not rendered %s's pod yet", member)
	case err != nil:
		return nil, fmt.Errorf("reading the pod of member %s: %w", member, err)
	}
	// The renderer's own identity binding: a pod is this member's render
	// only when it carries the Member's UID, its quorum and its member
	// name. A name, a label or a pin alone proves nothing — a foreign or
	// stale pod squatting either is never credited.
	if pod.Annotations[memberUIDAnnotation] != string(qm.UID) {
		return hold("the pod %s is not member %s's render: the member-uid annotation does not name this Member (UID %q)",
			podName, member, qm.UID)
	}
	// The Kubernetes ownership record, in addition to the renderer's
	// signals (#15): the member operator creates the pod with the Member as
	// its CONTROLLER ownerReference (SetControllerReference), so a render
	// of this Member names exactly its group, kind, name and UID with
	// controller=true. A pod controlled by anything else — another Member
	// incarnation, another controller, nobody — is never credited, however
	// its labels and annotations read; nothing here deletes or adopts it.
	if why := memberControllerMismatch(&pod, qm); why != "" {
		return hold("the pod %s is not member %s's render: %s", podName, member, why)
	}
	if pod.Labels[quorumLabel] != qm.Spec.QuorumName || pod.Labels[memberLabelKey] != member {
		return hold("the pod %s is not attributable to member %s of this quorum", podName, member)
	}
	if !pod.DeletionTimestamp.IsZero() || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return hold("the pod %s of member %s is terminating or finished, so it is not a standing binding", podName, member)
	}
	if err := operandRendered(&pod, qm); err != nil {
		return nil, err
	}
	if !podSpecEnforcesArch(&pod, pin) {
		// The renderer ignored the pin (#15): the plane stores the field but
		// does not obey it. This is the non-destructive hold — the exact
		// missing capability is a member-operator build that renders the
		// hard arch constraints of spec.verifiedArchitectures onto the
		// member pod, composed with the zone and hostname pins.
		return hold("the pod %s of member %s does not hard-constrain kubernetes.io/arch to %v: the plane's member operator does not render the verified-architecture contract yet",
			podName, member, pin)
	}
	return boundNodeEligible(ctx, remote, ns, &pod, qm, pin)
}

// memberKind is the Member API kind a member pod's controller reference
// names.
const memberKind = "Member"

// memberControllerMismatch reports why the pod's CONTROLLER ownerReference
// is not exactly qm (#15), or "" when it is: the reference marked
// controller=true must name the Member API group, the Member kind, the
// Member's name and its UID. A reference without controller=true is not a
// controller; a pod with none is unowned. The API version's version part is
// deliberately not compared: a served-version change of the Member API does
// not change who owns the pod.
func memberControllerMismatch(pod *corev1.Pod, qm *memberv1alpha1.Member) string {
	ref := metav1.GetControllerOf(pod)
	if ref == nil {
		return "it carries no controller ownerReference"
	}
	gv, err := schema.ParseGroupVersion(ref.APIVersion)
	switch {
	case err != nil || gv.Group != memberv1alpha1.GroupVersion.Group || ref.Kind != memberKind:
		return fmt.Sprintf("its controller is %s %s/%s, not a %s of %s", ref.APIVersion, ref.Kind, ref.Name,
			memberKind, memberv1alpha1.GroupVersion.Group)
	case ref.Name != qm.Name || qm.UID == "" || ref.UID != qm.UID:
		return fmt.Sprintf("its controller is Member %s (UID %q), not Member %s (UID %q)", ref.Name, ref.UID, qm.Name, qm.UID)
	}
	return ""
}

// operandRendered proves the pod's NAMED operand container runs the exact
// intended workload (#15): the member's own image, and — for a tuned
// member — every resolved etcd argument of its immutable effective
// configuration present verbatim in the launch args. A retargeted render
// running another image or another configuration's flags is not the
// workload that was proven.
func operandRendered(pod *corev1.Pod, qm *memberv1alpha1.Member) error {
	hold := func(format string, args ...any) error {
		return fmt.Errorf("%w: %s", errDestinationEnforcement, fmt.Sprintf(format, args...))
	}
	member := qm.Spec.MemberName
	cs := podContainerSpec(pod, operandContainer)
	if cs == nil {
		return hold("the pod %s of member %s has no %q operand container", pod.Name, member, operandContainer)
	}
	if cs.Image != qm.Spec.Image {
		return hold("the pod %s of member %s runs %q, not the member's image %q",
			pod.Name, member, cs.Image, qm.Spec.Image)
	}
	if qm.Spec.EffectiveConfig == nil {
		return nil // a legacy member launches no resolved arguments
	}
	for _, arg := range effectiveconfig.Resolve(qm.Spec.EffectiveConfig).EtcdArgs() {
		if !slices.Contains(cs.Args, arg) {
			return hold("the pod %s of member %s does not launch the resolved etcd argument %q",
				pod.Name, member, arg)
		}
	}
	return nil
}

// boundNodeEligible proves the pod's ACTUAL binding — the node the
// scheduler chose, never a scheduling candidate (#15) — sits on a real
// node whose labels satisfy the OS/arch pin and the member's zone, and
// that the member's storage locality stands: a hostPath member is bound to
// its retained node, and a PVC-backed member's data claim is the member's
// own and bound. etcd serving is deliberately NOT required.
func boundNodeEligible(ctx context.Context, remote client.Client, ns string,
	pod *corev1.Pod, qm *memberv1alpha1.Member, pin []string) (*observedBinding, error) {

	hold := func(format string, args ...any) (*observedBinding, error) {
		return nil, fmt.Errorf("%w: %s", errDestinationEnforcement, fmt.Sprintf(format, args...))
	}
	member := qm.Spec.MemberName
	if pod.Spec.NodeName == "" {
		return hold("the pod %s of member %s is not scheduled to a node yet: its constraints are a candidate, not a binding",
			pod.Name, member)
	}
	var node corev1.Node
	if err := remote.Get(ctx, client.ObjectKey{Name: pod.Spec.NodeName}, &node); err != nil {
		return hold("the node %s the pod of member %s is bound to cannot be read: %v",
			pod.Spec.NodeName, member, err)
	}
	if node.Labels[nodeOSLabel] != linuxOS || !slices.Contains(pin, node.Labels[nodeArchLabel]) {
		return hold("the node %s the pod of member %s is bound to reports os=%q arch=%q, outside the pin %v",
			pod.Spec.NodeName, member, node.Labels[nodeOSLabel], node.Labels[nodeArchLabel], pin)
	}
	if qm.Spec.Zone != "" && node.Labels[nodeZoneLabel] != qm.Spec.Zone {
		return hold("the node %s the pod of member %s is bound to sits in zone %q, not the member's zone %q",
			pod.Spec.NodeName, member, node.Labels[nodeZoneLabel], qm.Spec.Zone)
	}
	if len(qm.Spec.VolumeClaimTemplates) > 0 {
		// Storage locality: the data claim the pod mounts must be THIS
		// member's own — a claim retained for another identity is the
		// predecessor's, and a partially admitted shell must not adopt,
		// wipe or remove it before confirmation (#15). The claim's
		// controller reference is the member operator's own ownership
		// record; nothing here touches the claim.
		claimName := member + dataClaimSuffix
		var claim corev1.PersistentVolumeClaim
		if err := remote.Get(ctx, client.ObjectKey{Namespace: ns, Name: claimName}, &claim); err != nil {
			return hold("the data claim %s of member %s cannot be read: %v", claimName, member, err)
		}
		owned := false
		for _, ref := range claim.OwnerReferences {
			if ref.UID == qm.UID && ref.Controller != nil && *ref.Controller {
				owned = true
			}
		}
		if !owned {
			return hold("the data claim %s is not member %s's own (it is retained for another identity or unowned): the binding cannot be credited to this member",
				claimName, member)
		}
		if claim.Status.Phase != corev1.ClaimBound {
			return hold("the data claim %s of member %s is not bound yet", claimName, member)
		}
		return &observedBinding{
			node: pod.Spec.NodeName, arch: node.Labels[nodeArchLabel],
			claimName: claimName, claimUID: string(claim.UID), volumeName: claim.Spec.VolumeName,
		}, nil
	}
	if qm.Spec.Advertisement.NodeName != "" && pod.Spec.NodeName != qm.Spec.Advertisement.NodeName {
		// A hostPath member's data lives on its adopted node: the retained
		// hostname pin IS the storage locality.
		return hold("the pod %s of member %s is bound to node %s, not the member's retained hostPath node %s",
			pod.Name, member, pod.Spec.NodeName, qm.Spec.Advertisement.NodeName)
	}
	return &observedBinding{node: pod.Spec.NodeName, arch: node.Labels[nodeArchLabel]}, nil
}

// enforceableDestination is the last gate before an irreversible membership
// action — a voter removed for a joiner, or a learner admitted or promoted
// (#15) — and it proves the joiner's scheduling constraint is ENFORCEABLE
// on its destination, not merely desirable: the Member must exist carrying
// exactly the pin its destination evidence produced (a plane whose API
// dropped or rewrote the field fails here), and the member operator's
// render of the joiner's pod — proven by the renderer's own member-uid
// binding — must hard-constrain the pinned architectures and be actually
// bound to a node inside the pin, the member's zone and its storage
// locality. The schema check at the shell's creation proved the plane can
// STORE the field; only the rendered pod proves the plane OBEYS it — a
// dry-run or a stored field never does. A tuned quorum admits no EMPTY
// pin: without a proven architecture there is nothing to enforce, and an
// unpinned admission is exactly the silent widening the contract forbids.
// A legacy quorum (target nil) pins nothing and passes untouched, so legacy
// progress never changes. A shell that does not exist yet is projected
// here — the probe gate ahead of this one already passed, and a shell holds
// no raft seat and no data, so it is reversible — and the action waits for
// the next pass to observe the member operator's render. Founding is never
// reached through this gate: an unapplied quorum's members are the
// projection phase's own path. The membership phase holds every admission
// of an unapplied tuned quorum at its entry (growthAwaitsEarnedBootstrap),
// so for a tuned quorum the unapplied refusal below is a defense that
// phase no longer reaches.
//
// An EXISTING shell's pin is immutable, while the probe evidence the pin
// was derived from lives in process memory: after a restart, an
// unconstrained probe on a mixed-architecture plane can answer for the
// other arch, and comparing the shell against that answer would refuse a
// correct shell forever — after its voter may already have been removed
// for it. So a shell this hub stamped for EXACTLY the workload it would run
// (owner, image and effective configuration) keeps its own pin as the
// constraint, and only that arch is re-proven: by standing evidence for
// it, or by a probe hard-constrained to it (proveArchitecture). A shell for
// another workload, or one this hub did not stamp, is never credited this
// way.
func (r *EtcdClusterReconciler) enforceableDestination(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, p memberPlacement) error {

	image, target, err := founderTargetOf(q)
	if err != nil {
		return err
	}
	noProof := func() error {
		// No empty-pin permission (#15): a tuned quorum's non-founder
		// admission without a proven architecture is an unconstrained
		// placement — never a pass. The refusal names what is missing.
		return fmt.Errorf(
			"no proven architecture stands for member %s on Dataplane %s: the destination never qualified one for the workload it would run; no voter is removed and no learner is admitted onto it until its probe reports a qualified architecture",
			p.Member, p.DataPlane)
	}
	pin := r.verifiedArchitecturesFor(target, p, p.DataPlane, image)
	if target == nil && len(pin) == 0 {
		return nil // a legacy quorum's member: its policy stands untouched
	}
	remote, err := r.dataplaneClient(ctx, p.DataPlane)
	if err != nil {
		return err
	}
	ns := r.fleetNamespace(ctx, q)
	var qm memberv1alpha1.Member
	err = remote.Get(ctx, client.ObjectKey{Namespace: ns, Name: p.Member}, &qm)
	if err == nil && target != nil && len(qm.Spec.VerifiedArchitectures) > 0 &&
		!slices.Equal(qm.Spec.VerifiedArchitectures, pin) && r.shellOwnsWorkload(ctx, q, &qm, image, target) {
		args := effectiveconfig.Resolve(target).EtcdArgs()
		for _, arch := range qm.Spec.VerifiedArchitectures {
			if err := r.proveArchitecture(ctx, q, p.DataPlane, qm.Spec.Zone, image, args, arch); err != nil {
				return err
			}
		}
		pin = slices.Clone(qm.Spec.VerifiedArchitectures)
	}
	if target != nil && len(pin) == 0 {
		return noProof()
	}
	switch {
	case apierrors.IsNotFound(err):
		if q.Status.AppliedImage == "" {
			// An unapplied quorum founds through the projection phase's own
			// path; a failed membership list on an applied quorum is never
			// a new bootstrap, and this gate never bootstraps one either.
			// The membership phase's earned-bootstrap hold keeps a tuned
			// quorum from getting here (#15); the refusal stays as the
			// defense behind it.
			return fmt.Errorf(
				"member %s is absent on Dataplane %s while the quorum has not earned its applied state: the destination enforcement gate does not project founding shells",
				p.Member, p.DataPlane)
		}
		// Project the shell the joiner needs: the render this gate must
		// observe cannot exist without it, and the shell itself carries no
		// raft seat. The next pass finds it and finishes the proof.
		if err := r.projectMember(ctx, q, etcdclusterv1alpha1.DataplaneReference{Name: p.DataPlane},
			p, nil, clusterStateExisting, false, ""); err != nil {
			return err
		}
		return fmt.Errorf("%w: successor %s was projected onto Dataplane %s and its pod's constraints are not observed yet",
			errDestinationEnforcement, p.Member, p.DataPlane)
	case err != nil:
		return fmt.Errorf("reading Member %s: %w", p.Member, err)
	}
	if !slices.Equal(qm.Spec.VerifiedArchitectures, pin) {
		// Whatever route left a Member without the pin its evidence produced
		// — a plane that dropped it after creation, a stray from an older
		// operator — its constraint is not standing, and nothing is removed
		// or admitted for it (#15).
		return fmt.Errorf(
			"successor %s on Dataplane %s does not carry the verified architectures %v its destination evidence produced: the plane's Member API does not stand at the destination contract (#15); no voter is removed and no learner is admitted onto it",
			p.Member, p.DataPlane, pin)
	}
	return r.observeEnforcedBinding(ctx, remote, ns, &qm, pin)
}

// shellOwnsWorkload reports whether an existing Member is a shell this hub
// stamped for EXACTLY the workload a new member would run (#15): its owner
// is this hub's, and its immutable image and effective configuration are
// the founder target's. Only such a shell's own pin is a known, immutable
// target constraint; any other Member's pin certifies nothing here.
func (r *EtcdClusterReconciler) shellOwnsWorkload(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	qm *memberv1alpha1.Member, image string, target *memberv1alpha1.MemberEffectiveConfig) bool {

	owner := r.ownerOf(ctx, q)
	return qm.Spec.QuorumName == q.Name &&
		!equality.Semantic.DeepEqual(owner, memberv1alpha1.MemberOwner{}) &&
		equality.Semantic.DeepEqual(qm.Spec.Owner, owner) &&
		qm.Spec.Image == image &&
		equality.Semantic.DeepEqual(qm.Spec.EffectiveConfig, target)
}

// proveArchitecture proves that image accepts args on arch on the plane,
// inside zone when the member is constrained to one (#15): a standing
// acceptance for the member's location (the plane-wide one, or the zone's
// own) whose binary reported exactly that arch, a cached answer of a probe
// hard-constrained to it, or a fresh constrained probe. The constrained
// probe's pod carries a nodeSelector for kubernetes.io/os=linux,
// kubernetes.io/arch=arch and — for a zoned member —
// topology.kubernetes.io/zone, so it can only answer for that arch where
// the member may run, and its answer must also REPORT that arch — a node
// whose label disagrees with its binary is a refusal, never a pass. One
// constrained probe settles a restarted operator's proof, so re-proving an
// existing shell is bounded. A pending probe holds; a rejection, an
// unschedulable probe (no node of that arch) or a mismatched report
// refuses with the reason, and nothing is removed or admitted.
func (r *EtcdClusterReconciler) proveArchitecture(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	plane, zone, image string, args []string, arch string) error {

	planeID := r.planeIdentity(plane)
	// Standing evidence of exactly this arch for the member's location: the
	// plane's unconstrained acceptance for an unzoned member, the zone's own
	// constrained acceptance for a zoned one — an answer another zone gave
	// proves nothing about the member's zone (#15).
	standing, known := r.flagChecks.lookupOn(planeFlagKey(plane, image, args), planeID)
	if zone != "" {
		standing, known = r.flagChecks.lookupConstrainedOn(
			constrainedFlagKey(plane, image, args, probeConstraint{zone: zone}), planeID)
	}
	if known && standing.accepted {
		if a, ok := advertiseArch(standing.arch); ok && a == arch {
			return nil
		}
	}
	c := probeConstraint{zone: zone, arch: arch}
	key := constrainedFlagKey(plane, image, args, c)
	if ev, known := r.flagChecks.lookupConstrainedOn(key, planeID); known {
		if ev.accepted {
			return nil
		}
		return fmt.Errorf("the destination Dataplane %s does not accept the tuning flags of %s on %s; no voter is removed and no learner is admitted onto it",
			plane, image, c)
	}
	m := r.measureConstrainedTuningFlags(ctx, q, plane, image, args, c)
	switch m.outcome {
	case canaryPending:
		return fmt.Errorf("%w: Dataplane %s, constrained to %s", errDestinationProbing, plane, c)
	case canaryFailed:
		if m.reason == reasonTuningUnsupported {
			r.flagChecks.recordConstrained(key, flagEvidence{accepted: false, arch: arch, planeID: planeID})
		}
		return fmt.Errorf("the probe of %s constrained to %s on Dataplane %s did not prove it: %s; no voter is removed and no learner is admitted onto it",
			image, c, plane, m.detail)
	}
	if a, ok := advertiseArch(m.arch); !ok || a != arch {
		return fmt.Errorf("the probe of %s constrained to %s on Dataplane %s reported %q: the node's architecture label and its binary disagree; no voter is removed and no learner is admitted onto it",
			image, c, plane, m.arch)
	}
	r.flagChecks.recordConstrained(key, flagEvidence{accepted: true, arch: m.arch, planeID: planeID})
	return nil
}

// verifyZonedDestination is the tuned destination gate for a member
// constrained to a zone (#15): the plane-wide probe lands on whatever node
// the plane schedules it, so the architecture it reports may exist only in
// another zone — pinning a zoned member to it would make the member
// unschedulable in its own zone forever. The zone's own evidence decides:
// a probe hard-constrained to linux nodes of the zone, whose own binary
// reports an architecture that zone actually offers. The answer is cached
// per plane, zone, image and resolved args, bound to the plane's resolved
// identity, and is what the member's pin is taken from
// (verifiedArchitecturesFor). A pending probe holds; a rejection, an
// unschedulable probe (the zone has no node that can run it) or an
// architecture this operator is not qualified to advertise refuses.
func (r *EtcdClusterReconciler) verifyZonedDestination(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	plane, zone, image string, args []string) (imageVerdict, error) {

	planeID := r.planeIdentity(plane)
	c := probeConstraint{zone: zone}
	key := constrainedFlagKey(plane, image, args, c)
	refuse := func(reason, msg string) (imageVerdict, error) {
		setCondition(ctx, r, q, conditionImageVerified, metav1.ConditionFalse, reason, msg)
		return imageRefused, fmt.Errorf("the destination Dataplane %s: %s", plane, msg)
	}
	unqualified := func(arch string) (imageVerdict, error) {
		return refuse(reasonDestinationArchUnsupported, fmt.Sprintf(
			"The probe of %s on Dataplane %s constrained to %s reported %q as its platform, an architecture this operator is not qualified to advertise (qualified: %s); no member is placed into the zone until its probe reports a qualified architecture",
			image, plane, c, arch, strings.Join(advertisedArchitectures, ", ")))
	}
	if ev, known := r.flagChecks.lookupConstrainedOn(key, planeID); known {
		if !ev.accepted {
			return refuse(reasonTuningUnsupported, fmt.Sprintf(
				"The image %s does not accept the tuning flags a member of this quorum would run in %s; a member is never projected there",
				image, c))
		}
		if _, ok := advertiseArch(ev.arch); !ok {
			return unqualified(ev.arch)
		}
		return imageVerified, nil
	}
	m := r.measureConstrainedTuningFlags(ctx, q, plane, image, args, c)
	switch m.outcome {
	case canaryPending:
		setCondition(ctx, r, q, conditionImageVerified, metav1.ConditionUnknown, reasonMeasuring, fmt.Sprintf(
			"Probing whether %s accepts the tuning flags a member of this quorum would run, with a canary pod on Dataplane %s constrained to %s, the destination of a new member, before it is projected there",
			image, plane, c))
		return imageMeasuring, nil
	case canaryFailed:
		if m.reason == reasonTuningUnsupported {
			r.flagChecks.recordConstrained(key, flagEvidence{accepted: false, planeID: planeID})
		}
		return refuse(m.reason, m.detail)
	}
	if _, ok := advertiseArch(m.arch); !ok {
		return unqualified(m.arch)
	}
	r.flagChecks.recordConstrained(key, flagEvidence{accepted: true, arch: m.arch, planeID: planeID})
	return imageVerified, nil
}

// measureConstrainedTuningFlags drives one tuning-flag probe
// hard-constrained to c on one plane (#15): the ordinary tuning probe's
// command and identity checks, with its own name and canary-image key so
// it never collides with the plane's unconstrained probe or another
// constraint's, and a nodeSelector that admits only linux nodes of the
// constraint's zone and architecture. A pod squatting the name that is not
// exactly this probe is deleted and decides nothing; an infra failure (an
// unschedulable probe included: no such node) is deleted for a fresh
// retry, a flag rejection is kept as the key's answer.
func (r *EtcdClusterReconciler) measureConstrainedTuningFlags(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	plane, image string, args []string, c probeConstraint) canaryMeasurement {

	failed := func(format string, a ...any) canaryMeasurement {
		return canaryMeasurement{outcome: canaryFailed, reason: reasonCanaryFailed, detail: fmt.Sprintf(format, a...)}
	}
	remote, err := r.dataplaneClient(ctx, plane)
	if err != nil {
		return failed("Resolving the client of Dataplane %s for the constrained tuning-flag canary of %s: %v", plane, image, err)
	}
	ns := r.fleetNamespace(ctx, q)
	if err := ensureNamespace(ctx, remote, q, ns, plane); err != nil {
		return failed("Ensuring the namespace of the constrained tuning-flag canary on Dataplane %s: %v", plane, err)
	}
	name := tuningCanaryConstrainedPodName(image, args, c)
	key := client.ObjectKey{Namespace: ns, Name: name}
	var pod corev1.Pod
	err = remote.Get(ctx, key, &pod)
	if apierrors.IsNotFound(err) {
		if err := remote.Create(ctx, tuningCanaryConstrainedPod(q, ns, image, name, args, c)); err != nil && !apierrors.IsAlreadyExists(err) {
			return failed("Creating the constrained tuning-flag canary pod for %s on Dataplane %s: %v", image, plane, err)
		}
		err = remote.Get(ctx, key, &pod)
	}
	if err != nil {
		return canaryMeasurement{outcome: canaryPending}
	}
	if !tuningCanaryConstrainedIsOurs(&pod, image, args, c) {
		if err := remote.Delete(ctx, &pod); err != nil && !apierrors.IsNotFound(err) {
			logf.FromContext(ctx).Error(err, "Failed to delete a foreign pod squatting the constrained tuning-flag canary name",
				"pod", name, "plane", plane)
		}
		return canaryMeasurement{outcome: canaryPending}
	}
	timeout, _ := r.gateCadence()
	m := tuningCanaryObservation(&pod, time.Now(), timeout)
	if m.outcome == canaryFailed && m.reason != reasonTuningUnsupported {
		if err := remote.Delete(ctx, &pod); err != nil && !apierrors.IsNotFound(err) {
			logf.FromContext(ctx).Error(err, "Failed to delete the failed constrained tuning-flag canary pod",
				"pod", name, "plane", plane)
		}
	}
	return m
}

// planeIdentity resolves the destination plane's durable client identity
// (#15): the key the dataplane cache built the current client under — the
// kubeconfig's UID/resourceVersion or the STS role/cluster/endpoint — not
// the Dataplane display name, which a kubeconfig rotation can re-point at
// another cluster. Evidence (probes, pins) is bound to it, so an answer
// another cluster's nodes gave is never credited to this one.
func (r *EtcdClusterReconciler) planeIdentity(plane string) string {
	return r.dataplane.identityOf(plane)
}

// gateDestination holds the membership engine's disruptive actions on a
// destination plane until the plane carries positive evidence of the
// image and args a new member there would run (#15 CY): the ordinary
// membership entrypoints — a learner shell projected, a learner
// registered, a retiree removed so its successor can join — run BEFORE
// the update phase in the pass order, so the roll gate and the tuning
// preflight have not verified anything for them; the gate closes that
// hole. all is the FULL placement list (retirees included): on a LEGACY
// quorum, a plane that already hosts a member of this quorum serving the
// image — a same-plane replacement's retiree included, never an empty shell
// or a stale status — is verified by that member's presence and probes
// nothing; a tuned destination is proven by its own probe evidence for the
// new member's zone (verifyDestination). zone is the zone the new member
// is constrained to, "" under cluster placement.
// Founder projection is deliberately NOT gated (OD-5): creation is never
// held up, and a founding quorum's shells are the projection phase's own
// path. A bootstrapped quorum's new members are gated everywhere they are
// projected (#15): the projection phase runs the same gate before it
// projects a shell a skipped or degraded membership pass would otherwise
// leave on an unproven plane, so a shell can never become its own
// destination permission.
func (r *EtcdClusterReconciler) gateDestination(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	all []memberPlacement, plane, zone string) error {

	if plane == "" {
		return nil
	}
	image, target, err := founderTargetOf(q)
	if err != nil {
		return err
	}
	switch verdict, verr := r.verifyDestination(ctx, q, all, plane, zone, image, target); verdict {
	case imageMeasuring:
		return fmt.Errorf("%w: Dataplane %s", errDestinationProbing, plane)
	case imageRefused:
		return verr
	}
	return nil
}

// sweepDestinationProbe deletes the destination plane's tuning-flag probe
// pod of one key (#15 RC): the acceptance it holds was measured on a stale
// architecture, so the fresh probe must land on the plane as it is now —
// never re-read the frozen answer of a pod that ran on another arch. An
// error is logged, not fatal: the probe the sweep precedes re-reads
// whatever remains and decides on its own terms.
func (r *EtcdClusterReconciler) sweepDestinationProbe(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster, plane, key string) {

	remote, err := r.dataplaneClient(ctx, plane)
	if err != nil {
		return
	}
	var pods corev1.PodList
	if err := remote.List(ctx, &pods, client.InNamespace(r.fleetNamespace(ctx, q)),
		client.MatchingLabels{canaryLabel: canaryTuningFlags}); err != nil {
		return
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Annotations[canaryImageAnnotation] != key {
			continue
		}
		if err := remote.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
			logf.FromContext(ctx).Error(err, "Failed to sweep a stale tuning-flag canary pod",
				"pod", pod.Name, "plane", plane)
		}
	}
}

// measureTuningFlags drives the tuning-flag probe of one image and args on
// the given placements (#15 RC): a short-lived pod per plane, executing
// the image's own etcd binary with the resolved args and --version — a
// binary that rejects any flag exits non-zero there. Every plane must
// succeed; an accepted probe's evidence is cached per plane with the node
// arch its own binary reported, and the accepted pod stays for its key's
// lifetime (the sweep removes it when the image or the args change). A pod
// read under the probe's name that is not the probe — a foreign or
// tampered one — never contributes a verdict: it is deleted so a fresh
// probe runs.
func (r *EtcdClusterReconciler) measureTuningFlags(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, image string, args []string) canaryMeasurement {

	name := tuningCanaryPodName(image, args)
	timeout, _ := r.gateCadence()
	pending := false
	probed := 0
	measuredArch := ""
	var pod corev1.Pod
	for _, p := range placements {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			return canaryMeasurement{outcome: canaryFailed, reason: reasonCanaryFailed, detail: fmt.Sprintf(
				"Resolving the client of Dataplane %s for the tuning-flag canary of %s: %v", p.DataPlane, image, err)}
		}
		key := client.ObjectKey{Namespace: r.fleetNamespace(ctx, q), Name: name}
		err = remote.Get(ctx, key, &pod)
		if apierrors.IsNotFound(err) {
			if err := remote.Create(ctx, tuningCanaryPod(q, r.fleetNamespace(ctx, q), image, name, args)); err != nil && !apierrors.IsAlreadyExists(err) {
				return canaryMeasurement{outcome: canaryFailed, reason: reasonCanaryFailed, detail: fmt.Sprintf(
					"Creating the tuning-flag canary pod for %s on Dataplane %s: %v", image, p.DataPlane, err)}
			}
			// Read what now exists — ours or a concurrent pass's — so a
			// probe that settles synchronously completes this pass.
			err = remote.Get(ctx, key, &pod)
		}
		if err != nil {
			pending = true
			continue
		}
		if !tuningCanaryIsOurs(&pod, image, args) {
			// A pod under the probe's name that is not the probe: its
			// state — terminated or not — decides nothing (#15 RC). It is
			// deleted so the retry probes fresh.
			if err := remote.Delete(ctx, &pod); err != nil && !apierrors.IsNotFound(err) {
				logf.FromContext(ctx).Error(err, "Failed to delete a foreign pod squatting the tuning-flag canary name", "pod", name, "plane", p.DataPlane)
			}
			pending = true
			continue
		}
		m := tuningCanaryObservation(&pod, time.Now(), timeout)
		if m.outcome == canaryFailed {
			// An unfinished or infra-failed probe is deleted so the retry
			// starts fresh; a FLAG REJECTION is kept — it is this key's
			// durable answer, re-read on every pass until the policy or
			// the image changes and the sweep removes it.
			if m.reason != reasonTuningUnsupported {
				if err := remote.Delete(ctx, &pod); err != nil && !apierrors.IsNotFound(err) {
					logf.FromContext(ctx).Error(err, "Failed to delete the failed tuning-flag canary pod", "pod", name, "plane", p.DataPlane)
				}
			}
			return m
		}
		if m.outcome == canaryPending {
			pending = true
			continue
		}
		probed++
		// The acceptance is cached per plane, with the node arch the
		// probe's own binary reported (#15 RC) and the data-plane identity
		// it was gathered on (#15).
		r.flagChecks.record(planeFlagKey(p.DataPlane, image, args),
			flagEvidence{accepted: true, arch: m.arch, planeID: r.planeIdentity(p.DataPlane)})
		if measuredArch == "" {
			measuredArch = m.arch // the measurement carries a probed plane's own report out (#15)
		}
	}
	if pending || probed == 0 {
		return canaryMeasurement{outcome: canaryPending}
	}
	return canaryMeasurement{outcome: canaryMeasured, arch: measuredArch}
}

// tuningCanaryObservation reads one tuning-flag canary pod into its
// measurement (#15 RC): the unschedulable, pull-failed and lapsed-deadline
// states are canaryObservation's; a non-zero exit is the refusal, with the
// binary's own message naming the rejected flag. Only the NAMED etcd
// container's termination decides (#15 RC): an injected container that
// exits first decides nothing, and a pruned status stays pending. A
// successful probe reports the OS/arch its own binary printed alongside
// the version, so the verdict's coverage is recorded fact.
func tuningCanaryObservation(pod *corev1.Pod, now time.Time, timeout time.Duration) canaryMeasurement {
	failed := func(reason, detail string) canaryMeasurement {
		return canaryMeasurement{outcome: canaryFailed, reason: reason, detail: fmt.Sprintf("Tuning-flag canary pod %s: %s", pod.Name, detail)}
	}
	for i := range pod.Status.Conditions {
		c := &pod.Status.Conditions[i]
		if c.Status == corev1.ConditionFalse && c.Reason == "Unschedulable" {
			return failed(reasonUnschedulable, "unschedulable")
		}
	}
	cs := containerStatusOf(pod, canaryContainer)
	if w := csWaiting(cs); w != nil && (w.Reason == "ErrImagePull" || w.Reason == "ImagePullBackOff") {
		return failed(reasonImagePullFailed, "the image could not be pulled ("+w.Reason+")")
	}
	if pod.Status.Reason == "DeadlineExceeded" {
		return failed(reasonCanaryTimedOut, "exceeded its active deadline")
	}
	// The NAMED container's termination decides before the deadline and the
	// phase: a settled probe has its answer whatever the clock says, and a
	// refused flag fails the pod AND names the flag in its termination
	// message. Another container's termination — an injected one that exits
	// first included — never does (#15 RC).
	if t := csTerminated(cs); t != nil {
		if t.ExitCode != 0 {
			detail := fmt.Sprintf("exited with code %d: the image does not accept the tuning flags", t.ExitCode)
			if msg := strings.TrimSpace(t.Message); msg != "" {
				detail = fmt.Sprintf("exited with code %d: %s", t.ExitCode, msg)
			}
			return failed(reasonTuningUnsupported, detail)
		}
		return canaryMeasurement{outcome: canaryMeasured, arch: archOfVersionOutput(t.Message)}
	}
	if now.After(pod.CreationTimestamp.Add(timeout)) {
		return failed(reasonCanaryTimedOut, fmt.Sprintf("did not finish within %s of its creation", timeout))
	}
	if pod.Status.Phase == corev1.PodFailed {
		return failed(reasonCanaryFailed, "the pod failed")
	}
	return canaryMeasurement{outcome: canaryPending}
}

// tuningCanaryIsOurs reports whether the pod is the probe this pass would
// have created (#15 RC): the derived name is only a pointer — the pod must
// carry this probe's key annotation, the tuning canary's label, and a
// NAMED etcd container running the desired image with the rendered
// command. A pod that fails any of that — a foreign pod squatting the
// name, a tampered one — never contributes a verdict.
func tuningCanaryIsOurs(pod *corev1.Pod, image string, args []string) bool {
	if pod.Annotations[canaryImageAnnotation] != canaryTuningKey(image, args) {
		return false
	}
	if pod.Labels[canaryLabel] != canaryTuningFlags {
		return false
	}
	c := podContainerSpec(pod, canaryContainer)
	return c != nil && c.Image == image && fmt.Sprint(c.Command) == fmt.Sprint(tuningCanaryCommand(args))
}

// podContainerSpec returns the pod's spec container of the given name.
func podContainerSpec(pod *corev1.Pod, name string) *corev1.Container {
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == name {
			return &pod.Spec.Containers[i]
		}
	}
	return nil
}

// tuningCanaryPodName derives the tuning-flag canary pod's name from the
// image and the resolved args (#15 RC): the probe is a pure function of
// both, so the name is deterministic per probe.
func tuningCanaryPodName(image string, args []string) string {
	sum := sha256.Sum256([]byte(canaryTuningKey(image, args)))
	return canaryTuningPrefix + hex.EncodeToString(sum[:])[:10]
}

// tuningCanaryCommand renders the probe's etcd invocation: the resolved
// args and --version, stdout and stderr captured as the termination
// message — both the identity check and the rendered pod build it here, so
// a verdict is always bound to the exact command the probe ran.
func tuningCanaryCommand(args []string) []string {
	cmd := etcdbinary.EtcdBin + " " + strings.Join(args, " ") + " --version > /dev/termination-log 2>&1"
	return []string{etcdbinary.ShBin, "-ec", cmd}
}

// tuningCanaryPod renders the tuning-flag canary pod (#15 RC): the
// etcd-version canary's shape, executing the image's own etcd binary with
// the resolved args and --version — a binary that rejects a flag exits
// non-zero there, stdout and stderr captured as the termination message.
func tuningCanaryPod(q *etcdclusterv1alpha1.EtcdCluster, namespace, image, name string, args []string) *corev1.Pod {
	pod := canaryPod(q, namespace, image, name)
	pod.Spec.Containers[0].Command = tuningCanaryCommand(args)
	pod.Labels[canaryLabel] = canaryTuningFlags
	pod.Annotations[canaryImageAnnotation] = canaryTuningKey(image, args)
	return pod
}

// tuningCanaryConstrainedPodName derives the constrained probe's name from
// its image, args and constraint (#15), distinct from the unconstrained
// probe's and from every other constraint's.
func tuningCanaryConstrainedPodName(image string, args []string, c probeConstraint) string {
	sum := sha256.Sum256([]byte(canaryTuningConstrainedKey(image, args, c)))
	return canaryTuningPrefix + hex.EncodeToString(sum[:])[:10]
}

// tuningCanaryConstrainedPod renders the tuning-flag probe hard-constrained
// to c (#15): the ordinary probe with its own canary-image key and a
// nodeSelector admitting only linux nodes of the constraint's zone and
// architecture.
func tuningCanaryConstrainedPod(q *etcdclusterv1alpha1.EtcdCluster, namespace, image, name string,
	args []string, c probeConstraint) *corev1.Pod {

	pod := tuningCanaryPod(q, namespace, image, name, args)
	pod.Annotations[canaryImageAnnotation] = canaryTuningConstrainedKey(image, args, c)
	pod.Spec.NodeSelector = c.nodeSelector()
	return pod
}

// tuningCanaryConstrainedIsOurs reports whether the pod is exactly the
// constrained probe this pass would have created (#15): its key
// annotation, the tuning canary's label, the named container's image and
// command, and every hard nodeSelector entry of the constraint (admission
// may add entries of its own — a project's default node selector — but
// none of the constraint's may be missing or different).
func tuningCanaryConstrainedIsOurs(pod *corev1.Pod, image string, args []string, c probeConstraint) bool {
	if pod.Annotations[canaryImageAnnotation] != canaryTuningConstrainedKey(image, args, c) {
		return false
	}
	if pod.Labels[canaryLabel] != canaryTuningFlags {
		return false
	}
	for k, v := range c.nodeSelector() {
		if pod.Spec.NodeSelector[k] != v {
			return false
		}
	}
	cs := podContainerSpec(pod, canaryContainer)
	return cs != nil && cs.Image == image && fmt.Sprint(cs.Command) == fmt.Sprint(tuningCanaryCommand(args))
}

// tuningKeepKey reports whether a tuning canary's key is the current
// target's — unconstrained, or constrained to a zone, a qualified
// architecture or both (#15) — so the sweep never deletes a probe a
// destination proof or a re-proof is waiting on.
func tuningKeepKey(key, keep string) bool {
	if keep == "" {
		return false
	}
	if key == keep {
		return true
	}
	rest, ok := strings.CutPrefix(key, keep+"\x1f")
	if !ok {
		return false
	}
	for part := range strings.SplitSeq(rest, "\x1f") {
		zone, isZone := strings.CutPrefix(part, "zone=")
		arch, isArch := strings.CutPrefix(part, "arch=")
		switch {
		case isZone && zone != "":
		case isArch && slices.Contains(advertisedArchitectures, arch):
		default:
			return false
		}
	}
	return true
}

// containerStatusOf returns the pod's status of the ONE named container
// (#15 RC): a canary's verdict is the named etcd container's termination —
// never another container's, so an injected container that exits first
// (or crashes, or succeeds with garbage) decides nothing — and a pruned
// status, one the kubelet has not reported the container in yet, leaves
// the pod pending rather than borrowing another container's answer.
func containerStatusOf(pod *corev1.Pod, name string) *corev1.ContainerStatus {
	for i := range pod.Status.ContainerStatuses {
		if pod.Status.ContainerStatuses[i].Name == name {
			return &pod.Status.ContainerStatuses[i]
		}
	}
	return nil
}

// archOfVersionOutput reads the platform a probe's own binary reported in
// its `etcd --version` output (#15 RC) as "<goos>/<goarch>", the form
// advertiseArch qualifies: the probe captures the binary's own report of
// the platform it runs on, so the node arch a verdict covers is recorded
// fact. The parse is the shared operand contract's
// (etcdbinary.ParsePlatformOutput, the real `Go OS/Arch: ` line), so the
// two operators read the platform one way. An output without exactly one
// well-formed platform line — absent, malformed or conflicting — reports
// "": the arch was not observed, never guessed, and every caller that needs
// one refuses.
func archOfVersionOutput(out string) string {
	goos, goarch, ok := etcdbinary.ParsePlatformOutput(out)
	if !ok {
		return ""
	}
	return goos + "/" + goarch
}

// canaryObservation reads one canary pod into its measurement (#44,
// ADR-0042 §6.4). The reason mapping, in the order the states can be
// observed: Unschedulable, an image pull failure, a lapsed deadline —
// enforced by the CONTROLLER, because activeDeadlineSeconds never fires
// for an unschedulable pod (no start time) — a non-zero exit, and output
// that does not parse. Anything else is pending. Only the NAMED etcd
// container's status decides (#15 RC): an injected container's waiting or
// termination decides nothing, and a status without the named container
// stays pending.
func canaryObservation(pod *corev1.Pod, now time.Time, timeout time.Duration) canaryMeasurement {
	failed := func(reason, detail string) canaryMeasurement {
		return canaryMeasurement{outcome: canaryFailed, reason: reason, detail: fmt.Sprintf("Canary pod %s: %s", pod.Name, detail)}
	}
	for i := range pod.Status.Conditions {
		c := &pod.Status.Conditions[i]
		if c.Status == corev1.ConditionFalse && c.Reason == "Unschedulable" {
			return failed(reasonUnschedulable, "unschedulable")
		}
	}
	cs := containerStatusOf(pod, canaryContainer)
	if w := csWaiting(cs); w != nil && (w.Reason == "ErrImagePull" || w.Reason == "ImagePullBackOff") {
		return failed(reasonImagePullFailed, "the image could not be pulled ("+w.Reason+")")
	}
	if now.After(pod.CreationTimestamp.Add(timeout)) {
		return failed(reasonCanaryTimedOut, fmt.Sprintf("did not finish within %s of its creation", timeout))
	}
	if pod.Status.Reason == "DeadlineExceeded" {
		// The kubelet's own verdict on activeDeadlineSeconds.
		return failed(reasonCanaryTimedOut, "exceeded its active deadline")
	}
	if pod.Status.Phase == corev1.PodFailed {
		return failed(reasonCanaryFailed, "the pod failed")
	}
	if t := csTerminated(cs); t != nil {
		if t.ExitCode != 0 {
			return failed(reasonCanaryFailed, fmt.Sprintf("exited with code %d", t.ExitCode))
		}
		v, ok := etcdbinary.ParseVersionOutput(t.Message)
		if !ok {
			return failed(reasonOutputUnparseable, "the version output could not be parsed")
		}
		// The version canary reports the OS/arch its own binary printed
		// alongside the version (#15): the per-plane evidence the legacy
		// destination gate records is the same recorded fact the tuning
		// probe's is.
		return canaryMeasurement{outcome: canaryMeasured, version: v, arch: archOfVersionOutput(t.Message)}
	}
	return canaryMeasurement{outcome: canaryPending}
}

// csWaiting and csTerminated read one container status's state, nil-safe
// for a status the pod does not carry.
func csWaiting(cs *corev1.ContainerStatus) *corev1.ContainerStateWaiting {
	if cs == nil {
		return nil
	}
	return cs.State.Waiting
}

func csTerminated(cs *corev1.ContainerStatus) *corev1.ContainerStateTerminated {
	if cs == nil {
		return nil
	}
	return cs.State.Terminated
}

// canaryPodName derives the canary pod's name from the image reference
// (#44): the first ten hex characters of the sha256 of the full
// reference. Digest-pinned references name a digest, so the name is
// deterministic per measured image — an AlreadyExists on create means a
// previous pass's canary is still running, and the sweep can attribute
// every pod.
func canaryPodName(image string) string {
	sum := sha256.Sum256([]byte(image))
	return "etcd-version-" + hex.EncodeToString(sum[:])[:10]
}

// canaryPod renders the etcd-version canary pod (#44, ADR-0042 §6.4): it
// executes the image's own etcd binary in the quorum's namespace on the
// plane, shaped like the member pod's stamp init container — the operand
// image, etcdbinary.VersionCommand, no security context (the member pod
// sets none), 10m CPU / 32Mi — with a preferred affinity for the nodes
// already running this quorum's members, which gives node and FIPS
// parity and pre-pulls the image where a roll will restart anyway.
func canaryPod(q *etcdclusterv1alpha1.EtcdCluster, namespace, image, name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels: map[string]string{
				canaryLabel: canaryEtcdVersion,
				quorumLabel: q.Name,
			},
			Annotations: map[string]string{canaryImageAnnotation: image},
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			// The controller enforces the same budget (creationTimestamp
			// + updateGateTimeout), because the kubelet's deadline never
			// fires for an unschedulable pod — no start time.
			ActiveDeadlineSeconds:        ptr.To(int64(updateGateTimeout / time.Second)),
			AutomountServiceAccountToken: new(bool), // false: the canary touches no API
			Affinity: &corev1.Affinity{PodAffinity: &corev1.PodAffinity{
				PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{
					Weight: 100,
					PodAffinityTerm: corev1.PodAffinityTerm{
						LabelSelector: &metav1.LabelSelector{
							MatchLabels: map[string]string{quorumLabel: q.Name},
						},
						TopologyKey: "kubernetes.io/hostname",
					},
				}},
			}},
			Containers: []corev1.Container{{
				Name:    canaryContainer,
				Image:   image,
				Command: etcdbinary.VersionCommand,
				// File (the API default, made explicit): the command writes
				// the version output to /dev/termination-log and that file
				// is the message canaryObservation parses.
				TerminationMessagePolicy: corev1.TerminationMessagePolicy("File"),
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse(canaryCPU),
						corev1.ResourceMemory: resource.MustParse(canaryMemory),
					},
				},
			}},
		},
	}
}

// canaryIsOurs reports whether the pod is the etcd-version canary this
// pass would have created (#15 RC): the derived name is only a pointer —
// the pod must carry the measured image as its annotation, the
// etcd-version canary's label, and a NAMED etcd container running that
// image with the shared version command. A pod that fails any of that
// never contributes a measurement.
func canaryIsOurs(pod *corev1.Pod, image string) bool {
	if pod.Annotations[canaryImageAnnotation] != image {
		return false
	}
	if pod.Labels[canaryLabel] != canaryEtcdVersion {
		return false
	}
	c := podContainerSpec(pod, canaryContainer)
	return c != nil && c.Image == image && fmt.Sprint(c.Command) == fmt.Sprint(etcdbinary.VersionCommand)
}

// sweepCanaries deletes leftover canary pods no measurement needs (#44,
// #15 RC): owner references cannot cross clusters, so each pass sweeps the
// labelled canaries in the quorum's namespaces on its planes and deletes
// those whose image annotation is not in the keep set — spec.image and
// the settled members' digests the floor still needs measured, plus the
// current target's tuning-flag key, whose probe is still in flight. The
// plane namespace deletion at finalize is the last resort.
func (r *EtcdClusterReconciler) sweepCanaries(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement, keep map[string]bool) {

	// The tuning-flag probe's keep key: the current target's image and
	// resolved args, when a target resolves at all (#15 RC).
	tuningKeep := ""
	if target, err := effectiveTargetOf(q); err == nil && target != nil {
		tuningKeep = canaryTuningKey(q.Spec.Image, effectiveconfig.Resolve(target).EtcdArgs())
	}
	for _, p := range settledPlacements(placements) {
		remote, err := r.dataplaneClient(ctx, p.DataPlane)
		if err != nil {
			continue // an unreachable plane's sweep is skipped, not fatal
		}
		var pods corev1.PodList
		if err := remote.List(ctx, &pods, client.InNamespace(r.fleetNamespace(ctx, q)),
			client.MatchingLabels{canaryLabel: canaryEtcdVersion}); err != nil {
			continue
		}
		for i := range pods.Items {
			pod := &pods.Items[i]
			if keep[pod.Annotations[canaryImageAnnotation]] {
				continue
			}
			if err := remote.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
				logf.FromContext(ctx).Error(err, "Failed to sweep a stale canary pod", "pod", pod.Name, "plane", p.DataPlane)
			}
		}
		var tuning corev1.PodList
		if err := remote.List(ctx, &tuning, client.InNamespace(r.fleetNamespace(ctx, q)),
			client.MatchingLabels{canaryLabel: canaryTuningFlags}); err != nil {
			continue
		}
		for i := range tuning.Items {
			pod := &tuning.Items[i]
			if tuningKeepKey(pod.Annotations[canaryImageAnnotation], tuningKeep) {
				continue
			}
			if err := remote.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
				logf.FromContext(ctx).Error(err, "Failed to sweep a stale tuning-flag canary pod", "pod", pod.Name, "plane", p.DataPlane)
			}
		}
	}
}
