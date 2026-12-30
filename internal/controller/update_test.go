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
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awssts"
	"github.com/openshift/etcd-multicluster-control-operator/internal/tuning"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// gatedMember builds the Member CR side of one gate observation.
func gatedMember(statusImage string, ready metav1.ConditionStatus) *memberv1alpha1.Member {
	m := &memberv1alpha1.Member{}
	m.Status.Image = statusImage
	if ready != metav1.ConditionUnknown {
		m.Status.Conditions = []metav1.Condition{{
			Type: "PodRunning", Status: ready, Reason: "Running", LastTransitionTime: metav1.Now(),
		}}
	}
	return m
}

// gatedSnapshot builds the quorum side of one gate observation: healthy,
// with a leader, every endpoint answering, and the given versions.
func gatedSnapshot(versions map[string]string, healthy bool) *healthSnapshot {
	snap := &healthSnapshot{Versions: versions, Healthy: healthy, HasLeader: healthy}
	if !healthy {
		snap.Versions = map[string]string{}
		snap.Errors = map[string]string{"https://gone": "unreachable"}
	}
	return snap
}

func TestGateSatisfied(t *testing.T) {
	const (
		target = "img-new"
		ep     = "https://10.0.0.1:30001"
	)
	raft := &etcdserverpb.Member{ID: 1, Name: "q-dp1", ClientURLs: []string{ep}}
	baseline := []uint64{1, 2, 3}
	ready := metav1.ConditionTrue

	tests := []struct {
		name     string
		member   *memberv1alpha1.Member
		raft     *etcdserverpb.Member
		snap     *healthSnapshot
		ids      []uint64
		expected string
		wantOK   bool
	}{
		{
			name:     "member not on the target image yet",
			member:   gatedMember("img-old", ready),
			raft:     raft,
			snap:     gatedSnapshot(map[string]string{ep: fixtureVersion}, true),
			ids:      baseline,
			expected: fixtureVersion,
			wantOK:   false,
		},
		{
			name:     "pod not ready",
			member:   gatedMember(target, metav1.ConditionFalse),
			raft:     raft,
			snap:     gatedSnapshot(map[string]string{ep: fixtureVersion}, true),
			ids:      baseline,
			expected: fixtureVersion,
			wantOK:   false,
		},
		{
			name:     "no raft entry for the member",
			member:   gatedMember(target, ready),
			raft:     nil,
			snap:     gatedSnapshot(map[string]string{ep: fixtureVersion}, true),
			ids:      baseline,
			expected: fixtureVersion,
			wantOK:   false,
		},
		{
			name:     "raft entry is a learner",
			member:   gatedMember(target, ready),
			raft:     &etcdserverpb.Member{ID: 9, IsLearner: true, ClientURLs: []string{ep}},
			snap:     gatedSnapshot(map[string]string{ep: fixtureVersion}, true),
			ids:      baseline,
			expected: fixtureVersion,
			wantOK:   false,
		},
		{
			name:     "quorum unhealthy",
			member:   gatedMember(target, ready),
			raft:     raft,
			snap:     gatedSnapshot(map[string]string{ep: fixtureVersion}, false),
			ids:      baseline,
			expected: fixtureVersion,
			wantOK:   false,
		},
		{
			name:     "member set changed mid-roll",
			member:   gatedMember(target, ready),
			raft:     raft,
			snap:     gatedSnapshot(map[string]string{ep: fixtureVersion}, true),
			ids:      []uint64{1, 2, 3, 4},
			expected: fixtureVersion,
			wantOK:   false,
		},
		{
			name:     "observed version disagrees with the measured version of the target image",
			member:   gatedMember(target, ready),
			raft:     raft,
			snap:     gatedSnapshot(map[string]string{ep: updEtcdDrift}, true),
			ids:      baseline,
			expected: fixtureVersion,
			wantOK:   false,
		},
		{
			name:     "observed version matches the measured version of the target image",
			member:   gatedMember(target, ready),
			raft:     raft,
			snap:     gatedSnapshot(map[string]string{ep: fixtureVersion}, true),
			ids:      baseline,
			expected: fixtureVersion,
			wantOK:   true,
		},
		{
			name:     "an empty expected version (rollback, measurement aged out) skips the version assertion",
			member:   gatedMember(target, ready),
			raft:     raft,
			snap:     gatedSnapshot(map[string]string{ep: fixtureVersion}, true),
			ids:      baseline,
			expected: "",
			wantOK:   true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if ok := gateSatisfied(tt.member, tt.raft, tt.snap, tt.ids, baseline, target, tt.expected, nil); ok != tt.wantOK {
				t.Errorf("gateSatisfied() ok = %v, want %v", ok, tt.wantOK)
			}
		})
	}
}

// TestGateUnmet pins the reason each unmet observation reports: the step
// machine surfaces it in the Updating condition while it waits, and
// gateSatisfied is exactly "no reason".
func TestGateUnmet(t *testing.T) {
	const (
		target = "img-new"
		ep     = "https://10.0.0.1:30001"
	)
	raft := &etcdserverpb.Member{ID: 1, Name: "q-dp1", ClientURLs: []string{ep}}
	baseline := []uint64{1, 2, 3}
	ready := metav1.ConditionTrue

	tests := []struct {
		name   string
		member *memberv1alpha1.Member
		raft   *etcdserverpb.Member
		snap   *healthSnapshot
		ids    []uint64
		want   string // substring of the reason; "" means satisfied
	}{
		{"no Member", nil, raft, gatedSnapshot(map[string]string{ep: fixtureVersion}, true), baseline, "Member is not readable"},
		{"not on the target image", gatedMember("img-old", ready), raft,
			gatedSnapshot(map[string]string{ep: fixtureVersion}, true), baseline, "reports image img-old, not img-new"},
		{"pod not ready", gatedMember(target, metav1.ConditionFalse), raft,
			gatedSnapshot(map[string]string{ep: fixtureVersion}, true), baseline, "pod is not ready"},
		{"no raft entry", gatedMember(target, ready), nil,
			gatedSnapshot(map[string]string{ep: fixtureVersion}, true), baseline, "not in the raft member list"},
		{"learner", gatedMember(target, ready), &etcdserverpb.Member{ID: 9, IsLearner: true},
			gatedSnapshot(map[string]string{ep: fixtureVersion}, true), baseline, "still a learner"},
		{"quorum unhealthy", gatedMember(target, ready), raft,
			gatedSnapshot(map[string]string{ep: fixtureVersion}, false), baseline, "quorum is not healthy"},
		{"member set changed", gatedMember(target, ready), raft,
			gatedSnapshot(map[string]string{ep: fixtureVersion}, true), []uint64{1, 2, 3, 4}, "member set changed"},
		{"version disagrees", gatedMember(target, ready), raft,
			gatedSnapshot(map[string]string{ep: updEtcdDrift}, true), baseline, "reports etcd " + updEtcdDrift},
		{"satisfied", gatedMember(target, ready), raft,
			gatedSnapshot(map[string]string{ep: fixtureVersion}, true), baseline, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := gateUnmet(tt.member, tt.raft, tt.snap, tt.ids, baseline, target, fixtureVersion, nil)
			if tt.want == "" {
				if got != "" {
					t.Fatalf("gateUnmet() = %q, want satisfied", got)
				}
			} else if !strings.Contains(got, tt.want) {
				t.Fatalf("gateUnmet() = %q, want it to contain %q", got, tt.want)
			}
			if sat := gateSatisfied(tt.member, tt.raft, tt.snap, tt.ids, baseline, target, fixtureVersion, nil); sat != (got == "") {
				t.Fatalf("gateSatisfied() = %v disagrees with gateUnmet() = %q", sat, got)
			}
		})
	}
}

// TestStepDeadlinePassed pins the watchdog's clock (ADR-0044 D4): a pure
// function of the quorum and the Member, so it survives an operator restart.
func TestStepDeadlinePassed(t *testing.T) {
	const (
		spec    = "img-new"
		applied = "img-old"
		timeout = 180 * time.Second
	)
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	created := func(age time.Duration) metav1.Time { return metav1.NewTime(now.Add(-age)) }
	successor := func(image string, age time.Duration, annotated bool) *memberv1alpha1.Member {
		m := &memberv1alpha1.Member{}
		m.Spec.Image = image
		m.CreationTimestamp = created(age)
		if annotated {
			m.Annotations = map[string]string{memberv1alpha1.AnnotationReplacedFrom: "uid-predecessor"}
		}
		return m
	}
	quorum := func(specImage, appliedImage string) *etcdclusterv1alpha1.EtcdCluster {
		q := &etcdclusterv1alpha1.EtcdCluster{}
		q.Spec.Image = specImage
		q.Status.AppliedImage = appliedImage
		return q
	}

	// resolveTuning resolves a spec with the plain-Go discipline a table
	// test needs (#15 RC): the same resolution the engine computes.
	resolveTuning := func(t *testing.T, s etcdclusterv1alpha1.TuningSpec) *memberv1alpha1.MemberEffectiveConfig {
		t.Helper()
		cfg, err := tuning.Resolve(s)
		if err != nil {
			t.Fatalf("resolving the tuning spec: %v", err)
		}
		return cfg
	}
	// configStep builds the reverted same-image config step (#15 RC): the
	// quorum's spec and applied state agree (the user restored the previous
	// spec), while the successor was born carrying the superseded config.
	appliedCfg := resolveTuning(t, etcdclusterv1alpha1.TuningSpec{
		Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("400m")},
	})
	bornCfg := resolveTuning(t, etcdclusterv1alpha1.TuningSpec{
		Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("600m")},
	})
	revertedQuorum := func() *etcdclusterv1alpha1.EtcdCluster {
		reverted := quorum(applied, applied)
		reverted.Spec.Tuning = etcdclusterv1alpha1.TuningSpec{
			Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("400m")},
		}
		reverted.Status.Tuning.AppliedConfig = tuning.AppliedOf(appliedCfg)
		return reverted
	}
	configSuccessor := func(cfg *memberv1alpha1.MemberEffectiveConfig, age time.Duration) *memberv1alpha1.Member {
		m := successor(applied, age, true)
		m.Spec.EffectiveConfig = cfg
		return m
	}

	tests := []struct {
		name string
		q    *etcdclusterv1alpha1.EtcdCluster
		m    *memberv1alpha1.Member
		want bool
	}{
		{"no replaced-from annotation: not a roll's successor", quorum(spec, applied), successor(spec, time.Hour, false), false},
		{"member still on the applied image (a rollback's successor)", quorum(spec, applied), successor(applied, time.Hour, true), false},
		{"image already applied: the roll is over", quorum(spec, spec), successor(spec, time.Hour, true), false},
		{"nothing applied yet (fresh cluster): nothing to roll back to", quorum(spec, ""), successor(spec, time.Hour, true), false},
		{"within the deadline", quorum(spec, applied), successor(spec, timeout-time.Second, true), false},
		{"exactly at the deadline", quorum(spec, applied), successor(spec, timeout, true), false},
		{"past the deadline", quorum(spec, applied), successor(spec, timeout+time.Second, true), true},
		{"no creationTimestamp: the age is unknown, never past", quorum(spec, applied), &memberv1alpha1.Member{
			ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{memberv1alpha1.AnnotationReplacedFrom: "uid"}},
			Spec:       memberv1alpha1.MemberSpec{Image: spec},
		}, false},
		{"spec reverted to the applied image mid-step: the birth image still stalls (#15 RC)",
			quorum(applied, applied), successor(spec, time.Hour, true), true},
		{"a same-image successor born of a reverted config step stalls (#15 RC)",
			revertedQuorum(), configSuccessor(bornCfg, time.Hour), true},
		{"a successor resolved onto the applied configuration never stalls (#15 RC)",
			revertedQuorum(), configSuccessor(appliedCfg, time.Hour), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := stepDeadlinePassed(tt.q, tt.m, now, timeout); got != tt.want {
				t.Errorf("stepDeadlinePassed() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestTrailingEtcdVersion(t *testing.T) {
	tests := []struct {
		name     string
		versions []string
		want     string
	}{
		{
			name:     "no members report a version",
			versions: nil,
			want:     "",
		},
		{
			name:     "a member reporting nothing makes the line unknown, never guessed",
			versions: []string{fixtureVersion, "", fixtureVersion},
			want:     "",
		},
		{
			name:     "an unparseable report is surfaced for the classifier to fail closed on",
			versions: []string{fixtureVersion, etcdTruncated, fixtureVersion},
			want:     etcdTruncated,
		},
		{
			name:     "the lowest report wins",
			versions: []string{updEtcdOld, fixtureVersion, updEtcdDrift},
			want:     updEtcdDrift,
		},
		{
			name:     "a member not yet moved holds the line back between replacements (F5.1)",
			versions: []string{updEtcdOld, fixtureVersion, updEtcdOld},
			want:     updEtcdOld,
		},
		{
			name:     "every member on one version",
			versions: []string{fixtureVersion, fixtureVersion, fixtureVersion},
			want:     fixtureVersion,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			status := &etcdclusterv1alpha1.EtcdClusterStatus{}
			for _, v := range tt.versions {
				status.MemberStatuses = append(status.MemberStatuses,
					etcdclusterv1alpha1.MemberStatus{ServerVersion: v})
			}
			if got := trailingEtcdVersion(status); got != tt.want {
				t.Errorf("trailingEtcdVersion() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestObservedOf(t *testing.T) {
	q := &etcdclusterv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "q", Namespace: metav1.NamespaceDefault},
		Spec: etcdclusterv1alpha1.EtcdClusterSpec{
			DeliveredVersion: fixtureDeliveredVersion,
			Image:            "img-new",
		},
	}
	q.Status.AppliedVersion = oldDelivered
	q.Status.AppliedImage = "img-old"
	status := &etcdclusterv1alpha1.EtcdClusterStatus{
		MemberStatuses: []etcdclusterv1alpha1.MemberStatus{{ServerVersion: fixtureVersion}, {ServerVersion: updEtcdOld}},
	}

	got := observedOf(q, status)
	want := observed{Delivered: oldDelivered, Image: "img-old", Etcd: updEtcdOld}
	if got.Delivered != want.Delivered || got.Image != want.Image || got.Etcd != want.Etcd ||
		!tuning.Equal(got.Config, want.Config) {
		t.Errorf("observedOf() = %+v, want %+v", got, want)
	}

	dec := declaredOf(q, nil)
	wantDec := declared{Delivered: fixtureDeliveredVersion, Image: "img-new"}
	if dec.Delivered != wantDec.Delivered || dec.Image != wantDec.Image ||
		!tuning.Equal(dec.Config, wantDec.Config) {
		t.Errorf("declaredOf() = %+v, want %+v", dec, wantDec)
	}
}

func TestOrderLeaderLast(t *testing.T) {
	placement := func(i int, plane string) memberPlacement {
		return memberPlacement{Quorum: "q", Member: "q-" + plane, DataPlane: plane,
			NodeIP: fmt.Sprintf("10.0.0.%d", i), ClientNodePort: 30001}
	}
	ps := []memberPlacement{placement(1, fixtureDP1), placement(2, fixtureDP2), placement(3, fixtureDP3)}

	tests := []struct {
		name   string
		leader string
		want   []string
	}{
		{
			name:   "the leader rolls last",
			leader: "q-" + fixtureDP2,
			want:   []string{fixtureDP1, fixtureDP3, fixtureDP2},
		},
		{
			name:   "no leader found keeps the placement order",
			leader: "",
			want:   []string{fixtureDP1, fixtureDP2, fixtureDP3},
		},
		{
			name:   "the first placement leading still rolls last",
			leader: "q-" + fixtureDP1,
			want:   []string{fixtureDP2, fixtureDP3, fixtureDP1},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got []string
			for _, p := range orderLeaderLast(ps, tt.leader) {
				got = append(got, p.DataPlane)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("orderLeaderLast() = %v, want %v", got, tt.want)
			}
			for i := range tt.want {
				if got[i] != tt.want[i] {
					t.Errorf("orderLeaderLast() = %v, want %v", got, tt.want)
					break
				}
			}
		})
	}
}

func TestMemberAtTarget(t *testing.T) {
	const (
		oldImage = "img-old"
		newImage = "img-new"
	)
	member := func(image string) *memberv1alpha1.Member {
		return &memberv1alpha1.Member{Spec: memberv1alpha1.MemberSpec{Image: image}}
	}
	if memberAtTarget(member(oldImage), newImage, nil) {
		t.Error("a member on another image needs replacement")
	}
	if !memberAtTarget(member(newImage), newImage, nil) {
		t.Error("a member on the target image needs no replacement (it is gated, not replaced)")
	}
	config := &memberv1alpha1.MemberEffectiveConfig{LogLevel: testLogLevelNormal}
	if memberAtTarget(member(newImage), newImage, config) {
		t.Error("a member without the target configuration needs replacement (#15)")
	}
	withConfig := &memberv1alpha1.Member{Spec: memberv1alpha1.MemberSpec{
		Image: newImage, EffectiveConfig: config,
	}}
	if !memberAtTarget(withConfig, newImage, config) {
		t.Error("a member on the target image and configuration is at target (#15)")
	}
}

// Write-order and member-operator simulation for the update engine's
// envtest specs: the fake client holds the plane's objects while the
// wrapper records the engine's write order and settles a created
// Member's status the way the member operator would.
const (
	actPatch   = "patch"
	actDelete  = "delete"
	actCreate  = "create"
	actRefresh = "refresh" // a patch that rewrites only the bootstrap list (ND2)

	updPodRunning  = "PodRunning"
	updRunning     = "Running"
	updPodStarting = "PodStarting" // the member operator's reason while the pod is recreated

	// uidSuccessor is the UID the specs give an in-flight replacement's
	// successor Member.
	uidSuccessor = "uid-successor"

	// Delivered rungs and operand versions the update specs move between
	// (the healthy quorum runs fixtureVersion).
	oldDelivered   = "5.0.0"
	patchDelivered = "5.0.19"
	updEtcdOld     = "3.6.5"
	updEtcdDrift   = "3.5.26"
)

// podDelete records one pod deletion a plane saw: the target's name and
// the UID precondition the delete carried (#68), so the drift specs can
// assert exactly which pod incarnation was deleted and that a same-name
// replacement never was.
type podDelete struct {
	name string
	uid  string
}

type planeClient struct {
	client.Client
	settle   func(*memberv1alpha1.Member)
	actions  []string
	retained []bool // spec.retainData of the stored object at each patch
	created  int
	// podDeletes records every pod deletion, with its UID precondition.
	podDeletes []podDelete
	// age backdates the creationTimestamp the plane stamps on a created
	// Member (the API server always stamps one; the fake does not): the
	// in-place step's deadline reads it.
	age time.Duration
	// deleteLag keeps a deleted Member visible to this many reads before it
	// is gone, the way its finalizer holds it while the retained data is
	// released. goneChecks counts the reads that still saw it, and
	// createdBeforeGone records a Member created while its predecessor was
	// still visible: together they show a pass awaited the delete and
	// created the successor inside itself.
	deleteLag         int
	lagging           *client.ObjectKey
	lagLeft           int
	goneChecks        int
	createdBeforeGone bool
	// onCreate runs after a Member is created and settled.
	onCreate func()
	// canaryVersion settles a created canary pod as succeeded with this
	// etcd version's --version output, the way a plane's kubelet would;
	// empty leaves the pod pending. A tuning-flag canary settles the same
	// way — accepted, or rejected with tuningFlagRejected's flag error
	// (#15 RC).
	canaryVersion string
	// canaryOutput, when set, is the EXACT termination message both canary
	// kinds settle with instead of versionOutput(canaryVersion): a release
	// capture read verbatim from testdata (#15), so a spec proves the real
	// binary's output reaches the caller through the pod, not a parser call
	// alone. canaryVersion must still be non-empty for a pod to settle.
	canaryOutput string
	// tuningFlagRejected settles a created tuning-flag canary as the
	// binary refusing a flag: exit code 1 with the parser's message.
	tuningFlagRejected bool
}

// canaryMessage is the termination message a settling canary carries.
func (p *planeClient) canaryMessage() string {
	if p.canaryOutput != "" {
		return p.canaryOutput
	}
	return versionOutput(p.canaryVersion)
}

func (p *planeClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	var before memberv1alpha1.Member
	_ = p.Get(ctx, client.ObjectKeyFromObject(obj), &before)
	if err := p.Client.Patch(ctx, obj, patch, opts...); err != nil {
		return err
	}
	var stored memberv1alpha1.Member
	if err := p.Get(ctx, client.ObjectKeyFromObject(obj), &stored); err != nil {
		return err
	}
	// The bootstrap-list refresh is recorded apart from the retention
	// latch: it rewrites a member's list, never its lifecycle.
	if !equality.Semantic.DeepEqual(before.Spec.InitialCluster, stored.Spec.InitialCluster) {
		p.actions = append(p.actions, actRefresh)
		return nil
	}
	p.actions = append(p.actions, actPatch)
	p.retained = append(p.retained, stored.Spec.RetainData)
	return nil
}

func (p *planeClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if p.lagging != nil && *p.lagging == key {
		if p.lagLeft > 0 {
			p.lagLeft--
			p.goneChecks++
			return p.Client.Get(ctx, key, obj, opts...) // still held by its finalizer
		}
		victim := &memberv1alpha1.Member{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name}}
		if err := p.Client.Delete(ctx, victim); err != nil {
			return err
		}
		p.lagging = nil
	}
	return p.Client.Get(ctx, key, obj, opts...)
}

func (p *planeClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if m, ok := obj.(*memberv1alpha1.Member); ok && p.deleteLag > 0 {
		key := client.ObjectKeyFromObject(m)
		p.lagging, p.lagLeft = &key, p.deleteLag
		p.actions = append(p.actions, actDelete)
		return nil
	}
	if pod, ok := obj.(*corev1.Pod); ok {
		o := client.DeleteOptions{}
		o.ApplyOptions(opts)
		uid := ""
		if o.Preconditions != nil && o.Preconditions.UID != nil {
			uid = string(*o.Preconditions.UID)
		}
		p.podDeletes = append(p.podDeletes, podDelete{name: pod.Name, uid: uid})
	}
	if err := p.Client.Delete(ctx, obj, opts...); err != nil {
		return err
	}
	p.actions = append(p.actions, actDelete)
	return nil
}

func (p *planeClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	// The fake client stamps no creationTimestamp; the API server always
	// does, and the canary's controller-enforced deadline reads it.
	// Both canary kinds carry the stamp the API server always would and
	// the controller-enforced deadline reads (#15 RC).
	if pod, ok := obj.(*corev1.Pod); ok &&
		(pod.Labels[canaryLabel] == canaryEtcdVersion || pod.Labels[canaryLabel] == canaryTuningFlags) &&
		pod.CreationTimestamp.IsZero() {
		pod.CreationTimestamp = metav1.Now()
	}
	// A real API server assigns the UID; the fake client does not, and
	// the successor's replaced-from annotation carries it.
	if m, ok := obj.(*memberv1alpha1.Member); ok && m.UID == "" {
		p.created++
		m.UID = types.UID(fmt.Sprintf("uid-created-%d", p.created))
	}
	if m, ok := obj.(*memberv1alpha1.Member); ok && m.CreationTimestamp.IsZero() {
		m.CreationTimestamp = metav1.NewTime(time.Now().Add(-p.age))
	}
	if _, ok := obj.(*memberv1alpha1.Member); ok && p.lagging != nil {
		p.createdBeforeGone = true
	}
	if err := p.Client.Create(ctx, obj, opts...); err != nil {
		return err
	}
	// actions records the MEMBER lifecycle: the projection's namespace
	// and Secret copies flow through the same client and are not what
	// the assertions mean to count.
	if _, ok := obj.(*memberv1alpha1.Member); ok {
		p.actions = append(p.actions, actCreate)
	}
	if m, ok := obj.(*memberv1alpha1.Member); ok && p.settle != nil {
		p.settle(m)
		if err := p.Update(ctx, m); err != nil {
			return err
		}
	}
	if _, ok := obj.(*memberv1alpha1.Member); ok && p.onCreate != nil {
		p.onCreate()
	}
	// A canary pod settles the moment it is created when the plane
	// simulates the binary executing (#44): the next pass reads a
	// terminated container with the version output as its message.
	if pod, ok := obj.(*corev1.Pod); ok && pod.Labels[canaryLabel] == canaryEtcdVersion && p.canaryVersion != "" {
		pod.Status = corev1.PodStatus{
			Phase: corev1.PodSucceeded,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: canaryContainer,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode: 0, Message: p.canaryMessage(),
				}},
			}},
		}
		// Pod status is a subresource (the fake client enforces it for
		// in-tree kinds), so the settle writes through it.
		if err := p.Status().Update(ctx, pod); err != nil {
			return err
		}
	}
	// A tuning-flag canary settles the moment it is created when the plane
	// simulates the binary's answer to the flags (#15 RC): accepted, or
	// rejected with the parser's own message.
	if pod, ok := obj.(*corev1.Pod); ok && pod.Labels[canaryLabel] == canaryTuningFlags && p.canaryVersion != "" {
		terminated := &corev1.ContainerStateTerminated{
			ExitCode: 0, Message: p.canaryMessage(),
		}
		phase := corev1.PodSucceeded
		if p.tuningFlagRejected {
			terminated = &corev1.ContainerStateTerminated{
				ExitCode: 1, Message: "flag provided but not defined: -bogus-tuning-flag",
			}
			phase = corev1.PodFailed
		}
		pod.Status = corev1.PodStatus{
			Phase: phase,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: canaryContainer, State: corev1.ContainerState{Terminated: terminated},
			}},
		}
		if err := p.Status().Update(ctx, pod); err != nil {
			return err
		}
	}
	return nil
}

// countEventsFor counts the recorded events ("<type> <reason> <message>") with
// the reason whose message contains text.
func countEventsFor(recorded []string, reason, text string) int {
	n := 0
	for _, e := range recorded {
		if strings.Contains(e, " "+reason+" ") && strings.Contains(e, text) {
			n++
		}
	}
	return n
}

// forbiddenReads denies the remote control identity's least-privilege reads
// (#15 RC): the get on priority classes and data claims answers Forbidden —
// the provisioning contract broken — and every other call passes through,
// so a spec can prove the roll is HELD with the error rather than passing
// silently on an unreadable class or claim.
type forbiddenReads struct {
	client.Client
}

func (f *forbiddenReads) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	switch obj.(type) {
	case *schedulingv1.PriorityClass, *corev1.PersistentVolumeClaim:
		return apierrors.NewForbidden(
			schema.GroupResource{Group: "rbac.authorization.k8s.io", Resource: "not-granted"}, key.Name,
			errors.New("the remote control identity lacks the get verb"))
	}
	return f.Client.Get(ctx, key, obj, opts...)
}

// unlistable answers every etcd read but the membership, which fails: a
// quorum that is reachable on paper and answers nothing.
type unlistable struct{ *gateProbe }

func (u *unlistable) MemberList(context.Context, ...clientv3.OpOption) (*clientv3.MemberListResponse, error) {
	return nil, errors.New("etcdserver: request timed out")
}

// flakyList answers like its gateProbe until failing is set, then no longer
// lists the membership: a quorum that stops answering mid-pass.
type flakyList struct {
	*gateProbe
	failing bool
}

func (f *flakyList) MemberList(ctx context.Context, opts ...clientv3.OpOption) (*clientv3.MemberListResponse, error) {
	if f.failing {
		return nil, errors.New("etcdserver: no leader")
	}
	return f.gateProbe.MemberList(ctx, opts...)
}

// gateProbe answers the update engine's etcd reads: membership from a
// fixed member set, status from fixed per-endpoint responses.
type gateProbe struct {
	*fakeCluster
	statuses map[string]*clientv3.StatusResponse
}

func (g *gateProbe) Status(_ context.Context, ep string) (*clientv3.StatusResponse, error) {
	if st, ok := g.statuses[ep]; ok {
		return st, nil
	}
	return nil, fmt.Errorf("endpoint %s unreachable", ep)
}

func (g *gateProbe) Close() error { return nil }

var _ = Describe("in-place update engine (#42)", func() {
	ctx := context.Background()

	const (
		updQuorum      = "upd"
		updClientPort  = int32(30001)
		updPeerPort    = int32(30002)
		oldImage       = "quay.io/openshift/origin-etcd@sha256:1111111111111111111111111111111111111111111111111111111111111111"
		newImage       = "quay.io/openshift/origin-etcd@sha256:2222222222222222222222222222222222222222222222222222222222222222"
		oldDelivered   = oldDelivered
		minorDelivered = fixtureDeliveredVersion
		fixtureVersion = fixtureVersion
	)

	plane := func(i int) string { return fmt.Sprintf("upd-dp%d", i) }
	node := func(i int) string { return fmt.Sprintf("un%d", i) }
	ip := func(i int) string { return fmt.Sprintf("10.11.0.%d", i) }
	clientEp := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), updClientPort) }
	peerURL := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), updPeerPort) }
	member := func(i int) string { return memberName(updQuorum, plane(i)) }
	uid := func(i int) types.UID { return types.UID(fmt.Sprintf("uid-dp%d", i)) }

	var (
		r      *EtcdClusterReconciler
		events *record.FakeRecorder
		remote map[string]client.Client
		q      *etcdclusterv1alpha1.EtcdCluster
		// reported overrides the operand version member i reports in the
		// status the pass starts from (fixtureVersion when unset).
		reported map[int]string
		// seen accumulates the events the recorder has been drained of.
		seen []string
		// probes is the number of quorum probes the last update pass built.
		probes int
	)

	// newReconciler builds a reconciler with no memory of any earlier one: a
	// fresh dataplane cache over the same planes and the same recorder.
	newReconciler := func() *EtcdClusterReconciler {
		cache := newDataplaneCache(testAWSRegion, "")
		cache.buildSTS = func(_ context.Context, cfg awssts.Config) (client.Client, string, error) {
			c, ok := remote[cfg.ClusterName]
			if !ok {
				return nil, "", errors.New("no such plane " + cfg.ClusterName)
			}
			return c, "https://" + cfg.ClusterName, nil
		}
		return &EtcdClusterReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache, Recorder: events,
			updateGateTimeout: 300 * time.Millisecond, updateGateInterval: 20 * time.Millisecond,
			flagChecks: newFlagCache(),
		}
	}

	BeforeEach(func() {
		remote = map[string]client.Client{}
		reported = map[int]string{}
		seen = nil
		events = record.NewFakeRecorder(200)
		r = newReconciler()
		q = &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: updQuorum, Namespace: metav1.NamespaceDefault, UID: "upd-uid"},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				// The delivered rung equals the applied one in every
				// in-place spec: with no declared etcd line (#44) only a
				// pure image respin classifies in place until C3 keys
				// classification on the measured line.
				Members: 3, Image: newImage, DeliveredVersion: oldDelivered,
				Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: "vip.upd.local"},
			},
		}
	})

	newPlane := func(i int, settle func(*memberv1alpha1.Member), m *memberv1alpha1.Member) *planeClient {
		dp := &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: plane(i)},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + plane(i), RoleARN: testRoleARN},
			},
		}
		Expect(k8sClient.Create(ctx, dp)).To(Succeed())
		dp.Status.Conditions = []metav1.Condition{{
			Type: etcdclusterv1alpha1.ConditionDataplaneReady, Status: metav1.ConditionTrue,
			Reason: "Ready", LastTransitionTime: metav1.Now(),
		}}
		Expect(k8sClient.Status().Update(ctx, dp)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, dp) })
		q.Status.Placement.Target = append(q.Status.Placement.Target, etcdclusterv1alpha1.PlacementMember{
			Name: plane(i), Member: member(i),
		})
		builder := fake.NewClientBuilder().WithScheme(remoteScheme())
		if m != nil {
			builder = builder.WithObjects(m)
		}
		pc := &planeClient{Client: builder.Build(), settle: settle}
		remote["eqo-"+plane(i)] = pc
		if m != nil {
			// The fixture hand-sets MeasuredImage — the fiction that the
			// roll gate's canaries already measured the image (#15). The
			// destination credit binds to the exact image, and the per-plane
			// evidence of that same measurement is what it reads, so the
			// fixture records it for the planes hosting members — the
			// settled planes the roll gate measures — bound to the plane's
			// resolved identity, resolved here first.
			_, err := r.dataplaneClient(ctx, plane(i))
			Expect(err).NotTo(HaveOccurred())
			r.flagChecks.record(planeFlagKey(plane(i), q.Spec.Image, nil),
				flagEvidence{accepted: true, arch: canaryArchAMD64, planeID: r.planeIdentity(plane(i))})
		}
		return pc
	}

	liveMember := func(i int, image string, ready bool) *memberv1alpha1.Member {
		m := &memberv1alpha1.Member{
			ObjectMeta: metav1.ObjectMeta{Namespace: planeNS(fixtureNamespace, updQuorum), Name: member(i), UID: uid(i)},
			Spec: memberv1alpha1.MemberSpec{
				QuorumName: updQuorum, MemberName: member(i), Image: image,
				Advertisement:       memberv1alpha1.MemberAdvertisement{NodeName: node(i), Address: ip(i)},
				InitialClusterState: clusterStateNew,
				InitialCluster:      []memberv1alpha1.MemberPeer{{Name: member(i), PeerURL: peerURL(i)}},
				ClientPort:          2379, PeerPort: 2380,
				DataDir: "/var/lib/kubelet/etcd-multicluster/" + updQuorum + "/" + member(i),
				TLS:     memberv1alpha1.MemberTLS{CASecretName: updQuorum + "-ca", CertSecretName: member(i) + "-tls"},
			},
			Status: memberv1alpha1.MemberStatus{
				NodeName: node(i), NodeIP: ip(i),
				ClientNodePort: updClientPort, PeerNodePort: updPeerPort, Image: image,
				EtcdVersion: fixtureVersion,
			},
		}
		if ready {
			m.Status.Conditions = []metav1.Condition{{
				Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
			}}
		}
		return m
	}

	// settleOnImage simulates the member operator bringing a created
	// Member up — reporting the given image, whatever its spec says.
	settleOnImage := func(image string) func(*memberv1alpha1.Member) {
		return func(m *memberv1alpha1.Member) {
			m.Status.Image = image
			m.Status.NodeName = m.Spec.Advertisement.NodeName
			m.Status.NodeIP = m.Spec.Advertisement.Address
			m.Status.ClientNodePort, m.Status.PeerNodePort = updClientPort, updPeerPort
			m.Status.EtcdVersion = fixtureVersion
			m.Status.Conditions = []metav1.Condition{{
				Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
			}}
		}
	}

	// healthyProbe answers a three-voter quorum: every member answers on
	// its client URL with the operand version and the given leader.
	healthyProbe := func(leader int) *gateProbe {
		g := &gateProbe{fakeCluster: &fakeCluster{}, statuses: map[string]*clientv3.StatusResponse{}}
		for i := 1; i <= 3; i++ {
			m := voter(uint64(i), member(i), peerURL(i))
			m.ClientURLs = []string{clientEp(i)}
			g.members = append(g.members, m)
			g.statuses[clientEp(i)] = voterStatus(uint64(i), uint64(leader))
		}
		return g
	}

	persistApplied := func(image, delivered string) {
		// The placement target is restored after the create: the
		// apiserver returns a created object with an empty status, which
		// would otherwise wipe it.
		target := append([]etcdclusterv1alpha1.PlacementMember{}, q.Status.Placement.Target...)
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		q.Status.Placement.Target = target
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
		// The spec image is measured and verified (#44): the specs that
		// assert a roll's own behavior start past the canary, and the
		// gate cache-hits on this measurement.
		q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: q.Spec.Image, EtcdVersion: fixtureVersion}
		if image != "" {
			q.Status.AppliedImage = image
			q.Status.AppliedVersion = delivered
		}
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
	}

	buildStatus := func() *etcdclusterv1alpha1.EtcdClusterStatus {
		st := &etcdclusterv1alpha1.EtcdClusterStatus{}
		for i := 1; i <= int(q.Spec.Members); i++ {
			v := fixtureVersion
			if rv, ok := reported[i]; ok {
				v = rv
			}
			st.MemberStatuses = append(st.MemberStatuses, etcdclusterv1alpha1.MemberStatus{
				Name: member(i), DataPlane: plane(i), ClientEndpoint: clientEp(i), ServerVersion: v,
			})
			st.Endpoints = append(st.Endpoints, clientEp(i))
		}
		return st
	}

	// runUpdateOn runs one update pass over st, probing the quorum through
	// probe; probes counts the probes the pass built.
	runUpdateOn := func(probe quorumProbe, st *etcdclusterv1alpha1.EtcdClusterStatus) (ctrl.Result, error) {
		probes = 0
		r.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
			probes++
			return probe, nil
		}
		ps, err := r.resolvePlacements(ctx, q)
		Expect(err).NotTo(HaveOccurred())
		return r.reconcileUpdate(ctx, q, ps, st)
	}

	runUpdate := func(probe quorumProbe) (*etcdclusterv1alpha1.EtcdClusterStatus, ctrl.Result, error) {
		st := buildStatus()
		res, err := runUpdateOn(probe, st)
		return st, res, err
	}

	liveQuorum := func() *etcdclusterv1alpha1.EtcdCluster {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
		return &live
	}

	memberAt := func(i int) *memberv1alpha1.Member {
		var m memberv1alpha1.Member
		Expect(remote["eqo-"+plane(i)].Get(ctx, client.ObjectKey{Namespace: planeNS(fixtureNamespace, updQuorum), Name: member(i)}, &m)).To(Succeed())
		return &m
	}

	// liveVoters is the bootstrap list a joined member holds in a healthy
	// three-voter quorum.
	liveVoters := []memberv1alpha1.MemberPeer{
		{Name: member(1), PeerURL: peerURL(1)},
		{Name: member(2), PeerURL: peerURL(2)},
		{Name: member(3), PeerURL: peerURL(3)},
	}
	// joined gives a Member the live voters as its bootstrap list, so the
	// step's idempotent refresh has nothing to write.
	joined := func(m *memberv1alpha1.Member) *memberv1alpha1.Member {
		m.Spec.InitialCluster = append([]memberv1alpha1.MemberPeer{}, liveVoters...)
		return m
	}
	// stepped is a Member as an in-place step leaves it: replaced-from set,
	// created age ago.
	stepped := func(i int, image string, ready bool, age time.Duration) *memberv1alpha1.Member {
		m := liveMember(i, image, ready)
		m.Annotations = map[string]string{memberv1alpha1.AnnotationReplacedFrom: fmt.Sprintf("uid-predecessor-%d", i)}
		m.CreationTimestamp = metav1.NewTime(time.Now().Add(-age))
		return m
	}
	// withProbe makes the update engine probe the quorum through probe.
	withProbe := func(probe quorumProbe) {
		r.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
			return probe, nil
		}
	}
	// allEvents drains the recorder into seen and returns everything seen.
	allEvents := func() []string {
		for {
			select {
			case e := <-events.Events:
				seen = append(seen, e)
			default:
				return seen
			}
		}
	}
	// countEvents counts the recorded events with the reason; countEventsFor
	// also requires the message to contain text.
	countEvents := func(reason string) int { return countEventsFor(allEvents(), reason, "") }
	countEventsOf := func(reason, text string) int { return countEventsFor(allEvents(), reason, text) }

	// hubSecrets creates the hub PKI Secrets an in-place roll needs: the
	// roll refreshes each member's bootstrap list, which projects it — and
	// projection copies the hub PKI Secrets to the plane.
	hubSecrets := func() {
		names := []string{updQuorum + "-ca-tls"}
		for i := 1; i <= 3; i++ {
			names = append(names, member(i)+"-tls")
		}
		for _, name := range names {
			secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: q.Namespace},
				Data: map[string][]byte{testCACertKey: []byte("ca"), testCertKey: []byte("crt"), testPrivateKeyFile: []byte("key")}}
			Expect(k8sClient.Create(ctx, secret)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, secret) })
		}
	}

	// The in-place roll is a stateless step machine (ADR-0044): each pass acts
	// on at most one member, behind the same MembersReady and QuorumHealthy
	// gates every pass runs behind, and records the roll only on the pass
	// that finds every member on the target image and gated.
	Context("in-place roll, one member per pass (#43)", func() {
		BeforeEach(func() {
			hubSecrets()
			// The step machine never blocks on the gate: the deadline is the
			// successor's age against this budget, so a hand-aged Member is
			// past it and a fresh one is not.
			r.updateGateTimeout = time.Hour
		})

		stepActions := []string{actPatch, actDelete, actCreate, actRefresh}
		planeActions := func(i int) []string { return remote["eqo-"+plane(i)].(*planeClient).actions }
		untouched := func(is ...int) {
			for _, i := range is {
				Expect(planeActions(i)).To(BeEmpty(), "plane %d", i)
				Expect(memberAt(i).UID).To(Equal(uid(i)), "member %d is the original", i)
			}
		}
		// rollOut runs passes until one completes the roll or fails.
		rollOut := func(probe quorumProbe) (st *etcdclusterv1alpha1.EtcdClusterStatus, passes int, err error) {
			for passes = 1; passes <= 10; passes++ {
				var res ctrl.Result
				st, res, err = runUpdate(probe)
				if err != nil || res.RequeueAfter == 0 {
					return st, passes, err
				}
			}
			Fail("the roll did not finish in 10 passes")
			return st, passes, err
		}
		updatingCondition := func() *metav1.Condition {
			return meta.FindStatusCondition(liveQuorum().Status.Conditions, conditionUpdating)
		}
		threePlanes := func(settle func(*memberv1alpha1.Member)) {
			for i := 1; i <= 3; i++ {
				newPlane(i, settle, liveMember(i, oldImage, true))
			}
			persistApplied(oldImage, oldDelivered)
		}

		It("acts on exactly one member per pass: the first non-leader, through retention", func() {
			threePlanes(settleOnImage(newImage))

			st, res, err := runUpdate(healthyProbe(3))
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}), "the pass requeues; it does not wait for the member")
			Expect(st.AppliedImage).To(BeEmpty(), "a roll in flight records nothing")

			By("one latch, one Delete, one Create carrying replaced-from, and the successor's list")
			Expect(planeActions(1)).To(Equal(stepActions))
			Expect(remote["eqo-"+plane(1)].(*planeClient).retained).To(Equal([]bool{true}))
			m := memberAt(1)
			Expect(m.Spec.Image).To(Equal(newImage))
			Expect(m.Spec.RetainData).To(BeFalse())
			Expect(m.Spec.Advertisement).To(Equal(memberv1alpha1.MemberAdvertisement{NodeName: node(1), Address: ip(1)}))
			Expect(m.Annotations[memberv1alpha1.AnnotationReplacedFrom]).To(Equal(string(uid(1))))
			Expect(m.UID).NotTo(Equal(uid(1)))
			untouched(2, 3)

			By("Updating reads True/InPlaceRolling and names the member")
			cond := updatingCondition()
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionTrue))
			Expect(cond.Reason).To(Equal("InPlaceRolling"))
			Expect(cond.Message).To(ContainSubstring(member(1)))
			Expect(cond.Message).To(ContainSubstring("1/3"))
			Expect(countEvents("MemberUpdating")).To(Equal(1))
			Expect(countEvents("MemberReplacedInPlace")).To(Equal(1))
			Expect(countEvents("MemberUpdated")).To(BeZero(), "the member is not healthy on the target yet")
		})

		It("waits, taking no action, while the successor is not ready", func() {
			newPlane(1, nil, joined(stepped(1, newImage, false, 0)))
			newPlane(2, nil, liveMember(2, oldImage, true))
			newPlane(3, nil, liveMember(3, oldImage, true))
			persistApplied(oldImage, oldDelivered)

			st, res, err := runUpdate(healthyProbe(3))
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
			Expect(st.AppliedImage).To(BeEmpty())
			untouched(1, 2, 3)

			cond := updatingCondition()
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionTrue))
			Expect(cond.Reason).To(Equal("InPlaceRolling"))
			Expect(cond.Message).To(ContainSubstring("waiting for member " + member(1)))
			Expect(cond.Message).To(ContainSubstring("pod is not ready"))
			Expect(countEvents("MemberUpdating")).To(BeZero())
			Expect(countEvents("MemberUpdated")).To(BeZero())
		})

		It("rolls one member per pass, and records the roll on the pass that finds every member gated", func() {
			threePlanes(settleOnImage(newImage))
			probe := healthyProbe(3) // member 3 leads

			for acted := 1; acted <= 3; acted++ {
				st, res, err := runUpdate(probe)
				Expect(err).NotTo(HaveOccurred(), "pass %d", acted)
				Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}), "pass %d", acted)
				Expect(st.AppliedImage).To(BeEmpty(), "pass %d", acted)
				for i := 1; i <= 3; i++ {
					if i <= acted {
						Expect(planeActions(i)).To(Equal(stepActions), "after pass %d, member %d", acted, i)
					} else {
						Expect(planeActions(i)).To(BeEmpty(), "after pass %d, member %d", acted, i)
					}
				}
			}

			By("the leader was rolled last, so the fourth pass has nothing left to act on")
			st, res, err := runUpdate(probe)
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{}))
			Expect(st.AppliedImage).To(Equal(newImage))
			Expect(st.AppliedVersion).To(Equal(oldDelivered))
			for i := 1; i <= 3; i++ {
				Expect(planeActions(i)).To(Equal(stepActions), "the done pass touches no member")
				Expect(memberAt(i).Spec.Image).To(Equal(newImage))
				Expect(memberAt(i).Annotations[memberv1alpha1.AnnotationReplacedFrom]).To(Equal(string(uid(i))))
			}
			cond := updatingCondition()
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal("Completed"))

			By("exactly one MemberUpdating, MemberReplacedInPlace and MemberUpdated per member")
			Expect(countEvents("MemberUpdating")).To(Equal(3))
			Expect(countEvents("MemberReplacedInPlace")).To(Equal(3))
			Expect(countEvents("MemberUpdated")).To(Equal(3))
			for i := 1; i <= 3; i++ {
				Expect(countEventsOf("MemberUpdated", member(i)+" is healthy")).To(Equal(1), "member %d", i)
			}
		})

		It("rolls the leader last wherever it sits in the placement order", func() {
			threePlanes(settleOnImage(newImage))
			probe := healthyProbe(1) // member 1 leads: the order is 2, 3, 1

			for acted, want := range []int{2, 3, 1} {
				_, res, err := runUpdate(probe)
				Expect(err).NotTo(HaveOccurred())
				Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
				Expect(planeActions(want)).To(Equal(stepActions), "pass %d acts on member %d", acted+1, want)
			}
			st, res, err := runUpdate(probe)
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{}))
			Expect(st.AppliedImage).To(Equal(newImage))
			Expect(countEvents("MemberUpdated")).To(Equal(3))
		})

		It("completes a single-voter quorum", func() {
			q.Spec.Members = 1
			newPlane(1, settleOnImage(newImage), liveMember(1, oldImage, true))
			persistApplied(oldImage, oldDelivered)
			solo := voter(1, member(1), peerURL(1))
			solo.ClientURLs = []string{clientEp(1)}
			probe := &gateProbe{
				fakeCluster: &fakeCluster{members: []*etcdserverpb.Member{solo}},
				statuses:    map[string]*clientv3.StatusResponse{clientEp(1): voterStatus(1, 1)},
			}

			st, res, err := runUpdate(probe)
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
			Expect(planeActions(1)).To(Equal(stepActions))
			Expect(st.AppliedImage).To(BeEmpty())

			st, res, err = runUpdate(probe)
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{}))
			Expect(st.AppliedImage).To(Equal(newImage))
			Expect(planeActions(1)).To(Equal(stepActions), "the second pass only gates")
			Expect(countEvents("MemberUpdated")).To(Equal(1))
		})

		It("continues from observed state when the reconciler restarts mid-roll", func() {
			threePlanes(settleOnImage(newImage))
			probe := healthyProbe(3)

			_, _, err := runUpdate(probe)
			Expect(err).NotTo(HaveOccurred())
			Expect(planeActions(1)).To(Equal(stepActions))

			By("a fresh reconciler holds none of the first one's memory")
			r = newReconciler()
			r.updateGateTimeout = time.Hour
			_, res, err := runUpdate(probe)
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
			Expect(planeActions(1)).To(Equal(stepActions), "member 1 was gated, not rolled again")
			Expect(planeActions(2)).To(Equal(stepActions), "the step moved on to member 2")
			untouched(3)

			By("and finishes the roll")
			st, _, err := rollOut(probe)
			Expect(err).NotTo(HaveOccurred())
			Expect(st.AppliedImage).To(Equal(newImage))
			Expect(countEvents("MemberUpdated")).To(Equal(3), "one per member although two reconcilers ran the roll")
		})

		It("gives every successor a bootstrap list naming the live voters (#42, ND2)", func() {
			// The members' saved lists name only themselves plus a retired
			// peer — the shape a member that joined alone carries; a
			// successor restarting on retained data with that list fails
			// etcd's member-set validation ("member count is unequal").
			for i := 1; i <= 3; i++ {
				m := liveMember(i, oldImage, true)
				m.Spec.InitialCluster = []memberv1alpha1.MemberPeer{
					{Name: member(i), PeerURL: peerURL(i)},
					{Name: member(i) + "-retired", PeerURL: "https://10.99.0.1:2380"},
				}
				newPlane(i, settleOnImage(newImage), m)
			}
			persistApplied(oldImage, oldDelivered)

			st, _, err := rollOut(healthyProbe(3))
			Expect(err).NotTo(HaveOccurred())
			Expect(st.AppliedImage).To(Equal(newImage))
			for i := 1; i <= 3; i++ {
				Expect(memberAt(i).Spec.InitialCluster).To(ConsistOf(liveVoters),
					"member %d's list must name the live membership, not its join-time set", i)
			}
		})

		It("leaves the peer port to lag repair: the step commits no MemberUpdate, the next pass does (#42 ND2, ADR-0044 D6)", func() {
			// The successor's Service is recreated, so its peer NodePort
			// differs from the predecessor's and the raft still names the old
			// one. The re-adoption is the next pass's lag repair, which runs
			// before membership and projection with fresh ports.
			newPeer := func(i int) int32 { return 31000 + int32(i) }
			for i := 1; i <= 3; i++ {
				settle := func(m *memberv1alpha1.Member) {
					settleOnImage(newImage)(m)
					m.Status.PeerNodePort = newPeer(i)
				}
				newPlane(i, settle, liveMember(i, oldImage, true))
			}
			persistApplied(oldImage, oldDelivered)
			probe := healthyProbe(3)

			_, _, err := runUpdate(probe)
			Expect(err).NotTo(HaveOccurred())
			Expect(probe.updates).To(BeEmpty(), "the update phase re-adopts nothing")

			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(r.readvertise(ctx, q, probe, ps)).To(Succeed())
			Expect(probe.updates).To(ConsistOf(fmt.Sprintf("1=https://%s:%d", ip(1), newPeer(1))),
				"the lag repair of the next pass commits the successor's new peer port")
		})

		It("does not fail the step when the successor's Service has not published its peer port", func() {
			r.updatePortTimeout = 50 * time.Millisecond
			settle := func(m *memberv1alpha1.Member) {
				settleOnImage(newImage)(m)
				m.Status.PeerNodePort = 0
			}
			newPlane(1, settle, liveMember(1, oldImage, true))
			newPlane(2, nil, liveMember(2, oldImage, true))
			newPlane(3, nil, liveMember(3, oldImage, true))
			persistApplied(oldImage, oldDelivered)

			started := time.Now()
			_, res, err := runUpdate(healthyProbe(3))
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
			Expect(time.Since(started)).To(BeNumerically("<", 5*time.Second), "the port wait is bounded")
			Expect(memberAt(1).Spec.Image).To(Equal(newImage))
		})

		It("leaves a bootstrap list that could not be refreshed to the hook (#50): the step still succeeds", func() {
			probe := &flakyList{gateProbe: healthyProbe(3)}
			pc := newPlane(1, settleOnImage(newImage), liveMember(1, oldImage, true))
			newPlane(2, nil, liveMember(2, oldImage, true))
			newPlane(3, nil, liveMember(3, oldImage, true))
			persistApplied(oldImage, oldDelivered)
			// The quorum stops answering the moment the successor exists, the
			// way a single voter's does while it is down.
			pc.onCreate = func() { probe.failing = true }

			_, res, err := runUpdate(probe)
			Expect(err).NotTo(HaveOccurred(), "a list refresh that cannot reach the quorum is not the step's failure")
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
			Expect(memberAt(1).Spec.InitialCluster).To(BeEmpty(), "the successor still waits for its bootstrap flags")

			By("the pre-gate hook of the next pass, with the quorum back, writes the list")
			probe.failing = false
			withProbe(probe)
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			Expect(r.reconcileInPlaceHook(ctx, q, ps)).To(Succeed())
			Expect(memberAt(1).Spec.InitialCluster).To(ConsistOf(liveVoters))
		})

		It("rolls a successor that never turns ready back past its deadline, then retries the step (#27, ND6)", func() {
			// The plane keeps reporting the old image: no successor ever
			// gates, and each is created already past its deadline.
			for i := 1; i <= 3; i++ {
				pc := newPlane(i, settleOnImage(oldImage), liveMember(i, oldImage, true))
				pc.age = 2 * time.Hour
			}
			persistApplied(oldImage, oldDelivered)
			probe := healthyProbe(3)

			By("pass 1 replaces the first member and returns")
			_, res, err := runUpdate(probe)
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
			Expect(planeActions(1)).To(Equal(stepActions))

			By("pass 2 finds its gate unmet past the deadline: rolled back, the error returned, HealthGateFailed")
			_, res, err = runUpdate(probe)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("health gate failed for " + member(1)))
			Expect(res).To(Equal(ctrl.Result{}), "no hand-rolled requeue: the backoff is controller-runtime's")
			Expect(planeActions(1)).To(Equal(append(append([]string{}, stepActions...), stepActions...)),
				"forward replacement, then the rollback, each with its bootstrap refresh")
			Expect(remote["eqo-"+plane(1)].(*planeClient).retained).To(Equal([]bool{true, true}),
				"the retention latch lands before the delete, forward and rollback alike")
			m := memberAt(1)
			Expect(m.Spec.Image).To(Equal(oldImage), "rolled back to the applied image")
			Expect(m.Annotations[memberv1alpha1.AnnotationReplacedFrom]).NotTo(BeEmpty())
			live := liveQuorum()
			Expect(live.Status.AppliedImage).To(Equal(oldImage), "#27: the applied image must not advance past a failed gate")
			Expect(live.Status.AppliedVersion).To(Equal(oldDelivered))
			cond := updatingCondition()
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal("HealthGateFailed"))
			Expect(cond.Message).To(ContainSubstring(member(1)))
			Expect(countEvents("MemberRolledBack")).To(Equal(1))
			untouched(2, 3)

			By("pass 3 reaches the rolled-back member on the applied image and tries the step again")
			_, res, err = runUpdate(probe)
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
			Expect(planeActions(1)).To(HaveLen(3*len(stepActions)), "the retry replaces the member forward again")
			Expect(countEvents("MemberUpdating")).To(Equal(2))
			Expect(liveQuorum().Status.AppliedImage).To(Equal(oldImage), "the applied state still holds")
			untouched(2, 3)
		})

		It("holds the roll, rolling nothing back, while a member already on the target image is not ready (#27)", func() {
			newPlane(1, nil, joined(liveMember(1, newImage, true)))  // already rolled, healthy
			newPlane(2, nil, joined(liveMember(2, newImage, false))) // already on the target, pod not ready
			newPlane(3, nil, liveMember(3, oldImage, true))
			persistApplied(oldImage, oldDelivered)

			st, res, err := runUpdate(healthyProbe(3))
			Expect(err).NotTo(HaveOccurred(), "a member that never was this roll's successor has no deadline")
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
			Expect(st.AppliedImage).To(BeEmpty(), "a member that never gated holds the applied state back")
			Expect(updatingCondition().Message).To(ContainSubstring(member(2)))
			untouched(1, 2, 3)
			Expect(memberAt(2).Spec.Image).To(Equal(newImage))
		})

		It("gates a member already on the target image before it acts on a later one, wherever the leader is", func() {
			// Leader-last order is 2, 3, 1 here: member 1 sits AFTER the one
			// the step would replace, so a walk that acts at the first member
			// not on the target would never gate it.
			newPlane(1, nil, joined(liveMember(1, newImage, false))) // on the target, pod not ready
			newPlane(2, nil, joined(liveMember(2, newImage, true)))
			newPlane(3, nil, liveMember(3, oldImage, true))
			persistApplied(oldImage, oldDelivered)

			_, res, err := runUpdate(healthyProbe(1))
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
			untouched(1, 2, 3)
			Expect(updatingCondition().Message).To(ContainSubstring("waiting for member " + member(1)))
		})

		It("rolls an unready successor back from the update phase too, when the hook has not run", func() {
			newPlane(1, settleOnImage(oldImage), joined(stepped(1, newImage, false, 2*time.Hour)))
			newPlane(2, nil, liveMember(2, oldImage, true))
			newPlane(3, nil, liveMember(3, oldImage, true))
			persistApplied(oldImage, oldDelivered)

			_, _, err := runUpdate(healthyProbe(3))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("health gate failed for " + member(1)))
			Expect(memberAt(1).Spec.Image).To(Equal(oldImage))
			Expect(updatingCondition().Reason).To(Equal("HealthGateFailed"))
			untouched(2, 3)
		})

		It("deletes, awaits the delete and creates the successor inside ONE pass on the fast path (plan §3)", func() {
			// A pass that ends between the delete and the create is recovered
			// by the next one from the quorum's in-place intent (#56,
			// inplace_intent_test.go); the step itself still finishes inside
			// one pass whenever it can. The plane here keeps the Member visible
			// for one read after its delete, the way its finalizer holds it.
			pc := newPlane(1, settleOnImage(newImage), liveMember(1, oldImage, true))
			pc.deleteLag = 1
			newPlane(2, nil, liveMember(2, oldImage, true))
			newPlane(3, nil, liveMember(3, oldImage, true))
			persistApplied(oldImage, oldDelivered)

			_, res, err := runUpdate(healthyProbe(3))
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))

			By("the one pass saw the Member still there after its delete, then gone, then created the successor")
			Expect(pc.goneChecks).To(Equal(1), "the pass polled the deletion inside itself")
			Expect(pc.createdBeforeGone).To(BeFalse(), "the successor was created only once the predecessor was gone")
			Expect(pc.actions).To(Equal(stepActions), "latch, delete, create and refresh in one call")
			m := memberAt(1)
			Expect(m.Annotations[memberv1alpha1.AnnotationReplacedFrom]).To(Equal(string(uid(1))),
				"the successor carries the replaced-from the join-wipe checks")
			Expect(m.UID).NotTo(Equal(uid(1)))
			Expect(m.Spec.Image).To(Equal(newImage))
		})

		It("publishes what the pass observed on the pass that completes a roll that moved the members' ports, probing once", func() {
			// Every successor's Service is recreated with new NodePorts. The
			// pass that completes the roll acted on no member, so the status
			// observeMembers built from the Members at its start already names
			// the live ports; the phase publishes it as it stands and does not
			// probe the quorum a second time to rebuild it.
			movedClient := func(i int) int32 { return 32000 + int32(i) }
			movedPeer := func(i int) int32 { return 31000 + int32(i) }
			movedEp := func(i int) string { return fmt.Sprintf("https://%s:%d", ip(i), movedClient(i)) }
			for i := 1; i <= 3; i++ {
				settle := func(m *memberv1alpha1.Member) {
					settleOnImage(newImage)(m)
					m.Status.ClientNodePort, m.Status.PeerNodePort = movedClient(i), movedPeer(i)
				}
				newPlane(i, settle, liveMember(i, oldImage, true))
			}
			persistApplied(oldImage, oldDelivered)
			probe := healthyProbe(3)
			for i := 1; i <= 3; i++ {
				probe.statuses[movedEp(i)] = voterStatus(uint64(i), 3)
			}
			for pass := 1; pass <= 3; pass++ {
				_, res, err := runUpdate(probe)
				Expect(err).NotTo(HaveOccurred())
				Expect(res.RequeueAfter).To(Equal(requeuePKI), "pass %d", pass)
			}

			By("the done pass, over the status the next pass's observeMembers builds from the live Members")
			st := buildStatus()
			st.Endpoints = nil
			for i := range st.MemberStatuses {
				ms := &st.MemberStatuses[i]
				ms.ClientEndpoint = movedEp(i + 1)
				ms.PeerEndpoint = fmt.Sprintf("https://%s:%d", ip(i+1), movedPeer(i+1))
				ms.Health = "Healthy"
				st.Endpoints = append(st.Endpoints, ms.ClientEndpoint)
			}
			want := st.DeepCopy()
			res, err := runUpdateOn(probe, st)
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{}))
			Expect(probes).To(Equal(1), "one probe: the roll's own; no post-roll refresh")
			Expect(st.AppliedImage).To(Equal(newImage))
			want.AppliedImage, want.AppliedVersion = newImage, oldDelivered
			Expect(st.Endpoints).To(Equal(want.Endpoints))
			Expect(st.MemberStatuses).To(Equal(want.MemberStatuses), "endpoints, health and versions are published as observed")
		})
	})

	Context("in-place hook (#43, #50)", func() {
		runHook := func() ([]memberPlacement, error) {
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			return ps, r.reconcileInPlaceHook(ctx, q, ps)
		}
		actions := func(i int) []string { return remote["eqo-"+plane(i)].(*planeClient).actions }
		// strandedPlane gives plane i a Member on newImage with no bootstrap
		// list, the shape of a successor whose list was never refreshed.
		strandedPlane := func(i int) {
			m := liveMember(i, newImage, true)
			m.Spec.InitialCluster = nil
			newPlane(i, nil, m)
		}

		Context("recovery (#50)", func() {
			It("refreshes the bootstrap list of a joined voter that has none", func() {
				// A successor whose creating pass could not refresh its list (the
				// quorum was unreachable) waits for its bootstrap flags: the
				// pass that would retry stops at MembersStarting, so the hook is
				// the only thing that can.
				newPlane(1, nil, liveMember(1, newImage, true))
				strandedPlane(2)
				newPlane(3, nil, liveMember(3, newImage, true))
				persistApplied(newImage, oldDelivered)
				withProbe(healthyProbe(3))

				_, err := runHook()
				Expect(err).NotTo(HaveOccurred())

				Expect(memberAt(2).Spec.InitialCluster).To(ConsistOf(liveVoters))
				Expect(actions(2)).To(Equal([]string{actRefresh}))
				Expect(actions(1)).To(BeEmpty(), "a member that holds a list is left alone")
				Expect(actions(3)).To(BeEmpty())
				Expect(allEvents()).To(ContainElement(ContainSubstring("MemberBootstrapRefreshed")))
			})

			It("marks the pass's placement bootstrapped, so projection does not treat the member as a founder", func() {
				newPlane(1, nil, liveMember(1, newImage, true))
				strandedPlane(2)
				newPlane(3, nil, liveMember(3, newImage, true))
				persistApplied(newImage, oldDelivered)
				withProbe(healthyProbe(3))

				ps, err := runHook()
				Expect(err).NotTo(HaveOccurred())

				for _, p := range ps {
					Expect(p.Bootstrapped).To(BeTrue(), "member %s", p.Member)
				}
			})

			It("leaves a learner and a member the quorum does not list to the membership engine", func() {
				strandedPlane(1)
				strandedPlane(2)
				strandedPlane(3)
				persistApplied(newImage, oldDelivered)
				probe := healthyProbe(3)
				probe.members[1].IsLearner = true // member 2 is still a learner
				probe.members = probe.members[:2] // member 3 is not in the raft at all
				withProbe(probe)

				_, err := runHook()
				Expect(err).NotTo(HaveOccurred())

				Expect(actions(1)).To(Equal([]string{actRefresh}))
				Expect(memberAt(1).Spec.InitialCluster).To(ConsistOf(
					memberv1alpha1.MemberPeer{Name: member(1), PeerURL: peerURL(1)}))
				Expect(actions(2)).To(BeEmpty())
				Expect(actions(3)).To(BeEmpty())
			})

			It("skips silently while the quorum is unreachable", func() {
				strandedPlane(1)
				strandedPlane(2)
				strandedPlane(3)
				persistApplied(newImage, oldDelivered)
				r.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
					return nil, errors.New("no member answers")
				}

				_, err := runHook()
				Expect(err).NotTo(HaveOccurred(), "an unreachable quorum is the health gate's to report, not the hook's")
				for i := 1; i <= 3; i++ {
					Expect(actions(i)).To(BeEmpty())
				}
			})

			It("skips silently when the member list cannot be read", func() {
				strandedPlane(1)
				persistApplied(newImage, oldDelivered)
				withProbe(&unlistable{healthyProbe(3)})

				_, err := runHook()
				Expect(err).NotTo(HaveOccurred())
				Expect(actions(1)).To(BeEmpty())
			})

			It("dials nothing when no member has published a client endpoint", func() {
				// The real client path (no injected probe): a founding quorum has
				// no endpoint to dial, and a dial would block the pass.
				m := liveMember(1, newImage, true)
				m.Spec.InitialCluster = nil
				m.Status.ClientNodePort = 0
				newPlane(1, nil, m)
				persistApplied(newImage, oldDelivered)
				r.buildQuorumProbe = nil

				started := time.Now()
				_, err := runHook()
				Expect(err).NotTo(HaveOccurred())
				Expect(time.Since(started)).To(BeNumerically("<", 3*time.Second))
				Expect(actions(1)).To(BeEmpty())
			})

			It("has nothing to do in a steady quorum", func() {
				for i := 1; i <= 3; i++ {
					newPlane(i, nil, liveMember(i, newImage, true))
				}
				persistApplied(newImage, oldDelivered)
				r.buildQuorumProbe = func(context.Context, *etcdclusterv1alpha1.EtcdCluster) (quorumProbe, error) {
					Fail("a steady quorum must not even build a probe")
					return nil, nil
				}

				_, err := runHook()
				Expect(err).NotTo(HaveOccurred())
			})
		})

		Context("watchdog", func() {
			// rolledBackTo asserts the member was replaced back to image
			// through the retention path and the pass failed the gate.
			expectRolledBack := func(err error, i int) {
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("health gate failed for " + member(i)))
				Expect(memberAt(i).Spec.Image).To(Equal(oldImage))
				Expect(memberAt(i).Annotations[memberv1alpha1.AnnotationReplacedFrom]).NotTo(BeEmpty())
				Expect(actions(i)).To(Equal([]string{actPatch, actDelete, actCreate, actRefresh}))

				cond := meta.FindStatusCondition(liveQuorum().Status.Conditions, conditionUpdating)
				Expect(cond).NotTo(BeNil())
				Expect(cond.Status).To(Equal(metav1.ConditionFalse))
				Expect(cond.Reason).To(Equal("HealthGateFailed"))
				Expect(cond.Message).To(ContainSubstring(member(i)))
				Expect(allEvents()).To(ContainElement(ContainSubstring("MemberRolledBack")))
			}

			It("rolls back a successor that never turned ready, although the pass would stop at MembersStarting", func() {
				newPlane(1, settleOnImage(oldImage), stepped(1, newImage, false, 2*time.Hour))
				newPlane(2, nil, liveMember(2, oldImage, true))
				newPlane(3, nil, liveMember(3, oldImage, true))
				persistApplied(oldImage, oldDelivered)
				withProbe(healthyProbe(3))

				_, err := runHook()

				expectRolledBack(err, 1)
				Expect(actions(2)).To(BeEmpty(), "the pass ends at the one member")
				Expect(actions(3)).To(BeEmpty())
			})

			It("waits while the successor is within its deadline", func() {
				r.updateGateTimeout = time.Hour
				newPlane(1, nil, stepped(1, newImage, false, 0))
				newPlane(2, nil, liveMember(2, oldImage, true))
				newPlane(3, nil, liveMember(3, oldImage, true))
				persistApplied(oldImage, oldDelivered)
				withProbe(healthyProbe(3))

				_, err := runHook()
				Expect(err).NotTo(HaveOccurred())
				Expect(actions(1)).To(BeEmpty())
			})

			It("leaves a successor whose gate holds alone, however old it is", func() {
				newPlane(1, nil, stepped(1, newImage, true, 2*time.Hour))
				newPlane(2, nil, liveMember(2, oldImage, true))
				newPlane(3, nil, liveMember(3, oldImage, true))
				persistApplied(oldImage, oldDelivered)
				withProbe(healthyProbe(3))

				_, err := runHook()
				Expect(err).NotTo(HaveOccurred())
				Expect(actions(1)).To(BeEmpty())
			})

			It("does nothing once the image is applied", func() {
				newPlane(1, nil, stepped(1, newImage, false, 2*time.Hour))
				newPlane(2, nil, liveMember(2, newImage, true))
				newPlane(3, nil, liveMember(3, newImage, true))
				persistApplied(newImage, oldDelivered) // the roll is over
				withProbe(healthyProbe(3))

				_, err := runHook()
				Expect(err).NotTo(HaveOccurred())
				Expect(actions(1)).To(BeEmpty())
			})

			It("does not touch an in-place successor while a replacement is in flight", func() {
				newPlane(1, nil, stepped(1, newImage, false, 2*time.Hour))
				newPlane(2, nil, liveMember(2, oldImage, true))
				newPlane(3, nil, liveMember(3, oldImage, true))
				persistApplied(oldImage, oldDelivered)
				successor := liveMember(2, newImage, true)
				successor.Name = member(2) + memberSuffixA
				successor.Spec.MemberName = successor.Name
				successor.UID = "uid-replacement"
				successor.Annotations = map[string]string{successorOfAnnotation: member(2)}
				Expect(remote["eqo-"+plane(2)].(*planeClient).Client.Create(ctx, successor)).To(Succeed())
				withProbe(healthyProbe(3))

				_, err := runHook()
				Expect(err).NotTo(HaveOccurred(), "the replacement engine owns a roll that has a successor in flight")
				Expect(actions(1)).To(BeEmpty())
			})
		})
	})

	Context("gateObserve (#43)", func() {
		observe := func(i int, probe *gateProbe) (bool, string) {
			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())
			for _, p := range ps {
				if p.Member == member(i) {
					return r.gateObserve(ctx, q, probe, remote["eqo-"+plane(i)], p, memberIDsOf(probe.members), newImage)
				}
			}
			Fail("no placement for member")
			return false, ""
		}

		It("makes one observation and says why the gate is unmet, without waiting", func() {
			newPlane(1, nil, liveMember(1, newImage, false)) // on the target, pod not ready
			persistApplied(oldImage, oldDelivered)

			// A blocking gate would sleep to its (hour-long) deadline.
			r.updateGateTimeout, r.updateGateInterval = time.Hour, time.Hour
			started := time.Now()
			ok, why := observe(1, healthyProbe(3))
			Expect(ok).To(BeFalse())
			Expect(why).To(ContainSubstring("pod is not ready"))
			Expect(time.Since(started)).To(BeNumerically("<", 5*time.Second))
		})

		It("is satisfied by a ready member on the target image in a healthy quorum", func() {
			newPlane(1, nil, liveMember(1, newImage, true))
			persistApplied(oldImage, oldDelivered)

			ok, why := observe(1, healthyProbe(3))
			Expect(ok).To(BeTrue(), why)
			Expect(why).To(BeEmpty())
		})

		It("reports an unreadable quorum as unmet, not as an error", func() {
			newPlane(1, nil, liveMember(1, newImage, true))
			persistApplied(oldImage, oldDelivered)

			probe := healthyProbe(3)
			probe.statuses = map[string]*clientv3.StatusResponse{} // no endpoint answers
			ok, why := observe(1, probe)
			Expect(ok).To(BeFalse())
			Expect(why).To(ContainSubstring("quorum is not healthy"))
		})

		It("reports a quorum whose answers contradict each other as unmet, and dispatches nothing", func() {
			newPlane(1, nil, liveMember(1, newImage, true))
			persistApplied(oldImage, oldDelivered)

			// Member 2's endpoint answers as member 1: the gate cannot
			// attribute the answers and fails closed instead of advancing
			// the roll (#15 RC).
			probe := healthyProbe(3)
			probe.statuses[clientEp(2)] = voterStatus(1, 3)
			ok, why := observe(1, probe)
			Expect(ok).To(BeFalse())
			Expect(why).To(ContainSubstring("endpoint answers are not consistent"))
			Expect(why).To(ContainSubstring("answered as raft member 1"))
		})
	})

	Context("placementEndpoints (#43)", func() {
		It("names the client endpoints of the non-retiring members that published one", func() {
			// Four shapes: a published member, a member whose Service has not
			// published its client NodePort, a retiring member, and an
			// in-flight successor (the replacement engine probes through it,
			// so it stays in the set). Every update probe is built from this
			// set, with no read of the Member objects.
			newPlane(1, nil, liveMember(1, oldImage, true))
			unpublished := liveMember(2, oldImage, true)
			unpublished.Status.ClientNodePort = 0
			newPlane(2, nil, unpublished)
			newPlane(3, nil, liveMember(3, oldImage, true))
			q.Status.Placement.Current = []etcdclusterv1alpha1.PlacementMember{
				{Name: plane(1), Member: member(1)},
				{Name: plane(2), Member: member(2)},
				{Name: plane(3), Member: member(3)},
			}
			q.Status.Placement.Target = q.Status.Placement.Target[:2] // member 3 retires

			successor := liveMember(1, newImage, true)
			successor.Name = member(1) + memberSuffixA
			successor.Spec.MemberName = successor.Name
			successor.UID = uidSuccessor
			successor.Annotations = map[string]string{successorOfAnnotation: member(1)}
			Expect(remote["eqo-"+plane(1)].(*planeClient).Client.Create(ctx, successor)).To(Succeed())

			ps, err := r.resolvePlacements(ctx, q)
			Expect(err).NotTo(HaveOccurred())

			Expect(placementEndpoints(ps)).To(Equal([]string{clientEp(1), clientEp(1)}),
				"the published member and the in-flight successor; not the unpublished or the retiring member")
		})
	})

	Context("replaceMemberForPatch", func() {
		It("creates a successor of the same identity on the target image", func() {
			m := liveMember(1, oldImage, true)
			m.Spec.Zone = "us-east-2a"
			m.Spec.DataDir = ""
			m.Spec.VolumeClaimTemplates = []memberv1alpha1.MemberVolumeClaimTemplate{{
				Name: testDataClaimName, Spec: &corev1.PersistentVolumeClaimSpec{},
			}}
			pc := newPlane(1, nil, m)
			persistApplied("", "") // the step's intent is persisted on the quorum (#56)

			Expect(r.replaceMemberForPatch(ctx, q, pc, plane(1), member(1), newImage, mustTarget(q))).To(Succeed())

			Expect(pc.actions).To(Equal([]string{actPatch, actDelete, actCreate}))
			Expect(pc.retained).To(Equal([]bool{true}))

			got := memberAt(1)
			Expect(got.Spec.Image).To(Equal(newImage))
			Expect(got.Spec.RetainData).To(BeFalse())
			Expect(got.Spec.Zone).To(Equal("us-east-2a"))
			Expect(got.Spec.DataDir).To(BeEmpty())
			Expect(got.Spec.VolumeClaimTemplates).To(Equal(m.Spec.VolumeClaimTemplates))
			Expect(got.Spec.Advertisement).To(Equal(m.Spec.Advertisement))
			Expect(got.Spec.TLS).To(Equal(m.Spec.TLS))
			Expect(got.Spec.ClientPort).To(Equal(m.Spec.ClientPort))
			Expect(got.Spec.PeerPort).To(Equal(m.Spec.PeerPort))
			Expect(got.Spec.InitialCluster).To(BeEmpty(),
				"the saved join list is stale by construction (membership moves after a member joins); the roll refreshes it")
			Expect(got.Annotations[memberv1alpha1.AnnotationReplacedFrom]).To(Equal(string(m.UID)))
			Expect(got.UID).NotTo(Equal(m.UID))
		})

		It("stamps the successor with the quorum's owner provenance (#53)", func() {
			// A legacy member born before spec.owner: the successor is a
			// fresh creation, so it may carry the owner the predecessor
			// never had.
			m := liveMember(1, oldImage, true)
			Expect(m.Spec.Owner).To(BeZero(), "precondition: the predecessor predates spec.owner")
			pc := newPlane(1, nil, m)
			persistApplied("", "")

			Expect(r.replaceMemberForPatch(ctx, q, pc, plane(1), member(1), newImage, mustTarget(q))).To(Succeed())

			var kubeSystem corev1.Namespace
			Expect(k8sClient.Get(ctx, client.ObjectKey{Name: metav1.NamespaceSystem}, &kubeSystem)).To(Succeed())
			got := memberAt(1)
			Expect(got.Spec.Owner).To(Equal(memberv1alpha1.MemberOwner{
				ClusterID: string(kubeSystem.UID),
				Namespace: q.Namespace,
				Name:      q.Name,
				UID:       string(q.UID),
			}), "the recreated successor carries the same owner a fresh projection would stamp")
		})
	})

	Context("classification routing", func() {
		It("records what the projection delivered on a fresh cluster, without classifying", func() {
			for i := 1; i <= 3; i++ {
				newPlane(i, nil, liveMember(i, newImage, true))
				reported[i] = updEtcdDrift
			}
			persistApplied("", "") // fresh: no applied state
			// Classifying this pair would demand a replacement (the
			// measured line crosses a minor above the members'); the fresh
			// short circuit must never consult the classifier.
			q.Spec.DeliveredVersion = minorDelivered

			st, res, err := runUpdate(healthyProbe(3))
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{}))

			Expect(st.AppliedImage).To(Equal(newImage))
			Expect(st.AppliedVersion).To(Equal(minorDelivered))

			live := liveQuorum()
			Expect(meta.FindStatusCondition(live.Status.Conditions, conditionUpdating)).To(BeNil(),
				"the fresh short circuit must not report an update")
			Expect(memberAt(1).UID).To(Equal(uid(1)), "no member is replaced on a fresh cluster")
		})

		It("earns the founders' applied state A before a future B no canary has approved", func() {
			// Healthy founders run image A; the spec already names a future
			// B that no canary has measured — no measurement is planted at
			// all. The earned applied state A is recorded FIRST, before
			// future-B's canary approval can hold the pass: A is measured
			// from what the voters run, B is never claimed, and no founder
			// is mutated (#15 CY). Once B is later verified, normal
			// sequencing resumes.
			for i := 1; i <= 3; i++ {
				newPlane(i, nil, liveMember(i, oldImage, true))
			}
			persistApplied("", "") // fresh: no applied state
			// No canary ran for B: the measurement is empty, and none is
			// planted. The gate's Measuring hold must not strand the
			// earning behind B's approval.
			q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{}
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())

			st, res, err := runUpdate(healthyProbe(3))
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{}))

			Expect(st.AppliedImage).To(Equal(oldImage),
				"the earned state is what the founders run, recorded before future-B's gate")
			Expect(st.AppliedVersion).To(Equal(oldDelivered))
			Expect(st.MeasuredImage.Image).To(BeEmpty(), "B is never claimed measured")
			for i := 1; i <= 3; i++ {
				Expect(memberAt(i).UID).To(Equal(uid(i)), "no founder is mutated")
				Expect(memberAt(i).Spec.Image).To(Equal(oldImage))
			}
			live := liveQuorum()
			Expect(meta.FindStatusCondition(live.Status.Conditions, conditionImageVerified)).To(BeNil(),
				"the fresh pass reports no verdict for a future image it never measured")

			By("when B is later verified, normal sequencing resumes")
			q.Status = live.Status
			q.Status.AppliedImage = st.AppliedImage
			q.Status.AppliedVersion = st.AppliedVersion
			q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: newImage, EtcdVersion: fixtureVersion}
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())

			_, res, err = runUpdate(healthyProbe(3))
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}), "the ordinary roll toward B runs")
			Expect(memberAt(1).Spec.Image).To(Equal(newImage), "the first member's successor carries B")
			for _, i := range []int{2, 3} {
				Expect(memberAt(i).Spec.Image).To(Equal(oldImage), "one member per pass")
			}
		})

		It("routes an etcd line-crossing move to the replacement engine, one member per pass", func() {
			// R1's shape (#44): a patch-only delivered move whose image
			// crosses an etcd minor — the members report 3.5.26, the
			// canary measured 3.6.16. The canary's measurement catches the
			// operand line the delivered patch hides; a patch restart
			// across it is never safe.
			for i := 1; i <= 3; i++ {
				newPlane(i, nil, liveMember(i, oldImage, true))
				reported[i] = updEtcdDrift
			}
			q.Spec.DeliveredVersion = patchDelivered // 5.0.0 -> 5.0.19: patch-only
			persistApplied(oldImage, oldDelivered)

			// The successor's certificate is issued (the projection copies
			// it to the plane) and its local Secret exists to be copied.
			r.ensureSuccessorPKI = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
				[]memberPlacement, memberPlacement) (bool, error) {
				return true, nil
			}
			for _, name := range []string{updQuorum + "-ca-tls", member(1) + memberSuffixA + "-tls"} {
				secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: q.Namespace},
					Data: map[string][]byte{testCACertKey: []byte("ca"), testCertKey: []byte("crt"), testPrivateKeyFile: []byte("key")}}
				Expect(k8sClient.Create(ctx, secret)).To(Succeed())
				DeferCleanup(func() { _ = k8sClient.Delete(ctx, secret) })
			}

			st, res, err := runUpdate(healthyProbe(3))
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}), "a replacement in flight requeues")
			Expect(st.AppliedImage).To(BeEmpty(), "the applied state advances only when a replacement completes")

			By("the first member's successor exists on its own plane, a shell on the target image")
			var successor memberv1alpha1.Member
			Expect(remote["eqo-"+plane(1)].Get(ctx, client.ObjectKey{
				Namespace: planeNS(fixtureNamespace, updQuorum), Name: member(1) + memberSuffixA}, &successor)).To(Succeed())
			Expect(successor.Spec.Image).To(Equal(newImage))
			Expect(successor.Spec.InitialClusterState).To(Equal(clusterStateExisting))
			Expect(successor.Spec.InitialCluster).To(BeEmpty(), "no bootstrap list until the learner joins")
			Expect(successor.Spec.Advertisement).To(Equal(memberv1alpha1.MemberAdvertisement{}), "a shell until the pod is scheduled")
			Expect(successor.Annotations[successorOfAnnotation]).To(Equal(member(1)))
			Expect(successor.Spec.DataDir).To(Equal(memberv1alpha1.DefaultDataDir(planeNS(fixtureNamespace, updQuorum), member(1)+memberSuffixA)),
				"the data dir derives from the NEW member name")

			By("the roll stops at one member: the others are untouched, the predecessor stays")
			Expect(memberAt(1).UID).To(Equal(uid(1)))
			for _, i := range []int{2, 3} {
				Expect(memberAt(i).UID).To(Equal(uid(i)))
			}

			live := liveQuorum()
			cond := meta.FindStatusCondition(live.Status.Conditions, conditionUpdating)
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionTrue))
			Expect(cond.Reason).To(Equal(reasonReplacing))
			Expect(live.Status.AppliedImage).To(Equal(oldImage))
			Expect(live.Status.Placement.Target).To(Equal(q.Status.Placement.Target), "placement does not move")
		})

		It("keeps driving an in-flight replacement whose leftover distance classifies in place", func() {
			// The hazard: a line-crossing move mid-replacement. The
			// successor already reports the measured operand line while the
			// trailing edge still names an unmoved member, so the
			// classifier alone sees a within-line move and would abort the
			// successor — patch-restarting the old member across the WAL
			// line. The in-flight guard holds the replace mechanic until
			// the roll is done.
			for i := 1; i <= 3; i++ {
				newPlane(i, nil, liveMember(i, oldImage, true))
			}
			persistApplied(oldImage, oldDelivered)
			// Pure image respin on an unchanged line: in place, says the
			// classifier.
			q.Spec.DeliveredVersion = oldDelivered

			By("an in-flight successor exists on the first member's plane")
			successor := liveMember(1, newImage, true)
			successor.Name = member(1) + memberSuffixA
			successor.Spec.MemberName = successor.Name
			successor.UID = uidSuccessor
			successor.Annotations = map[string]string{successorOfAnnotation: member(1)}
			successor.Spec.DataDir = memberv1alpha1.DefaultDataDir(updQuorum, successor.Name)
			Expect(remote["eqo-"+plane(1)].(*planeClient).Client.Create(ctx, successor)).To(Succeed())

			st, res, err := runUpdate(healthyProbe(3))
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}), "the roll keeps driving its successor")

			By("the successor is NOT aborted by an in-place re-classification")
			var shell memberv1alpha1.Member
			Expect(remote["eqo-"+plane(1)].Get(ctx, client.ObjectKey{
				Namespace: planeNS(fixtureNamespace, updQuorum), Name: member(1) + memberSuffixA}, &shell)).To(Succeed())
			Expect(shell.Annotations[successorOfAnnotation]).To(Equal(member(1)))
			Expect(st.AppliedImage).To(BeEmpty(), "the applied state advances only when the replacement completes")
			live := liveQuorum()
			cond := meta.FindStatusCondition(live.Status.Conditions, conditionUpdating)
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionTrue))
			Expect(cond.Reason).To(Equal(reasonReplacing), "the in-flight roll is driven as a replacement, not re-classified")
		})
	})

	Context("one classification rule: applied state against the declaration (#42)", func() {
		BeforeEach(hubSecrets)

		uidsOf := func() []types.UID {
			uids := make([]types.UID, 0, 3)
			for i := 1; i <= 3; i++ {
				uids = append(uids, memberAt(i).UID)
			}
			return uids
		}

		It("settles a steady quorum whose members report any operand line", func() {
			// What the members report decides nothing about settling (D9):
			// the applied state equals the declaration, so no update runs —
			// the reports are observations, never a declaration to match.
			for i := 1; i <= 3; i++ {
				newPlane(i, nil, liveMember(i, newImage, true))
				reported[i] = updEtcdOld // the image runs another line than the last roll recorded
			}
			persistApplied(newImage, oldDelivered)

			_, res, err := runUpdate(healthyProbe(3))
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{}))
			Expect(meta.FindStatusCondition(liveQuorum().Status.Conditions, conditionUpdating)).To(BeNil(),
				"the members' reports are never a declaration to match: no update runs")
			Expect(uidsOf()).To(Equal([]types.UID{uid(1), uid(2), uid(3)}), "no member is restarted")
		})

		It("converges a delivered-only move with no member restart (A6: nothing to roll)", func() {
			// A delivered rung is not a property of the binary (#44): the
			// members already run spec.image, so a spec edit that changes
			// only deliveredVersion classifies in place — and the in-place
			// engine finds every member at target, replaces nothing and
			// only gates. appliedVersion converges; no pod restarts. The
			// edit lands in the spec the API server holds (the gate
			// persists conditions mid-pass, which re-reads the live
			// object), the way a real spec write does.
			for i := 1; i <= 3; i++ {
				newPlane(i, nil, liveMember(i, newImage, true))
			}
			q.Spec.DeliveredVersion = minorDelivered // the delivered-only edit: 5.0.0 -> 5.1.0
			persistApplied(newImage, oldDelivered)

			st, res, err := runUpdate(healthyProbe(3))
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{}))

			Expect(st.AppliedImage).To(Equal(newImage))
			Expect(st.AppliedVersion).To(Equal(minorDelivered), "the delivered rung converges")
			Expect(uidsOf()).To(Equal([]types.UID{uid(1), uid(2), uid(3)}), "no member is replaced")
			for i := 1; i <= 3; i++ {
				Expect(remote["eqo-"+plane(i)].(*planeClient).actions).To(Equal([]string{actRefresh}),
					"plane %d sees no latch, delete or create — nothing to roll; the member at target only has its unsettled bootstrap list refreshed before its gate", i)
			}
			cond := meta.FindStatusCondition(liveQuorum().Status.Conditions, conditionUpdating)
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal("Completed"))
		})
	})

	// The roll gate (#44, ADR-0042 M4): no rollInPlace and no rollReplace
	// runs while ImageVerified is not True.
	Context("roll gate (#44)", func() {
		BeforeEach(hubSecrets)

		// The canary is read a pass after it is created, and a pass is
		// envtest round trips long: the shrunk health-gate budget would
		// time a fresh canary out. The health gates the rolls run poll at
		// the shrunk interval and pass on their first observation.
		BeforeEach(func() {
			r.updateGateTimeout = 30 * time.Second
		})

		imageVerified := func() *metav1.Condition {
			return meta.FindStatusCondition(liveQuorum().Status.Conditions, conditionImageVerified)
		}
		canaries := func(i int) []corev1.Pod {
			var pods corev1.PodList
			Expect(remote["eqo-"+plane(i)].List(ctx, &pods, client.InNamespace(planeNS(fixtureNamespace, updQuorum)),
				client.MatchingLabels{canaryLabel: canaryEtcdVersion})).To(Succeed())
			return pods.Items
		}
		// unmeasure drops the persisted measurement so a spec starts at
		// the canary, the way a spec.image change does.
		unmeasure := func() {
			q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{}
			Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
		}

		It("requeues without rolling while the canary measures the spec image", func() {
			for i := 1; i <= 3; i++ {
				newPlane(i, settleOnImage(newImage), liveMember(i, oldImage, true))
			}
			persistApplied(oldImage, oldDelivered)
			unmeasure()

			st, res, err := runUpdate(healthyProbe(3))
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}), "the pass polls the canaries without blocking")
			Expect(st.AppliedImage).To(BeEmpty(), "no roll ran")

			By("the members are untouched and a canary pod runs on every plane")
			for i := 1; i <= 3; i++ {
				Expect(memberAt(i).UID).To(Equal(uid(i)))
				Expect(memberAt(i).Spec.Image).To(Equal(oldImage))
				Expect(canaries(i)).To(HaveLen(1), "plane %d runs one canary pod", i)
			}

			cond := imageVerified()
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionUnknown))
			Expect(cond.Reason).To(Equal(reasonMeasuring))
		})

		It("rolls in place once the canary measures at or above the floor", func() {
			for i := 1; i <= 3; i++ {
				pc := newPlane(i, settleOnImage(newImage), liveMember(i, oldImage, true))
				pc.canaryVersion = fixtureVersion
			}
			persistApplied(oldImage, oldDelivered)
			unmeasure()

			By("the first pass starts the canaries and requeues")
			_, res, err := runUpdate(healthyProbe(3))
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))

			By("the second pass reads the measurement and starts the roll: one member")
			st, res, err := runUpdate(healthyProbe(3))
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
			Expect(st.AppliedImage).To(BeEmpty(), "one member rolled so far")
			Expect(memberAt(1).Spec.Image).To(Equal(newImage))
			Expect(memberAt(2).Spec.Image).To(Equal(oldImage))
			// The persistence trap (#44, §6.4): the measurement was
			// persisted directly on the live object mid-pass, and the
			// status under construction was built before it — the mirror
			// must carry it, or the caller's wholesale assignment drops
			// it.
			Expect(st.MeasuredImage).To(Equal(etcdclusterv1alpha1.MeasuredImage{
				Image: newImage, EtcdVersion: fixtureVersion}),
				"the built status mirrors the measurement persisted mid-pass")
			// The same trap for the verdict: ImageVerified is persisted
			// directly mid-pass too, and without its mirror the caller's
			// wholesale assignment reverts it to the pre-measurement
			// Unknown/Measuring for good (found by the #44 kind tier).
			built := meta.FindStatusCondition(st.Conditions, conditionImageVerified)
			Expect(built).NotTo(BeNil(), "the built status mirrors the verdict persisted mid-pass")
			Expect(built.Status).To(Equal(metav1.ConditionTrue))
			Expect(built.Reason).To(Equal(reasonVerified))
			for i := 1; i <= 3; i++ {
				Expect(canaries(i)).To(BeEmpty(), "the measured canary pods are deleted")
			}

			By("later passes finish the roll")
			for pass := 0; pass < 6 && res.RequeueAfter > 0; pass++ {
				st, res, err = runUpdate(healthyProbe(3))
				Expect(err).NotTo(HaveOccurred())
			}
			Expect(res).To(Equal(ctrl.Result{}))
			Expect(st.AppliedImage).To(Equal(newImage))
			for i := 1; i <= 3; i++ {
				Expect(memberAt(i).Spec.Image).To(Equal(newImage))
			}

			live := liveQuorum()
			Expect(live.Status.MeasuredImage).To(Equal(etcdclusterv1alpha1.MeasuredImage{
				Image: newImage, EtcdVersion: fixtureVersion}))
			cond := imageVerified()
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionTrue))
			Expect(cond.Reason).To(Equal(reasonVerified))
		})

		It("refuses the roll when the measured image is below the observed floor", func() {
			// The respin's image measures below every member's stamp: the
			// L2 shape — admitted at the webhook, refused before any
			// restart (#44, §5).
			for i := 1; i <= 3; i++ {
				pc := newPlane(i, settleOnImage(newImage), liveMember(i, oldImage, true))
				pc.canaryVersion = updEtcdDrift // 3.5.26 under a 3.6.16 floor
			}
			persistApplied(oldImage, oldDelivered)
			unmeasure()

			By("the first pass starts the canaries and requeues")
			_, res, err := runUpdate(healthyProbe(3))
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))

			By("the second pass reads a version below the floor and refuses the roll")
			_, _, err = runUpdate(healthyProbe(3))
			Expect(err).To(HaveOccurred(), "a refused gate returns the error: controller-runtime requeues with backoff")
			Expect(err.Error()).To(ContainSubstring("not verified"))

			live := liveQuorum()
			cond := meta.FindStatusCondition(live.Status.Conditions, conditionImageVerified)
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal(reasonBelowObservedVersion))
			Expect(live.Status.MeasuredImage).To(Equal(etcdclusterv1alpha1.MeasuredImage{
				Image: newImage, EtcdVersion: updEtcdDrift}),
				"the bad measurement is recorded: it is the truth about the image")
			Expect(live.Status.AppliedImage).To(Equal(oldImage), "the applied state holds")

			By("no member is restarted and no canary pod is left")
			for i := 1; i <= 3; i++ {
				Expect(memberAt(i).UID).To(Equal(uid(i)))
				Expect(memberAt(i).Spec.Image).To(Equal(oldImage))
				Expect(canaries(i)).To(BeEmpty())
			}
		})

		It("holds an in-flight replacement when the gate refuses, never aborts it", func() {
			for i := 1; i <= 3; i++ {
				pc := newPlane(i, nil, liveMember(i, oldImage, true))
				pc.canaryVersion = updEtcdDrift
			}
			persistApplied(oldImage, oldDelivered)
			unmeasure()
			r.ensureSuccessorPKI = func(context.Context, *etcdclusterv1alpha1.EtcdCluster,
				[]memberPlacement, memberPlacement) (bool, error) {
				return true, nil
			}

			By("an in-flight successor exists on the first member's plane")
			successor := liveMember(1, newImage, true)
			successor.Name = member(1) + memberSuffixA
			successor.Spec.MemberName = successor.Name
			successor.UID = uidSuccessor
			successor.Annotations = map[string]string{successorOfAnnotation: member(1)}
			successor.Spec.DataDir = memberv1alpha1.DefaultDataDir(updQuorum, successor.Name)
			Expect(remote["eqo-"+plane(1)].(*planeClient).Client.Create(ctx, successor)).To(Succeed())

			By("the first pass measures, the second refuses: the successor is held, not aborted")
			_, res, err := runUpdate(healthyProbe(3))
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(ctrl.Result{RequeueAfter: requeuePKI}))
			_, _, err = runUpdate(healthyProbe(3))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("not verified"))

			var shell memberv1alpha1.Member
			Expect(remote["eqo-"+plane(1)].Get(ctx, client.ObjectKey{
				Namespace: planeNS(fixtureNamespace, updQuorum), Name: member(1) + memberSuffixA}, &shell)).To(Succeed())
			Expect(shell.Annotations[successorOfAnnotation]).To(Equal(member(1)),
				"the replacement record is held, never aborted by a gate refusal")
			Expect(memberAt(1).UID).To(Equal(uid(1)), "the predecessor is untouched")
			Expect(liveQuorum().Status.AppliedImage).To(Equal(oldImage))
		})
	})
})

// The bootstrap-list refresh against a Member whose status moves under it
// (#44, AWS act A4): the member operator writes the successor's status on
// every transition of its churning pod, so the resourceVersion read with
// the Member is stale by the time the refresh writes. A refresh that loses
// that race strands the successor — its pod waits on the bootstrap flags,
// never turns ready, and the passes that would retry stop at
// MembersStarting before the update phase — so the write must not depend
// on the resourceVersion it read.
var _ = Describe("bootstrap list refresh under member status churn (#44)", func() {
	const quorum, member = "refresh", "refresh-dp2-b"

	It("lands the live membership although the member operator wrote status after the read", func() {
		s := runtime.NewScheme()
		Expect(memberv1alpha1.AddToScheme(s)).To(Succeed())
		successor := &memberv1alpha1.Member{
			ObjectMeta: metav1.ObjectMeta{Name: member, Namespace: planeNS(fixtureNamespace, quorum)},
			Spec: memberv1alpha1.MemberSpec{
				QuorumName: quorum, MemberName: member, Image: fixtureImage,
				Advertisement:       memberv1alpha1.MemberAdvertisement{Address: "10.0.0.2", NodeName: "node-2"},
				InitialClusterState: clusterStateExisting,
			},
			Status: memberv1alpha1.MemberStatus{PeerNodePort: 31885},
		}
		base := fake.NewClientBuilder().WithScheme(s).WithObjects(successor).
			WithStatusSubresource(&memberv1alpha1.Member{}).Build()
		// The member operator's status write lands right after the refresh
		// reads the Member, the race the AWS fleet's cross-cluster round
		// trips widen.
		churned := false
		remote := interceptor.NewClient(base, interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object,
				opts ...client.GetOption) error {
				if err := cl.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				if qm, ok := obj.(*memberv1alpha1.Member); ok && !churned {
					churned = true
					var live memberv1alpha1.Member
					Expect(cl.Get(ctx, key, &live)).To(Succeed())
					live.Status.PodIP = "10.128.0.9"
					Expect(cl.Status().Update(ctx, &live)).To(Succeed())
					Expect(live.ResourceVersion).NotTo(Equal(qm.ResourceVersion), "precondition: the read is stale")
				}
				return nil
			},
		})

		probe := &fakeCluster{members: []*etcdserverpb.Member{
			voter(1, "refresh-dp1-b", "https://10.0.0.1:31001"),
			voter(2, member, "https://10.0.0.2:30001"),
			voter(3, "refresh-dp3-b", "https://10.0.0.3:31003"),
		}}
		r := &EtcdClusterReconciler{Recorder: record.NewFakeRecorder(10), ClusterID: managementClusterID()}
		q := &etcdclusterv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{Name: quorum, Namespace: fixtureNamespace}}

		Expect(r.refreshBootstrapList(ctx, q, probe, remote, memberPlacement{Member: member, DataPlane: "dp2"})).
			To(Succeed())

		var live memberv1alpha1.Member
		Expect(base.Get(ctx, client.ObjectKey{Namespace: planeNS(fixtureNamespace, quorum), Name: member}, &live)).To(Succeed())
		Expect(live.Spec.InitialCluster).To(Equal([]memberv1alpha1.MemberPeer{
			{Name: "refresh-dp1-b", PeerURL: "https://10.0.0.1:31001"},
			{Name: member, PeerURL: "https://10.0.0.2:31885"},
			{Name: "refresh-dp3-b", PeerURL: "https://10.0.0.3:31003"},
		}), "the live voters, the member's own entry from its advertisement and Service port")
		Expect(live.Spec.InitialClusterState).To(Equal(clusterStateExisting))
		Expect(live.Status.PodIP).To(Equal("10.128.0.9"), "the member operator's status write survives")
		Expect(live.Spec.Advertisement.Address).To(Equal("10.0.0.2"), "the rest of the saved spec is untouched")
	})
})
