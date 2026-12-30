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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awssts"
	"github.com/openshift/etcd-multicluster-control-operator/internal/tuning"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-member-operator/pkg/effectiveconfig"
	"github.com/openshift/etcd-multicluster-member-operator/pkg/etcdbinary"
)

// canaryArchAMD64 is the platform the fake planes' version output reports,
// in the "<goos>/<goarch>" form archOfVersionOutput returns: the runtime
// architecture a probe's own binary printed (#15 RC).
const canaryArchAMD64 = "linux/amd64"

// releaseCaptureDir holds the verbatim `etcd --version` captures of seven
// released operand images on amd64 and arm64; testdata/etcd-version/
// PROVENANCE.md records where they come from. The module's own copy, so the
// specs run from a standalone checkout.
const releaseCaptureDir = "testdata/etcd-version"

// defaultCapture is the capture every fake plane prints unless a spec picks
// another: the 5.0.6 operand on amd64, etcd 3.6.16 (fixtureVersion).
const defaultCapture = "5.0.6.amd64.version"

// releaseCapture reads one capture verbatim.
func releaseCapture(name string) string {
	out, err := os.ReadFile(filepath.Join(releaseCaptureDir, name))
	if err != nil {
		panic(fmt.Sprintf("reading the release capture %s: %v", name, err))
	}
	return string(out)
}

// replaceCaptureLine swaps the one line of a capture that starts with
// prefix for prefix+value; every other line stays byte for byte.
func replaceCaptureLine(out, prefix, value string) string {
	lines := strings.Split(out, "\n")
	for i, line := range lines {
		if strings.HasPrefix(line, prefix) {
			lines[i] = prefix + value
		}
	}
	return strings.Join(lines, "\n")
}

// versionOutput renders the `etcd --version` output of one etcd version as
// the real binary prints it: the default release capture with only its
// version line swapped. versionOutput(fixtureVersion) IS the capture, byte
// for byte (TestFixtureOutputIsTheReleaseCapture), including its real
// `Go OS/Arch: ` line.
func versionOutput(v string) string {
	return replaceCaptureLine(releaseCapture(defaultCapture), "etcd Version: ", v)
}

// TestCanaryObservation exercises the reason mapping of one canary pod
// (#44, ADR-0042 §6.4): what the pod shows decides the ImageVerified=False
// reason, and the deadline is the CONTROLLER's — activeDeadlineSeconds
// never fires for an unschedulable pod, which has no start time.
func TestCanaryObservation(t *testing.T) {
	const timeout = 180 * time.Second
	now := time.Now()
	pendingPod := func() *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.Time{Time: now}},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: canaryContainer}}},
		}
	}
	terminated := func(exit int32, message string) *corev1.Pod {
		pod := pendingPod()
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: canaryContainer,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ExitCode: exit, Message: message,
			}},
		}}
		return pod
	}

	tests := []struct {
		name       string
		pod        *corev1.Pod
		wantState  canaryOutcome
		wantReason string
	}{
		{
			name:      "a pod with no result yet is pending",
			pod:       pendingPod(),
			wantState: canaryPending,
		},
		{
			name: "unschedulable",
			pod: func() *corev1.Pod {
				pod := pendingPod()
				pod.Status.Conditions = []corev1.PodCondition{{
					Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: "Unschedulable",
				}}
				return pod
			}(),
			wantState:  canaryFailed,
			wantReason: reasonUnschedulable,
		},
		{
			name: "ErrImagePull",
			pod: func() *corev1.Pod {
				pod := pendingPod()
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  canaryContainer,
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ErrImagePull"}},
				}}
				return pod
			}(),
			wantState:  canaryFailed,
			wantReason: reasonImagePullFailed,
		},
		{
			name: "ImagePullBackOff",
			pod: func() *corev1.Pod {
				pod := pendingPod()
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  canaryContainer,
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}},
				}}
				return pod
			}(),
			wantState:  canaryFailed,
			wantReason: reasonImagePullFailed,
		},
		{
			name: "the kubelet's active deadline fired",
			pod: func() *corev1.Pod {
				pod := pendingPod()
				pod.Status.Phase = corev1.PodFailed
				pod.Status.Reason = "DeadlineExceeded"
				return pod
			}(),
			wantState:  canaryFailed,
			wantReason: reasonCanaryTimedOut,
		},
		{
			name: "past the controller-enforced deadline (an unschedulable pod never starts, so only the controller can time it out)",
			pod: func() *corev1.Pod {
				pod := pendingPod()
				pod.CreationTimestamp = metav1.Time{Time: now.Add(-2 * timeout)}
				return pod
			}(),
			wantState:  canaryFailed,
			wantReason: reasonCanaryTimedOut,
		},
		{
			name: "a failed pod that did not exceed its deadline",
			pod: func() *corev1.Pod {
				pod := pendingPod()
				pod.Status.Phase = corev1.PodFailed
				return pod
			}(),
			wantState:  canaryFailed,
			wantReason: reasonCanaryFailed,
		},
		{
			name:       "a non-zero exit",
			pod:        terminated(1, versionOutput(fixtureVersion)),
			wantState:  canaryFailed,
			wantReason: reasonCanaryFailed,
		},
		{
			name:       "output that does not parse",
			pod:        terminated(0, "garbage"),
			wantState:  canaryFailed,
			wantReason: reasonOutputUnparseable,
		},
		{
			name:       "a successful measurement",
			pod:        terminated(0, versionOutput(fixtureVersion)),
			wantState:  canaryMeasured,
			wantReason: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := canaryObservation(tt.pod, now, timeout)
			if m.outcome != tt.wantState {
				t.Errorf("canaryObservation() outcome = %v, want %v", m.outcome, tt.wantState)
			}
			if m.reason != tt.wantReason {
				t.Errorf("canaryObservation() reason = %q, want %q", m.reason, tt.wantReason)
			}
			if tt.wantState == canaryMeasured && m.version != fixtureVersion {
				t.Errorf("canaryObservation() version = %q, want %q", m.version, fixtureVersion)
			}
		})
	}
}

// TestTuningCanaryObservation exercises the tuning-flag canary's reading
// of one probe pod (#15 RC): only the NAMED etcd container's termination
// decides — an injected container that exits first decides nothing — a
// pruned status stays pending, a refused flag names the rejection, and a
// successful probe reports the OS/arch its own binary printed.
func TestTuningCanaryObservation(t *testing.T) {
	const timeout = 180 * time.Second
	now := time.Now()
	basePod := func() *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.Time{Time: now}},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: canaryContainer}}},
		}
	}
	// injectedTerminated appends a foreign container's status BEFORE the
	// named one, the order a pod status lists containers in when an
	// injected sidecar settles first.
	injectedTerminated := func(pod *corev1.Pod, exit int32, message string) *corev1.Pod {
		pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses,
			corev1.ContainerStatus{
				Name: "injected-sidecar",
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode: exit, Message: message,
				}},
			})
		return pod
	}
	namedTerminated := func(pod *corev1.Pod, exit int32, message string) *corev1.Pod {
		pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses,
			corev1.ContainerStatus{
				Name: canaryContainer,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode: exit, Message: message,
				}},
			})
		return pod
	}

	tests := []struct {
		name       string
		pod        *corev1.Pod
		wantState  canaryOutcome
		wantReason string
		wantArch   string
	}{
		{
			name:      "a pod with no result yet is pending",
			pod:       basePod(),
			wantState: canaryPending,
		},
		{
			name: "an injected container that crashed first decides nothing",
			pod: injectedTerminated(basePod(), 3,
				"sidecar boom"),
			wantState: canaryPending,
		},
		{
			name: "an injected container that succeeded first decides nothing",
			pod: injectedTerminated(basePod(), 0,
				versionOutput(fixtureVersion)),
			wantState: canaryPending,
		},
		{
			name: "a pruned status, one no container was reported in, stays pending",
			pod: func() *corev1.Pod {
				pod := basePod()
				pod.Status.Phase = corev1.PodRunning
				return pod
			}(),
			wantState: canaryPending,
		},
		{
			name: "the named container's refusal names the rejected flag",
			pod: namedTerminated(basePod(), 1,
				"flag provided but not defined: -bogus-tuning-flag"),
			wantState:  canaryFailed,
			wantReason: reasonTuningUnsupported,
		},
		{
			name: "the named container's success decides, not the injected one's exit code",
			pod: namedTerminated(injectedTerminated(basePod(), 3, "sidecar boom"), 0,
				versionOutput(fixtureVersion)),
			wantState: canaryMeasured,
			wantArch:  canaryArchAMD64,
		},
		{
			name: "an output without the OS/Arch line reports no arch, never a guess",
			pod: namedTerminated(basePod(), 0,
				fmt.Sprintf("etcd Version: %s\nGit SHA: c0ffee\n", fixtureVersion)),
			wantState: canaryMeasured,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := tuningCanaryObservation(tt.pod, now, timeout)
			if m.outcome != tt.wantState {
				t.Errorf("tuningCanaryObservation() outcome = %v, want %v", m.outcome, tt.wantState)
			}
			if m.reason != tt.wantReason {
				t.Errorf("tuningCanaryObservation() reason = %q, want %q", m.reason, tt.wantReason)
			}
			if tt.wantState == canaryMeasured && m.arch != tt.wantArch {
				t.Errorf("tuningCanaryObservation() arch = %q, want %q", m.arch, tt.wantArch)
			}
			if tt.wantState == canaryFailed && !strings.Contains(m.detail, "bogus-tuning-flag") {
				t.Errorf("tuningCanaryObservation() detail = %q, want the rejected flag named", m.detail)
			}
		})
	}
}

// releaseCaptureVersions maps each release capture's stem to the etcd
// version its binary reports (testdata/etcd-version/PROVENANCE.md).
var releaseCaptureVersions = map[string]string{
	"4.20.46": "3.5.26",
	"4.20.49": "3.5.26",
	"4.22.22": "3.6.13",
	"4.22.25": fixtureVersion,
	"4.22.27": fixtureVersion,
	"5.0.4":   fixtureVersion,
	"5.0.6":   fixtureVersion,
}

// TestFixtureOutputIsTheReleaseCapture pins the specs' synthetic output to
// the real binary's (#15 B1): the default fixture IS the 5.0.6 amd64
// capture, and the arch-swapped fixture IS the arm64 capture, so no spec
// can pass on an invented format again.
func TestFixtureOutputIsTheReleaseCapture(t *testing.T) {
	if got, want := versionOutput(fixtureVersion), releaseCapture(defaultCapture); got != want {
		t.Fatalf("versionOutput(%s) is not the release capture:\n got %q\nwant %q", fixtureVersion, got, want)
	}
	if got, want := versionOutputArch("linux/arm64"), releaseCapture("5.0.6.arm64.version"); got != want {
		t.Fatalf("versionOutputArch(linux/arm64) is not the arm64 release capture:\n got %q\nwant %q", got, want)
	}
}

// TestReleaseCapturesThroughBothProbes feeds each of the 14 saved release
// outputs (7 releases × amd64/arm64), unmodified, as the named container's
// termination message of BOTH probe kinds — the etcd-version canary
// (canaryObservation) and the tuning-flag probe (tuningCanaryObservation) —
// and requires each to report the version and the exact platform, which
// advertiseArch then qualifies as the one GOARCH a pin may carry (#15 B1).
// The parser alone returning a value is not the claim: the claim is that
// the observers the gates call receive it from the pod.
func TestReleaseCapturesThroughBothProbes(t *testing.T) {
	const timeout = 180 * time.Second
	now := time.Now()
	settled := func(message string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "probe", CreationTimestamp: metav1.Time{Time: now}},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: canaryContainer}}},
			Status: corev1.PodStatus{
				Phase: corev1.PodSucceeded,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: canaryContainer,
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
						ExitCode: 0, Message: message,
					}},
				}},
			},
		}
	}
	seen := 0
	for release, wantVersion := range releaseCaptureVersions {
		for _, arch := range []string{memberv1alpha1.ArchAMD64, memberv1alpha1.ArchARM64} {
			name := release + "." + arch + ".version"
			t.Run(name, func(t *testing.T) {
				out := releaseCapture(name)
				v := canaryObservation(settled(out), now, timeout)
				if v.outcome != canaryMeasured || v.version != wantVersion || v.arch != "linux/"+arch {
					t.Fatalf("version canary = {%v %q %q}, want {measured %q linux/%s}", v.outcome, v.version, v.arch, wantVersion, arch)
				}
				f := tuningCanaryObservation(settled(out), now, timeout)
				if f.outcome != canaryMeasured || f.arch != "linux/"+arch {
					t.Fatalf("tuning-flag probe = {%v %q}, want {measured linux/%s}", f.outcome, f.arch, arch)
				}
				for _, reported := range []string{v.arch, f.arch} {
					if got, ok := advertiseArch(reported); !ok || got != arch {
						t.Fatalf("advertiseArch(%q) = (%q, %v), want (%q, true)", reported, got, ok, arch)
					}
				}
			})
			seen++
		}
	}
	if seen != 14 {
		t.Fatalf("exercised %d captures, want all 14", seen)
	}
}

// TestProbePlatformFailsClosed pins the probe observers' refusal shapes
// (#15 B1): a capture whose platform line is absent, in the invented
// pre-fix format, malformed or conflicting reports NO architecture through
// both observers, and an unqualified one is reported verbatim and refused
// by advertiseArch — none of them ever qualifies silently.
func TestProbePlatformFailsClosed(t *testing.T) {
	const timeout = 180 * time.Second
	now := time.Now()
	capture := releaseCapture(defaultCapture)
	settled := func(message string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "probe", CreationTimestamp: metav1.Time{Time: now}},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: canaryContainer}}},
			Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
				Name: canaryContainer,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode: 0, Message: message,
				}},
			}}},
		}
	}
	for _, tc := range []struct {
		name     string
		out      string
		wantArch string
	}{
		{"no platform line", capture[:strings.Index(capture, "Go OS/Arch: ")], ""},
		{"the invented pre-fix format", strings.Replace(capture, "Go OS/Arch: ", "OS/Arch: ", 1), ""},
		{"malformed", replaceCaptureLine(capture, "Go OS/Arch: ", "linux"), ""},
		{"conflicting reports", capture + "Go OS/Arch: linux/arm64\n", ""},
		{"unqualified architecture", replaceCaptureLine(capture, "Go OS/Arch: ", testUnqualifiedPlatform), testUnqualifiedPlatform},
		{"unqualified OS", replaceCaptureLine(capture, "Go OS/Arch: ", "windows/amd64"), "windows/amd64"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := canaryObservation(settled(tc.out), now, timeout)
			f := tuningCanaryObservation(settled(tc.out), now, timeout)
			if v.outcome != canaryMeasured || f.outcome != canaryMeasured {
				t.Fatalf("outcomes = %v/%v, want measured: the version itself still parses", v.outcome, f.outcome)
			}
			if v.arch != tc.wantArch || f.arch != tc.wantArch {
				t.Fatalf("arch = %q/%q, want %q", v.arch, f.arch, tc.wantArch)
			}
			if _, ok := advertiseArch(v.arch); ok {
				t.Fatalf("advertiseArch(%q) qualified: an absent, malformed, conflicting or unqualified report must never qualify", v.arch)
			}
		})
	}
}

// TestCanaryObservationMixedContainers pins the etcd-version canary's
// named-container reading (#15 RC): an injected container that exits first
// — crashed or not — never decides the measurement.
func TestCanaryObservationMixedContainers(t *testing.T) {
	const timeout = 180 * time.Second
	now := time.Now()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.Time{Time: now}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: canaryContainer}}},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{
				{
					Name: "injected-sidecar",
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
						ExitCode: 1, Message: "sidecar boom",
					}},
				},
			},
		},
	}
	if m := canaryObservation(pod, now, timeout); m.outcome != canaryPending {
		t.Errorf("canaryObservation() outcome = %v, want pending: an injected container's exit decides nothing", m.outcome)
	}
	pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{
		Name: canaryContainer,
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 0, Message: versionOutput(fixtureVersion),
		}},
	})
	if m := canaryObservation(pod, now, timeout); m.outcome != canaryMeasured || m.version != fixtureVersion {
		t.Errorf("canaryObservation() = %v/%q, want measured %s: only the named container decides",
			m.outcome, m.version, fixtureVersion)
	}
}

// TestCanaryPodShape pins the canary pod's spec (#44, ADR-0042 §6.4): the
// member pod's stamp init container's shape — the operand image, the
// shared version command, no security context (the member pod sets
// none), 10m/32Mi — plus the canary's own constraints: Never restart, an
// active deadline, no service account token, and a preferred affinity
// for the nodes running this quorum's members.
func TestCanaryPodShape(t *testing.T) {
	const image = "quay.io/openshift/origin-etcd@sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	q := &etcdclusterv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "shape", Namespace: metav1.NamespaceDefault},
		Spec:       etcdclusterv1alpha1.EtcdClusterSpec{Image: image},
	}

	name := canaryPodName(image)
	if len(name) != len("etcd-version-")+10 {
		t.Fatalf("canaryPodName() = %q, want etcd-version- plus ten hex characters", name)
	}
	if name != canaryPodName(image) {
		t.Error("canaryPodName() is not deterministic")
	}
	if name == canaryPodName("quay.io/openshift/origin-etcd@sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee") {
		t.Error("canaryPodName() collides across images")
	}

	pod := canaryPod(q, fixtureNamespace, image, name)
	if pod.Namespace != fixtureNamespace || pod.Name != name {
		t.Errorf("canary pod is %s/%s, want %s/%s", pod.Namespace, pod.Name, fixtureNamespace, name)
	}
	if got := pod.Labels[canaryLabel]; got != canaryEtcdVersion {
		t.Errorf("canary label = %q, want %q", got, canaryEtcdVersion)
	}
	if got := pod.Labels[quorumLabel]; got != q.Name {
		t.Errorf("quorum label = %q, want %q", got, q.Name)
	}
	if got := pod.Annotations[canaryImageAnnotation]; got != image {
		t.Errorf("image annotation = %q, want the measured reference", got)
	}
	if pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
		t.Errorf("restartPolicy = %q, want Never", pod.Spec.RestartPolicy)
	}
	if pod.Spec.ActiveDeadlineSeconds == nil || *pod.Spec.ActiveDeadlineSeconds != 180 {
		t.Errorf("activeDeadlineSeconds = %v, want 180", pod.Spec.ActiveDeadlineSeconds)
	}
	if pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken {
		t.Error("automountServiceAccountToken must be false")
	}
	if len(pod.Spec.Containers) != 1 {
		t.Fatalf("containers = %d, want 1", len(pod.Spec.Containers))
	}
	c := pod.Spec.Containers[0]
	if c.Image != image {
		t.Errorf("container image = %q, want the measured reference", c.Image)
	}
	if fmt.Sprint(c.Command) != fmt.Sprint(etcdbinary.VersionCommand) {
		t.Errorf("command = %v, want the shared version command", c.Command)
	}
	if c.Resources.Requests.Cpu().String() != "10m" || c.Resources.Requests.Memory().String() != "32Mi" {
		t.Errorf("requests = %s/%s, want 10m/32Mi", c.Resources.Requests.Cpu(), c.Resources.Requests.Memory())
	}
	if c.SecurityContext != nil || pod.Spec.SecurityContext != nil {
		t.Error("the canary sets no security context: the member pod sets none")
	}
	aff := pod.Spec.Affinity.PodAffinity.PreferredDuringSchedulingIgnoredDuringExecution
	if len(aff) != 1 || aff[0].PodAffinityTerm.LabelSelector.MatchLabels[quorumLabel] != q.Name ||
		aff[0].PodAffinityTerm.TopologyKey != "kubernetes.io/hostname" {
		t.Error("the canary must prefer the nodes running this quorum's members")
	}
}

// The etcd-version canary and the roll gate (#44, ADR-0042 §6.4 and §5):
// measureImage against fake planes, verifyImage's verdicts, the
// digest-keyed cache, the sweep, and the fail-closed paths.
var _ = Describe("etcd-version canary (#44)", func() {
	ctx := context.Background()

	const (
		canQuorum = "can"

		// canImageSpec is the quorum's spec.image; canImageMember is an
		// older digest a member still runs (the fallback's input);
		// canImageStale is a digest no measurement needs (the sweep's).
		canImageSpec   = "quay.io/openshift/origin-etcd@sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
		canImageMember = "quay.io/openshift/origin-etcd@sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
		canImageStale  = "quay.io/openshift/origin-etcd@sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	)

	plane := func(i int) string { return fmt.Sprintf("can-dp%d", i) }
	member := func(i int) string { return memberName(canQuorum, plane(i)) }

	var (
		r      *EtcdClusterReconciler
		events *record.FakeRecorder
		remote map[string]client.Client
		q      *etcdclusterv1alpha1.EtcdCluster
	)

	// memberCR builds a settled member's Member CR: running image, ready,
	// with the given pod-start stamp ("" for a pod that predates it).
	memberCR := func(i int, image, stamp string) *memberv1alpha1.Member {
		m := &memberv1alpha1.Member{
			ObjectMeta: metav1.ObjectMeta{Namespace: planeNS(fixtureNamespace, canQuorum), Name: member(i)},
			Spec:       memberv1alpha1.MemberSpec{QuorumName: canQuorum, MemberName: member(i), Image: image},
			Status: memberv1alpha1.MemberStatus{Image: image, EtcdVersion: stamp,
				Conditions: []metav1.Condition{{
					Type: updPodRunning, Status: metav1.ConditionTrue, Reason: updRunning, LastTransitionTime: metav1.Now(),
				}}},
		}
		return m
	}

	// newPlane registers the Dataplane and a fake plane client carrying
	// the given objects (Members, pre-created canary pods).
	newPlane := func(i int, objs ...client.Object) *planeClient {
		dp := &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: plane(i)},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + plane(i), RoleARN: testRoleARN},
			},
		}
		Expect(k8sClient.Create(ctx, dp)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, dp) })
		builder := fake.NewClientBuilder().WithScheme(remoteScheme())
		if len(objs) > 0 {
			builder = builder.WithObjects(objs...)
		}
		pc := &planeClient{Client: builder.Build()}
		remote["eqo-"+plane(i)] = pc
		return pc
	}

	placementsOf := func() []memberPlacement {
		ps := make([]memberPlacement, 0, 3)
		for i := 1; i <= 3; i++ {
			ps = append(ps, memberPlacement{Quorum: canQuorum, Member: member(i), DataPlane: plane(i)})
		}
		return ps
	}

	// canaryPodInState pre-creates the canary pod of one image in a given
	// state, the way a plane's kubelet would have left it.
	canaryPodInState := func(image string, mutate func(*corev1.Pod)) *corev1.Pod {
		pod := canaryPod(q, planeNS(fixtureNamespace, canQuorum), image, canaryPodName(image))
		// The fake client stamps no creationTimestamp; the API server
		// always does, and the controller-enforced deadline reads it.
		pod.CreationTimestamp = metav1.Now()
		if mutate != nil {
			mutate(pod)
		}
		return pod
	}
	succeededCanary := func(v string) func(*corev1.Pod) {
		return func(pod *corev1.Pod) {
			pod.Status = corev1.PodStatus{
				Phase: corev1.PodSucceeded,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: canaryContainer,
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
						ExitCode: 0, Message: versionOutput(v),
					}},
				}},
			}
		}
	}

	// measured presets the quorum's persisted measurement, the state a
	// completed canary leaves behind.
	measured := func(image, etcdVersion string) {
		q.Status.MeasuredImage = etcdclusterv1alpha1.MeasuredImage{Image: image, EtcdVersion: etcdVersion}
		Expect(k8sClient.Status().Update(ctx, q)).To(Succeed())
	}

	imageVerifiedCondition := func() *metav1.Condition {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
		return meta.FindStatusCondition(live.Status.Conditions, conditionImageVerified)
	}
	liveMeasuredImage := func() etcdclusterv1alpha1.MeasuredImage {
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
		return live.Status.MeasuredImage
	}
	canaries := func(i int) []corev1.Pod {
		var pods corev1.PodList
		Expect(remote["eqo-"+plane(i)].List(ctx, &pods, client.InNamespace(planeNS(fixtureNamespace, canQuorum)),
			client.MatchingLabels{canaryLabel: canaryEtcdVersion})).To(Succeed())
		return pods.Items
	}

	BeforeEach(func() {
		remote = map[string]client.Client{}
		cache := newDataplaneCache(testAWSRegion, "")
		cache.buildSTS = func(_ context.Context, cfg awssts.Config) (client.Client, string, error) {
			c, ok := remote[cfg.ClusterName]
			if !ok {
				return nil, "", errors.New("no such plane " + cfg.ClusterName)
			}
			return c, "https://" + cfg.ClusterName, nil
		}
		events = record.NewFakeRecorder(50)
		r = &EtcdClusterReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache, Recorder: events,
			measurements: newMeasurementCache(),
		}
		q = &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: canQuorum, Namespace: metav1.NamespaceDefault, UID: "can-uid"},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members: 3, Image: canImageSpec, DeliveredVersion: fixtureDeliveredVersion,
				Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: "vip.can.local"},
			},
		}
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
	})

	Context("measurement", func() {
		It("starts a canary on every plane and reports Measuring", func() {
			for i := 1; i <= 3; i++ {
				newPlane(i, memberCR(i, canImageSpec, fixtureVersion))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageMeasuring))

			cond := imageVerifiedCondition()
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionUnknown))
			Expect(cond.Reason).To(Equal(reasonMeasuring))
			for i := 1; i <= 3; i++ {
				pods := canaries(i)
				Expect(pods).To(HaveLen(1), "plane %d runs one canary", i)
				Expect(pods[0].Name).To(Equal(canaryPodName(canImageSpec)))
				Expect(pods[0].Annotations[canaryImageAnnotation]).To(Equal(canImageSpec))
			}
		})

		It("records the measurement, deletes the pods, and verifies at or above the floor", func() {
			for i := 1; i <= 3; i++ {
				newPlane(i, memberCR(i, canImageSpec, fixtureVersion), canaryPodInState(canImageSpec, succeededCanary(fixtureVersion)))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageVerified))

			Expect(liveMeasuredImage()).To(Equal(etcdclusterv1alpha1.MeasuredImage{
				Image: canImageSpec, EtcdVersion: fixtureVersion}))
			v, ok := r.measurements.lookup(canImageSpec)
			Expect(ok).To(BeTrue(), "the digest-keyed cache records the measurement")
			Expect(v).To(Equal(fixtureVersion))
			for i := 1; i <= 3; i++ {
				Expect(canaries(i)).To(BeEmpty(), "the measured canary pods are deleted")
			}
			cond := imageVerifiedCondition()
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionTrue))
			Expect(cond.Reason).To(Equal(reasonVerified))
		})

		It("deletes the failed canary so the retry starts fresh", func() {
			unschedulable := func(pod *corev1.Pod) {
				pod.Status.Conditions = []corev1.PodCondition{{
					Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: "Unschedulable",
				}}
			}
			for i := 1; i <= 3; i++ {
				newPlane(i, memberCR(i, canImageSpec, fixtureVersion), canaryPodInState(canImageSpec, unschedulable))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageRefused))

			cond := imageVerifiedCondition()
			Expect(cond).NotTo(BeNil())
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal(reasonUnschedulable))
			Expect(canaries(1)).To(BeEmpty(), "the failed canary pod is deleted")
		})

		It("times a canary out on the controller-enforced deadline", func() {
			// An unschedulable-then-forgotten pod never starts, so its
			// activeDeadlineSeconds never fires: creationTimestamp plus
			// updateGateTimeout is the budget the controller enforces.
			stale := func(pod *corev1.Pod) {
				pod.CreationTimestamp = metav1.Time{Time: time.Now().Add(-2 * updateGateTimeout)}
			}
			for i := 1; i <= 3; i++ {
				newPlane(i, memberCR(i, canImageSpec, fixtureVersion), canaryPodInState(canImageSpec, stale))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageRefused))
			Expect(imageVerifiedCondition().Reason).To(Equal(reasonCanaryTimedOut))
			Expect(canaries(1)).To(BeEmpty(), "the timed-out canary pod is deleted")
		})

		It("fails closed when the planes disagree", func() {
			for i := 1; i <= 3; i++ {
				v := fixtureVersion
				if i == 2 {
					v = updEtcdDrift
				}
				newPlane(i, memberCR(i, canImageSpec, fixtureVersion), canaryPodInState(canImageSpec, succeededCanary(v)))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageRefused))
			cond := imageVerifiedCondition()
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal(reasonCanaryFailed))
			Expect(cond.Message).To(ContainSubstring("disagree across planes"))
			for i := 1; i <= 3; i++ {
				Expect(canaries(i)).To(BeEmpty(), "the disagreeing canary pods are deleted")
			}
		})
	})

	Context("the observed floor", func() {
		BeforeEach(func() {
			measured(canImageSpec, fixtureVersion)
		})

		It("is a cache hit once the measurement is made: no canary runs", func() {
			for i := 1; i <= 3; i++ {
				newPlane(i, memberCR(i, canImageSpec, fixtureVersion))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageVerified))
			for i := 1; i <= 3; i++ {
				Expect(canaries(i)).To(BeEmpty(), "a verified measurement is a cache hit: no canary")
			}
		})

		It("refuses a measured version below the floor, patch regressions included", func() {
			// The L2 shape (#44, §8.4): the members run the APPLIED digest
			// and stamp 3.6.16; the respinned spec image measures below
			// that. The 3.6.16 -> 3.5.26 line regression and the
			// 3.6.16 -> 3.6.5 patch regression are both refused: the
			// comparison is strict (#44, §5).
			for i := 1; i <= 3; i++ {
				newPlane(i, memberCR(i, canImageMember, fixtureVersion))
			}
			for _, regression := range []string{updEtcdDrift, updEtcdOld} {
				By(fmt.Sprintf("measuring %s against the %s floor", regression, fixtureVersion))
				for i := 1; i <= 3; i++ {
					Expect(remote["eqo-"+plane(i)].Create(ctx,
						canaryPodInState(canImageSpec, succeededCanary(regression)))).To(Succeed())
				}
				// The spec image moved under the old measurement: the gate
				// re-measures it.
				measured(canImageStale, fixtureVersion)

				verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
				Expect(err).NotTo(HaveOccurred())
				Expect(verdict).To(Equal(imageRefused), "a measured %s is below the %s floor", regression, fixtureVersion)
				cond := imageVerifiedCondition()
				Expect(cond.Status).To(Equal(metav1.ConditionFalse))
				Expect(cond.Reason).To(Equal(reasonBelowObservedVersion))
				Expect(liveMeasuredImage()).To(Equal(etcdclusterv1alpha1.MeasuredImage{
					Image: canImageSpec, EtcdVersion: regression}),
					"the bad measurement is recorded: it is the truth about the image")
			}
		})

		It("refuses on an unknown floor: a stamp that does not parse is never guessed", func() {
			for i := 1; i <= 3; i++ {
				stamp := fixtureVersion
				if i == 2 {
					stamp = etcdTruncated
				}
				newPlane(i, memberCR(i, canImageSpec, stamp))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageRefused))
			Expect(imageVerifiedCondition().Reason).To(Equal(reasonFloorUnknown))
		})
	})

	Context("the digest-measurement fallback (#44, ADR-0042 §6.7 part 3)", func() {
		It("answers an unstamped member's version from the digest cache", func() {
			r.measurements.record(canImageMember, fixtureVersion)

			Expect(r.memberVersion(memberCR(2, canImageMember, ""))).To(Equal(fixtureVersion),
				"the fallback reads the member's image digest from the cache")
			Expect(r.memberVersion(memberCR(1, canImageSpec, fixtureVersion))).To(Equal(fixtureVersion),
				"the stamp stays the primary source")
			Expect(r.memberVersion(memberCR(3, canImageStale, ""))).To(BeEmpty(),
				"an uncached digest reports unknown, never a guess")
		})

		It("serves the floor from the cache for a member whose pod predates the stamp", func() {
			measured(canImageSpec, fixtureVersion)
			r.measurements.record(canImageMember, fixtureVersion)
			for i := 1; i <= 3; i++ {
				image, stamp := canImageSpec, fixtureVersion
				if i == 2 {
					image, stamp = canImageMember, "" // predates the stamp: the cache answers
				}
				newPlane(i, memberCR(i, image, stamp))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageVerified), "the fallback-populated floor clears")
		})

		It("lazily measures an unstamped member's digest through the same canary path", func() {
			measured(canImageSpec, fixtureVersion)
			for i := 1; i <= 3; i++ {
				image, stamp := canImageSpec, fixtureVersion
				if i == 2 {
					image, stamp = canImageMember, "" // uncached: the floor needs it measured
				}
				newPlane(i, memberCR(i, image, stamp))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageMeasuring), "the lazy measurement runs before the floor is compared")
			Expect(canaries(1)).To(HaveLen(1), "a canary for the member's digest runs")
			Expect(canaries(1)[0].Name).To(Equal(canaryPodName(canImageMember)))
			Expect(canaries(1)[0].Annotations[canaryImageAnnotation]).To(Equal(canImageMember))
			Expect(imageVerifiedCondition().Reason).To(Equal(reasonMeasuring))

			By("the measurement landing: the floor is served and the gate passes")
			for i := 1; i <= 3; i++ {
				var pod corev1.Pod
				Expect(remote["eqo-"+plane(i)].Get(ctx, client.ObjectKey{
					Namespace: planeNS(fixtureNamespace, canQuorum), Name: canaryPodName(canImageMember)}, &pod)).To(Succeed())
				succeededCanary(fixtureVersion)(&pod)
				Expect(remote["eqo-"+plane(i)].Status().Update(ctx, &pod)).To(Succeed())
			}
			verdict, err = r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageVerified))
			v, ok := r.measurements.lookup(canImageMember)
			Expect(ok).To(BeTrue(), "the lazy measurement is cached")
			Expect(v).To(Equal(fixtureVersion))
			for i := 1; i <= 3; i++ {
				Expect(canaries(i)).To(BeEmpty(), "the lazy canary pods are deleted once read")
			}
		})

		It("fails closed when a stamp disagrees with the measured version of the same digest", func() {
			measured(canImageSpec, fixtureVersion)
			// The member's stamp says 3.5.26 while its digest measured
			// 3.6.16: a tampered or mis-measured image, not a policy
			// question — report the stamp, refuse the roll, emit an event.
			r.measurements.record(canImageMember, fixtureVersion)
			for i := 1; i <= 3; i++ {
				image, stamp := canImageSpec, fixtureVersion
				if i == 2 {
					image, stamp = canImageMember, updEtcdDrift
				}
				newPlane(i, memberCR(i, image, stamp))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageRefused))
			cond := imageVerifiedCondition()
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal(reasonStampDisagreement))
			Expect(cond.Message).To(ContainSubstring("reporting the stamp"))
			Expect(events.Events).To(Receive(ContainSubstring(reasonStampDisagreement)))
		})
	})

	Context("cleanup", func() {
		It("sweeps canaries no measurement needs and keeps the needed ones", func() {
			measured(canImageSpec, fixtureVersion)
			for i := 1; i <= 3; i++ {
				image, stamp := canImageSpec, fixtureVersion
				if i == 2 {
					image, stamp = canImageMember, "" // its digest's canary is still needed
				}
				newPlane(i, memberCR(i, image, stamp),
					canaryPodInState(canImageStale, nil), // a previous spec's leftover
					canaryPodInState(canImageMember, nil))
			}

			verdict, err := r.verifyImage(ctx, q, placementsOf(), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageMeasuring), "the needed canary is still pending")

			for i := 1; i <= 3; i++ {
				pods := canaries(i)
				Expect(pods).To(HaveLen(1), "plane %d keeps exactly the needed canary", i)
				Expect(pods[0].Annotations[canaryImageAnnotation]).To(Equal(canImageMember))
			}
		})
	})
})

// The tuning-flag canary (#15 RC): the preflight that probes whether the
// image a roll would run accepts the resolved etcd flags. The verdict is
// bound to the desired image, the resolved args and the CURRENT placement —
// acceptance is cached per plane, never fleet-wide — it reads only its
// named container's termination, and a pod that is not the probe never
// contributes a verdict.
var _ = Describe("tuning-flag canary (#15 RC)", func() {
	ctx := context.Background()

	const (
		tunCanQuorum = "tunecan"
		tunCanImage  = "quay.io/openshift/origin-etcd@sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	)

	plane := func(i int) string { return fmt.Sprintf("tunecan-dp%d", i) }

	var (
		r      *EtcdClusterReconciler
		remote map[string]client.Client
		q      *etcdclusterv1alpha1.EtcdCluster
	)

	// targetOf resolves the tuned target the preflight probes the flags of.
	targetOf := func() *memberv1alpha1.MemberEffectiveConfig {
		target, err := tuning.Resolve(etcdclusterv1alpha1.TuningSpec{
			Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("500m")},
		})
		Expect(err).NotTo(HaveOccurred())
		return target
	}
	argsOf := func() []string { return effectiveconfig.Resolve(targetOf()).EtcdArgs() }

	BeforeEach(func() {
		remote = map[string]client.Client{}
		cache := newDataplaneCache(testAWSRegion, "")
		cache.buildSTS = func(_ context.Context, cfg awssts.Config) (client.Client, string, error) {
			c, ok := remote[cfg.ClusterName]
			if !ok {
				return nil, "", errors.New("no such plane " + cfg.ClusterName)
			}
			return c, "https://" + cfg.ClusterName, nil
		}
		events := record.NewFakeRecorder(50)
		r = &EtcdClusterReconciler{
			Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache, Recorder: events,
			measurements: newMeasurementCache(),
			flagChecks:   newFlagCache(),
		}
		q = &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: tunCanQuorum, Namespace: metav1.NamespaceDefault, UID: "tunecan-uid"},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members: 3, Image: tunCanImage, DeliveredVersion: fixtureDeliveredVersion,
				Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: "vip.tunecan.local"},
			},
		}
		Expect(k8sClient.Create(ctx, q)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
	})

	// newPlane registers Dataplane i and a fake plane that settles a created
	// tuning-flag canary as accepted, the way a plane's kubelet would.
	newPlane := func(i int, objs ...client.Object) *planeClient {
		dp := &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: plane(i)},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + plane(i), RoleARN: testRoleARN},
			},
		}
		Expect(k8sClient.Create(ctx, dp)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, dp) })
		pc := &planeClient{
			Client:        fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(objs...).Build(),
			canaryVersion: fixtureVersion,
		}
		remote["eqo-"+plane(i)] = pc
		return pc
	}

	placementsOf := func(planes ...string) []memberPlacement {
		ps := make([]memberPlacement, 0, len(planes))
		for _, pl := range planes {
			// A plane that hosts a settled member holds its Member object:
			// presence is evidence only when the member EXISTS (#15 CY).
			ps = append(ps, memberPlacement{
				Quorum: tunCanQuorum, Member: memberName(tunCanQuorum, pl), DataPlane: pl,
				Exists: true,
			})
		}
		return ps
	}

	tuningCanaries := func(i int) []corev1.Pod {
		var pods corev1.PodList
		Expect(remote["eqo-"+plane(i)].List(ctx, &pods, client.InNamespace(planeNS(fixtureNamespace, tunCanQuorum)),
			client.MatchingLabels{canaryLabel: canaryTuningFlags})).To(Succeed())
		return pods.Items
	}

	It("accepts once every plane of the current placement answered, recording the arch each probe ran on", func() {
		for i := 1; i <= 3; i++ {
			newPlane(i)
		}

		verdict := r.verifyTuningFlags(ctx, q, placementsOf(plane(1), plane(2), plane(3)), targetOf())
		Expect(verdict).To(Equal(imageVerified))

		args := argsOf()
		for i := 1; i <= 3; i++ {
			ev, known := r.flagChecks.lookup(planeFlagKey(plane(i), tunCanImage, args))
			Expect(known).To(BeTrue(), "plane %d's acceptance is cached per plane", i)
			Expect(ev.accepted).To(BeTrue())
			Expect(ev.arch).To(Equal(canaryArchAMD64),
				"the node arch the probe's own binary printed is recorded with the answer")
			Expect(tuningCanaries(i)).To(HaveLen(1), "the accepted probe stays for its key's lifetime")
		}
	})

	It("is a cache miss on a changed placement: a plane just added is probed again, its peers are not", func() {
		for i := 1; i <= 4; i++ {
			newPlane(i)
		}
		all := placementsOf(plane(1), plane(2), plane(3))
		Expect(r.verifyTuningFlags(ctx, q, all, targetOf())).To(Equal(imageVerified))

		By("the placement grows a plane: its acceptance is a cache miss")
		args := argsOf()
		_, known := r.flagChecks.lookup(planeFlagKey(plane(4), tunCanImage, args))
		Expect(known).To(BeFalse(), "a plane the verdict never covered holds no cached acceptance")

		grown := placementsOf(plane(1), plane(2), plane(4))
		Expect(r.verifyTuningFlags(ctx, q, grown, targetOf())).To(Equal(imageVerified),
			"the new plane's probe settles in the same pass")

		Expect(tuningCanaries(4)).To(HaveLen(1), "the placement's new plane is probed")
		ev, known := r.flagChecks.lookup(planeFlagKey(plane(4), tunCanImage, args))
		Expect(known).To(BeTrue())
		Expect(ev.accepted).To(BeTrue())
		for _, i := range []int{1, 2} {
			Expect(tuningCanaries(i)).To(HaveLen(1),
				"plane %d's already-accepted evidence is not re-probed", i)
		}
		Expect(tuningCanaries(3)).To(HaveLen(1),
			"a plane that left the placement keeps its old accepted probe — it is swept when the image or the args change — and is probed no further")

		By("a refused plane refuses the verdict even with every other plane accepted")
		rejected := newPlane(5)
		rejected.tuningFlagRejected = true
		verdict := r.verifyTuningFlags(ctx, q, placementsOf(plane(1), plane(5)), targetOf())
		Expect(verdict).To(Equal(imageRefused))
	})

	It("never credits a pod that is not the probe: a foreign pod squatting the name is deleted and re-probed", func() {
		pc := newPlane(1)
		args := argsOf()
		name := tuningCanaryPodName(tunCanImage, args)
		// A foreign pod under the probe's derived name: right label, wrong
		// annotation and command, already terminated successfully. Its
		// state must decide nothing.
		foreign := tuningCanaryPod(q, planeNS(fixtureNamespace, tunCanQuorum), tunCanImage, name, args)
		foreign.Annotations[canaryImageAnnotation] = canaryTuningKey("quay.io/other@sha256:eeee", args)
		foreign.Status = corev1.PodStatus{
			Phase: corev1.PodSucceeded,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: canaryContainer,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode: 0, Message: versionOutput(fixtureVersion),
				}},
			}},
		}
		Expect(pc.Create(ctx, foreign)).To(Succeed())

		verdict := r.verifyTuningFlags(ctx, q, placementsOf(plane(1)), targetOf())
		Expect(verdict).To(Equal(imageMeasuring), "the foreign pod's answer never stands in for the probe's")
		pods := tuningCanaries(1)
		Expect(pods).To(BeEmpty(), "the foreign pod is deleted so a fresh probe runs")

		By("the next pass probes fresh and accepts")
		verdict = r.verifyTuningFlags(ctx, q, placementsOf(plane(1)), targetOf())
		Expect(verdict).To(Equal(imageVerified))
		pods = tuningCanaries(1)
		Expect(pods).To(HaveLen(1))
		Expect(pods[0].Annotations[canaryImageAnnotation]).To(Equal(canaryTuningKey(tunCanImage, args)))
	})

	It("holds the verdict while a plane's probe is still pending, naming the planes it is probing", func() {
		for i := 1; i <= 2; i++ {
			// No canaryVersion: the plane leaves a created probe pending.
			dp := &etcdclusterv1alpha1.Dataplane{
				ObjectMeta: metav1.ObjectMeta{Name: plane(i)},
				Spec: etcdclusterv1alpha1.DataplaneSpec{
					STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + plane(i), RoleARN: testRoleARN},
				},
			}
			Expect(k8sClient.Create(ctx, dp)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, dp) })
			remote["eqo-"+plane(i)] = &planeClient{
				Client: fake.NewClientBuilder().WithScheme(remoteScheme()).Build(),
			}
		}

		verdict := r.verifyTuningFlags(ctx, q, placementsOf(plane(1), plane(2)), targetOf())
		Expect(verdict).To(Equal(imageMeasuring))
		for i := 1; i <= 2; i++ {
			Expect(tuningCanaries(i)).To(HaveLen(1), "plane %d runs the pending probe", i)
		}
		var live etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
		c := meta.FindStatusCondition(live.Status.Conditions, conditionImageVerified)
		Expect(c).NotTo(BeNil())
		Expect(c.Status).To(Equal(metav1.ConditionUnknown))
		Expect(c.Message).To(ContainSubstring(plane(1)))
		Expect(c.Message).To(ContainSubstring(plane(2)))
	})

	// The replacement's destination plane (#15 RC): a spare the selector
	// admits mid-roll is a plane no canary of the settled placement ever
	// measured — the preflight probes the settled planes, and the in-flight
	// skip would project a learner onto the spare sight unseen. The
	// destination is verified before anything is issued or projected onto
	// it; the acceptance is bound to the plane's runtime architecture, so a
	// stale architecture never yields positive reuse.
	Context("the replacement's destination plane (#15 RC)", func() {
		// rawPlane registers a plane whose probes never settle: a created
		// canary pod stays pending, the way a plane whose nodes cannot run
		// the image would.
		rawPlane := func(i int) *planeClient {
			dp := &etcdclusterv1alpha1.Dataplane{
				ObjectMeta: metav1.ObjectMeta{Name: plane(i)},
				Spec: etcdclusterv1alpha1.DataplaneSpec{
					STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + plane(i), RoleARN: testRoleARN},
				},
			}
			Expect(k8sClient.Create(ctx, dp)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, dp) })
			pc := &planeClient{Client: fake.NewClientBuilder().WithScheme(remoteScheme()).Build()}
			remote["eqo-"+plane(i)] = pc
			return pc
		}

		It("proves a tuned destination by its own probe even where a member serves the exact workload (B3)", func() {
			// A tuned member is created carrying an immutable pin, and the pin
			// may only be declared on the probe's own evidence (#15): a
			// same-plane member's presence — an unpinned founder's above all —
			// carries no architecture to pin, so the plane is probed however
			// well its member serves.
			newPlane(1)
			newPlane(2)
			ps := placementsOf(plane(1), plane(2))
			for i := range ps {
				ps[i].NodeName = ps[i].DataPlane + "-node"
				ps[i].NodeIP = fmt.Sprintf("10.15.0.%d", i+1)
				ps[i].RunningImage = tunCanImage
				ps[i].EffectiveConfig = targetOf()
				ps[i].Serving = true
			}
			verdict, err := r.verifyDestinationPlane(ctx, q, ps, plane(1), tunCanImage, targetOf())
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageVerified), "the probe settles in the same pass on a settling plane")
			Expect(tuningCanaries(1)).To(HaveLen(1), "the destination is probed, never credited by presence")
			ev, known := r.flagChecks.lookup(planeFlagKey(plane(1), tunCanImage, argsOf()))
			Expect(known).To(BeTrue())
			Expect(ev.arch).To(Equal(canaryArchAMD64), "the pin's evidence is the probe's own report")
			Expect(tuningCanaries(2)).To(BeEmpty())
		})

		It("credits a legacy destination only for a member SERVING the image, never a stale status.image (B3)", func() {
			// The legacy credit (#15): a member pins nothing, so a plane where
			// a member of this quorum is observed serving the exact image —
			// adopted, PodRunning under a pod UID — needs no canary. A
			// status.image that outlived its pod is no such observation.
			newPlane(1)
			rawPlane(2)
			ps := placementsOf(plane(1), plane(2))
			for i := range ps {
				ps[i].NodeName = ps[i].DataPlane + "-node"
				ps[i].NodeIP = fmt.Sprintf("10.15.0.%d", i+1)
				ps[i].RunningImage = tunCanImage
			}
			ps[0].Serving = true

			verdict, err := r.verifyDestinationPlane(ctx, q, ps, plane(1), tunCanImage, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageVerified), "a serving member's plane runs the image right there")

			verdict, err = r.verifyDestinationPlane(ctx, q, ps, plane(2), tunCanImage, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageMeasuring), "a stale status.image credits nothing: the plane is measured")
			var pods corev1.PodList
			Expect(remote["eqo-"+plane(2)].List(ctx, &pods, client.InNamespace(planeNS(fixtureNamespace, tunCanQuorum)),
				client.MatchingLabels{canaryLabel: canaryEtcdVersion})).To(Succeed())
			Expect(pods.Items).To(HaveLen(1), "the destination runs the image canary")
		})

		It("probes a destination whose serving member runs another image, however adopted", func() {
			// A predecessor's presence is not proof of a NEW target image
			// (#15): the credit binds to the exact workload, so a plane whose
			// serving member runs another image — or another configuration —
			// is probed for what the new member would actually run. The
			// plane's probe never settles here: what is asserted is that the
			// probe runs at all, not its answer.
			rawPlane(1)
			ps := placementsOf(plane(1))
			ps[0].NodeName, ps[0].NodeIP = plane(1)+"-node", "10.15.0.1"
			ps[0].RunningImage = "quay.io/openshift/origin-etcd@sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"

			verdict, err := r.verifyDestinationPlane(ctx, q, ps, plane(1), tunCanImage, targetOf())
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageMeasuring), "another image's presence credits nothing")
			Expect(tuningCanaries(1)).To(HaveLen(1), "the plane is probed for the new image")
		})

		It("credits nothing to a destination the target names but no member occupies", func() {
			// A spare admitted into the placement target is a NAME, not
			// evidence (#15 CY): the gate probes a plane that hosts nothing
			// of this quorum, whatever the target says about it.
			newPlane(1)
			rawPlane(2)
			ps := placementsOf(plane(1), plane(2))
			ps[1].Exists = false // the target names the plane; no Member exists there

			verdict, err := r.verifyDestinationPlane(ctx, q, ps, plane(2), tunCanImage, targetOf())
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageMeasuring), "a target-only placement is probed, never credited")
			Expect(tuningCanaries(2)).To(HaveLen(1))
		})

		It("probes a destination that carries no successful canary before anything is projected", func() {
			// The spare: no probe ever ran there. The destination gate
			// creates the probe and HOLDS the projection — nothing is
			// issued, created or disrupted while the probe runs; a plane
			// whose nodes cannot run the image never receives a learner.
			newPlane(1)
			rawPlane(2)

			verdict, err := r.verifyDestinationPlane(ctx, q, placementsOf(plane(1)), plane(2), tunCanImage, targetOf())
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageMeasuring), "the projection waits for the probe")
			Expect(tuningCanaries(2)).To(HaveLen(1), "the destination is genuinely probed")
			var live etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live)).To(Succeed())
			c := meta.FindStatusCondition(live.Status.Conditions, conditionImageVerified)
			Expect(c).NotTo(BeNil())
			Expect(c.Status).To(Equal(metav1.ConditionUnknown))
			Expect(c.Message).To(ContainSubstring(plane(2)))

			By("a destination whose probe is refused refuses the replacement outright")
			refused := newPlane(3)
			refused.tuningFlagRejected = true
			verdict, err = r.verifyDestinationPlane(ctx, q, placementsOf(plane(1)), plane(3), tunCanImage, targetOf())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(plane(3)))
			Expect(verdict).To(Equal(imageRefused))
			var live2 etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &live2)).To(Succeed())
			c = meta.FindStatusCondition(live2.Status.Conditions, conditionImageVerified)
			Expect(c).NotTo(BeNil())
			Expect(c.Status).To(Equal(metav1.ConditionFalse))
			Expect(c.Reason).To(Equal(reasonTuningUnsupported))
		})

		It("accepts the destination once its probe answered, binding the answer to the plane", func() {
			newPlane(1)
			newPlane(2)

			verdict, err := r.verifyDestinationPlane(ctx, q, placementsOf(plane(1)), plane(2), tunCanImage, targetOf())
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageVerified), "the probe settles in the same pass on a settling plane")
			ev, known := r.flagChecks.lookup(planeFlagKey(plane(2), tunCanImage, argsOf()))
			Expect(known).To(BeTrue())
			Expect(ev.accepted).To(BeTrue())
			Expect(ev.arch).To(Equal(canaryArchAMD64))
		})

		It("never positively reuses an acceptance measured on a stale architecture", func() {
			// The spare carries an acceptance measured on amd64, while its
			// latest probe reported arm64: the prior success is invalidated —
			// the stale probe's pod is swept and the plane is probed again,
			// never trusted with the frozen answer of another arch.
			newPlane(1)
			rawPlane(2)
			args := argsOf()
			key := planeFlagKey(plane(2), tunCanImage, args)
			other := planeFlagKey(plane(2), "quay.io/other@sha256:eeee", args)
			// The recorded evidence carries the plane's resolved identity
			// (#15): without it the lookup treats the answer as another
			// plane's and re-probes.
			_, err := r.dataplaneClient(ctx, plane(2))
			Expect(err).NotTo(HaveOccurred())
			planeID := r.planeIdentity(plane(2))
			r.flagChecks.record(key, flagEvidence{accepted: true, arch: canaryArchAMD64, planeID: planeID})
			r.flagChecks.record(other, flagEvidence{accepted: true, arch: "linux/arm64", planeID: planeID})
			// The stale acceptance's pod sits on the destination.
			stale := tuningCanaryPod(q, planeNS(fixtureNamespace, tunCanQuorum), tunCanImage,
				tuningCanaryPodName(tunCanImage, args), args)
			stale.Status = corev1.PodStatus{
				Phase: corev1.PodSucceeded,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: canaryContainer,
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
						ExitCode: 0, Message: versionOutput(fixtureVersion),
					}},
				}},
			}
			Expect(remote["eqo-"+plane(2)].Create(ctx, stale)).To(Succeed())

			verdict, err := r.verifyDestinationPlane(ctx, q, placementsOf(plane(1)), plane(2), tunCanImage, targetOf())
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageMeasuring),
				"the stale acceptance is discarded; the fresh probe holds the projection")
			pods := tuningCanaries(2)
			Expect(pods).To(HaveLen(1), "the stale probe's pod is swept and exactly one fresh probe runs")
			Expect(pods[0].Status.ContainerStatuses).To(BeEmpty(),
				"the fresh probe has not answered; the frozen answer of another arch never stands in")
			Expect(strings.Join(recordedEventsFor(r), "\n")).To(ContainSubstring(reasonDestinationStaleArch),
				"the invalidated acceptance is announced")
		})

		It("advances on a valid same-arch acceptance without probing again", func() {
			newPlane(1)
			newPlane(2)
			args := argsOf()
			key := planeFlagKey(plane(2), tunCanImage, args)
			other := planeFlagKey(plane(2), "quay.io/other@sha256:eeee", args)
			// The recorded evidence carries the plane's resolved identity
			// (#15), the way a probe's own recording does.
			_, err := r.dataplaneClient(ctx, plane(2))
			Expect(err).NotTo(HaveOccurred())
			planeID := r.planeIdentity(plane(2))
			r.flagChecks.record(key, flagEvidence{accepted: true, arch: canaryArchAMD64, planeID: planeID})
			r.flagChecks.record(other, flagEvidence{accepted: true, arch: canaryArchAMD64, planeID: planeID})

			verdict, err := r.verifyDestinationPlane(ctx, q, placementsOf(plane(1)), plane(2), tunCanImage, targetOf())
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageVerified),
				"the plane's latest known arch matches the acceptance's: the evidence stands")
			Expect(tuningCanaries(2)).To(BeEmpty(), "no fresh probe is needed")
		})

		It("measures the image itself on a legacy quorum's destination before projecting a learner", func() {
			// A legacy render carries no flags to probe: the image's own
			// binary must still execute on the destination plane — the
			// etcd-version canary — before a learner is projected onto it.
			newPlane(1)
			rawPlane(2)

			verdict, err := r.verifyDestinationPlane(ctx, q, placementsOf(plane(1)), plane(2), tunCanImage, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageMeasuring), "the projection waits for the measurement")
			var pods corev1.PodList
			Expect(remote["eqo-"+plane(2)].List(ctx, &pods, client.InNamespace(planeNS(fixtureNamespace, tunCanQuorum)),
				client.MatchingLabels{canaryLabel: canaryEtcdVersion})).To(Succeed())
			Expect(pods.Items).To(HaveLen(1), "the destination runs the image canary")

			By("a settling destination measures clean on the next pass and the projection may proceed")
			settling := newPlane(3)
			verdict, err = r.verifyDestinationPlane(ctx, q, placementsOf(plane(1)), plane(3), tunCanImage, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageMeasuring), "the measurement pod lands and the projection waits")
			verdict, err = r.verifyDestinationPlane(ctx, q, placementsOf(plane(1)), plane(3), tunCanImage, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(verdict).To(Equal(imageVerified), "the settled measurement answers and the projection proceeds")
			_ = settling
		})
	})
})
