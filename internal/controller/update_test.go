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
	"testing"

	etcdserverpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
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
		name            string
		member          *memberv1alpha1.Member
		raft            *etcdserverpb.Member
		snap            *healthSnapshot
		ids             []uint64
		versionBaseline string
		wantOK          bool
		wantObserved    string
	}{
		{
			name:         "member not on the target image yet",
			member:       gatedMember("img-old", ready),
			raft:         raft,
			snap:         gatedSnapshot(map[string]string{ep: "3.6.16"}, true),
			ids:          baseline,
			wantOK:       false,
			wantObserved: "",
		},
		{
			name:         "pod not ready",
			member:       gatedMember(target, metav1.ConditionFalse),
			raft:         raft,
			snap:         gatedSnapshot(map[string]string{ep: "3.6.16"}, true),
			ids:          baseline,
			wantOK:       false,
			wantObserved: "",
		},
		{
			name:         "no raft entry for the member",
			member:       gatedMember(target, ready),
			raft:         nil,
			snap:         gatedSnapshot(map[string]string{ep: "3.6.16"}, true),
			ids:          baseline,
			wantOK:       false,
			wantObserved: "",
		},
		{
			name:         "raft entry is a learner",
			member:       gatedMember(target, ready),
			raft:         &etcdserverpb.Member{ID: 9, IsLearner: true, ClientURLs: []string{ep}},
			snap:         gatedSnapshot(map[string]string{ep: "3.6.16"}, true),
			ids:          baseline,
			wantOK:       false,
			wantObserved: "",
		},
		{
			name:         "quorum unhealthy",
			member:       gatedMember(target, ready),
			raft:         raft,
			snap:         gatedSnapshot(map[string]string{ep: "3.6.16"}, false),
			ids:          baseline,
			wantOK:       false,
			wantObserved: "",
		},
		{
			name:         "member set changed mid-roll",
			member:       gatedMember(target, ready),
			raft:         raft,
			snap:         gatedSnapshot(map[string]string{ep: "3.6.16"}, true),
			ids:          []uint64{1, 2, 3, 4},
			wantOK:       false,
			wantObserved: "",
		},
		{
			name:            "observed version disagrees with the established baseline",
			member:          gatedMember(target, ready),
			raft:            raft,
			snap:            gatedSnapshot(map[string]string{ep: "3.7.0"}, true),
			ids:             baseline,
			versionBaseline: "3.6.16",
			wantOK:          false,
			wantObserved:    "",
		},
		{
			name:         "first mover: no baseline yet, the observation becomes it",
			member:       gatedMember(target, ready),
			raft:         raft,
			snap:         gatedSnapshot(map[string]string{ep: "3.6.16"}, true),
			ids:          baseline,
			wantOK:       true,
			wantObserved: "3.6.16",
		},
		{
			name:            "later mover matches the baseline",
			member:          gatedMember(target, ready),
			raft:            raft,
			snap:            gatedSnapshot(map[string]string{ep: "3.6.16"}, true),
			ids:             baseline,
			versionBaseline: "3.6.16",
			wantOK:          true,
			wantObserved:    "3.6.16",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ok, observed := gateSatisfied(tt.member, tt.raft, tt.snap, tt.ids, baseline, target, tt.versionBaseline)
			if ok != tt.wantOK {
				t.Errorf("gateSatisfied() ok = %v, want %v", ok, tt.wantOK)
			}
			if observed != tt.wantObserved {
				t.Errorf("gateSatisfied() observed = %q, want %q", observed, tt.wantObserved)
			}
		})
	}
}

func TestObservedEtcdVersion(t *testing.T) {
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
			name:     "unparseable reports are skipped, never guessed",
			versions: []string{"", "unknown", "3.6"},
			want:     "",
		},
		{
			name:     "the highest parseable report wins",
			versions: []string{"3.6.5", "3.6.16", "3.5.26"},
			want:     "3.6.16",
		},
		{
			name:     "a member already moved leads the mid-update re-classification",
			versions: []string{"3.6.13", "3.6.16", "3.6.13"},
			want:     "3.6.16",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			status := &etcdclusterv1alpha1.EtcdClusterStatus{}
			for _, v := range tt.versions {
				status.MemberStatuses = append(status.MemberStatuses,
					etcdclusterv1alpha1.MemberStatus{ServerVersion: v})
			}
			if got := observedEtcdVersion(status); got != tt.want {
				t.Errorf("observedEtcdVersion() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestObservedOf(t *testing.T) {
	q := &etcdclusterv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "q", Namespace: metav1.NamespaceDefault},
		Spec: etcdclusterv1alpha1.EtcdClusterSpec{
			DeliveredVersion: "5.1.0",
			EtcdVersion:      "3.6.16",
			Image:            "img-new",
		},
	}
	q.Status.AppliedVersion = "5.0.0"
	q.Status.AppliedImage = "img-old"
	status := &etcdclusterv1alpha1.EtcdClusterStatus{
		MemberStatuses: []etcdclusterv1alpha1.MemberStatus{{ServerVersion: "3.6.16"}},
	}

	got := observedOf(q, status)
	want := observed{Delivered: "5.0.0", Image: "img-old", Etcd: "3.6.16"}
	if got != want {
		t.Errorf("observedOf() = %+v, want %+v", got, want)
	}

	dec := declaredOf(q)
	wantDec := declared{Delivered: "5.1.0", Etcd: "3.6.16", Image: "img-new"}
	if dec != wantDec {
		t.Errorf("declaredOf() = %+v, want %+v", dec, wantDec)
	}
}
