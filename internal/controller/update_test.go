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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
)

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
