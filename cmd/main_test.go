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

package main

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
)

const (
	testRoleARN = "arn:aws:iam::123456789012:role/eqo-dp-admin"
	testRegion  = "us-east-2"
)

func TestRequireDataplaneSTSSettings(t *testing.T) {
	stsWithoutRegion := &etcdclusterv1alpha1.Dataplane{
		ObjectMeta: metav1.ObjectMeta{Name: "no-region"},
		Spec: etcdclusterv1alpha1.DataplaneSpec{
			STS: etcdclusterv1alpha1.STSAuth{
				ClusterName: "eqo-dp1",
				RoleARN:     testRoleARN,
			},
		},
	}
	stsWithoutRole := &etcdclusterv1alpha1.Dataplane{
		ObjectMeta: metav1.ObjectMeta{Name: "no-role"},
		Spec: etcdclusterv1alpha1.DataplaneSpec{
			STS: etcdclusterv1alpha1.STSAuth{
				ClusterName: "eqo-dp2",
				Region:      testRegion,
			},
		},
	}
	stsBare := &etcdclusterv1alpha1.Dataplane{
		ObjectMeta: metav1.ObjectMeta{Name: "bare"},
		Spec: etcdclusterv1alpha1.DataplaneSpec{
			STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-dp3"},
		},
	}
	stsComplete := &etcdclusterv1alpha1.Dataplane{
		ObjectMeta: metav1.ObjectMeta{Name: "complete"},
		Spec: etcdclusterv1alpha1.DataplaneSpec{
			STS: etcdclusterv1alpha1.STSAuth{
				ClusterName: "eqo-dp4",
				RoleARN:     testRoleARN,
				Region:      testRegion,
			},
		},
	}
	kubeconfig := &etcdclusterv1alpha1.Dataplane{
		ObjectMeta: metav1.ObjectMeta{Name: "kind"},
		Spec: etcdclusterv1alpha1.DataplaneSpec{
			KubeconfigSecret: etcdclusterv1alpha1.KubeconfigSecretReference{Name: "kind-kubeconfig"},
		},
	}

	tests := map[string]struct {
		objects   []*etcdclusterv1alpha1.Dataplane
		awsRegion string
		roleARN   string
		wantErr   string
	}{
		"regionless sts without --aws-region fails": {
			objects: []*etcdclusterv1alpha1.Dataplane{stsWithoutRegion}, roleARN: testRoleARN,
			wantErr: "no-region",
		},
		"regionless sts with --aws-region succeeds": {
			objects:   []*etcdclusterv1alpha1.Dataplane{stsWithoutRegion},
			awsRegion: testRegion, roleARN: testRoleARN,
		},
		"roleless sts without --aws-sts-role-arn fails": {
			objects:   []*etcdclusterv1alpha1.Dataplane{stsWithoutRole},
			awsRegion: testRegion,
			wantErr:   "no-role",
		},
		"roleless sts with --aws-sts-role-arn succeeds": {
			objects:   []*etcdclusterv1alpha1.Dataplane{stsWithoutRole},
			awsRegion: testRegion, roleARN: testRoleARN,
		},
		"bare sts names the plane": {
			objects: []*etcdclusterv1alpha1.Dataplane{stsBare},
			wantErr: "bare",
		},
		"complete sts succeeds": {
			objects: []*etcdclusterv1alpha1.Dataplane{stsComplete},
		},
		"kubeconfig is exempt": {
			objects: []*etcdclusterv1alpha1.Dataplane{kubeconfig},
		},
		"nothing configured": {},
	}
	scheme := runtime.NewScheme()
	if err := etcdclusterv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}
	for name, tc := range tests {
		objects := make([]client.Object, 0, len(tc.objects))
		for _, dp := range tc.objects {
			objects = append(objects, dp)
		}
		reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
		err := requireDataplaneSTSSettings(context.Background(), reader, tc.awsRegion, tc.roleARN)
		switch {
		case tc.wantErr == "" && err != nil:
			t.Errorf("%s: requireDataplaneSTSSettings() error: %v", name, err)
		case tc.wantErr != "" && err == nil:
			t.Errorf("%s: requireDataplaneSTSSettings() succeeded, want an error naming %s", name, tc.wantErr)
		case tc.wantErr != "" && !strings.Contains(err.Error(), tc.wantErr):
			t.Errorf("%s: error = %v, want it to name %s", name, err, tc.wantErr)
		}
	}
}

// TestResolveClusterID covers the management-cluster identity lookup behind
// Member.spec.owner (#53, ADR-0048): the kube-system Namespace UID, read
// through an uncached client.Reader — the same kind of reader the manager
// hands out via GetAPIReader(), so a --watch-namespace scoped cache can
// never block it.
func TestResolveClusterID(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}
	withUID := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: metav1.NamespaceSystem, UID: "kube-system-uid"},
	}
	emptyUID := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: metav1.NamespaceSystem},
	}

	tests := map[string]struct {
		objects []client.Object
		want    string
		wantErr string
	}{
		"returns the kube-system namespace UID": {
			objects: []client.Object{withUID},
			want:    "kube-system-uid",
		},
		"fails when kube-system is missing": {
			wantErr: "kube-system",
		},
		"fails when kube-system has no UID": {
			objects: []client.Object{emptyUID},
			wantErr: "kube-system",
		},
	}
	for name, tc := range tests {
		reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(tc.objects...).Build()
		got, err := resolveClusterID(context.Background(), reader)
		switch {
		case tc.wantErr == "" && err != nil:
			t.Errorf("%s: resolveClusterID() error: %v", name, err)
		case tc.wantErr == "" && got != tc.want:
			t.Errorf("%s: resolveClusterID() = %q, want %q", name, got, tc.want)
		case tc.wantErr != "" && err == nil:
			t.Errorf("%s: resolveClusterID() = %q, want an error naming %s", name, got, tc.wantErr)
		case tc.wantErr != "" && !strings.Contains(err.Error(), tc.wantErr):
			t.Errorf("%s: error = %v, want it to name %s", name, err, tc.wantErr)
		}
	}
}
