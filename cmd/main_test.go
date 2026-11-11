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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
)

func TestRequireDataplaneSTSRegions(t *testing.T) {
	stsWithoutRegion := &etcdclusterv1alpha1.Dataplane{
		ObjectMeta: metav1.ObjectMeta{Name: "no-region"},
		Spec: etcdclusterv1alpha1.DataplaneSpec{
			STS: etcdclusterv1alpha1.STSAuth{
				ClusterName: "eqo-dp1",
				RoleARN:     "arn:aws:iam::123456789012:role/eqo-dp-admin",
			},
		},
	}
	stsWithRegion := &etcdclusterv1alpha1.Dataplane{
		ObjectMeta: metav1.ObjectMeta{Name: "with-region"},
		Spec: etcdclusterv1alpha1.DataplaneSpec{
			STS: etcdclusterv1alpha1.STSAuth{
				ClusterName: "eqo-dp2",
				RoleARN:     "arn:aws:iam::123456789012:role/eqo-dp-admin",
				Region:      "us-east-2",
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
		objects []*etcdclusterv1alpha1.Dataplane
		wantErr string
	}{
		"regionless sts fails":  {objects: []*etcdclusterv1alpha1.Dataplane{stsWithoutRegion}, wantErr: "no-region"},
		"loose region succeeds": {objects: []*etcdclusterv1alpha1.Dataplane{stsWithRegion}},
		"kubeconfig is exempt":  {objects: []*etcdclusterv1alpha1.Dataplane{kubeconfig}},
		"nothing configured":    {},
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
		err := requireDataplaneSTSRegions(context.Background(), reader)
		switch {
		case tc.wantErr == "" && err != nil:
			t.Errorf("%s: requireDataplaneSTSRegions() error: %v", name, err)
		case tc.wantErr != "" && err == nil:
			t.Errorf("%s: requireDataplaneSTSRegions() succeeded, want an error naming %s", name, tc.wantErr)
		case tc.wantErr != "" && !strings.Contains(err.Error(), tc.wantErr):
			t.Errorf("%s: error = %v, want it to name %s", name, err, tc.wantErr)
		}
	}
}
