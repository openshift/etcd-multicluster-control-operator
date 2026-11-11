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
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/awssts"
)

const (
	testRoleARN     = "arn:aws:iam::123456789012:role/eqo-dp-admin"
	testClusterName = "eqo-dp1"
)

// fakeSTSBuilder records every build request and returns a fixed client
// and endpoint, so the STS path never touches AWS.
type fakeSTSBuilder struct {
	client   client.Client
	endpoint string
	err      error
	configs  []awssts.Config
}

func (f *fakeSTSBuilder) build(_ context.Context, cfg awssts.Config) (client.Client, string, error) {
	f.configs = append(f.configs, cfg)
	if f.err != nil {
		return nil, "", f.err
	}
	return f.client, f.endpoint, nil
}

func stsDataplane(region string) *etcdclusterv1alpha1.Dataplane {
	return &etcdclusterv1alpha1.Dataplane{
		ObjectMeta: metav1.ObjectMeta{Name: "sts-plane"},
		Spec: etcdclusterv1alpha1.DataplaneSpec{
			STS: etcdclusterv1alpha1.STSAuth{ClusterName: testClusterName, RoleARN: testRoleARN, Region: region},
		},
	}
}

func TestDataplaneCacheBuildsSTSClient(t *testing.T) {
	remote := fake.NewClientBuilder().Build()
	builder := &fakeSTSBuilder{client: remote, endpoint: "https://ABC123.gr7.us-east-2.eks.amazonaws.com"}
	cache := newDataplaneCache("us-east-2")
	cache.buildSTS = builder.build

	dp := stsDataplane("")

	got, err := cache.dpClient(context.Background(), nil, dp)
	if err != nil {
		t.Fatalf("dpClient() error: %v", err)
	}
	if got != remote {
		t.Fatal("dpClient() did not return the client the STS builder produced")
	}
	if len(builder.configs) != 1 {
		t.Fatalf("builder calls = %d, want 1", len(builder.configs))
	}
	if want := (awssts.Config{ClusterName: testClusterName, RoleARN: testRoleARN, Region: "us-east-2"}); builder.configs[0] != want {
		t.Errorf("builder config = %+v, want %+v (empty spec.sts.region falls back to --aws-region)", builder.configs[0], want)
	}

	wantKey := "sts:" + testRoleARN + "/eqo-dp1@https://ABC123.gr7.us-east-2.eks.amazonaws.com"
	if got := cache.clients["sts-plane"].rv; got != wantKey {
		t.Errorf("cache key = %q, want %q", got, wantKey)
	}
}

func TestDataplaneCacheSTSRegionPrecedence(t *testing.T) {
	builder := &fakeSTSBuilder{client: fake.NewClientBuilder().Build(), endpoint: "https://abc.eks.amazonaws.com"}
	cache := newDataplaneCache("us-east-2")
	cache.buildSTS = builder.build

	if _, err := cache.dpClient(context.Background(), nil, stsDataplane("eu-west-1")); err != nil {
		t.Fatalf("dpClient() error: %v", err)
	}
	if got := builder.configs[0].Region; got != "eu-west-1" {
		t.Errorf("region = %q, want eu-west-1 (spec.sts.region wins over --aws-region)", got)
	}
}

func TestDataplaneCacheSTSRequiresRegion(t *testing.T) {
	cache := newDataplaneCache("")
	cache.buildSTS = func(context.Context, awssts.Config) (client.Client, string, error) {
		t.Fatal("builder must not run without a region")
		return nil, "", nil
	}
	_, err := cache.dpClient(context.Background(), nil, stsDataplane(""))
	if err == nil {
		t.Fatal("dpClient() succeeded without a region")
	}
	if !strings.Contains(err.Error(), "--aws-region") {
		t.Errorf("error = %v, want it to name --aws-region", err)
	}
}

func TestDataplaneCacheSTSBuilderError(t *testing.T) {
	boom := errors.New("boom")
	cache := newDataplaneCache("us-east-2")
	cache.buildSTS = (&fakeSTSBuilder{err: boom}).build

	_, err := cache.dpClient(context.Background(), nil, stsDataplane(""))
	if !errors.Is(err, boom) {
		t.Fatalf("dpClient() error = %v, want %v", err, boom)
	}
}

func TestDataplaneCacheKubeconfigPathUnchanged(t *testing.T) {
	const kubeconfig = `apiVersion: v1
kind: Config
clusters:
- name: dp1
  cluster:
    server: https://127.0.0.1:6443
contexts:
- name: dp1
  context:
    cluster: dp1
    user: dp1
current-context: dp1
users:
- name: dp1
  user:
    token: test
`
	const testNamespace = "test-ns"
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: "kubeconfig-plane-kubeconfig", Namespace: testNamespace,
			UID: types.UID("secret-uid"), ResourceVersion: "42",
		},
		Data: map[string][]byte{"kubeconfig": []byte(kubeconfig)},
	}
	local := fake.NewClientBuilder().WithObjects(secret).Build()

	cache := newDataplaneCache("")
	cache.buildSTS = func(context.Context, awssts.Config) (client.Client, string, error) {
		t.Fatal("the kubeconfig profile must not use the STS builder")
		return nil, "", nil
	}
	dp := &etcdclusterv1alpha1.Dataplane{
		ObjectMeta: metav1.ObjectMeta{Name: "kubeconfig-plane"},
		Spec: etcdclusterv1alpha1.DataplaneSpec{
			KubeconfigSecret: etcdclusterv1alpha1.KubeconfigSecretReference{
				Name: "kubeconfig-plane-kubeconfig", Namespace: testNamespace,
			},
		},
	}

	remote, err := cache.dpClient(context.Background(), local, dp)
	if err != nil {
		t.Fatalf("dpClient() error: %v", err)
	}
	if remote == nil {
		t.Fatal("dpClient() returned a nil client")
	}
	if got, want := cache.clients["kubeconfig-plane"].rv, "secret-uid/42"; got != want {
		t.Errorf("cache key = %q, want %q (the Secret identity path is unchanged)", got, want)
	}
}

func TestDataplaneCacheRejectsNoAuth(t *testing.T) {
	cache := newDataplaneCache("")
	dp := &etcdclusterv1alpha1.Dataplane{
		ObjectMeta: metav1.ObjectMeta{Name: "no-auth-plane"},
		Spec:       etcdclusterv1alpha1.DataplaneSpec{FailureDomain: "az-a"},
	}
	_, err := cache.dpClient(context.Background(), nil, dp)
	if err == nil {
		t.Fatal("dpClient() succeeded without an auth profile")
	}
	if !strings.Contains(err.Error(), "exactly one") {
		t.Errorf("error = %v, want it to name the webhook's exactly-one-of rule", err)
	}
}
