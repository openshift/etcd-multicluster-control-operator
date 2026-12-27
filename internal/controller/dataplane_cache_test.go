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
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awssts"
)

const (
	testRoleARN     = "arn:aws:iam::123456789012:role/eqo-dp-admin"
	testClusterName = "eqo-dp1"
	testEndpoint    = "https://abc.eks.amazonaws.com"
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

func stsDataplane(region, roleARN string) *etcdclusterv1alpha1.Dataplane {
	return &etcdclusterv1alpha1.Dataplane{
		ObjectMeta: metav1.ObjectMeta{Name: "sts-plane"},
		Spec: etcdclusterv1alpha1.DataplaneSpec{
			STS: etcdclusterv1alpha1.STSAuth{ClusterName: testClusterName, RoleARN: roleARN, Region: region},
		},
	}
}

func TestDataplaneCacheBuildsSTSClient(t *testing.T) {
	remote := fake.NewClientBuilder().Build()
	builder := &fakeSTSBuilder{client: remote, endpoint: "https://ABC123.gr7.us-east-2.eks.amazonaws.com"}
	cache := newDataplaneCache("us-east-2", "")
	cache.buildSTS = builder.build

	dp := stsDataplane("", testRoleARN)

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
	if want := (awssts.Config{ClusterName: testClusterName, RoleARN: testRoleARN, Region: testAWSRegion}); builder.configs[0] != want {
		t.Errorf("builder config = %+v, want %+v (empty spec.sts.region falls back to --aws-region)", builder.configs[0], want)
	}

	wantKey := "sts:" + testRoleARN + "/eqo-dp1@https://ABC123.gr7.us-east-2.eks.amazonaws.com"
	if got := cache.clients["sts-plane"].rv; got != wantKey {
		t.Errorf("cache key = %q, want %q", got, wantKey)
	}
}

func TestDataplaneCacheSTSRegionPrecedence(t *testing.T) {
	builder := &fakeSTSBuilder{client: fake.NewClientBuilder().Build(), endpoint: testEndpoint}
	cache := newDataplaneCache("us-east-2", "")
	cache.buildSTS = builder.build

	if _, err := cache.dpClient(context.Background(), nil, stsDataplane("eu-west-1", testRoleARN)); err != nil {
		t.Fatalf("dpClient() error: %v", err)
	}
	if got := builder.configs[0].Region; got != "eu-west-1" {
		t.Errorf("region = %q, want eu-west-1 (spec.sts.region wins over --aws-region)", got)
	}
}

// TestDataplaneCacheSTSFlagRoleFallback covers the deployment-wide role:
// when the Dataplane sets no per-plane override, the operator's
// --aws-sts-role-arn supplies the assumed role and the cache key.
func TestDataplaneCacheSTSFlagRoleFallback(t *testing.T) {
	const flagRole = "arn:aws:iam::123456789012:role/eqo-fleet-dp-admin"
	builder := &fakeSTSBuilder{client: fake.NewClientBuilder().Build(), endpoint: testEndpoint}
	cache := newDataplaneCache("us-east-2", flagRole)
	cache.buildSTS = builder.build

	if _, err := cache.dpClient(context.Background(), nil, stsDataplane("", "")); err != nil {
		t.Fatalf("dpClient() error: %v", err)
	}
	if got := builder.configs[0].RoleARN; got != flagRole {
		t.Errorf("roleARN = %q, want the --aws-sts-role-arn fallback %q", got, flagRole)
	}
	wantKey := "sts:" + flagRole + "/eqo-dp1@" + testEndpoint
	if got := cache.clients["sts-plane"].rv; got != wantKey {
		t.Errorf("cache key = %q, want %q (the effective role is part of identity)", got, wantKey)
	}
}

// TestDataplaneCacheSTSSpecRoleWins covers the per-plane override: a
// Dataplane's roleARN beats the operator flag for that plane only.
func TestDataplaneCacheSTSSpecRoleWins(t *testing.T) {
	const flagRole = "arn:aws:iam::123456789012:role/eqo-fleet-dp-admin"
	builder := &fakeSTSBuilder{client: fake.NewClientBuilder().Build(), endpoint: testEndpoint}
	cache := newDataplaneCache("us-east-2", flagRole)
	cache.buildSTS = builder.build

	if _, err := cache.dpClient(context.Background(), nil, stsDataplane("", testRoleARN)); err != nil {
		t.Fatalf("dpClient() error: %v", err)
	}
	if got := builder.configs[0].RoleARN; got != testRoleARN {
		t.Errorf("roleARN = %q, want the spec override %q", got, testRoleARN)
	}
	wantKey := "sts:" + testRoleARN + "/eqo-dp1@" + testEndpoint
	if got := cache.clients["sts-plane"].rv; got != wantKey {
		t.Errorf("cache key = %q, want %q (the spec override is part of identity)", got, wantKey)
	}
}

func TestDataplaneCacheSTSRequiresRole(t *testing.T) {
	cache := newDataplaneCache("us-east-2", "")
	cache.buildSTS = func(context.Context, awssts.Config) (client.Client, string, error) {
		t.Fatal("builder must not run without an assume-role target")
		return nil, "", nil
	}
	_, err := cache.dpClient(context.Background(), nil, stsDataplane("", ""))
	if err == nil {
		t.Fatal("dpClient() succeeded without a role")
	}
	if !strings.Contains(err.Error(), "--aws-sts-role-arn") {
		t.Errorf("error = %v, want it to name --aws-sts-role-arn", err)
	}
}

func TestDataplaneCacheSTSRequiresRegion(t *testing.T) {
	cache := newDataplaneCache("", testRoleARN)
	cache.buildSTS = func(context.Context, awssts.Config) (client.Client, string, error) {
		t.Fatal("builder must not run without a region")
		return nil, "", nil
	}
	_, err := cache.dpClient(context.Background(), nil, stsDataplane("", testRoleARN))
	if err == nil {
		t.Fatal("dpClient() succeeded without a region")
	}
	if !strings.Contains(err.Error(), "--aws-region") {
		t.Errorf("error = %v, want it to name --aws-region", err)
	}
}

func TestDataplaneCacheSTSBuilderError(t *testing.T) {
	boom := errors.New("boom")
	cache := newDataplaneCache("us-east-2", "")
	cache.buildSTS = (&fakeSTSBuilder{err: boom}).build

	_, err := cache.dpClient(context.Background(), nil, stsDataplane("", testRoleARN))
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

	cache := newDataplaneCache("", "")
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
	cache := newDataplaneCache("", "")
	dp := &etcdclusterv1alpha1.Dataplane{
		ObjectMeta: metav1.ObjectMeta{Name: "no-auth-plane"},
		Spec: etcdclusterv1alpha1.DataplaneSpec{
			VolumeClaimTemplates: []etcdclusterv1alpha1.DataplaneVolumeClaimTemplate{{
				Name: "data", Spec: &corev1.PersistentVolumeClaimSpec{},
			}},
		},
	}
	_, err := cache.dpClient(context.Background(), nil, dp)
	if err == nil {
		t.Fatal("dpClient() succeeded without an auth profile")
	}
	if !strings.Contains(err.Error(), "exactly one") {
		t.Errorf("error = %v, want it to name the webhook's exactly-one-of rule", err)
	}
}

func TestDataplaneCacheZonesFromSTSPlane(t *testing.T) {
	resolver := &fakeZoneResolver{zones: []awssts.Zone{
		{ID: zoneBID, Name: zoneBName, Subnets: []string{subnetB}},
		{ID: zoneAID, Name: zoneAName, Subnets: []string{subnetA1}},
	}}
	cache := newDataplaneCache("us-east-2", "")
	cache.zonesSTS = resolver.resolve

	zones, supported, err := cache.dpZones(context.Background(), stsDataplane("", testRoleARN))
	if err != nil || !supported {
		t.Fatalf("dpZones() = supported %v, err %v; want supported and no error", supported, err)
	}
	want := []etcdclusterv1alpha1.DataplaneZone{
		{ID: zoneAID, Name: zoneAName, Subnets: []string{subnetA1}},
		{ID: zoneBID, Name: zoneBName, Subnets: []string{subnetB}},
	}
	if len(zones) != len(want) || zones[0].ID != want[0].ID || zones[1].ID != want[1].ID {
		t.Errorf("zones = %+v, want %+v (sorted by id)", zones, want)
	}
	if want := (awssts.Config{ClusterName: testClusterName, RoleARN: testRoleARN, Region: testAWSRegion}); resolver.configs[0] != want {
		t.Errorf("resolver config = %+v, want %+v (same region/role resolution as the client)", resolver.configs[0], want)
	}
}

func TestDataplaneCacheKubeconfigPlaneHasNoZones(t *testing.T) {
	resolver := &fakeZoneResolver{zones: []awssts.Zone{{ID: zoneAID, Name: zoneAName}}}
	cache := newDataplaneCache("us-east-2", testRoleARN)
	cache.zonesSTS = resolver.resolve
	dp := &etcdclusterv1alpha1.Dataplane{
		ObjectMeta: metav1.ObjectMeta{Name: "kind-plane"},
		Spec: etcdclusterv1alpha1.DataplaneSpec{
			KubeconfigSecret: etcdclusterv1alpha1.KubeconfigSecretReference{Name: "kind-plane-kubeconfig"},
		},
	}

	zones, supported, err := cache.dpZones(context.Background(), dp)
	if err != nil || supported || zones != nil {
		t.Fatalf("dpZones() = %v, supported %v, err %v; want none, unsupported, no error", zones, supported, err)
	}
	if len(resolver.configs) != 0 {
		t.Errorf("resolver consulted %d time(s) for a kubeconfig plane", len(resolver.configs))
	}
}

func TestDataplaneCacheZonesErrors(t *testing.T) {
	t.Run("resolver failure", func(t *testing.T) {
		cache := newDataplaneCache("us-east-2", "")
		cache.zonesSTS = (&fakeZoneResolver{err: errors.New("throttled")}).resolve
		_, supported, err := cache.dpZones(context.Background(), stsDataplane("", testRoleARN))
		if err == nil || !supported || !strings.Contains(err.Error(), "sts-plane") {
			t.Errorf("dpZones() = supported %v, err %v; want an error naming the plane", supported, err)
		}
	})
	t.Run("no region", func(t *testing.T) {
		cache := newDataplaneCache("", "")
		_, _, err := cache.dpZones(context.Background(), stsDataplane("", testRoleARN))
		if err == nil || !strings.Contains(err.Error(), "--aws-region") {
			t.Errorf("dpZones() error = %v, want the missing-region message", err)
		}
	})
	t.Run("no zones is nil", func(t *testing.T) {
		cache := newDataplaneCache("us-east-2", "")
		cache.zonesSTS = (&fakeZoneResolver{}).resolve
		zones, supported, err := cache.dpZones(context.Background(), stsDataplane("", testRoleARN))
		if err != nil || !supported || zones != nil {
			t.Errorf("dpZones() = %v, %v, %v; want nil, supported, no error", zones, supported, err)
		}
	})
}

const testKubeconfig = `apiVersion: v1
kind: Config
clusters:
- name: plane
  cluster:
    server: https://plane.example.test:6443
contexts:
- name: plane
  context: {cluster: plane, user: admin}
current-context: plane
users:
- name: admin
  user: {token: test}
`

// kubeconfigPlane returns a Secret and the Dataplane that references it.
// The kubeconfig is only parsed; the tests never dial its server.
func kubeconfigPlane(name string) (*corev1.Secret, *etcdclusterv1alpha1.Dataplane) {
	const namespace = "test-ns"
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: name + "-kubeconfig", Namespace: namespace,
			UID: types.UID(name + "-uid"), ResourceVersion: "1",
		},
		Data: map[string][]byte{"kubeconfig": []byte(testKubeconfig)},
	}
	dp := &etcdclusterv1alpha1.Dataplane{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: etcdclusterv1alpha1.DataplaneSpec{
			KubeconfigSecret: etcdclusterv1alpha1.KubeconfigSecretReference{
				Name: secret.Name, Namespace: namespace,
			},
		},
	}
	return secret, dp
}

// TestDataplaneCacheKubeconfigCacheHitDoesNotRebuild pins the fast path: a
// cached Secret identity returns the cached client without parsing the
// kubeconfig or constructing another client.
func TestDataplaneCacheKubeconfigCacheHitDoesNotRebuild(t *testing.T) {
	secret, dp := kubeconfigPlane("kubeconfig-plane")
	local := fake.NewClientBuilder().WithObjects(secret).Build()

	cache := newDataplaneCache("", "")
	builds := 0
	cache.buildKubeconfig = func(*rest.Config) (client.Client, error) {
		builds++
		return fake.NewClientBuilder().Build(), nil
	}

	first, err := cache.dpClient(context.Background(), local, dp)
	if err != nil {
		t.Fatalf("first dpClient() error: %v", err)
	}
	second, err := cache.dpClient(context.Background(), local, dp)
	if err != nil {
		t.Fatalf("second dpClient() error: %v", err)
	}
	if builds != 1 {
		t.Errorf("client builds = %d, want 1 (the cache hit must not rebuild)", builds)
	}
	if first != second {
		t.Error("cache hit returned a different client")
	}
}

// TestDataplaneCachePlaneLimits covers --dataplane-qps/--dataplane-burst on
// both client builders: the STS path carries them on the awssts.Config, the
// kubeconfig path sets them on the parsed rest.Config. Unset keeps client-go's
// defaults (zero values).
func TestDataplaneCachePlaneLimits(t *testing.T) {
	limits := PlaneLimits{QPS: 50, Burst: 100}

	t.Run("sts", func(t *testing.T) {
		builder := &fakeSTSBuilder{client: fake.NewClientBuilder().Build(), endpoint: testEndpoint}
		cache := newDataplaneCache("us-east-2", "")
		cache.limits = limits
		cache.buildSTS = builder.build
		if _, err := cache.dpClient(context.Background(), nil, stsDataplane("", testRoleARN)); err != nil {
			t.Fatalf("dpClient() error: %v", err)
		}
		if got := builder.configs[0]; got.QPS != 50 || got.Burst != 100 {
			t.Errorf("awssts.Config QPS/Burst = %v/%d, want 50/100", got.QPS, got.Burst)
		}
	})

	t.Run("kubeconfig", func(t *testing.T) {
		cache := newDataplaneCache("", "")
		cache.limits = limits
		cfg, err := cache.kubeconfigRESTConfig([]byte(testKubeconfig))
		if err != nil {
			t.Fatalf("kubeconfigRESTConfig() error: %v", err)
		}
		if cfg.QPS != 50 || cfg.Burst != 100 {
			t.Errorf("rest.Config QPS/Burst = %v/%d, want 50/100", cfg.QPS, cfg.Burst)
		}
	})

	t.Run("unset", func(t *testing.T) {
		cfg, err := newDataplaneCache("", "").kubeconfigRESTConfig([]byte(testKubeconfig))
		if err != nil {
			t.Fatalf("kubeconfigRESTConfig() error: %v", err)
		}
		if cfg.QPS != 0 || cfg.Burst != 0 {
			t.Errorf("unset limits must leave the client-go defaults, got QPS/Burst %v/%d", cfg.QPS, cfg.Burst)
		}
	})
}
