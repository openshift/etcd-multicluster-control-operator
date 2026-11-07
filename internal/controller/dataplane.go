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
	"fmt"
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	quorumv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-quorum-operator-control/api/v1alpha1"
	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-quorum-operator-member/api/v1alpha1"
)

// Member placement facts resolved from a data plane (ADR-0013: node-IP
// addressing; single control-plane node in the MVP harness).
type memberPlacement struct {
	DataPlane string
	NodeName  string
	NodeIP    string
}

const (
	memberClientPort = 12379
	memberPeerPort   = 12380
)

func memberName(quorum, dataPlane string) string { return quorum + "-" + dataPlane }

// dataplaneCache caches per-data-plane clients built from kubeconfig
// Secrets (ADR-0014), keyed by the Secret's resourceVersion so rotation
// rebuilds the client.
type dataplaneCache struct {
	mu      sync.Mutex
	scheme  *runtime.Scheme
	clients map[string]cachedClient
}

type cachedClient struct {
	rv     string
	client client.Client
}

func newDataplaneCache() *dataplaneCache {
	return &dataplaneCache{scheme: remoteScheme(), clients: map[string]cachedClient{}}
}

// remoteScheme is the API surface control needs on data planes: core
// (nodes, secrets, namespaces) and QuorumMember.
func remoteScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
		panic(err)
	}
	if err := memberv1alpha1.AddToScheme(s); err != nil {
		panic(err)
	}
	return s
}

// dpClient returns a cached client for the data plane, rebuilding it when
// the kubeconfig Secret changed.
func (c *dataplaneCache) dpClient(ctx context.Context, local client.Client,
	namespace string, dp quorumv1alpha1.DataPlaneRef) (client.Client, error) {
	key := dp.KubeconfigSecret.Key
	if key == "" {
		key = "kubeconfig"
	}

	var secret corev1.Secret
	if err := local.Get(ctx, client.ObjectKey{Namespace: namespace, Name: dp.KubeconfigSecret.Name}, &secret); err != nil {
		return nil, fmt.Errorf("reading kubeconfig secret %s/%s: %w", namespace, dp.KubeconfigSecret.Name, err)
	}
	raw, ok := secret.Data[key]
	if !ok || len(raw) == 0 {
		return nil, fmt.Errorf("kubeconfig secret %s/%s has no key %q", namespace, dp.KubeconfigSecret.Name, key)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if cached, ok := c.clients[dp.Name]; ok && cached.rv == secret.ResourceVersion {
		return cached.client, nil
	}

	cfg, err := clientcmd.RESTConfigFromKubeConfig(raw)
	if err != nil {
		return nil, fmt.Errorf("parsing kubeconfig for %s: %w", dp.Name, err)
	}
	remote, err := client.New(cfg, client.Options{Scheme: c.scheme})
	if err != nil {
		return nil, fmt.Errorf("building client for %s: %w", dp.Name, err)
	}
	c.clients[dp.Name] = cachedClient{rv: secret.ResourceVersion, client: remote}
	return remote, nil
}

// resolvePlacements builds the client for every data plane and resolves
// its control-plane node (name + internal IPv4) — the node the member pod
// pins to and whose IP is the advertised address (ADR-0016).
func (r *EtcdQuorumReconciler) resolvePlacements(ctx context.Context, q *quorumv1alpha1.EtcdQuorum) ([]memberPlacement, error) {
	placements := make([]memberPlacement, 0, len(q.Spec.DataPlanes))
	for _, dp := range q.Spec.DataPlanes {
		remote, err := r.dataplane.dpClient(ctx, r.Client, q.Namespace, dp)
		if err != nil {
			return nil, err
		}
		var nodes corev1.NodeList
		if err := remote.List(ctx, &nodes,
			client.MatchingLabels{"node-role.kubernetes.io/control-plane": ""}); err != nil {
			return nil, fmt.Errorf("listing control-plane nodes on %s: %w", dp.Name, err)
		}
		if len(nodes.Items) == 0 {
			return nil, fmt.Errorf("no control-plane node found on %s", dp.Name)
		}
		node := nodes.Items[0]
		ip := ""
		for _, a := range node.Status.Addresses {
			if a.Type == corev1.NodeInternalIP && ip == "" {
				ip = a.Address
			}
		}
		if ip == "" {
			return nil, fmt.Errorf("node %s on %s has no internal IP", node.Name, dp.Name)
		}
		placements = append(placements, memberPlacement{
			DataPlane: dp.Name, NodeName: node.Name, NodeIP: ip,
		})
	}
	return placements, nil
}

// cleanupDataplanes removes projected resources; implemented with the
// projection milestone (M6). Referenced by the finalizer path.
func (r *EtcdQuorumReconciler) cleanupDataplanes(ctx context.Context, q *quorumv1alpha1.EtcdQuorum) error {
	// Projected QuorumMembers/namespaces are removed in M6; the MVP
	// currently removes only what ownerRefs already garbage-collect.
	return nil
}
