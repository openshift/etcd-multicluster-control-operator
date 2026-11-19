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
	"net"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/endpointalloc"
)

const (
	reasonEndpointReassigned     = "EndpointReassigned"
	reasonEndpointPortsExhausted = "EndpointPortsExhausted"
	reasonProviderError          = "ProviderError"
	reasonVIPReachable           = "VIPReachable"
	reasonVIPUnreachable         = "VIPUnreachable"

	endpointScheme = "https://"
	// probeNote qualifies every external-probe message: the probe reports,
	// it never gates.
	probeNote = "(reported, never required for QuorumHealthy)"
)

// endpointURL renders the consumer URL for a host and the port the operator
// assigned.
func endpointURL(host string, port int32) string {
	return endpointScheme + net.JoinHostPort(host, strconv.Itoa(int(port)))
}

// splitEndpoint parses a published consumer URL into its host and port.
func splitEndpoint(url string) (host string, port int32, ok bool) {
	h, p, err := net.SplitHostPort(strings.TrimPrefix(url, endpointScheme))
	if err != nil {
		return "", 0, false
	}
	n, err := strconv.ParseInt(p, 10, 32)
	if err != nil || n < 1 {
		return "", 0, false
	}
	return h, int32(n), true
}

// ownerKey is the allocator's owner key of an external quorum.
func ownerKey(q *etcdclusterv1alpha1.EtcdCluster) string {
	return q.Namespace + "/" + q.Name
}

// publishEndpoint is the one place status.endpoint and EndpointReady are
// written, for both providers: the assigned URL plus the provider's readiness
// verdict, persisted only when either changed.
func (r *EtcdClusterReconciler) publishEndpoint(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	endpoint string, cond metav1.Condition) error {

	cond.Type = etcdclusterv1alpha1.ConditionEndpointReady
	cond.ObservedGeneration = q.Generation
	changed := q.Status.Endpoint != endpoint
	q.Status.Endpoint = endpoint
	if meta.SetStatusCondition(&q.Status.Conditions, cond) {
		changed = true
	}
	if !changed {
		return nil
	}
	return r.persistStatus(ctx, q)
}

// ensureExternalEndpoint gives an external quorum its port on the declared VIP
// host, publishes status.endpoint and reports reachability with a TCP probe —
// the same check an L4 load balancer performs. EndpointReady is reported,
// never required for QuorumHealthy: a quorum whose VIP is down still has a
// healthy raft group. The VIP's owner reads the port from status.endpoint.
func (r *EtcdClusterReconciler) ensureExternalEndpoint(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) error {
	endpoint, reassigned, err := r.assignExternalEndpoint(ctx, q)
	if err != nil {
		return err
	}
	if reassigned {
		r.record(q, "Warning", reasonEndpointReassigned, fmt.Sprintf(
			"port %s on %s is held by an older quorum; this quorum's endpoint moved to %s",
			portOf(q.Status.Endpoint), q.Spec.Endpoint.Host, endpoint))
	}

	cond := metav1.Condition{
		Status:  metav1.ConditionTrue,
		Reason:  reasonVIPReachable,
		Message: fmt.Sprintf("endpoint %s answered a TCP probe %s", endpoint, probeNote),
	}
	if err := probeEndpoint(ctx, endpoint); err != nil {
		cond.Status = metav1.ConditionFalse
		cond.Reason = reasonVIPUnreachable
		cond.Message = fmt.Sprintf("endpoint %s did not answer a TCP probe: %v %s", endpoint, err, probeNote)
	}
	return r.publishEndpoint(ctx, q, endpoint, cond)
}

// portOf renders the port of a published URL for a message.
func portOf(url string) string {
	if _, p, ok := splitEndpoint(url); ok {
		return strconv.Itoa(int(p))
	}
	return "?"
}

// assignExternalEndpoint picks q's port on its declared host from the fleet's
// published endpoints (the store for the external provider): the port q
// already publishes there is kept — sticky — unless an older quorum holds it
// too, in which case q re-picks and reassigned is true. Two operators sharing
// one VIP host can race a first pick; the older object keeps the endpoint
// (ADR-0030 D7) and the newer one moves instead of parking. Quorums being
// deleted still count: their VIP frontends live until the object is gone.
func (r *EtcdClusterReconciler) assignExternalEndpoint(ctx context.Context,
	q *etcdclusterv1alpha1.EtcdCluster) (endpoint string, reassigned bool, err error) {

	host := q.Spec.Endpoint.Host
	var list etcdclusterv1alpha1.EtcdClusterList
	// The uncached reader: with --watch-namespace the cache sees only this
	// hub's namespace, but a VIP port is a fleet-wide fact.
	if err := r.freshReader().List(ctx, &list); err != nil {
		return "", false, fmt.Errorf("listing EtcdClusters: %w", err)
	}

	used := map[int32]string{}
	holders := map[int32]*etcdclusterv1alpha1.EtcdCluster{}
	for i := range list.Items {
		o := &list.Items[i]
		if o.Namespace == q.Namespace && o.Name == q.Name {
			continue
		}
		h, p, ok := splitEndpoint(o.Status.Endpoint)
		if !ok || h != host {
			continue
		}
		if prev, held := holders[p]; held && !newerThan(prev, o) {
			continue // keep the older holder of a contested port
		}
		holders[p] = o
		used[p] = ownerKey(o)
	}

	self := ownerKey(q)
	if h, mine, ok := splitEndpoint(q.Status.Endpoint); ok && h == host {
		if holder := holders[mine]; holder == nil || newerThan(holder, q) {
			used[mine] = self // q holds it, and is the older of any contenders
		} else {
			reassigned = true // an older quorum holds q's port
		}
	}

	rng := r.portRange()
	_, port, _, err := endpointalloc.Pick(
		[]endpointalloc.Host{{Name: host, Used: used}}, rng, self, false, 1)
	if err != nil {
		return "", false, fmt.Errorf("all %d ports of %s on %s are in use: %w", rng.Size(), rng, host, err)
	}
	return endpointURL(host, port), reassigned, nil
}

// reasonForEndpointError maps an endpoint-step failure to the EndpointReady
// reason it is reported under, and whether it is a pool/port exhaustion.
func reasonForEndpointError(q *etcdclusterv1alpha1.EtcdCluster, err error) string {
	if errors.Is(err, endpointalloc.ErrExhausted) {
		if q.Spec.Endpoint.Provider == etcdclusterv1alpha1.EndpointProviderAWSNLB {
			return reasonPoolExhausted
		}
		return reasonEndpointPortsExhausted
	}
	return reasonProviderError
}

// newerThan reports whether q is the newer of two conflicting quorums:
// creationTimestamp first, then namespace/name so simultaneous creations
// resolve deterministically.
func newerThan(q, o *etcdclusterv1alpha1.EtcdCluster) bool {
	if !q.CreationTimestamp.Equal(&o.CreationTimestamp) {
		return q.CreationTimestamp.After(o.CreationTimestamp.Time)
	}
	return q.Namespace+"/"+q.Name > o.Namespace+"/"+o.Name
}

// probeEndpoint opens a TCP connection to the VIP with a short deadline.
// A plain connect is the same check an L4 load balancer performs; TLS and
// client auth are exercised by the consumer, not here.
func probeEndpoint(ctx context.Context, url string) error {
	host, port, err := net.SplitHostPort(strings.TrimPrefix(url, "https://"))
	if err != nil {
		return err
	}
	d := net.Dialer{Timeout: probeTimeout}
	conn, err := d.DialContext(ctx, "tcp", net.JoinHostPort(host, port))
	if err != nil {
		return err
	}
	return conn.Close()
}
