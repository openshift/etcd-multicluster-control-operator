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
	"net"
	"strings"
	"time"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
)

// endpointURL renders the single stable client URL from the spec. The
// port mirrors the CRD default so the published URL always carries an
// explicit port.
func endpointURL(ep etcdclusterv1alpha1.EndpointSpec) string {
	return fmt.Sprintf("https://%s:%d", ep.Host, endpointPort(ep))
}

// endpointPort returns the declared client port, mirroring the CRD
// default so the published URL always carries an explicit port.
func endpointPort(ep etcdclusterv1alpha1.EndpointSpec) int32 {
	if ep.Port == 0 {
		return 2379
	}
	return ep.Port
}

// endpointDescription names a quorum's endpoint for conditions and
// events. An aws-nlb quorum has no spec host; once published, its
// status.endpoint carries the resolved NLB URL.
func endpointDescription(q *etcdclusterv1alpha1.EtcdCluster) string {
	if q.Spec.Endpoint.Provider != etcdclusterv1alpha1.EndpointProviderAWSNLB {
		return endpointURL(q.Spec.Endpoint)
	}
	if q.Status.Endpoint != "" {
		return q.Status.Endpoint
	}
	return fmt.Sprintf("port %d on the fleet NLB", endpointPort(q.Spec.Endpoint))
}

// endpointPortConflict returns a live quorum that would share q's
// listener, when q is the newer of the two. Two clusters sharing one VIP
// host:port (or one aws-nlb listener port) would interleave their members
// behind the same listener, so the older object keeps the endpoint and
// the newer reports EndpointReady=False/PortConflict and waits
// (ADR-0030). The older object is never touched.
func (r *EtcdClusterReconciler) endpointPortConflict(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) (*etcdclusterv1alpha1.EtcdCluster, error) {
	var list etcdclusterv1alpha1.EtcdClusterList
	// The uncached reader: with --watch-namespace the cache sees only this
	// hub's namespace, but a VIP port collision is a fleet-wide fact.
	if err := r.freshReader().List(ctx, &list); err != nil {
		return nil, fmt.Errorf("listing EtcdClusters: %w", err)
	}
	for i := range list.Items {
		o := &list.Items[i]
		if o.Namespace == q.Namespace && o.Name == q.Name {
			continue
		}
		if !o.DeletionTimestamp.IsZero() {
			continue
		}
		if !endpointConflict(q, o) {
			continue
		}
		if newerThan(q, o) {
			return o, nil
		}
	}
	return nil, nil
}

// endpointConflict reports whether two quorums would share one listener.
// External quorums collide on the declared host:port. aws-nlb quorums all
// front one fleet NLB, so their collision key is the listener port
// (status.endpoint carries the same DNS name for each). A mixed pair
// collides only when both published URLs are known and equal — an
// external quorum declaring the NLB DNS by hand.
func endpointConflict(q, o *etcdclusterv1alpha1.EtcdCluster) bool {
	qNLB := q.Spec.Endpoint.Provider == etcdclusterv1alpha1.EndpointProviderAWSNLB
	oNLB := o.Spec.Endpoint.Provider == etcdclusterv1alpha1.EndpointProviderAWSNLB
	switch {
	case qNLB && oNLB:
		if q.Status.Endpoint != "" && o.Status.Endpoint != "" {
			return q.Status.Endpoint == o.Status.Endpoint
		}
		return endpointPort(q.Spec.Endpoint) == endpointPort(o.Spec.Endpoint)
	case qNLB != oNLB:
		return q.Status.Endpoint != "" && q.Status.Endpoint == o.Status.Endpoint
	default:
		return endpointURL(q.Spec.Endpoint) == endpointURL(o.Spec.Endpoint)
	}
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
func probeEndpoint(ctx context.Context, url string, timeout time.Duration) error {
	host, port, err := net.SplitHostPort(strings.TrimPrefix(url, "https://"))
	if err != nil {
		return err
	}
	d := net.Dialer{Timeout: timeout}
	conn, err := d.DialContext(ctx, "tcp", net.JoinHostPort(host, port))
	if err != nil {
		return err
	}
	return conn.Close()
}
