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
	port := ep.Port
	if port == 0 {
		port = 2379
	}
	return fmt.Sprintf("https://%s:%d", ep.Host, port)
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
