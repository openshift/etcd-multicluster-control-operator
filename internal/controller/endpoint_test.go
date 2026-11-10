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
	"net"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
)

var _ = Describe("Endpoint reporting", func() {
	DescribeTable("endpointURL",
		func(ep etcdclusterv1alpha1.EndpointSpec, want string) {
			Expect(endpointURL(ep)).To(Equal(want))
		},
		Entry("defaults the port to 2379",
			etcdclusterv1alpha1.EndpointSpec{Host: "cluster1-vip.quorum.local"}, "https://cluster1-vip.quorum.local:2379"),
		Entry("keeps an explicit port",
			etcdclusterv1alpha1.EndpointSpec{Host: "10.0.0.5", Port: 22379}, "https://10.0.0.5:22379"),
	)

	DescribeTable("urlSANs",
		func(url string, wantDNS, wantIP []string) {
			sans := urlSANs(url)
			Expect(sans.dns).To(Equal(wantDNS))
			Expect(sans.ips).To(Equal(wantIP))
		},
		Entry("extracts the DNS name from an aws-nlb URL",
			"https://eqo-vip-0123456789abcdef.elb.us-east-1.amazonaws.com:2379",
			[]string{"eqo-vip-0123456789abcdef.elb.us-east-1.amazonaws.com"}, nil),
		Entry("extracts an IP VIP", "https://10.0.0.5:22379", nil, []string{"10.0.0.5"}),
		Entry("tolerates an empty endpoint", "", nil, nil),
	)

	It("probes a listening TCP endpoint successfully", func() {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() { _ = l.Close() })
		Expect(probeEndpoint(ctx, "https://"+l.Addr().String(), 2*time.Second)).To(Succeed())
	})

	It("fails to probe a closed port", func() {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		Expect(err).NotTo(HaveOccurred())
		addr := l.Addr().String()
		Expect(l.Close()).To(Succeed())
		Expect(probeEndpoint(ctx, "https://"+addr, 2*time.Second)).NotTo(Succeed())
	})

	It("fails to probe a URL without a port", func() {
		Expect(probeEndpoint(ctx, "https://cluster1-vip.quorum.local", 2*time.Second)).NotTo(Succeed())
	})
})
