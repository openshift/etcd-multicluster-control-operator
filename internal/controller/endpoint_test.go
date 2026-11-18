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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Endpoint reporting", func() {
	DescribeTable("endpointURL",
		func(host string, port int32, want string) {
			Expect(endpointURL(host, port)).To(Equal(want))
		},
		Entry("renders a DNS host with the assigned port", fixtureVIPHost, int32(2379), "https://cluster1-vip.quorum.local:2379"),
		Entry("renders an IP host with the assigned port", fixtureEndpointIP, int32(22379), "https://10.0.0.5:22379"),
		Entry("brackets an IPv6 host", "fd00::5", int32(2380), "https://[fd00::5]:2380"),
	)

	DescribeTable("splitEndpoint",
		func(url, wantHost string, wantPort int32, wantOK bool) {
			host, port, ok := splitEndpoint(url)
			Expect(ok).To(Equal(wantOK))
			Expect(host).To(Equal(wantHost))
			Expect(port).To(Equal(wantPort))
		},
		Entry("a DNS URL", "https://eqo-vip-1.elb.us-east-1.amazonaws.com:2381", "eqo-vip-1.elb.us-east-1.amazonaws.com", int32(2381), true),
		Entry("an IP URL", "https://10.0.0.5:22379", "10.0.0.5", int32(22379), true),
		Entry("an IPv6 URL round-trips endpointURL", endpointURL("fd00::5", 2380), "fd00::5", int32(2380), true),
		Entry("an empty endpoint", "", "", int32(0), false),
		Entry("a URL without a port", "https://cluster1-vip.quorum.local", "", int32(0), false),
		Entry("a non-numeric port", "https://host:abc", "", int32(0), false),
		Entry("port zero", "https://host:0", "", int32(0), false),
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
		Entry("extracts an IP VIP", "https://10.0.0.5:22379", nil, []string{fixtureEndpointIP}),
		Entry("tolerates an empty endpoint", "", nil, nil),
	)

	It("probes a listening TCP endpoint successfully", func() {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() { _ = l.Close() })
		Expect(probeEndpoint(ctx, "https://"+l.Addr().String())).To(Succeed())
	})

	It("fails to probe a closed port", func() {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		Expect(err).NotTo(HaveOccurred())
		addr := l.Addr().String()
		Expect(l.Close()).To(Succeed())
		Expect(probeEndpoint(ctx, "https://"+addr)).NotTo(Succeed())
	})

	It("fails to probe a URL without a port", func() {
		Expect(probeEndpoint(ctx, "https://cluster1-vip.quorum.local")).NotTo(Succeed())
	})
})
