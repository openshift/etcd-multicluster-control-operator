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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
)

var _ = Describe("Member serving certificates", func() {
	placements := []memberPlacement{{
		Quorum: "cluster1", DataPlane: "dp1", NodeName: "dp1-control-plane", NodeIP: "172.18.0.2",
	}}

	quorumWithVIP := func(host string) *etcdclusterv1alpha1.EtcdCluster {
		return &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "cluster1", Namespace: "default"},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members:     1,
				Image:       "quay.io/openshift/origin-etcd@sha256:b525b63b604620a2b6c851917f220c12d3dfe46f35fe8d98ed86e89d2abbf8e5",
				EtcdVersion: "3.6.16",
				Endpoint: etcdclusterv1alpha1.EndpointSpec{
					Host: host,
					Port: 22379,
				},
				DataPlanes: []etcdclusterv1alpha1.DataPlaneRef{{
					Name: "dp1", KubeconfigSecret: etcdclusterv1alpha1.KubeconfigSecretRef{Name: "dp1-kubeconfig"},
				}},
			},
		}
	}

	DescribeTable("carries the quorum VIP alongside the node identity",
		func(vipHost string, wantDNS, wantIPs []string) {
			scheme := runtime.NewScheme()
			Expect(etcdclusterv1alpha1.AddToScheme(scheme)).To(Succeed())
			Expect(certmanagerv1.AddToScheme(scheme)).To(Succeed())
			fakeClient := fake.NewClientBuilder().WithScheme(scheme).Build()

			By("ensuring PKI for a quorum declaring this VIP host")
			r := &EtcdClusterReconciler{Client: fakeClient, Scheme: scheme}
			_, err := r.ensurePKI(ctx, quorumWithVIP(vipHost), placements)
			Expect(err).NotTo(HaveOccurred())

			By("reading back the member serving certificate")
			cert := &certmanagerv1.Certificate{}
			err = fakeClient.Get(ctx, client.ObjectKey{Namespace: "default", Name: "cluster1-dp1"}, cert)
			Expect(err).NotTo(HaveOccurred())
			Expect(cert.Spec.DNSNames).To(ConsistOf(append([]string{"dp1-control-plane"}, wantDNS...)))
			Expect(cert.Spec.IPAddresses).To(ConsistOf(append([]string{"172.18.0.2"}, wantIPs...)))
		},
		Entry("a DNS-name VIP lands in DNSNames",
			"cluster1-vip.quorum.local", []string{"cluster1-vip.quorum.local"}, nil),
		Entry("an IP-literal VIP lands in IPAddresses",
			"10.0.0.5", nil, []string{"10.0.0.5"}),
	)
})
