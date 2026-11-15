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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	cmmeta "github.com/cert-manager/cert-manager/pkg/apis/meta/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
)

var _ = Describe("Member serving certificate follows the target address (ADR-0036)", func() {
	const (
		pq    = "pkq"
		pplan = "pkp"
		vip   = "vip.pkq.local"
	)
	addr := func(i int) string { return fmt.Sprintf("10.1.1.%d", i) }
	node := func(i int) string { return fmt.Sprintf("pk-n%d", i) }
	quorum := &etcdclusterv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: pq, Namespace: metav1.NamespaceDefault},
		Spec: etcdclusterv1alpha1.EtcdClusterSpec{
			Members: 1, Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: vip, Port: 22379},
			DeliveredVersion: fixtureDeliveredVersion,
		},
	}
	scheme := func() *runtime.Scheme {
		s := runtime.NewScheme()
		Expect(etcdclusterv1alpha1.AddToScheme(s)).To(Succeed())
		Expect(certmanagerv1.AddToScheme(s)).To(Succeed())
		Expect(corev1.AddToScheme(s)).To(Succeed())
		return s
	}

	issue := func(p memberPlacement) *certmanagerv1.Certificate {
		s := scheme()
		c := fake.NewClientBuilder().WithScheme(s).Build()
		r := &EtcdClusterReconciler{Client: c, Scheme: s}
		_, err := r.ensurePKI(ctx, quorum, []memberPlacement{p})
		Expect(err).NotTo(HaveOccurred())
		cert := &certmanagerv1.Certificate{}
		Expect(c.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: memberName(pq, pplan)}, cert)).To(Succeed())
		return cert
	}

	It("issues a member that is not scheduled yet the VIP names alone, so its pod can mount the Secret", func() {
		cert := issue(memberPlacement{Quorum: pq, Member: memberName(pq, pplan), DataPlane: pplan})
		Expect(cert.Spec.DNSNames).To(ConsistOf(vip))
		Expect(cert.Spec.IPAddresses).To(BeEmpty())
	})

	It("issues for the observed node before the address is adopted", func() {
		cert := issue(memberPlacement{Quorum: pq, Member: memberName(pq, pplan), DataPlane: pplan, ObservedNodeName: node(1), ObservedNodeIP: addr(1)})
		Expect(cert.Spec.DNSNames).To(ConsistOf(node(1), vip))
		Expect(cert.Spec.IPAddresses).To(ConsistOf(addr(1)))
	})

	It("re-issues for the new node when the member moved", func() {
		cert := issue(memberPlacement{
			Quorum: pq, Member: memberName(pq, pplan), DataPlane: pplan, NodeName: node(1), NodeIP: addr(1),
			ObservedNodeName: node(2), ObservedNodeIP: addr(2), PVCBacked: true,
		})
		Expect(cert.Spec.IPAddresses).To(ConsistOf(addr(2)))
		Expect(cert.Spec.DNSNames).To(ConsistOf(node(2), vip))
	})

	It("keeps the adopted node's names for a hostPath member observed elsewhere", func() {
		cert := issue(memberPlacement{
			Quorum: pq, Member: memberName(pq, pplan), DataPlane: pplan, NodeName: node(1), NodeIP: addr(1),
			ObservedNodeName: node(2), ObservedNodeIP: addr(2),
		})
		Expect(cert.Spec.IPAddresses).To(ConsistOf(addr(1)))
	})

	It("issues a member whose pod is gone the node IP only, with no empty SAN (#42, ND12)", func() {
		cert := issue(memberPlacement{
			Quorum: pq, Member: memberName(pq, pplan), DataPlane: pplan, NodeName: node(1), NodeIP: addr(1),
			ObservedNodeName: node(1), ObservedNodeIP: addr(1),
		})
		Expect(cert.Spec.IPAddresses).To(ConsistOf(addr(1)))
		Expect(cert.Spec.DNSNames).To(ConsistOf(node(1), vip))
	})

	It("carries the pod IP next to the node IP, and a pod-IP change alone re-issues (#42, ND12)", func() {
		s := scheme()
		base := fake.NewClientBuilder().WithScheme(s).Build()
		updates := 0
		c := interceptor.NewClient(base, interceptor.Funcs{
			Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if _, ok := obj.(*certmanagerv1.Certificate); ok {
					updates++
				}
				return cl.Update(ctx, obj, opts...)
			},
		})
		r := &EtcdClusterReconciler{Client: c, Scheme: s}
		scheduled := memberPlacement{
			Quorum: pq, Member: memberName(pq, pplan), DataPlane: pplan,
			ObservedNodeName: node(1), ObservedNodeIP: addr(1), ObservedPodIP: "10.244.1.5",
		}

		By("issuing node IP and pod IP together")
		_, err := r.ensurePKI(ctx, quorum, []memberPlacement{scheduled})
		Expect(err).NotTo(HaveOccurred())
		cert := &certmanagerv1.Certificate{}
		Expect(c.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: memberName(pq, pplan)}, cert)).To(Succeed())
		Expect(cert.Spec.IPAddresses).To(ConsistOf(addr(1), "10.244.1.5"))
		Expect(cert.Spec.DNSNames).To(ConsistOf(node(1), vip))

		By("a no-change pass re-issues nothing")
		_, err = r.ensurePKI(ctx, quorum, []memberPlacement{scheduled})
		Expect(err).NotTo(HaveOccurred())
		Expect(c.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: memberName(pq, pplan)}, cert)).To(Succeed())
		Expect(cert.Spec.IPAddresses).To(ConsistOf(addr(1), "10.244.1.5"))

		By("a pod-IP change alone re-issues, like a node change does")
		rescheduled := scheduled
		rescheduled.ObservedPodIP = "10.244.1.6"
		_, err = r.ensurePKI(ctx, quorum, []memberPlacement{rescheduled})
		Expect(err).NotTo(HaveOccurred())
		Expect(c.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: memberName(pq, pplan)}, cert)).To(Succeed())
		Expect(cert.Spec.IPAddresses).To(ConsistOf(addr(1), "10.244.1.6"))
		Expect(updates).To(Equal(1), "one spec update: the pod-IP change, nothing else")
	})

	It("is not ready until the ISSUED certificate covers the target IP, whatever cert-manager reports", func() {
		s := scheme()
		ready := func(name string) *certmanagerv1.Certificate {
			return &certmanagerv1.Certificate{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault},
				Status: certmanagerv1.CertificateStatus{Conditions: []certmanagerv1.CertificateCondition{
					{Type: certmanagerv1.CertificateConditionReady, Status: cmmeta.ConditionTrue},
				}},
			}
		}
		p := memberPlacement{Quorum: pq, Member: memberName(pq, pplan), DataPlane: pplan, ObservedNodeName: node(1), ObservedNodeIP: addr(2)}
		build := func(issuedFor string) *EtcdClusterReconciler {
			secret := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: memberName(pq, pplan) + "-tls", Namespace: metav1.NamespaceDefault},
				Data:       map[string][]byte{testCertKey: testLeafCert(issuedFor)},
			}
			c := fake.NewClientBuilder().WithScheme(s).
				WithObjects(ready(pq+"-ca"), ready(pq+"-client"), ready(memberName(pq, pplan)), secret).Build()
			return &EtcdClusterReconciler{Client: c, Scheme: s}
		}

		ok, err := build(addr(1)).ensurePKI(ctx, quorum, []memberPlacement{p})
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeFalse(), "the certificate still names the old node: the member must not adopt the new address yet")

		ok, err = build(addr(2)).ensurePKI(ctx, quorum, []memberPlacement{p})
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeTrue())
	})

	It("is not ready until the ISSUED certificate covers the pod IP too (#42, ND12)", func() {
		s := scheme()
		ready := func(name string) *certmanagerv1.Certificate {
			return &certmanagerv1.Certificate{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault},
				Status: certmanagerv1.CertificateStatus{Conditions: []certmanagerv1.CertificateCondition{
					{Type: certmanagerv1.CertificateConditionReady, Status: cmmeta.ConditionTrue},
				}},
			}
		}
		p := memberPlacement{Quorum: pq, Member: memberName(pq, pplan), DataPlane: pplan,
			ObservedNodeName: node(1), ObservedNodeIP: addr(1), ObservedPodIP: "10.244.1.5"}
		build := func(issuedFor ...string) *EtcdClusterReconciler {
			secret := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: memberName(pq, pplan) + "-tls", Namespace: metav1.NamespaceDefault},
				Data:       map[string][]byte{testCertKey: testLeafCert(issuedFor...)},
			}
			c := fake.NewClientBuilder().WithScheme(s).
				WithObjects(ready(pq+"-ca"), ready(pq+"-client"), ready(memberName(pq, pplan)), secret).Build()
			return &EtcdClusterReconciler{Client: c, Scheme: s}
		}

		ok, err := build(addr(1)).ensurePKI(ctx, quorum, []memberPlacement{p})
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeFalse(), "the certificate covers the node IP but not the pod the member peers pod-to-pod from")

		ok, err = build(addr(1), "10.244.1.5").ensurePKI(ctx, quorum, []memberPlacement{p})
		Expect(err).NotTo(HaveOccurred())
		Expect(ok).To(BeTrue())
	})
})

// testLeafCert returns a PEM self-signed certificate with the given IP SANs.
func testLeafCert(ips ...string) []byte {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	Expect(err).NotTo(HaveOccurred())
	sans := make([]net.IP, 0, len(ips))
	for _, ip := range ips {
		sans = append(sans, net.ParseIP(ip))
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: time.Now(), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: sans,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	Expect(err).NotTo(HaveOccurred())
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}
