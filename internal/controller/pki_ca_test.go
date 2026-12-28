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
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	cmmeta "github.com/cert-manager/cert-manager/pkg/apis/meta/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
)

// The quorum CA is the operator's (#36 CP-C, ADR-0015 amended): created
// once with an atomic Create, never regenerated, and every certificate
// the CA issuer signs is checked against it before PKI reports ready.
// cert-manager's self-signed CA Certificate re-generated the CA key
// whenever a stale cache saw its Secret missing (62 of 70 CP-C quorums
// were issued twice; one stranded with a member cert from the discarded
// CA) and would have rotated every CA at day 60 with no member restart.
var _ = Describe("Quorum CA (operator-owned)", func() {
	const caq = "caq"
	quorum := func() *etcdclusterv1alpha1.EtcdCluster {
		return &etcdclusterv1alpha1.EtcdCluster{
			ObjectMeta: metav1.ObjectMeta{Name: caq, Namespace: metav1.NamespaceDefault, UID: "caq-uid"},
			Spec: etcdclusterv1alpha1.EtcdClusterSpec{
				Members: 1, Endpoint: etcdclusterv1alpha1.EndpointSpec{Host: "vip.caq.local"},
				DeliveredVersion: fixtureDeliveredVersion,
			},
		}
	}
	scheme := func() *runtime.Scheme {
		s := runtime.NewScheme()
		Expect(etcdclusterv1alpha1.AddToScheme(s)).To(Succeed())
		Expect(certmanagerv1.AddToScheme(s)).To(Succeed())
		Expect(corev1.AddToScheme(s)).To(Succeed())
		return s
	}
	caSecretKey := client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: caq + "-ca-tls"}
	readCA := func(c client.Client) *x509.Certificate {
		var s corev1.Secret
		Expect(c.Get(ctx, caSecretKey, &s)).To(Succeed())
		block, _ := pem.Decode(s.Data[corev1.TLSCertKey])
		Expect(block).NotTo(BeNil())
		cert, err := x509.ParseCertificate(block.Bytes)
		Expect(err).NotTo(HaveOccurred())
		return cert
	}

	It("creates a self-signed ECDSA P-256 CA with a ten-year life, owned by the quorum, and no cert-manager CA objects", func() {
		s := scheme()
		c := fake.NewClientBuilder().WithScheme(s).Build()
		r := &EtcdClusterReconciler{Client: c, Scheme: s}
		_, err := r.ensurePKI(ctx, quorum(), nil)
		Expect(err).NotTo(HaveOccurred())

		var secret corev1.Secret
		Expect(c.Get(ctx, caSecretKey, &secret)).To(Succeed())
		Expect(secret.Type).To(Equal(corev1.SecretTypeTLS))
		Expect(secret.Data).To(HaveKey(corev1.TLSPrivateKeyKey))
		Expect(secret.Data[testCACertKey]).To(Equal(secret.Data[corev1.TLSCertKey]), "ca.crt is the CA itself, for the trust copies")
		Expect(secret.OwnerReferences).To(HaveLen(1))
		Expect(secret.OwnerReferences[0].Name).To(Equal(caq))

		ca := readCA(c)
		Expect(ca.IsCA).To(BeTrue())
		Expect(ca.Subject.CommonName).To(Equal(caq + "-ca"))
		Expect(ca.CheckSignatureFrom(ca)).To(Succeed(), "self-signed")
		pub, ok := ca.PublicKey.(*ecdsa.PublicKey)
		Expect(ok).To(BeTrue())
		Expect(pub.Curve).To(Equal(elliptic.P256()))
		Expect(ca.NotAfter.Sub(ca.NotBefore)).To(BeNumerically(">=", 10*365*24*time.Hour))
		Expect(ca.KeyUsage & x509.KeyUsageCertSign).NotTo(BeZero())

		err = c.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: caq + "-ca"}, &certmanagerv1.Certificate{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "no cert-manager CA Certificate to re-generate the key")
		err = c.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: caq + "-selfsigned"}, &certmanagerv1.Issuer{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "no self-signed Issuer")
		var issuer certmanagerv1.Issuer
		Expect(c.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: caq + "-issuer"}, &issuer)).To(Succeed())
		Expect(issuer.Spec.CA).NotTo(BeNil())
		Expect(issuer.Spec.CA.SecretName).To(Equal(caq+"-ca-tls"), "cert-manager still signs every leaf with it")
	})

	It("never replaces an existing CA: later passes, and concurrent passes, keep the first one", func() {
		s := scheme()
		c := fake.NewClientBuilder().WithScheme(s).Build()
		r := &EtcdClusterReconciler{Client: c, Scheme: s}
		_, err := r.ensurePKI(ctx, quorum(), nil)
		Expect(err).NotTo(HaveOccurred())
		first := readCA(c)

		_, err = r.ensurePKI(ctx, quorum(), nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(readCA(c).Raw).To(Equal(first.Raw))

		By("two passes that both read 'no CA' race the create; the loser adopts the winner's")
		c2 := fake.NewClientBuilder().WithScheme(s).Build()
		var created sync.Map
		racing := interceptor.NewClient(c2, interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if key == caSecretKey {
					if _, seen := created.Load("stale"); !seen {
						// Both passes see the CA missing (a stale read).
						return apierrors.NewNotFound(corev1.Resource("secrets"), key.Name)
					}
				}
				return cl.Get(ctx, key, obj, opts...)
			},
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				err := cl.Create(ctx, obj, opts...)
				if obj.GetName() == caq+"-ca-tls" && apierrors.IsAlreadyExists(err) {
					created.Store("stale", true)
				}
				return err
			},
		})
		ra := &EtcdClusterReconciler{Client: racing, Scheme: s}
		_, err = ra.ensurePKI(ctx, quorum(), nil)
		Expect(err).NotTo(HaveOccurred())
		winner := readCA(c2)
		_, err = ra.ensurePKI(ctx, quorum(), nil)
		Expect(err).NotTo(HaveOccurred(), "AlreadyExists is the loser adopting the existing CA, not an error")
		Expect(readCA(c2).Raw).To(Equal(winner.Raw), "the create never overwrites")
	})

	It("adopts a pre-#36 quorum's CA Secret unchanged and retires its cert-manager CA objects", func() {
		// A quorum created before the operator owned its CA has a
		// cert-manager-issued <q>-ca-tls and the <q>-ca Certificate +
		// <q>-selfsigned Issuer that made it. The Secret is adopted as-is —
		// its members already trust it — and the Certificate is removed so
		// cert-manager can never re-key it.
		s := scheme()
		legacyCA := newTestCA()
		legacyKey, err := x509.MarshalPKCS8PrivateKey(legacyCA.key)
		Expect(err).NotTo(HaveOccurred())
		c := fake.NewClientBuilder().WithScheme(s).WithObjects(
			&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: caq + "-ca-tls", Namespace: metav1.NamespaceDefault},
				Type:       corev1.SecretTypeTLS,
				Data: map[string][]byte{
					corev1.TLSCertKey:       legacyCA.certPEM,
					corev1.TLSPrivateKeyKey: pem.EncodeToMemory(&pem.Block{Type: pemTypePrivateKey, Bytes: legacyKey}),
					testCACertKey:           legacyCA.certPEM,
				},
			},
			&certmanagerv1.Certificate{ObjectMeta: metav1.ObjectMeta{Name: caq + "-ca", Namespace: metav1.NamespaceDefault}},
			&certmanagerv1.Issuer{ObjectMeta: metav1.ObjectMeta{Name: caq + "-selfsigned", Namespace: metav1.NamespaceDefault}},
		).Build()
		r := &EtcdClusterReconciler{Client: c, Scheme: s}
		_, err = r.ensurePKI(ctx, quorum(), nil)
		Expect(err).NotTo(HaveOccurred())

		Expect(readCA(c).Raw).To(Equal(legacyCA.cert.Raw), "the existing root is kept: its members already trust it")
		err = c.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: caq + "-ca"}, &certmanagerv1.Certificate{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the legacy CA Certificate is retired")
		err = c.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: caq + "-selfsigned"}, &certmanagerv1.Issuer{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the legacy self-signed Issuer is retired")
	})

	Context("every issued certificate chains to the CA (the backstop)", func() {
		ready := func(name string) *certmanagerv1.Certificate {
			return &certmanagerv1.Certificate{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault},
				Status: certmanagerv1.CertificateStatus{Conditions: []certmanagerv1.CertificateCondition{
					{Type: certmanagerv1.CertificateConditionReady, Status: cmmeta.ConditionTrue},
				}},
			}
		}
		member := memberName(caq, "cap")
		p := memberPlacement{Quorum: caq, Member: member, DataPlane: "cap", ObservedNodeName: "n1", ObservedNodeIP: "10.2.2.1"}

		// build returns a fully issued PKI (issuedByQuorumCA), then re-signs
		// the member or client leaf with a foreign CA when one is given.
		build := func(memberSigner, clientSigner *testCA) (*EtcdClusterReconciler, client.Client) {
			r := issuedByQuorumCA(scheme(), quorum(), member, ready, "10.2.2.1")
			for name, signer := range map[string]*testCA{member + "-tls": memberSigner, caq + "-client-tls": clientSigner} {
				if signer == nil {
					continue
				}
				var sec corev1.Secret
				Expect(r.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: name}, &sec)).To(Succeed())
				sec.Data[testCertKey] = signer.sign("10.2.2.1")
				sec.Data[testCACertKey] = signer.certPEM
				Expect(r.Update(ctx, &sec)).To(Succeed())
			}
			return r, r.Client
		}

		It("is ready when the member and client certificates chain to the current CA", func() {
			r, _ := build(nil, nil)
			ok, err := r.ensurePKI(ctx, quorum(), []memberPlacement{p})
			Expect(err).NotTo(HaveOccurred())
			Expect(ok).To(BeTrue())
		})

		It("re-issues a member certificate signed by another CA and is not ready until it chains", func() {
			r, c := build(newTestCA(), nil)
			ok, err := r.ensurePKI(ctx, quorum(), []memberPlacement{p})
			Expect(err).NotTo(HaveOccurred())
			Expect(ok).To(BeFalse(), "a member serving a discarded CA's certificate must never be adopted")
			err = c.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: member + "-tls"}, &corev1.Secret{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the stale Secret is deleted so cert-manager re-issues from the current CA")
		})

		It("re-issues a client certificate signed by another CA", func() {
			r, c := build(nil, newTestCA())
			ok, err := r.ensurePKI(ctx, quorum(), []memberPlacement{p})
			Expect(err).NotTo(HaveOccurred())
			Expect(ok).To(BeFalse())
			err = c.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceDefault, Name: caq + "-client-tls"}, &corev1.Secret{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue())
		})
	})
})

// testCA is a throwaway CA for signing test leaves.
type testCA struct {
	cert    *x509.Certificate
	key     *ecdsa.PrivateKey
	certPEM []byte
}

func newTestCA() *testCA {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	Expect(err).NotTo(HaveOccurred())
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(7), Subject: pkix.Name{CommonName: "other-ca"},
		NotBefore: time.Now(), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	Expect(err).NotTo(HaveOccurred())
	cert, err := x509.ParseCertificate(der)
	Expect(err).NotTo(HaveOccurred())
	return &testCA{cert: cert, key: key, certPEM: pem.EncodeToMemory(&pem.Block{Type: pemTypeCertificate, Bytes: der})}
}

// loadTestCA reads the operator-created CA Secret back as a signer.
func loadTestCA(c client.Client, key client.ObjectKey) *testCA {
	var s corev1.Secret
	Expect(c.Get(ctx, key, &s)).To(Succeed())
	block, _ := pem.Decode(s.Data[corev1.TLSCertKey])
	cert, err := x509.ParseCertificate(block.Bytes)
	Expect(err).NotTo(HaveOccurred())
	kb, _ := pem.Decode(s.Data[corev1.TLSPrivateKeyKey])
	k, err := x509.ParsePKCS8PrivateKey(kb.Bytes)
	Expect(err).NotTo(HaveOccurred())
	return &testCA{cert: cert, key: k.(*ecdsa.PrivateKey), certPEM: s.Data[corev1.TLSCertKey]}
}

// sign issues a leaf with the given IP SANs.
func (ca *testCA) sign(ips ...string) []byte {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	Expect(err).NotTo(HaveOccurred())
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), NotBefore: time.Now(), NotAfter: time.Now().Add(time.Hour)}
	for _, ip := range ips {
		tmpl.IPAddresses = append(tmpl.IPAddresses, net.ParseIP(ip))
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	Expect(err).NotTo(HaveOccurred())
	return pem.EncodeToMemory(&pem.Block{Type: pemTypeCertificate, Bytes: der})
}
