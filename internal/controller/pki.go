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
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net"
	"slices"
	"strings"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	cmmeta "github.com/cert-manager/cert-manager/pkg/apis/meta/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
)

// PKI layout per quorum (ADR-0015), all ownerRef'd to the EtcdCluster:
//
//	Secret     <q>-ca-tls        (the quorum CA: created once by the operator,
//	                              never regenerated — ensureQuorumCA)
//	Issuer     <q>-issuer        (CA backed by <q>-ca-tls)
//	Certificate <q>-<dp>          (member serving cert, node-IP, pod-IP and
//	                              VIP SANs, server auth + client auth, secret <q>-<dp>-tls)
//	Certificate <q>-client        (consumer client cert, secret <q>-client-tls)
//
// issuerKind is the cert-manager IssuerRef kind every per-quorum issuer
// reference carries.
const issuerKind = "Issuer"

func clientSecretName(quorum string) string { return quorum + "-client-tls" }

func (r *EtcdClusterReconciler) ensurePKI(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement) (bool, error) {

	ca, err := r.ensureQuorumCA(ctx, q)
	if err != nil {
		return false, err
	}
	if err := r.retireLegacyCA(ctx, q); err != nil {
		return false, err
	}

	if err := r.ensureIssuer(ctx, q, &certmanagerv1.Issuer{
		ObjectMeta: metav1.ObjectMeta{Name: q.Name + "-issuer", Namespace: q.Namespace},
		Spec: certmanagerv1.IssuerSpec{IssuerConfig: certmanagerv1.IssuerConfig{
			CA: &certmanagerv1.CAIssuer{SecretName: q.Name + "-ca-tls"},
		}},
	}); err != nil {
		return false, err
	}

	// One serving certificate per member: SANs cover the member's node IP
	// (peers and clients connect there — ADR-0013), the node name, the
	// quorum VIP (clients reaching a member through the endpoint —
	// ADR-0010/0022), and the member's own pod IP (#42, ND12): two
	// members of one quorum on one plane peer pod-to-pod, so the peer
	// connection's source is the dialer's pod IP and etcd's peer
	// client-cert verification rejects an address no SAN names. A single
	// cert serves both listeners and the peer client-auth role. For
	// provider aws-nlb the VIP is the DNS name of the pool NLB holding the
	// quorum's listener, published in status.endpoint before PKI runs
	// (ADR-0031); spec.endpoint.host carries nothing then.
	vipSANs := endpointSANs(q.Spec.Endpoint)
	if q.Spec.Endpoint.Provider == etcdclusterv1alpha1.EndpointProviderAWSNLB {
		vipSANs = urlSANs(q.Status.Endpoint)
	}
	for _, p := range placements {
		member := p.Member
		// The node SANs follow the member's TARGET address (ADR-0036): the
		// observed node of a member awaiting adoption, or the new node of one
		// that moved, so the certificate is re-issued before the address is
		// adopted. The pod-IP SAN follows the live pod the same way: a member
		// not scheduled yet gets the VIP SANs alone — the pod mounts the
		// Secret from the start, so it must exist — and once its pod reports
		// an IP, the same drift check re-issues for it before adoption.
		dnsNames, ipAddresses := append([]string{}, vipSANs.dns...), append([]string{}, vipSANs.ips...)
		if p.targetNode() != "" {
			dnsNames = append([]string{p.targetNode()}, dnsNames...)
		}
		if p.targetIP() != "" {
			ipAddresses = append([]string{p.targetIP()}, ipAddresses...)
		}
		if p.ObservedPodIP != "" && p.ObservedPodIP != p.targetIP() {
			ipAddresses = append(ipAddresses, p.ObservedPodIP)
		}
		if err := r.ensureCertificate(ctx, q, &certmanagerv1.Certificate{
			ObjectMeta: metav1.ObjectMeta{Name: member, Namespace: q.Namespace},
			Spec: certmanagerv1.CertificateSpec{
				CommonName:  member,
				DNSNames:    dnsNames,
				IPAddresses: ipAddresses,
				Usages: []certmanagerv1.KeyUsage{
					certmanagerv1.UsageServerAuth,
					certmanagerv1.UsageClientAuth,
				},
				SecretName: member + "-tls",
				IssuerRef:  cmmeta.IssuerReference{Name: q.Name + "-issuer", Kind: issuerKind},
			},
		}); err != nil {
			return false, err
		}
	}

	if err := r.ensureCertificate(ctx, q, &certmanagerv1.Certificate{
		ObjectMeta: metav1.ObjectMeta{Name: q.Name + "-client", Namespace: q.Namespace},
		Spec: certmanagerv1.CertificateSpec{
			CommonName: q.Name + "-client",
			Usages:     []certmanagerv1.KeyUsage{certmanagerv1.UsageClientAuth},
			SecretName: clientSecretName(q.Name),
			IssuerRef:  cmmeta.IssuerReference{Name: q.Name + "-issuer", Kind: issuerKind},
		},
	}); err != nil {
		return false, err
	}

	// Readiness: every certificate must report Ready=True, and every member's
	// issued certificate must actually cover the member's target IP and its
	// pod's own IP. cert-manager keeps reporting Ready while it re-issues for
	// a changed spec, so the issued Secret is checked directly: a stale
	// certificate must never reach a member that is about to advertise a new
	// address (ADR-0036) or peer pod-to-pod with a same-plane sibling (#42,
	// ND12).
	names := []string{q.Name + "-client"}
	for _, p := range placements {
		names = append(names, p.Member)
	}
	for _, name := range names {
		var cert certmanagerv1.Certificate
		if err := r.Get(ctx, client.ObjectKey{Namespace: q.Namespace, Name: name}, &cert); err != nil {
			return false, err
		}
		if !certificateReady(&cert) {
			return false, nil
		}
	}
	for _, p := range placements {
		var ips []string
		for _, ip := range []string{p.targetIP(), p.ObservedPodIP} {
			if ip != "" && !slices.Contains(ips, ip) {
				ips = append(ips, ip)
			}
		}
		if len(ips) == 0 {
			continue
		}
		var secret corev1.Secret
		err := r.Get(ctx, client.ObjectKey{Namespace: q.Namespace, Name: p.Member + "-tls"}, &secret)
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		for _, ip := range ips {
			if !certCoversIP(secret.Data["tls.crt"], ip) {
				return false, nil
			}
		}
	}

	// Chain: every issued certificate must be signed by THIS quorum CA. The
	// CA is never regenerated, so a mismatch is a Secret left from another
	// CA (a quorum recreated under the same name before cleanup finished,
	// or a hand-edited Secret): delete it so cert-manager re-issues from
	// the current CA, and hold until it does. A member must never be
	// projected with a certificate its own quorum's clients reject.
	signed := []string{clientSecretName(q.Name)}
	for _, p := range placements {
		signed = append(signed, p.Member+"-tls")
	}
	chained := true
	for _, name := range signed {
		ok, err := r.chainsToCA(ctx, q, name, ca)
		if err != nil {
			return false, err
		}
		chained = chained && ok
	}
	return chained, nil
}

// placementMemberNames returns every member name the quorum has ever
// placed — current, target and remembered history — deduplicated: PKI
// teardown must clean the certificates and secrets of retired members
// too, and a member's name (not its plane) names them (ND11).
func placementMemberNames(q *etcdclusterv1alpha1.EtcdCluster) []string {
	seen := map[string]bool{}
	var names []string
	add := func(name string) {
		if name == "" || seen[name] {
			return
		}
		seen[name] = true
		names = append(names, name)
	}
	for _, pm := range q.Status.Placement.Current {
		add(pm.Member)
	}
	for _, pm := range q.Status.Placement.Target {
		add(pm.Member)
	}
	for _, km := range q.Status.KnownMembers {
		add(km.MemberName)
	}
	return names
}

// certCoversIP reports whether the PEM certificate lists ip among its IP SANs.
func certCoversIP(pemBytes []byte, ip string) bool {
	want := net.ParseIP(ip)
	if want == nil {
		return false
	}
	for block, rest := pem.Decode(pemBytes); block != nil; block, rest = pem.Decode(rest) {
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			continue
		}
		for _, have := range cert.IPAddresses {
			if have.Equal(want) {
				return true
			}
		}
		return false // the leaf is the first certificate in the chain
	}
	return false
}

func certificateReady(cert *certmanagerv1.Certificate) bool {
	for _, c := range cert.Status.Conditions {
		if c.Type == certmanagerv1.CertificateConditionReady {
			return c.Status == cmmeta.ConditionTrue
		}
	}
	return false
}

// endpointSANs splits the declared VIP host into the SAN kinds
// cert-manager needs: a DNS name goes to DNSNames, an IP literal to
// IPAddresses. The host is taken from the spec, not discovered from the
// load balancer, so the SAN stays stable across LB recreation.
func endpointSANs(ep etcdclusterv1alpha1.EndpointSpec) (out struct{ dns, ips []string }) {
	return hostSANs(ep.Host)
}

// urlSANs is endpointSANs for an already-rendered consumer URL, such as
// the aws-nlb status.endpoint (https://<nlb-dns>:<port>).
func urlSANs(rawURL string) (out struct{ dns, ips []string }) {
	host := strings.TrimPrefix(strings.TrimSpace(rawURL), "https://")
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	return hostSANs(host)
}

func hostSANs(raw string) (out struct{ dns, ips []string }) {
	host := strings.TrimSpace(raw)
	if host == "" {
		return
	}
	if net.ParseIP(host) != nil {
		out.ips = []string{host}
		return
	}
	out.dns = []string{host}
	return
}

// cleanupPKI removes the quorum's PKI explicitly: Certificates and
// Issuers first, then — only once they are actually gone — the issued
// Secrets. The ordering matters: deleting a target Secret wakes
// cert-manager, which re-issues it for as long as the Certificate still
// exists (it holds a finalizer through its own deletion), and cert-manager
// deliberately leaves issued Secrets behind otherwise.
func (r *EtcdClusterReconciler) cleanupPKI(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) error {
	issuers := []client.Object{
		&certmanagerv1.Issuer{ObjectMeta: metav1.ObjectMeta{Name: q.Name + "-issuer", Namespace: q.Namespace}},
	}
	members := placementMemberNames(q)
	certs := make([]client.Object, 0, 1+len(members))
	certs = append(certs,
		&certmanagerv1.Certificate{ObjectMeta: metav1.ObjectMeta{Name: q.Name + "-client", Namespace: q.Namespace}},
	)
	for _, member := range members {
		certs = append(certs, &certmanagerv1.Certificate{
			ObjectMeta: metav1.ObjectMeta{Name: member, Namespace: q.Namespace},
		})
	}
	for _, obj := range append(issuers, certs...) {
		if err := r.Delete(ctx, obj); client.IgnoreNotFound(err) != nil && !meta.IsNoMatchError(err) {
			return fmt.Errorf("deleting %s %s: %w", obj.GetObjectKind().GroupVersionKind().Kind, obj.GetName(), err)
		}
	}

	// Wait out cert-manager's finalizer so it cannot re-issue the Secrets.
	// A cluster without the cert-manager CRDs (removed, or a test plane)
	// has nothing of these kinds to wait out.
	deadline := time.Now().Add(90 * time.Second)
	for _, obj := range certs {
		key := client.ObjectKeyFromObject(obj)
		var probe certmanagerv1.Certificate
		for {
			err := r.Get(ctx, key, &probe)
			if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
				break
			}
			if err != nil {
				return fmt.Errorf("reading %s during cleanup: %w", obj.GetName(), err)
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("timed out waiting for certificate %s to be deleted", obj.GetName())
			}
			time.Sleep(2 * time.Second)
		}
	}

	// Member secrets for every member the quorum has EVER placed: a
	// stale secret from a retired member makes cert-manager serve the old
	// (dead-CA) certificate to the next generation instead of re-issuing.
	secrets := []string{q.Name + "-ca-tls", clientSecretName(q.Name)}
	for _, member := range placementMemberNames(q) {
		secrets = append(secrets, member+"-tls")
	}
	for _, name := range secrets {
		s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: q.Namespace}}
		if err := r.Delete(ctx, s); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("deleting secret %s: %w", name, err)
		}
	}
	return nil
}

func (r *EtcdClusterReconciler) ensureIssuer(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	desired *certmanagerv1.Issuer) error {
	var existing certmanagerv1.Issuer
	err := r.Get(ctx, client.ObjectKeyFromObject(desired), &existing)
	if apierrors.IsNotFound(err) {
		if err := controllerutil.SetControllerReference(q, desired, r.Scheme); err != nil {
			return err
		}
		return r.Create(ctx, desired)
	}
	if err != nil {
		return err
	}
	if equality.Semantic.DeepEqual(existing.Spec, desired.Spec) {
		return nil
	}
	existing.Spec = desired.Spec
	return r.Update(ctx, &existing)
}

func (r *EtcdClusterReconciler) ensureCertificate(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	desired *certmanagerv1.Certificate) error {
	var existing certmanagerv1.Certificate
	err := r.Get(ctx, client.ObjectKeyFromObject(desired), &existing)
	if apierrors.IsNotFound(err) {
		if err := controllerutil.SetControllerReference(q, desired, r.Scheme); err != nil {
			return err
		}
		return r.Create(ctx, desired)
	}
	if err != nil {
		return err
	}
	if equality.Semantic.DeepEqual(existing.Spec, desired.Spec) {
		return nil
	}
	existing.Spec = desired.Spec
	return r.Update(ctx, &existing)
}
