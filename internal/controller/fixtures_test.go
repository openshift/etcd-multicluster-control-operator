// Shared fixture values for the control-operator controller suite.
//
// These are the literals the fixtures repeat: the pinned origin-etcd image
// digest, the etcd version that goes with it, the standard data-plane names,
// the VIP the quorums are fronted by, and the evacuation-plane name the
// drain suites use. Naming them once keeps a fixture edit to a single line
// and keeps the linter's repeated-string check meaningful.
package controller

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	. "github.com/onsi/gomega"

	"github.com/openshift/etcd-multicluster-control-operator/internal/fleet"
)

const (
	// fixtureImage is the pinned composed-index digest (the V2 rung of the
	// superproject's committed cache) the fixtures carry. Its value is
	// irrelevant to reconcile assertions; its presence is not.
	fixtureImage = "kind-registry:5000/etcd-payload@sha256:35ff01f47f14cc9f732b3da4d9be9d16281d9c5750a45c6f019a761a17bd06a4"
	// fixtureVersion is the etcd version asserted in fixtures and status:
	// the measured version of the pinned digest.
	fixtureVersion = "3.6.16"
	// fixtureDeliveredVersion is the delivered rung the fixtures carry:
	// the OCP release (5.0.4, etcd 3.6.16) the pinned digest belongs to.
	fixtureDeliveredVersion = "5.0.4"
	// fixtureDP1..fixtureDP4 are the data planes the fixtures place quorums
	// on, named so a list of them reads as placement rather than strings.
	fixtureDP1 = "dp1"
	fixtureDP2 = "dp2"
	fixtureDP3 = "dp3"
	fixtureDP4 = "dp4"
	// fixtureEvacDP1 and fixtureEvacDP2 are the planes the evacuation
	// suites drain.
	fixtureEvacDP1 = "evac-dp1"
	fixtureEvacDP2 = "evac-dp2"
	fixtureEvacDP3 = "evac-dp3"
	fixtureEvacDP4 = "evac-dp4"
	// fixtureVIPHost is the declared consumer VIP host.
	fixtureVIPHost = "cluster1-vip.quorum.local"
	// fixtureEndpointIP is the literal IP endpoint the URL tests use.
	fixtureEndpointIP = "10.0.0.5"
	// fixtureNamespace is the namespace the fixtures live in.
	fixtureNamespace = "default"
	// testClusterID is the management-cluster identity plain tests stamp on a
	// reconciler: they run outside envtest, so no kube-system UID exists to
	// read, and every fleet-global name is derived from it (#54).
	testClusterID = "test-cluster"
	// testHealthHealthy and testHealthUnreachable are the fake snapshots'
	// health and endpoint-error strings, shared with the suites that assert
	// them (goconst counts them together with the update engine's own
	// fixtures).
	testHealthHealthy     = "Healthy"
	testHealthUnreachable = "unreachable"
	// testBackupBucket and testBackupRegion are the S3 destination the #6
	// backup and restore fixtures share.
	testBackupBucket = "quorum-backups"
	testBackupRegion = "us-west-2"
	// testDataplaneReadyReason is the Dataplane Ready condition's reason
	// in the #24 plane fixtures.
	testDataplaneReadyReason = "Ready"
)

// managementClusterID is the envtest management cluster's kube-system
// Namespace UID: the identity input #53 stamps into Member.spec.owner and #54
// folds into the quorum's fleet-global identity.
func managementClusterID() string {
	var ns corev1.Namespace
	Expect(k8sClient.Get(ctx, client.ObjectKey{Name: metav1.NamespaceSystem}, &ns)).To(Succeed())
	return string(ns.UID)
}

// planeNS is the namespace a quorum's members and plane-side objects occupy
// on every data plane: the fleet identity the control operator derives from
// (management cluster, namespace, name) (#54, ADR-0049). Specs that assert on
// plane objects use it instead of the bare quorum name.
func planeNS(namespace, name string) string {
	return fleet.Identity(managementClusterID(), namespace, name)
}

// memberName is the UNSUFFIXED member name of a member placed before
// #42's ND11 naming: <quorum>-<plane>. Production code mints suffixed
// names through memberNameFor and reads live names from
// status.placement; fixtures use this to build the pre-existing members
// and placement entries a mid-life quorum carries.
func memberName(quorum, dataPlane string) string { return quorum + "-" + dataPlane }
