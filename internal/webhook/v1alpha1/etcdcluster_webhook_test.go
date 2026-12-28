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

package v1alpha1

import (
	"fmt"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-member-operator/pkg/effectiveconfig"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kubescheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	validImage = "kind-registry:5000/etcd-payload@sha256:35ff01f47f14cc9f732b3da4d9be9d16281d9c5750a45c6f019a761a17bd06a4"
	// fixtureDeliveredVersion is the delivered rung the accepted quorums
	// carry: the OCP release (5.0.4) behind the pinned digest.
	fixtureDeliveredVersion = "5.0.4"
	// fixtureDeliveredPrior is the rung one line below
	// fixtureDeliveredVersion; the ordering rows move between them.
	fixtureDeliveredPrior = "5.0.0"
	// fixtureImageRepinned is a second digest re-pin the image rows move
	// to (the 4.22 composed-index rung, V1).
	fixtureImageRepinned = "kind-registry:5000/etcd-payload@sha256:4a158b795e9630a1dc3fd80bb84ba93c2b05400f16a19b0a3f86f3b01bb039fc"
	// fixtureVIPHost is the declared consumer VIP host.
	fixtureVIPHost = "cluster1-vip.quorum.local"
	// fixtureDP1..fixtureDP3 are data-plane names the pruning probe uses.
	fixtureDP1 = "dp1"
	fixtureDP2 = "dp2"
	fixtureDP3 = "dp3"
	// backupTestBucket and backupTestRegion are the S3 destination the #6
	// restore and backup validation rows share.
	backupTestBucket = "quorum-backups"
	backupTestRegion = "us-west-2"
	// curvePreferenceX25519 is the required group preference the field
	// validation probes carry: a value every supported operand binary
	// rejects, so the rejection it must reach is the CRD's own rule.
	curvePreferenceX25519 = "X25519"
)

// quorumWithImage builds a quorum that carries the image the webhook accepts.
func quorumWithImage(name string) *etcdclusterv1alpha1.EtcdCluster {
	return quorumWithShape(name, 3)
}

// quorumWithShape builds a quorum of the given size, fronted by the
// standard test VIP. The spec names no Dataplane (#42, ND3'): placement
// is the control operator's, reported in status.placement.
func quorumWithShape(name string, members int32) *etcdclusterv1alpha1.EtcdCluster {
	return &etcdclusterv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: etcdclusterv1alpha1.EtcdClusterSpec{
			Members:          members,
			Image:            validImage,
			DeliveredVersion: fixtureDeliveredVersion,
			Endpoint:         etcdclusterv1alpha1.EndpointSpec{Host: fixtureVIPHost},
		},
	}
}

// Unstructured manifest keys the raw-quorum probes write.
const (
	keyName = "name"
	keyHost = "host"
	keyPort = "port"
)

// rawQuorumWithEndpoint builds an unstructured quorum carrying the
// endpoint verbatim: values the typed API cannot express (an explicit
// port 0 is dropped by omitempty before the schema ever sees it) must
// reach the CRD schema as written.
func rawQuorumWithEndpoint(name string, endpoint map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "etcd-multicluster.managed.openshift.io/v1alpha1",
		"kind":       "EtcdCluster",
		"metadata":   map[string]any{keyName: name, "namespace": "default"},
		"spec": map[string]any{
			"members":          int64(3),
			"image":            validImage,
			"deliveredVersion": fixtureDeliveredVersion,
			"endpoint":         endpoint,
		},
	}}
}

var _ = Describe("EtcdCluster Webhook", func() {
	var (
		obj       *etcdclusterv1alpha1.EtcdCluster
		oldObj    *etcdclusterv1alpha1.EtcdCluster
		validator EtcdClusterCustomValidator
	)

	BeforeEach(func() {
		obj = quorumWithImage("quorum-unit")
		oldObj = quorumWithImage("quorum-unit")
		validator = EtcdClusterCustomValidator{}
	})

	Context("validating individual functions", func() {
		It("admits a digest re-pin at the same delivered version", func() {
			// A same-delivered-version image re-pin (a respin) is always
			// allowed: the image is the delivery, the delivered rung the
			// declaration (ADR-0038).
			oldObj.Spec.Image = fixtureImageRepinned
			obj.Spec.Image = "kind-registry:5000/etcd-payload@sha256:35ff01f47f14cc9f732b3da4d9be9d16281d9c5750a45c6f019a761a17bd06a4"
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).NotTo(HaveOccurred())
		})
	})

	Context("validating the delivered version (#42)", func() {
		DescribeTable("ValidateCreate shape",
			func(delivered string, admitted bool) {
				obj.Spec.DeliveredVersion = delivered
				_, err := validator.ValidateCreate(ctx, obj)
				if admitted {
					Expect(err).NotTo(HaveOccurred())
					return
				}
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("deliveredVersion"))
			},
			Entry("admits a delivered rung", fixtureDeliveredVersion, true),
			Entry("rejects an OCP-style tag", "5.1", false),
			Entry("rejects a pre-release string", "5.1.0-rc.1", false),
			Entry("rejects an empty value", "", false),
		)

		It("names the pre-release rejection in the message", func() {
			obj.Spec.DeliveredVersion = "5.1.0-rc.1"
			_, err := validator.ValidateCreate(ctx, obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("pre-release strings are rejected"))
		})

		DescribeTable("ValidateUpdate forward-only ordering",
			func(oldSpec, oldApplied, newDelivered, newImage string, admitted bool) {
				oldObj.Spec.DeliveredVersion = oldSpec
				oldObj.Status.AppliedVersion = oldApplied
				obj.Spec.DeliveredVersion = newDelivered
				if newImage != "" {
					obj.Spec.Image = newImage
				}
				_, err := validator.ValidateUpdate(ctx, oldObj, obj)
				if admitted {
					Expect(err).NotTo(HaveOccurred())
					return
				}
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("may never move backwards"))
			},
			Entry("admits an advance with a new image", fixtureDeliveredPrior, fixtureDeliveredPrior, fixtureDeliveredVersion, "img@2", true),
			Entry("admits holding the applied version", fixtureDeliveredPrior, fixtureDeliveredVersion, fixtureDeliveredVersion, "img@2", true),
			Entry("rejects a move below the old spec", fixtureDeliveredVersion, "", fixtureDeliveredPrior, "img@2", false),
			Entry("rejects a move below the applied version", fixtureDeliveredPrior, fixtureDeliveredVersion, "5.0.2", "img@2", false),
			Entry("admits a pre-#42 object without a floor", "", "", "4.20.0", "img@2", true),
		)

		It("names was, applied and requested in the backwards message", func() {
			oldObj.Spec.DeliveredVersion = fixtureDeliveredPrior
			oldObj.Status.AppliedVersion = fixtureDeliveredVersion
			obj.Spec.DeliveredVersion = "5.0.2"
			obj.Spec.Image = "img@2"
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("was 5.0.0, applied 5.0.4, requested 5.0.2"))
		})

		It("rejects raising deliveredVersion without a new image (ND4)", func() {
			oldObj.Spec.DeliveredVersion = fixtureDeliveredPrior
			obj.Spec.DeliveredVersion = fixtureDeliveredVersion
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("raising deliveredVersion requires a new spec.image"))
			Expect(err.Error()).To(ContainSubstring("may not run ahead of its delivery"))
		})

		It("admits raising deliveredVersion with a new image", func() {
			oldObj.Spec.DeliveredVersion = fixtureDeliveredPrior
			obj.Spec.DeliveredVersion = fixtureDeliveredVersion
			obj.Spec.Image = fixtureImageRepinned
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).NotTo(HaveOccurred())
		})

		It("admits a respin: new image at the same delivered version", func() {
			obj.Spec.Image = fixtureImageRepinned
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).NotTo(HaveOccurred())
		})
	})

	Context("validating scale shape (ADR-0019)", func() {
		DescribeTable("ValidateCreate shape",
			func(members int32, admitted bool) {
				obj := quorumWithShape("quorum-shape", members)
				_, err := validator.ValidateCreate(ctx, obj)
				if admitted {
					Expect(err).NotTo(HaveOccurred())
				} else {
					Expect(err).To(HaveOccurred())
				}
			},
			Entry("single member", int32(1), true),
			Entry("three members", int32(3), true),
			Entry("two members rejected", int32(2), false),
			Entry("five members rejected", int32(5), false),
		)

		It("rejects two members on update", func() {
			oldObj = quorumWithShape("quorum-scale", 3)
			obj = quorumWithShape("quorum-scale", 2)
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
		})
	})

	Context("validating the failure domain policy (#8)", func() {
		It("defaults to cluster when omitted", func() {
			q := quorumWithImage("quorum-fd-default")
			Expect(q.Spec.FailureDomain).To(BeEmpty())
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })

			var got etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(q), &got)).To(Succeed())
			Expect(got.Spec.FailureDomain).To(Equal(etcdclusterv1alpha1.FailureDomainCluster),
				"the CRD defaults the omitted policy")
		})

		It("admits an explicit cluster policy on zoneless planes", func() {
			q := quorumWithImage("quorum-fd-cluster")
			q.Spec.FailureDomain = etcdclusterv1alpha1.FailureDomainCluster
			_, err := validator.ValidateCreate(ctx, q)
			Expect(err).NotTo(HaveOccurred())
		})

		It("rejects an unknown policy at the CRD schema", func() {
			q := quorumWithImage("quorum-fd-bogus")
			q.Spec.FailureDomain = "region"
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("failureDomain"))
		})

		It("admits clusterZone at the schema: which planes qualify is the selector's to check", func() {
			// The webhook no longer reads Dataplanes (#42, ND3'); a
			// clusterZone quorum is admitted whatever the fleet looks
			// like, and the placement selector refuses ( visibly, in
			// status) when no zone-hydrated plane exists.
			q := quorumWithShape("quorum-fd-zones", 3)
			q.Spec.FailureDomain = etcdclusterv1alpha1.FailureDomainClusterZone
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
		})

		DescribeTable("ValidateUpdate immutability",
			func(oldFD, newFD string, admitted bool) {
				oldObj.Spec.FailureDomain = oldFD
				obj.Spec.FailureDomain = newFD
				_, err := validator.ValidateUpdate(ctx, oldObj, obj)
				if admitted {
					Expect(err).NotTo(HaveOccurred())
					return
				}
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("immutable"))
				Expect(err.Error()).To(ContainSubstring(oldFD))
				Expect(err.Error()).To(ContainSubstring(newFD))
			},
			Entry("admits cluster to cluster", "cluster", "cluster", true),
			Entry("admits omitted to the explicit default", "", "cluster", true),
			Entry("rejects cluster to clusterZone", "cluster", "clusterZone", false),
			Entry("rejects clusterZone to cluster", "clusterZone", "cluster", false),
			Entry("rejects omitted (cluster) to clusterZone", "", "clusterZone", false),
		)

		It("rejects flipping the policy through the API server", func() {
			q := quorumWithShape("quorum-fd-flip", 3)
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })

			q.Spec.FailureDomain = etcdclusterv1alpha1.FailureDomainClusterZone
			err := k8sClient.Update(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("immutable"))
		})
	})

	Context("admission through the API server", func() {
		It("admits a create with a versioned field", func() {
			By("creating an EtcdCluster via the API server")
			q := quorumWithImage("quorum-admit-create")
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			Expect(k8sClient.Delete(ctx, q)).To(Succeed())
		})

		It("rejects an image not pinned by digest (#44, OD-2)", func() {
			// A tag can be re-pointed, so only a digest names the binary
			// the quorum runs and the canary measures: the CRD's CEL rule
			// refuses anything else at admission.
			for _, image := range []string{
				"quay.io/openshift/origin-etcd:5.1",          // a tag
				"quay.io/openshift/origin-etcd@sha256:short", // a truncated digest
				"quay.io/openshift/origin-etcd@sha256:" + // not hex
					"zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
			} {
				q := quorumWithImage("quorum-not-digest")
				q.Spec.Image = image
				err := k8sClient.Create(ctx, q)
				Expect(err).To(HaveOccurred(), "image %s must be refused", image)
				Expect(err.Error()).To(ContainSubstring("pinned by digest"))
			}
		})

		It("admits the scale lifecycle: create at 1, grow to 3, shrink to 1", func() {
			By("creating a single-member quorum")
			q := quorumWithShape("quorum-scale-lifecycle", 1)
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })

			By("growing to three members: the selector admits the new planes")
			grow := quorumWithShape("quorum-scale-lifecycle", 3)
			grow.ResourceVersion = q.ResourceVersion
			Expect(k8sClient.Update(ctx, grow)).To(Succeed())
			q = grow

			By("shrinking back to one member: the selector retires the excess")
			shrink := quorumWithShape("quorum-scale-lifecycle", 1)
			shrink.ResourceVersion = q.ResourceVersion
			Expect(k8sClient.Update(ctx, shrink)).To(Succeed())
		})

		It("admits a create naming no planes, and prunes a carried spec.dataplanes (#42)", func() {
			// The served schema has no dataplanes property, so an old
			// manifest that still sets it is pruned on write — admitted,
			// silently stripped — which is the no-migration decision's
			// visible surface.
			raw := rawQuorumWithEndpoint("quorum-no-planes",
				map[string]any{keyHost: fixtureVIPHost})
			raw.Object["spec"].(map[string]any)["dataplanes"] = []any{
				map[string]any{keyName: fixtureDP1},
				map[string]any{keyName: fixtureDP2},
				map[string]any{keyName: fixtureDP3},
			}
			Expect(k8sClient.Create(ctx, raw)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, raw) })

			var got etcdclusterv1alpha1.EtcdCluster
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(raw), &got)).To(Succeed())
			Expect(got.Spec.Members).To(Equal(int32(3)), "the rest of the spec survives the pruning")
		})

		It("serves no spec.dataplanes in the CRD schema (#42)", func() {
			crd := &apiextensionsv1.CustomResourceDefinition{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "etcdclusters.etcd-multicluster.managed.openshift.io"}, crd)).To(Succeed())
			var props map[string]apiextensionsv1.JSONSchemaProps
			for _, v := range crd.Spec.Versions {
				if v.Name == "v1alpha1" && v.Served {
					props = v.Schema.OpenAPIV3Schema.Properties["spec"].Properties
				}
			}
			Expect(props).NotTo(BeNil())
			Expect(props).NotTo(HaveKey("dataplanes"))
			Expect(props).To(HaveKey("members"))
		})

		It("rejects a delivered downgrade through the API server", func() {
			q := quorumWithImage("quorum-delivered-down")
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })

			q.Spec.DeliveredVersion = fixtureDeliveredPrior
			err := k8sClient.Update(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("may never move backwards"))
		})

		It("rejects raising deliveredVersion without a new image through the API server", func() {
			q := quorumWithImage("quorum-delivered-ahead")
			q.Spec.DeliveredVersion = fixtureDeliveredPrior
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })

			q.Spec.DeliveredVersion = fixtureDeliveredVersion
			err := k8sClient.Update(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("may not run ahead of its delivery"))
		})

		It("rejects a members value the grammar refuses through the API server", func() {
			q := quorumWithShape("quorum-scale-reject", 1)
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })

			q.Spec.Members = 2
			err := k8sClient.Update(ctx, q)
			Expect(err).To(HaveOccurred())
			// The CRD's enum (1;3) rejects the value at the schema, before
			// the webhook's grammar check is reached.
			Expect(err.Error()).To(ContainSubstring("spec.members"))
		})
	})

	Context("endpoint validation (CRD schema)", func() {
		// Before #36 this test set only Host = "" and relied on the fixture's
		// port keeping spec.endpoint non-empty, so the host rule answered. The
		// endpoint now has no other required property: an empty one is omitted
		// whole (omitzero) and spec.endpoint itself is the missing value, so
		// the host rule is asserted with an explicit external provider.
		It("rejects a create with an external provider and no endpoint host", func() {
			q := quorumWithImage("quorum-host-empty")
			q.Spec.Endpoint = etcdclusterv1alpha1.EndpointSpec{Provider: etcdclusterv1alpha1.EndpointProviderExternal}
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("spec.endpoint.host"))
		})

		It("rejects a create that declares no endpoint at all", func() {
			q := quorumWithImage("quorum-endpoint-absent")
			q.Spec.Endpoint = etcdclusterv1alpha1.EndpointSpec{}
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("spec.endpoint"))
		})

		// spec.endpoint.port is gone (#36): the operator assigns every port and
		// publishes it in status.endpoint. The served schema has no port
		// property, so a manifest that still carries one is pruned on write —
		// admitted, silently stripped, whatever the value: the range checks the
		// old schema made (1-65535) have nothing left to check.
		DescribeTable("prunes a carried spec.endpoint.port",
			func(name string, port int64) {
				raw := rawQuorumWithEndpoint(name, map[string]any{keyHost: fixtureVIPHost, keyPort: port})
				Expect(k8sClient.Create(ctx, raw)).To(Succeed())
				DeferCleanup(func() { _ = k8sClient.Delete(ctx, raw) })

				stored := &unstructured.Unstructured{}
				stored.SetGroupVersionKind(raw.GroupVersionKind())
				Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(raw), stored)).To(Succeed())
				endpoint, found, err := unstructured.NestedMap(stored.Object, "spec", "endpoint")
				Expect(err).NotTo(HaveOccurred())
				Expect(found).To(BeTrue())
				Expect(endpoint).To(HaveKeyWithValue(keyHost, fixtureVIPHost))
				Expect(endpoint).NotTo(HaveKey(keyPort), "the stored spec carries no port")
			},
			Entry("a usable port", "quorum-port-carried", int64(22379)),
			Entry("port 0", "quorum-port-zero", int64(0)),
			Entry("port 65536", "quorum-port-high", int64(65536)),
		)

		It("serves no spec.endpoint.port in the CRD schema (#36)", func() {
			crd := &apiextensionsv1.CustomResourceDefinition{}
			Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "etcdclusters.etcd-multicluster.managed.openshift.io"}, crd)).To(Succeed())
			var props map[string]apiextensionsv1.JSONSchemaProps
			for _, v := range crd.Spec.Versions {
				if v.Name == "v1alpha1" && v.Served {
					props = v.Schema.OpenAPIV3Schema.Properties["spec"].Properties["endpoint"].Properties
				}
			}
			Expect(props).NotTo(BeNil())
			Expect(props).NotTo(HaveKey(keyPort))
			Expect(props).To(HaveKey(keyHost))
			Expect(props).To(HaveKey("provider"))
		})

		It("admits an aws-nlb quorum without a host", func() {
			q := quorumWithImage("quorum-nlb-no-host")
			q.Spec.Endpoint = etcdclusterv1alpha1.EndpointSpec{Provider: etcdclusterv1alpha1.EndpointProviderAWSNLB}
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
		})

		It("rejects a create with an unknown endpoint provider", func() {
			q := quorumWithImage("quorum-provider-unknown")
			q.Spec.Endpoint.Provider = "gcp-lb"
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("spec.endpoint.provider"))
		})

		It("admits changing the endpoint on an existing quorum", func() {
			q := quorumWithImage("quorum-endpoint-change")
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })

			q.Spec.Endpoint.Host = "cluster1-vip.example.com"
			Expect(k8sClient.Update(ctx, q)).To(Succeed())
		})
	})

	Context("restore validation (#6)", func() {
		// The restore/backup fixtures share one snapshot URL, bucket and
		// region.
		const (
			restoreS3URL    = "s3://" + backupTestBucket + "/one/1712345678.db"
			restoreHTTPSURL = "https://example.com/snapshots/1712345678.db"
		)

		It("admits a create with an s3:// restore URL and a region", func() {
			q := quorumWithImage("quorum-restore-s3")
			q.Spec.Restore = etcdclusterv1alpha1.RestoreSpec{
				URL: restoreS3URL,
				S3:  etcdclusterv1alpha1.RestoreS3Options{Region: backupTestRegion},
			}
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
		})

		It("admits a create with an https:// restore URL", func() {
			q := quorumWithImage("quorum-restore-https")
			q.Spec.Restore = etcdclusterv1alpha1.RestoreSpec{
				URL: restoreHTTPSURL,
			}
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
		})

		It("rejects an s3:// restore URL without s3.region at the CRD schema", func() {
			q := quorumWithImage("quorum-restore-noregion")
			q.Spec.Restore = etcdclusterv1alpha1.RestoreSpec{
				URL: restoreS3URL,
			}
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("s3.region"))
		})

		It("rejects a restore URL of another scheme at the CRD schema", func() {
			q := quorumWithImage("quorum-restore-scheme")
			q.Spec.Restore = etcdclusterv1alpha1.RestoreSpec{
				URL: "ftp://example.com/snapshot.db",
			}
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("s3:// or https://"))
		})

		It("rejects an s3:// restore URL that parses to no key", func() {
			// The CRD schema is happy (s3:// scheme, region set, length
			// fine); only the webhook's parser sees the missing key.
			q := quorumWithImage("quorum-restore-nokey")
			q.Spec.Restore = etcdclusterv1alpha1.RestoreSpec{
				URL: "s3://" + backupTestBucket + "/",
				S3:  etcdclusterv1alpha1.RestoreS3Options{Region: backupTestRegion},
			}
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("spec.restore.url"))
		})

		It("rejects any change of spec.restore after creation", func() {
			q := quorumWithImage("quorum-restore-immutable")
			q.Spec.Restore = etcdclusterv1alpha1.RestoreSpec{
				URL: restoreHTTPSURL,
			}
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })

			q.Spec.Restore.URL = "https://example.com/snapshots/1899999999.db"
			err := k8sClient.Update(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("restore is immutable"))

			By("an unchanged restore is of course admitted")
			q.Spec.Restore.URL = restoreHTTPSURL
			Expect(k8sClient.Update(ctx, q)).To(Succeed())
		})
	})

	Context("tuning validation (#15)", func() {
		// ptrQuantity builds the set-quantity form the tuning fields carry.
		ptrQuantity := func(s string) *resource.Quantity {
			q := resource.MustParse(s)
			return &q
		}

		It("admits a create with a full tuning policy", func() {
			q := quorumWithImage("quorum-tuning-ok")
			q.Spec.Tuning = etcdclusterv1alpha1.TuningSpec{
				BackendQuota:  ptrQuantity("4Gi"),
				SnapshotCount: 5000,
				RaftTiming: etcdclusterv1alpha1.RaftTimingSpec{
					HeartbeatIntervalMillis: 200,
					ElectionTimeoutMillis:   2000,
				},
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{
					CPURequest:    ptrQuantity("1500m"),
					MemoryRequest: ptrQuantity("2Gi"),
				},
				PriorityClassName: "site-etcd-class",
				LogLevel:          "Debug",
				TLS: etcdclusterv1alpha1.TLSTuningSpec{
					MinVersion:   "VersionTLS12",
					CipherSuites: []string{"TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384"},
				},
				MinimumDataVolumeSize: ptrQuantity("16Gi"),
				Maintenance:           etcdclusterv1alpha1.MaintenanceAutomatic,
			}
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
		})

		DescribeTable("rejects an unsupported tuning policy at the CRD schema",
			func(tuning etcdclusterv1alpha1.TuningSpec, want string) {
				q := quorumWithImage("quorum-tuning-schema")
				q.Spec.Tuning = tuning
				err := k8sClient.Create(ctx, q)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring(want))
			},
			Entry("a partially set Raft timing pair",
				etcdclusterv1alpha1.TuningSpec{RaftTiming: etcdclusterv1alpha1.RaftTimingSpec{
					HeartbeatIntervalMillis: 200,
				}}, "creation-time pair"),
			Entry("an election timeout under the ten-times margin",
				etcdclusterv1alpha1.TuningSpec{RaftTiming: etcdclusterv1alpha1.RaftTimingSpec{
					HeartbeatIntervalMillis: 200, ElectionTimeoutMillis: 1999,
				}}, "ten times"),
			Entry("a heartbeat outside the bounds",
				etcdclusterv1alpha1.TuningSpec{RaftTiming: etcdclusterv1alpha1.RaftTimingSpec{
					HeartbeatIntervalMillis: 10, ElectionTimeoutMillis: 1000,
				}}, "heartbeatIntervalMillis"),
			Entry("a quota below the floor",
				etcdclusterv1alpha1.TuningSpec{BackendQuota: ptrQuantity("512Mi")}, "backendQuota"),
			Entry("cipher suites under a TLS 1.3 minimum",
				etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
					MinVersion: "VersionTLS13",
					CipherSuites: []string{
						"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
					},
				}}, "TLS 1.3 has no configurable cipher list"),
			Entry("an unsupported cipher suite",
				etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
					MinVersion:   "VersionTLS12",
					CipherSuites: []string{"TLS_RSA_WITH_AES_128_CBC_SHA"},
				}}, "secure TLS 1.2 AEAD suites"),
			Entry("required curve preferences beside a valid minimum",
				etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
					MinVersion:       effectiveconfig.TLSMinVersion12,
					CurvePreferences: []string{"X25519", "CurveP256"},
				}}, "curvePreferences"),
			Entry("an unknown maintenance mode",
				etcdclusterv1alpha1.TuningSpec{Maintenance: "Weekly"}, "maintenance"),
			Entry("an unknown log level",
				etcdclusterv1alpha1.TuningSpec{LogLevel: "Trace"}, "logLevel"),
			Entry("a limit below the resolved default request",
				etcdclusterv1alpha1.TuningSpec{Resources: etcdclusterv1alpha1.TuningResourcesSpec{
					CPULimit: ptrQuantity("200m"),
				}}, "cpuLimitMillis"),
			Entry("a storage floor below 1Gi",
				etcdclusterv1alpha1.TuningSpec{MinimumDataVolumeSize: ptrQuantity("512Mi")},
				"minimumDataVolumeSize"),
			Entry("a malformed priority class name",
				etcdclusterv1alpha1.TuningSpec{PriorityClassName: "Not_A_Class"}, "DNS subdomain"),
		)

		It("rejects a CPU request that is not whole millicores, never rounding", func() {
			// The CRD schema accepts the string; only the webhook's
			// quantity arithmetic sees the sub-millicore precision.
			q := quorumWithImage("quorum-tuning-cpu")
			q.Spec.Tuning = etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{CPURequest: ptrQuantity("1001u")},
			}
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("whole millicores"))
		})

		It("rejects a memory request that is not whole bytes, never rounding", func() {
			q := quorumWithImage("quorum-tuning-mem")
			q.Spec.Tuning = etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{MemoryRequest: ptrQuantity("600.5")},
			}
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("whole bytes"))
		})

		It("rejects a limit below its request", func() {
			q := quorumWithImage("quorum-tuning-limit")
			q.Spec.Tuning = etcdclusterv1alpha1.TuningSpec{
				Resources: etcdclusterv1alpha1.TuningResourcesSpec{
					CPURequest: ptrQuantity("1"),
					CPULimit:   ptrQuantity("500m"),
				},
			}
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("cpuLimitMillis"))
		})

		It("rejects required curve preferences even beside a valid minimum, fail closed in the validator too", func() {
			// The schema carries the field, so a required group preference
			// is never pruned into silence (#15 RC): the CRD rule rejects
			// it, and the validator rejects it independently — the same
			// conversion the resolver and the reconcile-time gate run — so
			// an older stored schema cannot let it through either.
			curves := etcdclusterv1alpha1.TuningSpec{TLS: etcdclusterv1alpha1.TLSTuningSpec{
				MinVersion:       effectiveconfig.TLSMinVersion12,
				CurvePreferences: []string{"X25519"},
			}}
			obj.Spec.Tuning = curves
			_, err := validator.ValidateCreate(ctx, obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("curvePreferences"))

			oldObj.Spec.Tuning = etcdclusterv1alpha1.TuningSpec{}
			obj.Spec.Tuning = curves
			_, err = validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("curvePreferences"))

			By("an unset field is of course admitted")
			obj.Spec.Tuning.TLS.CurvePreferences = nil
			_, err = validator.ValidateCreate(ctx, obj)
			Expect(err).NotTo(HaveOccurred())
		})

		// The typed field's whole reason to exist (#15 RC): a client that
		// asks the API server to WARN or IGNORE unknown fields would have a
		// requirement it never declared pruned into silence, were the field
		// not in the schema. The raw request proves the mode is genuinely in
		// effect — an unknown field is admitted and stripped — and that the
		// curvePreferences requirement nonetheless reaches its rejection.
		DescribeTable("rejects the typed required TLS field through the actual API server under Warn and Ignore validation",
			func(fieldValidation string, admitted bool) {
				restConfig := rest.CopyConfig(cfg)
				restConfig.APIPath = "/apis"
				restConfig.GroupVersion = &schema.GroupVersion{
					Group:   "etcd-multicluster.managed.openshift.io",
					Version: etcdclusterv1alpha1.GroupVersion.Version,
				}
				restConfig.NegotiatedSerializer = kubescheme.Codecs.WithoutConversion()
				rc, err := rest.RESTClientFor(restConfig)
				Expect(err).NotTo(HaveOccurred())

				name := fmt.Sprintf("quorum-fieldvalidation-%s", strings.ToLower(fieldValidation))
				raw := rawQuorumWithEndpoint(name, map[string]any{keyHost: fixtureVIPHost})
				tls := map[string]any{"minVersion": effectiveconfig.TLSMinVersion12}
				if admitted {
					// The control row: an unknown field the mode prunes
					// silently, proving the query parameter is in effect.
					tls["bogusUntypedField"] = "pruned"
				} else {
					tls["curvePreferences"] = []any{curvePreferenceX25519, "CurveP256"}
				}
				raw.Object["spec"].(map[string]any)["tuning"] = map[string]any{"tls": tls}

				err = rc.Post().
					AbsPath("/apis/etcd-multicluster.managed.openshift.io/"+
						etcdclusterv1alpha1.GroupVersion.Version+"/namespaces/"+metav1.NamespaceDefault+"/etcdclusters").
					Param("fieldValidation", fieldValidation).
					Body(raw).
					Do(ctx).Error()
				if admitted {
					Expect(err).NotTo(HaveOccurred(), "an unknown field is pruned under %s", fieldValidation)
					DeferCleanup(func() {
						_ = k8sClient.Delete(ctx, &etcdclusterv1alpha1.EtcdCluster{
							ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault},
						})
					})
					var got etcdclusterv1alpha1.EtcdCluster
					Expect(k8sClient.Get(ctx, client.ObjectKey{Name: name, Namespace: metav1.NamespaceDefault}, &got)).To(Succeed())
					Expect(got.Spec.Tuning.TLS.MinVersion).To(Equal(effectiveconfig.TLSMinVersion12),
						"the known field survives the pruning")
					Expect(got.Spec.Tuning.TLS.CurvePreferences).To(BeEmpty(),
						"the unknown field is gone: the mode is genuinely in effect")
					return
				}
				Expect(err).To(HaveOccurred(),
					"the typed required field reaches its rejection under %s, never pruned into silence", fieldValidation)
				Expect(err.Error()).To(ContainSubstring("curvePreferences"))
			},
			Entry("Warn validation prunes an unknown field but rejects the requirement", "Warn", true),
			Entry("Ignore validation prunes an unknown field but rejects the requirement", "Ignore", true),
			Entry("Warn validation rejects required curve preferences", "Warn", false),
			Entry("Ignore validation rejects required curve preferences", "Ignore", false),
		)

		It("rejects any change of raftTiming after creation", func() {
			q := quorumWithImage("quorum-tuning-timing")
			q.Spec.Tuning = etcdclusterv1alpha1.TuningSpec{
				RaftTiming: etcdclusterv1alpha1.RaftTimingSpec{
					HeartbeatIntervalMillis: 200, ElectionTimeoutMillis: 2000,
				},
			}
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })

			q.Spec.Tuning.RaftTiming.ElectionTimeoutMillis = 3000
			err := k8sClient.Update(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("raftTiming is creation-time and immutable"))

			By("an unchanged pair is of course admitted")
			q.Spec.Tuning.RaftTiming.ElectionTimeoutMillis = 2000
			Expect(k8sClient.Update(ctx, q)).To(Succeed())

			By("another tuning field still rolls: only the timing pair is frozen")
			q.Spec.Tuning.LogLevel = "Debug"
			Expect(k8sClient.Update(ctx, q)).To(Succeed())
		})
	})

	Context("backup validation (#6)", func() {
		It("admits a configured backup with bucket and region", func() {
			q := quorumWithImage("quorum-backup-ok")
			q.Spec.Backup = etcdclusterv1alpha1.BackupSpec{
				Storage: etcdclusterv1alpha1.BackupStorageSpec{
					StorageType: etcdclusterv1alpha1.BackupStorageTypeS3,
					S3: etcdclusterv1alpha1.S3BackupStorage{
						Bucket:    backupTestBucket,
						Region:    backupTestRegion,
						KeyPrefix: "backups",
					},
				},
				IntervalSeconds: 3600,
				RetentionCount:  24,
			}
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
		})

		It("rejects storageType S3 without the s3 field at the CRD schema", func() {
			q := quorumWithImage("quorum-backup-nos3")
			q.Spec.Backup = etcdclusterv1alpha1.BackupSpec{
				Storage: etcdclusterv1alpha1.BackupStorageSpec{
					StorageType: etcdclusterv1alpha1.BackupStorageTypeS3,
				},
			}
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("storageType S3 requires s3"))
		})

		It("rejects an s3 endpoint of another scheme at the CRD schema", func() {
			q := quorumWithImage("quorum-backup-endpoint")
			q.Spec.Backup = etcdclusterv1alpha1.BackupSpec{
				Storage: etcdclusterv1alpha1.BackupStorageSpec{
					StorageType: etcdclusterv1alpha1.BackupStorageTypeS3,
					S3: etcdclusterv1alpha1.S3BackupStorage{
						Bucket:   backupTestBucket,
						Region:   backupTestRegion,
						Endpoint: "ftp://minio.example:9000",
					},
				},
			}
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("http:// or https://"))
		})

		It("rejects an interval below the minimum at the CRD schema", func() {
			q := quorumWithImage("quorum-backup-interval")
			q.Spec.Backup = etcdclusterv1alpha1.BackupSpec{
				Storage: etcdclusterv1alpha1.BackupStorageSpec{
					StorageType: etcdclusterv1alpha1.BackupStorageTypeS3,
					S3: etcdclusterv1alpha1.S3BackupStorage{
						Bucket: "quorum-backups",
						Region: "us-west-2",
					},
				},
				IntervalSeconds: 30,
			}
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("spec.backup.intervalSeconds"))
		})
	})
})
