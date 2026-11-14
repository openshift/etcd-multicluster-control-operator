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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	validImage = "quay.io/openshift/origin-etcd@sha256:b525b63b604620a2b6c851917f220c12d3dfe46f35fe8d98ed86e89d2abbf8e5"
	// fixtureVersion is the etcd version the accepted quorums carry.
	fixtureVersion = "3.6.16"
	// fixtureDeliveredVersion is the delivered rung the accepted quorums
	// carry: the OKD origin-etcd 5.1 tag behind fixtureVersion.
	fixtureDeliveredVersion = "5.1.0"
	// fixtureDeliveredPrior is the rung one line below
	// fixtureDeliveredVersion; the ordering rows move between them.
	fixtureDeliveredPrior = "5.0.0"
	// fixtureEtcdPrior is the etcd line below fixtureVersion.
	fixtureEtcdPrior = "3.6.5"
	// fixtureImageRepinned is a second digest re-pin the image rows move
	// to (the 4.22 origin-etcd pin).
	fixtureImageRepinned = "quay.io/openshift/origin-etcd@sha256:8e2ec5973ea5bec500b2652e69eeb3a6a94fe6fd2ef4ac9aadcacf562e887722"
	// fixtureVIPHost is the declared consumer VIP host.
	fixtureVIPHost = "cluster1-vip.quorum.local"
	// fixtureDP1..fixtureDP3 are data-plane names the pruning probe uses.
	fixtureDP1 = "dp1"
	fixtureDP2 = "dp2"
	fixtureDP3 = "dp3"
)

// quorumWithImage builds a quorum that carries the image the webhook accepts.
func quorumWithImage(name string) *etcdclusterv1alpha1.EtcdCluster {
	return quorumWithShape(name, 3)
}

func quorumWithVersion(name, etcdVersion string) *etcdclusterv1alpha1.EtcdCluster {
	q := quorumWithShape(name, 3)
	q.Spec.EtcdVersion = etcdVersion
	return q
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
			EtcdVersion:      fixtureVersion,
			Endpoint:         etcdclusterv1alpha1.EndpointSpec{Host: fixtureVIPHost, Port: 22379},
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
			"etcdVersion":      fixtureVersion,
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
		DescribeTable("ValidateCreate",
			func(etcdVersion string, admitted bool) {
				obj.Spec.EtcdVersion = etcdVersion
				_, err := validator.ValidateCreate(ctx, obj)
				if admitted {
					Expect(err).NotTo(HaveOccurred())
				} else {
					Expect(err).To(HaveOccurred())
				}
			},
			Entry("admits a core version", fixtureVersion, true),
			Entry("admits a v-prefixed core", "v3.6.16", true),
			Entry("admits an omitted line since #42", "", true),
			Entry("rejects an OCP-style tag", "5.1", false),
			Entry("rejects :latest-style text", "latest", false),
		)

		DescribeTable("ValidateUpdate",
			func(oldVersion, newVersion string, admitted bool) {
				oldObj.Spec.EtcdVersion = oldVersion
				obj.Spec.EtcdVersion = newVersion
				_, err := validator.ValidateUpdate(ctx, oldObj, obj)
				if admitted {
					Expect(err).NotTo(HaveOccurred())
				} else {
					Expect(err).To(HaveOccurred())
				}
			},
			Entry("admits an upgrade", "3.5.35", fixtureVersion, true),
			Entry("admits the same version", fixtureVersion, fixtureVersion, true),
			Entry("admits a patch bump", fixtureVersion, "3.6.17", true),
			Entry("admits when the old object predates the field", "", fixtureVersion, true),
			Entry("rejects a patch downgrade", "3.5.35", "3.5.34", false),
			Entry("rejects a minor downgrade with the same major", fixtureVersion, "3.5.35", false),
			Entry("rejects a major downgrade", "4.1.2", "3.9.9", false),
			Entry("rejects an unparseable new version", "3.5.35", "latest", false),
		)

		It("admits a digest re-pin at the same version", func() {
			// Same etcdVersion, different image: the hotfix-swap shape
			// ADR-0018 preserved through suffix truncation now arrives
			// as an image-only change (ADR-0025).
			oldObj.Spec.Image = fixtureImageRepinned
			obj.Spec.Image = "quay.io/openshift/origin-etcd@sha256:b8958953a28913b0f2a03d06f903d89c627ea7dd93f89df1c2526d681612bcb6"
			oldObj.Spec.EtcdVersion = fixtureVersion
			obj.Spec.EtcdVersion = fixtureVersion
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).NotTo(HaveOccurred())
		})

		It("names both versions in the downgrade message", func() {
			oldObj.Spec.EtcdVersion = fixtureVersion
			obj.Spec.EtcdVersion = "3.5.35"
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("downgrade from 3.6.16 to 3.5.35"))
			Expect(err.Error()).To(ContainSubstring("upgrades only"))
		})

		It("explains the version requirement on an unparseable field", func() {
			obj.Spec.EtcdVersion = "5.1"
			_, err := validator.ValidateCreate(ctx, obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("X.Y.Z"))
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
			Entry("rejects a move below the applied version", fixtureDeliveredPrior, fixtureDeliveredVersion, "5.0.9", "img@2", false),
			Entry("admits a pre-#42 object without a floor", "", "", "4.20.0", "img@2", true),
		)

		It("names was, applied and requested in the backwards message", func() {
			oldObj.Spec.DeliveredVersion = fixtureDeliveredPrior
			oldObj.Status.AppliedVersion = fixtureDeliveredVersion
			obj.Spec.DeliveredVersion = "5.0.9"
			obj.Spec.Image = "img@2"
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("was 5.0.0, applied 5.1.0, requested 5.0.9"))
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

	Context("validating the optional etcd line (#42)", func() {
		It("admits clearing the line", func() {
			oldObj.Spec.EtcdVersion = fixtureVersion
			obj.Spec.EtcdVersion = ""
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).NotTo(HaveOccurred())
		})

		DescribeTable("setting the line from empty against the observed members",
			func(observed []string, set string, admitted bool) {
				oldObj.Spec.EtcdVersion = ""
				for _, v := range observed {
					oldObj.Status.MemberStatuses = append(oldObj.Status.MemberStatuses,
						etcdclusterv1alpha1.MemberStatus{Name: "m", ServerVersion: v})
				}
				obj.Spec.EtcdVersion = set
				_, err := validator.ValidateUpdate(ctx, oldObj, obj)
				if admitted {
					Expect(err).NotTo(HaveOccurred())
					return
				}
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("below the versions the members run"))
			},
			Entry("admits at the observed version", []string{fixtureVersion}, fixtureVersion, true),
			Entry("admits above the observed version", []string{fixtureEtcdPrior, fixtureVersion}, "3.7.0", true),
			Entry("admits with no observed versions", nil, "3.5.0", true),
			Entry("rejects below the observed version", []string{fixtureEtcdPrior, fixtureVersion}, "3.5.0", false),
		)

		It("names the observed versions in the rejection", func() {
			oldObj.Spec.EtcdVersion = ""
			oldObj.Status.MemberStatuses = []etcdclusterv1alpha1.MemberStatus{
				{Name: "m1", ServerVersion: fixtureEtcdPrior},
				{Name: "m2", ServerVersion: fixtureVersion},
			}
			obj.Spec.EtcdVersion = "3.5.0"
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("3.6.5, 3.6.16"))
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

		It("rejects a create without a version core", func() {
			q := quorumWithVersion("quorum-reject-create", "5.1")
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("etcdVersion"))
		})

		It("rejects a downgrade update", func() {
			By("creating on 3.6.16, then attempting to update to 3.5.35")
			q := quorumWithVersion("quorum-reject-update", fixtureVersion)
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })

			q.Spec.EtcdVersion = "3.5.35"
			err := k8sClient.Update(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("downgrade from 3.6.16 to 3.5.35"))
		})

		It("admits an upgrade update", func() {
			q := quorumWithVersion("quorum-admit-update", "3.5.35")
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })

			q.Spec.EtcdVersion = fixtureVersion
			Expect(k8sClient.Update(ctx, q)).To(Succeed())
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
				map[string]any{keyHost: fixtureVIPHost, keyPort: int64(22379)})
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

		It("admits clearing the etcd line through the API server", func() {
			q := quorumWithImage("quorum-etcd-clear")
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })

			q.Spec.EtcdVersion = ""
			Expect(k8sClient.Update(ctx, q)).To(Succeed())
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
		It("rejects a create with an empty endpoint host", func() {
			q := quorumWithImage("quorum-host-empty")
			q.Spec.Endpoint.Host = ""
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("spec.endpoint.host"))
		})

		It("rejects a create with endpoint port 0", func() {
			q := rawQuorumWithEndpoint("quorum-port-zero",
				map[string]any{keyHost: fixtureVIPHost, keyPort: int64(0)})
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("spec.endpoint.port"))
		})

		It("rejects a create with endpoint port 65536", func() {
			q := rawQuorumWithEndpoint("quorum-port-high",
				map[string]any{keyHost: fixtureVIPHost, keyPort: int64(65536)})
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("spec.endpoint.port"))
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
			q.Spec.Endpoint.Port = 2379
			Expect(k8sClient.Update(ctx, q)).To(Succeed())
		})
	})
})
