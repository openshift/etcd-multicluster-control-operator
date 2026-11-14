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
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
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
	// fixtureDP1 and fixtureDP4 are data-plane names the transitions use.
	fixtureDP1 = "dp1"
	fixtureDP2 = "dp2"
	fixtureDP3 = "dp3"
	fixtureDP4 = "dp4"
	fixtureDP5 = "dp5"
)

// quorumWithImage builds a quorum that carries the image the webhook accepts.
func quorumWithImage(name string) *etcdclusterv1alpha1.EtcdCluster {
	return quorumWithShape(name, 3, fixtureDP1, fixtureDP2, fixtureDP3)
}

func quorumWithVersion(name, etcdVersion string) *etcdclusterv1alpha1.EtcdCluster {
	q := quorumWithShape(name, 3, fixtureDP1, fixtureDP2, fixtureDP3)
	q.Spec.EtcdVersion = etcdVersion
	return q
}

// quorumWithShape builds a quorum with members count and the given
// Dataplane references, fronted by the standard test VIP. The suite
// registers Dataplanes dp1..dp9 (see BeforeSuite).
func quorumWithShape(name string, members int32, dps ...string) *etcdclusterv1alpha1.EtcdCluster {
	refs := make([]etcdclusterv1alpha1.DataplaneReference, 0, len(dps))
	for _, dp := range dps {
		refs = append(refs, etcdclusterv1alpha1.DataplaneReference{Name: dp})
	}
	return &etcdclusterv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: etcdclusterv1alpha1.EtcdClusterSpec{
			Members:          members,
			Image:            validImage,
			DeliveredVersion: fixtureDeliveredVersion,
			EtcdVersion:      fixtureVersion,
			Dataplanes:       refs,
			Endpoint:         etcdclusterv1alpha1.EndpointSpec{Host: fixtureVIPHost, Port: 22379},
		},
	}
}

// rawQuorumWithEndpoint builds an unstructured quorum carrying the
// endpoint verbatim: values the typed API cannot express (an explicit
// port 0 is dropped by omitempty before the schema ever sees it) must
// reach the CRD schema as written.
func rawQuorumWithEndpoint(name string, endpoint map[string]any) *unstructured.Unstructured {
	dps := make([]any, 0, 3)
	for _, dp := range []string{fixtureDP1, fixtureDP2, fixtureDP3} {
		dps = append(dps, map[string]any{"name": dp})
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "etcd-multicluster.managed.openshift.io/v1alpha1",
		"kind":       "EtcdCluster",
		"metadata":   map[string]any{"name": name, "namespace": "default"},
		"spec": map[string]any{
			"members":          int64(3),
			"image":            validImage,
			"deliveredVersion": fixtureDeliveredVersion,
			"etcdVersion":      fixtureVersion,
			"dataplanes":       dps,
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
		validator = EtcdClusterCustomValidator{Client: k8sClient}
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

	Context("validating scale shape and transitions (ADR-0019)", func() {
		DescribeTable("ValidateCreate shape",
			func(members int32, dps []string, admitted bool) {
				obj := quorumWithShape("quorum-shape", members, dps...)
				_, err := validator.ValidateCreate(ctx, obj)
				if admitted {
					Expect(err).NotTo(HaveOccurred())
				} else {
					Expect(err).To(HaveOccurred())
				}
			},
			Entry("single member", int32(1), []string{fixtureDP1}, true),
			Entry("three members", int32(3), []string{fixtureDP1, fixtureDP2, fixtureDP3}, true),
			Entry("two members rejected", int32(2), []string{fixtureDP1, fixtureDP2}, false),
			Entry("five members rejected", int32(5), []string{fixtureDP1, fixtureDP2, fixtureDP3, fixtureDP4, fixtureDP5}, false),
			Entry("count mismatch rejected", int32(3), []string{fixtureDP1}, false),
			Entry("duplicate dataplanes rejected", int32(3), []string{fixtureDP1, fixtureDP1, fixtureDP2}, false),
		)

		DescribeTable("ValidateUpdate transitions",
			func(oldMembers int32, oldDps []string, newMembers int32, newDps []string, admitted bool) {
				oldObj = quorumWithShape("quorum-scale", oldMembers, oldDps...)
				obj = quorumWithShape("quorum-scale", newMembers, newDps...)
				_, err := validator.ValidateUpdate(ctx, oldObj, obj)
				if admitted {
					Expect(err).NotTo(HaveOccurred())
				} else {
					Expect(err).To(HaveOccurred())
				}
			},
			Entry("grow 1->3 keeping the founder", int32(1), []string{fixtureDP1}, int32(3), []string{fixtureDP1, fixtureDP2, fixtureDP3}, true),
			Entry("grow losing the founder rejected", int32(1), []string{fixtureDP1}, int32(3), []string{fixtureDP2, fixtureDP3, fixtureDP4}, false),
			Entry("shrink 3->1 keeping a member", int32(3), []string{fixtureDP1, fixtureDP2, fixtureDP3}, int32(1), []string{fixtureDP2}, true),
			Entry("shrink keeping a foreign data plane rejected", int32(3), []string{fixtureDP1, fixtureDP2, fixtureDP3}, int32(1), []string{fixtureDP4}, false),
			Entry("one-for-one swap admitted", int32(3), []string{fixtureDP1, fixtureDP2, fixtureDP3}, int32(3), []string{fixtureDP1, fixtureDP2, fixtureDP4}, true),
			Entry("same size unchanged", int32(3), []string{fixtureDP1, fixtureDP2, fixtureDP3}, int32(3), []string{fixtureDP1, fixtureDP2, fixtureDP3}, true),
			Entry("double swap rejected", int32(3), []string{fixtureDP1, fixtureDP2, fixtureDP3}, int32(3), []string{fixtureDP4, fixtureDP5, fixtureDP3}, false),
			Entry("swap at size 1 admitted", int32(1), []string{fixtureDP1}, int32(1), []string{fixtureDP2}, true),
			Entry("two members rejected on update", int32(3), []string{fixtureDP1, fixtureDP2, fixtureDP3}, int32(2), []string{fixtureDP1, fixtureDP2}, false),
		)

		It("explains the superset rule when growth drops a member", func() {
			oldObj = quorumWithShape("quorum-scale", 1, fixtureDP1)
			obj = quorumWithShape("quorum-scale", 3, fixtureDP2, fixtureDP3, fixtureDP4)
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("superset"))
		})
	})

	Context("validating Dataplane references (ADR-0027)", func() {
		It("rejects a create naming a Dataplane that does not exist", func() {
			q := quorumWithShape("quorum-ref-missing", 1, "dp-missing")
			_, err := validator.ValidateCreate(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("dp-missing"))
			Expect(err.Error()).To(ContainSubstring("spec.dataplanes[0].name"))
		})

		It("rejects a create naming a Dataplane that is being deleted", func() {
			q := quorumWithShape("quorum-ref-deleting", 1, "dp-deleting")
			_, err := validator.ValidateCreate(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("being deleted"))
		})

		It("rejects a replacement onto a Dataplane that is being deleted", func() {
			oldObj = quorumWithShape("quorum-ref-swap", 3, fixtureDP1, fixtureDP2, fixtureDP3)
			obj = quorumWithShape("quorum-ref-swap", 3, fixtureDP1, fixtureDP2, "dp-deleting")
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("being deleted"))
		})

		It("rejects a replacement onto a Dataplane that does not exist", func() {
			oldObj = quorumWithShape("quorum-ref-swap", 3, fixtureDP1, fixtureDP2, fixtureDP3)
			obj = quorumWithShape("quorum-ref-swap", 3, fixtureDP1, fixtureDP2, "dp-missing")
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("dp-missing"))
		})

		It("admits an update that keeps a Dataplane already in the cluster, even while it is being deleted", func() {
			// A cluster mid-evacuation still lists the retiring Dataplane;
			// unrelated updates (image rolls, finalizer changes) must pass.
			oldObj = quorumWithShape("quorum-ref-keep", 3, fixtureDP1, fixtureDP2, "dp-deleting")
			obj = quorumWithShape("quorum-ref-keep", 3, fixtureDP1, fixtureDP2, "dp-deleting")
			obj.Spec.EtcdVersion = "3.6.17"
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).NotTo(HaveOccurred())
		})

		It("admits the evacuation swap: the retiring Dataplane out, a spare in", func() {
			oldObj = quorumWithShape("quorum-ref-evac", 3, fixtureDP1, fixtureDP2, "dp-deleting")
			obj = quorumWithShape("quorum-ref-evac", 3, fixtureDP1, fixtureDP2, fixtureDP4)
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).NotTo(HaveOccurred())
		})

		It("skips reference checks on an object that is being deleted", func() {
			oldObj = quorumWithShape("quorum-ref-gone", 1, "dp-missing")
			obj = quorumWithShape("quorum-ref-gone", 1, "dp-missing")
			now := metav1.Now()
			obj.DeletionTimestamp = &now
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).NotTo(HaveOccurred())
		})

		It("rejects a dataplane name that makes the member name too long", func() {
			long := "dp-" + strings.Repeat("x", 60)
			q := quorumWithShape("quorum-long", 1, long)
			_, err := validator.ValidateCreate(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("characters; at most 63"))
		})

		It("rejects a create through the API server when a Dataplane is missing", func() {
			q := quorumWithShape("quorum-api-missing", 1, "dp-missing")
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("dp-missing"))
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

		It("rejects clusterZone when a referenced plane has no reconciled zones", func() {
			q := quorumWithShape("quorum-fd-nozones", 3, "dpz1", "dpz2", fixtureDP1)
			q.Spec.FailureDomain = etcdclusterv1alpha1.FailureDomainClusterZone
			_, err := validator.ValidateCreate(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("spec.dataplanes[2]"))
			Expect(err.Error()).To(ContainSubstring(fixtureDP1))
			Expect(err.Error()).To(ContainSubstring("no reconciled zones"))
		})

		It("admits clusterZone when every referenced plane has zones", func() {
			q := quorumWithShape("quorum-fd-zones", 3, "dpz1", "dpz2", "dpz3")
			q.Spec.FailureDomain = etcdclusterv1alpha1.FailureDomainClusterZone
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })
		})

		It("rejects a clusterZone create through the API server on a zoneless plane", func() {
			q := quorumWithShape("quorum-fd-api-nozones", 1, fixtureDP1)
			q.Spec.FailureDomain = etcdclusterv1alpha1.FailureDomainClusterZone
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("no reconciled zones"))
		})

		It("rejects a clusterZone replacement onto a plane without zones", func() {
			oldObj = quorumWithShape("quorum-fd-swap", 3, "dpz1", "dpz2", "dpz3")
			oldObj.Spec.FailureDomain = etcdclusterv1alpha1.FailureDomainClusterZone
			obj = quorumWithShape("quorum-fd-swap", 3, "dpz1", "dpz2", fixtureDP4)
			obj.Spec.FailureDomain = etcdclusterv1alpha1.FailureDomainClusterZone
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("no reconciled zones"))
		})

		It("admits a clusterZone replacement onto a zone-hydrated spare", func() {
			oldObj = quorumWithShape("quorum-fd-swap", 3, "dpz1", "dpz2", "dpz3")
			oldObj.Spec.FailureDomain = etcdclusterv1alpha1.FailureDomainClusterZone
			obj = quorumWithShape("quorum-fd-swap", 3, "dpz4", "dpz2", "dpz3")
			obj.Spec.FailureDomain = etcdclusterv1alpha1.FailureDomainClusterZone
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).NotTo(HaveOccurred())
		})

		It("keeps the zone check off planes already in a clusterZone cluster", func() {
			// A plane already listed is not re-checked: a Dataplane that
			// loses its zones later must not wedge unrelated updates.
			oldObj = quorumWithShape("quorum-fd-keep", 3, "dpz1", "dpz2", "dpz3")
			oldObj.Spec.FailureDomain = etcdclusterv1alpha1.FailureDomainClusterZone
			obj = oldObj.DeepCopy()
			obj.Spec.EtcdVersion = "3.6.17"
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).NotTo(HaveOccurred())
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
			q := quorumWithShape("quorum-fd-flip", 3, "dpz1", "dpz2", "dpz3")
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
			q := quorumWithShape("quorum-scale-lifecycle", 1, fixtureDP1)
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })

			By("growing to three members, keeping the founder")
			grow := quorumWithShape("quorum-scale-lifecycle", 3, fixtureDP1, fixtureDP2, fixtureDP3)
			grow.ResourceVersion = q.ResourceVersion
			Expect(k8sClient.Update(ctx, grow)).To(Succeed())
			q = grow

			By("shrinking back to one member, keeping a current member")
			shrink := quorumWithShape("quorum-scale-lifecycle", 1, fixtureDP2)
			shrink.ResourceVersion = q.ResourceVersion
			Expect(k8sClient.Update(ctx, shrink)).To(Succeed())
			q = shrink

			By("replacing the sole member with a one-for-one swap")
			swap := quorumWithShape("quorum-scale-lifecycle", 1, "dp9")
			swap.ResourceVersion = q.ResourceVersion
			Expect(k8sClient.Update(ctx, swap)).To(Succeed())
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

		It("rejects growing through the API server when the founder is dropped", func() {
			q := quorumWithShape("quorum-scale-reject", 1, fixtureDP1)
			Expect(k8sClient.Create(ctx, q)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, q) })

			q.Spec.Members = 3
			q.Spec.Dataplanes = quorumWithShape("x", 3, fixtureDP2, fixtureDP3, fixtureDP4).Spec.Dataplanes
			err := k8sClient.Update(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("superset"))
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
				map[string]any{"host": fixtureVIPHost, "port": int64(0)})
			err := k8sClient.Create(ctx, q)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("spec.endpoint.port"))
		})

		It("rejects a create with endpoint port 65536", func() {
			q := rawQuorumWithEndpoint("quorum-port-high",
				map[string]any{"host": fixtureVIPHost, "port": int64(65536)})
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
