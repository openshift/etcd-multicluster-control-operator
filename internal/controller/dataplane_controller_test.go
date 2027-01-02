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
	"errors"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awssts"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// operationalPlaneObjects returns the fleet-standard objects the #59
// operational probes read on a healthy data plane: the member-operator
// deployment with one ready replica and its webhook service's ready
// EndpointSlice. Fake plane fixtures seed them so a reachable plane
// passes the probes; the assertions without them are the probe-failure
// specs below.
func operationalPlaneObjects() []client.Object {
	one := int32(1)
	ready := true
	return []client.Object{
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Namespace: memberOperatorNamespace, Name: memberOperatorDeployment},
			Spec:       appsv1.DeploymentSpec{Replicas: &one},
			Status:     appsv1.DeploymentStatus{ReadyReplicas: 1},
		},
		&discoveryv1.EndpointSlice{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: memberOperatorNamespace, Name: memberOperatorWebhookService + "-abc",
				Labels: map[string]string{endpointSliceServiceLabel: memberOperatorWebhookService},
			},
			AddressType: discoveryv1.AddressTypeIPv4,
			Endpoints:   []discoveryv1.Endpoint{{Conditions: discoveryv1.EndpointConditions{Ready: &ready}}},
		},
	}
}

// fakeZoneResolver stands in for awssts.ResolveZones.
type fakeZoneResolver struct {
	zones   []awssts.Zone
	err     error
	configs []awssts.Config
}

func (f *fakeZoneResolver) resolve(_ context.Context, cfg awssts.Config) ([]awssts.Zone, error) {
	f.configs = append(f.configs, cfg)
	return f.zones, f.err
}

func dpWith(name string, ready metav1.ConditionStatus, deleting bool) etcdclusterv1alpha1.Dataplane {
	dp := etcdclusterv1alpha1.Dataplane{
		ObjectMeta: metav1.ObjectMeta{Name: name},
	}
	if ready != "" {
		dp.Status.Conditions = []metav1.Condition{{
			Type: etcdclusterv1alpha1.ConditionDataplaneReady, Status: ready,
		}}
	}
	if deleting {
		now := metav1.Now()
		dp.DeletionTimestamp = &now
	}
	return dp
}

func clusterOn(names ...string) *etcdclusterv1alpha1.EtcdCluster {
	c := &etcdclusterv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: fixtureNamespace}}
	for _, n := range names {
		c.Status.Placement.Current = append(c.Status.Placement.Current, etcdclusterv1alpha1.PlacementMember{
			Name: n, Member: memberName("c", n),
		})
	}
	return c
}

// withZones sets a Dataplane's observed zone names (ids are synthetic).
func withZones(dp etcdclusterv1alpha1.Dataplane, names ...string) etcdclusterv1alpha1.Dataplane {
	for i, n := range names {
		dp.Status.Zones = append(dp.Status.Zones, etcdclusterv1alpha1.DataplaneZone{
			ID: fmt.Sprintf("use2-az%d", i+1), Name: n,
		})
	}
	return dp
}

// byPlane builds a plane -> zone map from alternating arguments.
func byPlane(kv ...string) map[string]string {
	m := map[string]string{}
	for i := 0; i+1 < len(kv); i += 2 {
		m[kv[i]] = kv[i+1]
	}
	return m
}

// zonedClusterOn is a clusterZone cluster whose members' observed zones are
// given per plane (plane -> zone name; "" = not observed).
func zonedClusterOn(zones map[string]string, planes ...string) *etcdclusterv1alpha1.EtcdCluster {
	c := clusterOn(planes...)
	c.Spec.FailureDomain = etcdclusterv1alpha1.FailureDomainClusterZone
	for i, p := range planes {
		c.Status.Placement.Current[i].Zone = zones[p]
	}
	return c
}

var _ = Describe("Dataplane replacement selection", func() {
	It("skips planes that are deleting, not ready, unprobed or already in the cluster", func() {
		dps := []etcdclusterv1alpha1.Dataplane{
			dpWith(fixtureDP1, metav1.ConditionTrue, true),
			dpWith(fixtureDP2, metav1.ConditionTrue, false),
			dpWith(fixtureDP3, metav1.ConditionTrue, false),
			dpWith(fixtureDP4, metav1.ConditionFalse, false),
			dpWith("dp5", "", false),
			dpWith("dp6", metav1.ConditionTrue, true),
			dpWith("dp7", metav1.ConditionTrue, false),
		}
		Expect(pickReplacement(dps, nil, clusterOn(fixtureDP1, fixtureDP2, fixtureDP3), fixtureDP1).name).To(Equal("dp7"))
	})

	It("returns nothing, as NoSpareDataplane, when no plane qualifies", func() {
		dps := []etcdclusterv1alpha1.Dataplane{
			dpWith(fixtureDP1, metav1.ConditionTrue, true),
			dpWith(fixtureDP2, metav1.ConditionTrue, false),
			dpWith(fixtureDP3, metav1.ConditionTrue, false),
			dpWith(fixtureDP4, metav1.ConditionFalse, false),
		}
		got := pickReplacement(dps, nil, clusterOn(fixtureDP1, fixtureDP2, fixtureDP3), fixtureDP1)
		Expect(got.name).To(BeEmpty())
		Expect(got.reason).To(Equal(reasonNoSpare))

		zoned := zonedClusterOn(byPlane(fixtureDP1, zoneAName, fixtureDP2, zoneBName, fixtureDP3, zoneCName), fixtureDP1, fixtureDP2, fixtureDP3)
		got = pickReplacement(dps, nil, zoned, fixtureDP1)
		Expect(got.name).To(BeEmpty())
		Expect(got.reason).To(Equal(reasonNoSpare), "no ready spare at all is NoSpareDataplane under clusterZone too")
	})

	It("breaks ties on name", func() {
		dps := []etcdclusterv1alpha1.Dataplane{
			dpWith(fixtureDP1, metav1.ConditionTrue, true),
			dpWith("dp9", metav1.ConditionTrue, false),
			dpWith(fixtureDP4, metav1.ConditionTrue, false),
		}
		Expect(pickReplacement(dps, nil, clusterOn(fixtureDP1), fixtureDP1).name).To(Equal(fixtureDP4))
	})

	// dpAvailable stamps a Dataplane with an Available condition (#59):
	// the operational verdict a probing reconciler writes every pass.
	dpAvailable := func(dp etcdclusterv1alpha1.Dataplane, status metav1.ConditionStatus) etcdclusterv1alpha1.Dataplane {
		dp.Status.Conditions = append(dp.Status.Conditions, metav1.Condition{
			Type: etcdclusterv1alpha1.ConditionDataplaneAvailable, Status: status,
		})
		return dp
	}

	// zoneImpair sets the Impaired availability verdict on one zone (#59).
	zoneImpair := func(dp etcdclusterv1alpha1.Dataplane, zone string) etcdclusterv1alpha1.Dataplane {
		for i := range dp.Status.Zones {
			if dp.Status.Zones[i].Name == zone {
				(dp.Status.Zones[i]).Availability = etcdclusterv1alpha1.ZoneAvailabilityImpaired
			}
		}
		return dp
	}

	It("skips a plane whose Available condition is False even while its Ready stays True (#59)", func() {
		dps := []etcdclusterv1alpha1.Dataplane{
			dpWith(fixtureDP1, metav1.ConditionTrue, true),
			// dp2 is mid-debounce: Ready=True (transient blip) but
			// Available=False — not eligible for new placements.
			dpAvailable(dpWith(fixtureDP2, metav1.ConditionTrue, false), metav1.ConditionFalse),
			dpWith(fixtureDP3, metav1.ConditionTrue, false),
		}
		Expect(pickReplacement(dps, nil, clusterOn(fixtureDP1), fixtureDP1).name).To(Equal(fixtureDP3))
	})

	It("treats a plane with no Available condition by its Ready condition (#59 rollout)", func() {
		dps := []etcdclusterv1alpha1.Dataplane{
			dpWith(fixtureDP1, metav1.ConditionTrue, true),
			// dp2 predates the Available condition: reachability stands in.
			dpWith(fixtureDP2, metav1.ConditionTrue, false),
		}
		Expect(pickReplacement(dps, nil, clusterOn(fixtureDP1), fixtureDP1).name).To(Equal(fixtureDP2))
	})

	It("admits an Available plane's healthy zone, skipping its Impaired one (#59)", func() {
		dps := []etcdclusterv1alpha1.Dataplane{
			dpWith(fixtureDP1, metav1.ConditionTrue, true),
			zoneImpair(withZones(dpAvailable(dpWith("dp5", metav1.ConditionTrue, false),
				metav1.ConditionTrue), zoneAName, "us-east-2d"), zoneAName),
		}
		got := pickReplacement(dps, nil, clusterOn(fixtureDP1), fixtureDP1)
		Expect(got.name).To(Equal("dp5"))
		Expect(got.zone).To(Equal("us-east-2d"), "the Impaired zone is never offered")
	})

	It("blocks as NoZoneCompatibleSpare when every zone of every spare is Impaired (#59)", func() {
		dps := []etcdclusterv1alpha1.Dataplane{
			dpWith(fixtureDP1, metav1.ConditionTrue, true),
			zoneImpair(withZones(dpAvailable(dpWith(fixtureDP4, metav1.ConditionTrue, false),
				metav1.ConditionTrue), zoneAName, zoneBName), zoneAName),
			zoneImpair(withZones(dpAvailable(dpWith("dp5", metav1.ConditionTrue, false),
				metav1.ConditionTrue), zoneBName, zoneCName), zoneBName),
			zoneImpair(withZones(dpAvailable(dpWith("dp6", metav1.ConditionTrue, false),
				metav1.ConditionTrue), zoneCName), zoneCName),
		}
		zoned := zonedClusterOn(byPlane(fixtureDP1, zoneAName, fixtureDP2, zoneBName, fixtureDP3, zoneCName),
			fixtureDP1, fixtureDP2, fixtureDP3)
		got := pickReplacement(dps, nil, zoned, fixtureDP1)
		Expect(got.name).To(BeEmpty())
		Expect(got.reason).To(Equal(reasonNoZoneCompatibleSpare))
		Expect(got.detail).To(And(
			ContainSubstring("impaired zones"),
			ContainSubstring("dp4"),
		), "the refusal names the impaired zones per plane")
	})

	It("blocks a founding selection whose only zoned planes are Impaired (#59)", func() {
		q := clusterOn() // fresh quorum, no placement
		q.Spec.Members = 1
		q.Spec.FailureDomain = etcdclusterv1alpha1.FailureDomainClusterZone
		dps := []etcdclusterv1alpha1.Dataplane{
			zoneImpair(withZones(dpAvailable(dpWith(fixtureDP1, metav1.ConditionTrue, false),
				metav1.ConditionTrue), zoneAName), zoneAName),
		}
		_, note, err := selectTarget(q, dps, nil)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("impaired"))
		Expect(note).To(BeEmpty())
	})

	Context("under cluster", func() {
		It("ignores zones entirely and ties on name", func() {
			dps := []etcdclusterv1alpha1.Dataplane{
				dpWith(fixtureDP1, metav1.ConditionTrue, true),
				dpWith(fixtureDP2, metav1.ConditionTrue, false),
				withZones(dpWith("dp5", metav1.ConditionTrue, false), zoneAName),
				dpWith(fixtureDP4, metav1.ConditionTrue, false), // no zones: fine under cluster
			}
			c := zonedClusterOn(byPlane(fixtureDP1, zoneAName, fixtureDP2, zoneAName), fixtureDP1, fixtureDP2)
			c.Spec.FailureDomain = etcdclusterv1alpha1.FailureDomainCluster
			got := pickReplacement(dps, nil, c, fixtureDP1)
			Expect(got.name).To(Equal(fixtureDP4))
			Expect(got.reason).To(BeEmpty())
		})
	})

	Context("under clusterZone", func() {
		occupied := byPlane(fixtureDP1, zoneAName, fixtureDP2, zoneBName, fixtureDP3, zoneCName)

		It("prefers a spare offering an unused zone over a name-earlier spare that offers none", func() {
			dps := []etcdclusterv1alpha1.Dataplane{
				dpWith(fixtureDP1, metav1.ConditionTrue, true),
				// dp2 and dp3 survive in b and c; dp4 offers only b, c: no free zone.
				withZones(dpWith(fixtureDP4, metav1.ConditionTrue, false), zoneBName, zoneCName),
				// dp5 offers d, a free zone.
				withZones(dpWith("dp5", metav1.ConditionTrue, false), "us-east-2d"),
			}
			got := pickReplacement(dps, nil, zonedClusterOn(occupied, fixtureDP1, fixtureDP2, fixtureDP3), fixtureDP1)
			Expect(got.name).To(Equal("dp5"))
		})

		It("counts the retiring member's zone as free", func() {
			dps := []etcdclusterv1alpha1.Dataplane{
				dpWith(fixtureDP1, metav1.ConditionTrue, true),
				withZones(dpWith(fixtureDP4, metav1.ConditionTrue, false), zoneAName), // only the retiree's own zone
			}
			Expect(pickReplacement(dps, nil, zonedClusterOn(occupied, fixtureDP1, fixtureDP2, fixtureDP3), fixtureDP1).name).To(Equal(fixtureDP4))
		})

		It("blocks as NoZoneCompatibleSpare rather than ever picking a conflicting spare", func() {
			dps := []etcdclusterv1alpha1.Dataplane{
				dpWith(fixtureDP1, metav1.ConditionTrue, true),
				withZones(dpWith(fixtureDP4, metav1.ConditionTrue, false), zoneBName),
				withZones(dpWith("dp5", metav1.ConditionTrue, false), zoneBName, zoneCName),
			}
			got := pickReplacement(dps, nil, zonedClusterOn(occupied, fixtureDP1, fixtureDP2, fixtureDP3), fixtureDP1)
			Expect(got.name).To(BeEmpty(), "never a conflicting spare")
			Expect(got.reason).To(Equal(reasonNoZoneCompatibleSpare))
			Expect(got.detail).To(And(
				ContainSubstring("dp4 ("+zoneBName+")"),
				ContainSubstring("dp5 ("+zoneBName+","+zoneCName+")"),
				ContainSubstring("["+zoneBName+" "+zoneCName+"]"),
			), "names the occupied zones and the rejected spares with theirs")
		})

		It("does not admit a spare without reconciled zones", func() {
			dps := []etcdclusterv1alpha1.Dataplane{
				dpWith(fixtureDP1, metav1.ConditionTrue, true),
				dpWith(fixtureDP4, metav1.ConditionTrue, false), // no status.zones
			}
			got := pickReplacement(dps, nil, zonedClusterOn(occupied, fixtureDP1, fixtureDP2, fixtureDP3), fixtureDP1)
			Expect(got.name).To(BeEmpty())
			Expect(got.reason).To(Equal(reasonNoZoneCompatibleSpare))
			Expect(got.detail).To(ContainSubstring("dp4 (no reconciled zones)"))
		})

		It("blocks while a surviving member's zone is unobserved", func() {
			dps := []etcdclusterv1alpha1.Dataplane{
				dpWith(fixtureDP1, metav1.ConditionTrue, true),
				withZones(dpWith(fixtureDP4, metav1.ConditionTrue, false), "us-east-2d"),
			}
			unknown := byPlane(fixtureDP1, zoneAName, fixtureDP2, zoneBName) // dp3 unobserved
			got := pickReplacement(dps, nil, zonedClusterOn(unknown, fixtureDP1, fixtureDP2, fixtureDP3), fixtureDP1)
			Expect(got.name).To(BeEmpty())
			Expect(got.reason).To(Equal(reasonNoZoneCompatibleSpare))
			Expect(got.detail).To(ContainSubstring("c-dp3"))
		})

		It("ignores the retiring member's own unobserved zone", func() {
			dps := []etcdclusterv1alpha1.Dataplane{
				dpWith(fixtureDP1, metav1.ConditionTrue, true),
				withZones(dpWith(fixtureDP4, metav1.ConditionTrue, false), zoneAName),
			}
			unknown := byPlane(fixtureDP2, zoneBName, fixtureDP3, zoneCName) // dp1 (retiring) unobserved
			Expect(pickReplacement(dps, nil, zonedClusterOn(unknown, fixtureDP1, fixtureDP2, fixtureDP3), fixtureDP1).name).To(Equal(fixtureDP4))
		})
	})
})

var _ = Describe("Evacuation gate", func() {
	healthy := func(gen int64, observed int64) *etcdclusterv1alpha1.EtcdCluster {
		c := clusterOn(fixtureDP1)
		c.Generation = gen
		c.Status.Conditions = []metav1.Condition{{
			Type: conditionQuorumHealthy, Status: metav1.ConditionTrue, ObservedGeneration: observed,
		}}
		return c
	}

	It("lets a settled healthy cluster take a swap", func() {
		Expect(notEvacuable(healthy(3, 3))).To(BeEmpty())
	})

	It("holds a cluster with no health report", func() {
		Expect(notEvacuable(clusterOn(fixtureDP1))).To(ContainSubstring("not healthy"))
	})

	It("holds a cluster whose health predates its current spec", func() {
		Expect(notEvacuable(healthy(4, 3))).To(ContainSubstring("not yet reconciled"))
	})

	It("holds an unhealthy cluster", func() {
		c := healthy(1, 1)
		c.Status.Conditions[0].Status = metav1.ConditionFalse
		Expect(notEvacuable(c)).To(ContainSubstring("not healthy"))
	})

	It("holds a cluster mid-replacement or mid-update", func() {
		for _, t := range []string{conditionScaling, conditionUpdating} {
			c := healthy(1, 1)
			c.Status.Conditions = append(c.Status.Conditions, metav1.Condition{Type: t, Status: metav1.ConditionTrue})
			Expect(notEvacuable(c)).To(ContainSubstring("in progress"))
		}
	})
})

var _ = Describe("Dataplane controller", func() {
	var r *DataplaneReconciler

	BeforeEach(func() {
		r = &DataplaneReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: newDataplaneCache("", "")}
	})

	AfterEach(func() {
		var clusters etcdclusterv1alpha1.EtcdClusterList
		Expect(k8sClient.List(ctx, &clusters, client.InNamespace(fixtureNamespace))).To(Succeed())
		for i := range clusters.Items {
			if clusters.Items[i].Name == "test-resource" {
				continue
			}
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, &clusters.Items[i]))).To(Succeed())
		}
		var dps etcdclusterv1alpha1.DataplaneList
		Expect(k8sClient.List(ctx, &dps)).To(Succeed())
		for i := range dps.Items {
			dp := &dps.Items[i]
			if len(dp.Finalizers) > 0 {
				dp.Finalizers = nil
				Expect(client.IgnoreNotFound(k8sClient.Update(ctx, dp))).To(Succeed())
			}
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, dp))).To(Succeed())
		}
	})

	newDP := func(name string) {
		dp := &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				KubeconfigSecret: etcdclusterv1alpha1.KubeconfigSecretReference{Name: name + "-kubeconfig"},
			},
		}
		Expect(k8sClient.Create(ctx, dp)).To(Succeed())
	}

	markReady := func(name string) {
		var dp etcdclusterv1alpha1.Dataplane
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: name}, &dp)).To(Succeed())
		meta.SetStatusCondition(&dp.Status.Conditions, metav1.Condition{
			// Ready AND Available (#59): what a probing reconciler reports
			// for an operationally healthy plane, so the placement
			// selector admits it as a spare.
			Type: etcdclusterv1alpha1.ConditionDataplaneReady, Status: metav1.ConditionTrue,
			Reason: testReachableReason, Message: "test",
		})
		meta.SetStatusCondition(&dp.Status.Conditions, metav1.Condition{
			Type: etcdclusterv1alpha1.ConditionDataplaneAvailable, Status: metav1.ConditionTrue,
			Reason: reasonOperational, Message: "test probes pass",
		})
		Expect(k8sClient.Status().Update(ctx, &dp)).To(Succeed())
	}

	// newCluster creates an EtcdCluster on the named planes and reports it
	// settled and healthy for its current generation.
	// newCluster creates an EtcdCluster on the named planes and reports it
	// settled and healthy for its current generation. The placement is
	// written after the create: the apiserver returns a created object
	// with an empty status, which would otherwise wipe it.
	newCluster := func(name string, healthy bool, dps ...string) *etcdclusterv1alpha1.EtcdCluster {
		c := &etcdclusterv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: fixtureNamespace}}
		c.Spec.Members = int32(len(dps))
		c.Spec.Image = fixtureImage
		c.Spec.DeliveredVersion = fixtureDeliveredVersion
		c.Spec.Endpoint = etcdclusterv1alpha1.EndpointSpec{Host: "vip.example.com"}
		Expect(k8sClient.Create(ctx, c)).To(Succeed())
		for _, dp := range dps {
			c.Status.Placement.Current = append(c.Status.Placement.Current, etcdclusterv1alpha1.PlacementMember{
				Name: dp, Member: memberName(name, dp),
			})
		}
		status := metav1.ConditionTrue
		if !healthy {
			status = metav1.ConditionFalse
		}
		c.Status.Conditions = []metav1.Condition{{
			Type: conditionQuorumHealthy, Status: status, Reason: "Test", Message: "test",
			ObservedGeneration: c.Generation, LastTransitionTime: metav1.Now(),
		}}
		Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())
		return c
	}

	// moveCluster simulates the cluster controller's re-selection off the
	// draining evac-dp1: the member leaves the retiring plane for its
	// replacement, in both the observed and the target placement.
	moveCluster := func(name, to string) {
		var c etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: fixtureNamespace, Name: name}, &c)).To(Succeed())
		replace := func(entries []etcdclusterv1alpha1.PlacementMember) []etcdclusterv1alpha1.PlacementMember {
			out := make([]etcdclusterv1alpha1.PlacementMember, 0, len(entries))
			for _, pm := range entries {
				if pm.Name != fixtureEvacDP1 {
					out = append(out, pm)
				}
			}
			if to != "" {
				out = append(out, etcdclusterv1alpha1.PlacementMember{Name: to, Member: memberName(name, to)})
			}
			return out
		}
		c.Status.Placement.Current = replace(c.Status.Placement.Current)
		c.Status.Placement.Target = replace(c.Status.Placement.Target)
		Expect(k8sClient.Status().Update(ctx, &c)).To(Succeed())
	}

	reconcileDP := func(name string) (reconcile.Result, error) {
		return r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: name}})
	}

	getDP := func(name string) (*etcdclusterv1alpha1.Dataplane, error) {
		var dp etcdclusterv1alpha1.Dataplane
		err := k8sClient.Get(ctx, client.ObjectKey{Name: name}, &dp)
		return &dp, err
	}

	// currentPlanes reads a cluster's observed placement: the planes its
	// members run on.
	currentPlanes := func(name string) []string {
		var c etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: fixtureNamespace, Name: name}, &c)).To(Succeed())
		names := make([]string, 0, len(c.Status.Placement.Current))
		for _, pm := range c.Status.Placement.Current {
			names = append(names, pm.Name)
		}
		return names
	}

	Context("zone hydration (#8)", func() {
		var zones *fakeZoneResolver

		newSTSDP := func() {
			dp := &etcdclusterv1alpha1.Dataplane{
				ObjectMeta: metav1.ObjectMeta{Name: zoneDP},
				Spec: etcdclusterv1alpha1.DataplaneSpec{
					STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + zoneDP, RoleARN: testRoleARN},
				},
			}
			Expect(k8sClient.Create(ctx, dp)).To(Succeed())
		}

		BeforeEach(func() {
			zones = &fakeZoneResolver{}
			r.dataplane = newDataplaneCache("us-east-2", "")
			r.dataplane.zonesSTS = zones.resolve
			// The probe must not reach for AWS: the STS client build fails
			// offline, which is the Unreachable path.
			r.dataplane.buildSTS = (&fakeSTSBuilder{err: errors.New("offline")}).build
		})

		hydrated := func(name string) []etcdclusterv1alpha1.DataplaneZone {
			dp, err := getDP(name)
			Expect(err).NotTo(HaveOccurred())
			return dp.Status.Zones
		}

		It("writes an STS plane's zones, sorted by id, with their subnets", func() {
			newSTSDP()
			zones.zones = []awssts.Zone{
				{ID: zoneCID, Name: zoneCName, Subnets: []string{subnetC}},
				{ID: zoneAID, Name: zoneAName, Subnets: []string{subnetA1, subnetA2}},
				{ID: zoneBID, Name: zoneBName, Subnets: []string{subnetB}},
			}
			_, err := reconcileDP(zoneDP)
			Expect(err).NotTo(HaveOccurred())

			Expect(hydrated(zoneDP)).To(Equal([]etcdclusterv1alpha1.DataplaneZone{
				{ID: zoneAID, Name: zoneAName, Subnets: []string{subnetA1, subnetA2}},
				{ID: zoneBID, Name: zoneBName, Subnets: []string{subnetB}},
				{ID: zoneCID, Name: zoneCName, Subnets: []string{subnetC}},
			}))
			Expect(zones.configs).To(HaveLen(1))
			Expect(zones.configs[0]).To(Equal(awssts.Config{ClusterName: "eqo-" + zoneDP, RoleARN: testRoleARN, Region: testAWSRegion}))
		})

		It("keeps the previous zones and the reconcile healthy when the lookup fails", func() {
			newSTSDP()
			zones.zones = []awssts.Zone{{ID: zoneAID, Name: zoneAName}}
			_, err := reconcileDP(zoneDP)
			Expect(err).NotTo(HaveOccurred())
			Expect(hydrated(zoneDP)).To(HaveLen(1))

			zones.err = errors.New("UnauthorizedOperation: ec2:DescribeSubnets")
			res, err := reconcileDP(zoneDP)
			Expect(err).NotTo(HaveOccurred(), "a DescribeSubnets outage must not fail the reconcile")
			Expect(res.RequeueAfter).To(Equal(requeueSteady))
			Expect(hydrated(zoneDP)).To(Equal([]etcdclusterv1alpha1.DataplaneZone{{ID: zoneAID, Name: zoneAName}}),
				"stale zones are kept")
		})

		It("clears the zones when the plane reports no subnets", func() {
			newSTSDP()
			zones.zones = []awssts.Zone{{ID: zoneAID, Name: zoneAName}}
			_, err := reconcileDP(zoneDP)
			Expect(err).NotTo(HaveOccurred())

			zones.zones = nil
			_, err = reconcileDP(zoneDP)
			Expect(err).NotTo(HaveOccurred())
			Expect(hydrated(zoneDP)).To(BeEmpty())
		})

		It("follows a changed zone table", func() {
			newSTSDP()
			zones.zones = []awssts.Zone{{ID: zoneAID, Name: zoneAName}}
			_, err := reconcileDP(zoneDP)
			Expect(err).NotTo(HaveOccurred())

			zones.zones = []awssts.Zone{{ID: zoneAID, Name: zoneAName}, {ID: zoneBID, Name: zoneBName}}
			_, err = reconcileDP(zoneDP)
			Expect(err).NotTo(HaveOccurred())
			Expect(hydrated(zoneDP)).To(HaveLen(2), "a subnet added in a new zone is picked up")
		})

		It("leaves a kubeconfig-profile plane without zones and never asks AWS", func() {
			newDP("zone-kind")
			zones.zones = []awssts.Zone{{ID: zoneAID, Name: zoneAName}}
			_, err := reconcileDP("zone-kind")
			Expect(err).NotTo(HaveOccurred())
			Expect(hydrated("zone-kind")).To(BeEmpty())
			Expect(zones.configs).To(BeEmpty())
		})

		It("does not mark a plane NotReady because zones failed", func() {
			// The probe result and the zone lookup are independent: the
			// Ready condition reflects the probe alone (Unreachable here,
			// since the client build is offline).
			newSTSDP()
			zones.err = errors.New("throttled")
			_, err := reconcileDP(zoneDP)
			Expect(err).NotTo(HaveOccurred())
			dp, err := getDP(zoneDP)
			Expect(err).NotTo(HaveOccurred())
			ready := meta.FindStatusCondition(dp.Status.Conditions, etcdclusterv1alpha1.ConditionDataplaneReady)
			Expect(ready).NotTo(BeNil())
			Expect(ready.Message).To(ContainSubstring("offline"))
			Expect(ready.Message).NotTo(ContainSubstring("throttled"))
		})
	})

	It("registers the evacuation finalizer on a live Dataplane and reports an unreachable plane without a member count", func() {
		newDP(fixtureEvacDP1)
		newCluster("evac-c1", true, fixtureEvacDP1)

		_, err := reconcileDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())

		dp, err := getDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		Expect(dp.Finalizers).To(ContainElement(dataplaneFinalizer))
		Expect(dp.Status.Members).To(BeNil(), "an unreachable plane cannot be counted; no guessed number")
		ready := meta.FindStatusCondition(dp.Status.Conditions, etcdclusterv1alpha1.ConditionDataplaneReady)
		Expect(ready).NotTo(BeNil())
		// No kubeconfig Secret exists in envtest: unreachable, and said so;
		// a brand-new plane reports the failure at once (#59).
		Expect(ready.Status).To(Equal(metav1.ConditionFalse))
		Expect(ready.Reason).To(Equal(reasonAPIServerUnreachable))
		available := meta.FindStatusCondition(dp.Status.Conditions, etcdclusterv1alpha1.ConditionDataplaneAvailable)
		Expect(available).NotTo(BeNil())
		Expect(available.Status).To(Equal(metav1.ConditionFalse))
		Expect(available.Reason).To(Equal(reasonAPIServerUnreachable), "Available carries the immediate verdict")
	})

	It("counts every Member the plane hosts, whichever hub owns it, past the old 64-entry list (#36)", func() {
		// status.members is the plane's own truth, read from the plane:
		// Dataplanes are cluster-scoped and shared, so a hub that counted
		// only the EtcdClusters it can list would under-report a plane
		// another hub also uses, and two hubs would write two different
		// numbers. 70 one-member quorums on one plane overflowed the old
		// activeClusters list (MaxItems=64) and every Dataplane status
		// write was rejected (CP-C run 2: 296 "Too many: 65").
		cache := newDataplaneCache(testAWSRegion, "")
		objs := make([]client.Object, 0, 71)
		for i := range 70 {
			objs = append(objs, &memberv1alpha1.Member{ObjectMeta: metav1.ObjectMeta{
				Namespace: fmt.Sprintf("perf-%03d", i), Name: fmt.Sprintf("perf-%03d-dp1-a", i),
			}})
		}
		objs = append(objs, &memberv1alpha1.Member{ObjectMeta: metav1.ObjectMeta{
			Namespace: "other-hub-quorum", Name: "foreign-dp1-a",
		}})
		objs = append(objs, operationalPlaneObjects()...)
		plane := fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(objs...).Build()
		cache.buildSTS = (&fakeSTSBuilder{client: plane, endpoint: "https://eqo-" + fixtureEvacDP1}).build
		r = &DataplaneReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache}
		Expect(k8sClient.Create(ctx, &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: fixtureEvacDP1},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + fixtureEvacDP1, RoleARN: testRoleARN},
			},
		})).To(Succeed())

		_, err := reconcileDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		dp, err := getDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		Expect(dp.Status.Members).NotTo(BeNil())
		Expect(*dp.Status.Members).To(Equal(int32(71)), "70 of this hub's members plus the other hub's one")
		ready := meta.FindStatusCondition(dp.Status.Conditions, etcdclusterv1alpha1.ConditionDataplaneReady)
		Expect(ready.Status).To(Equal(metav1.ConditionTrue))
		available := meta.FindStatusCondition(dp.Status.Conditions, etcdclusterv1alpha1.ConditionDataplaneAvailable)
		Expect(available).NotTo(BeNil())
		Expect(available.Status).To(Equal(metav1.ConditionTrue), "a plane passing every probe is Available")

		By("an emptied plane reports zero, not an absent count")
		Expect(plane.DeleteAllOf(ctx, &memberv1alpha1.Member{}, client.InNamespace("other-hub-quorum"))).To(Succeed())
		for i := range 70 {
			Expect(plane.DeleteAllOf(ctx, &memberv1alpha1.Member{}, client.InNamespace(fmt.Sprintf("perf-%03d", i)))).To(Succeed())
		}
		_, err = reconcileDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		dp, err = getDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		Expect(dp.Status.Members).NotTo(BeNil())
		Expect(*dp.Status.Members).To(BeZero())
	})

	// zonedCountingPlane stands up an STS Dataplane whose zone table is
	// resolved from a fake (use2-az1..3 / us-east-2a..c) and whose API is
	// a fake plane client, optionally wrapped to count NodeList calls.
	zonedCountingPlane := func(name string, objs []client.Object, countNodeLists *int) *dataplaneCache {
		cache := newDataplaneCache(testAWSRegion, "")
		cache.zonesSTS = (&fakeZoneResolver{zones: []awssts.Zone{
			{ID: zoneAID, Name: zoneAName, Subnets: []string{subnetA1}},
			{ID: zoneBID, Name: zoneBName, Subnets: []string{subnetB}},
			{ID: zoneCID, Name: zoneCName, Subnets: []string{subnetC}},
		}}).resolve
		plane := fake.NewClientBuilder().WithScheme(remoteScheme()).
			WithObjects(append(append([]client.Object{}, objs...), operationalPlaneObjects()...)...).Build()
		remote := client.Client(plane)
		if countNodeLists != nil {
			remote = interceptor.NewClient(plane, interceptor.Funcs{
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if _, ok := list.(*corev1.NodeList); ok {
						*countNodeLists++
					}
					return c.List(ctx, list, opts...)
				},
			})
		}
		cache.buildSTS = (&fakeSTSBuilder{client: remote, endpoint: "https://eqo-" + name}).build
		Expect(k8sClient.Create(ctx, &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + name, RoleARN: testRoleARN},
			},
		})).To(Succeed())
		return cache
	}

	// planeMember is one Member on the counting plane: spec.zone when the
	// member carries one, else a scheduled node whose zone the count falls
	// back to.
	planeMember := func(namespace, name, zone, nodeName string) *memberv1alpha1.Member {
		return &memberv1alpha1.Member{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
			Spec:   memberv1alpha1.MemberSpec{Zone: zone},
			Status: memberv1alpha1.MemberStatus{NodeName: nodeName},
		}
	}

	It("counts every Member per zone, spec.zone first and the scheduled node's zone second (#53)", func() {
		const name = "zone-count-dp"
		nodeLists := 0
		worker := zonedNode("worker-2b", zoneBName, "10.9.2.1")
		cache := zonedCountingPlane(name, []client.Object{
			// Two members in us-east-2a by their immutable spec.zone, one
			// of this hub's namespaces and one of a foreign hub's — both
			// counted, whatever hub owns them, even while unscheduled.
			planeMember("perf-001", "perf-001-"+name+"-a", zoneAName, ""),
			planeMember("other-hub-quorum", "foreign-"+name+"-a", zoneAName, ""),
			// A legacy member without spec.zone, scheduled onto a node in
			// us-east-2b: its zone comes from the node's label.
			planeMember("perf-002", "perf-002-"+name+"-a", "", "worker-2b"),
			&worker,
			// us-east-2c hosts nothing.
		}, &nodeLists)
		r = &DataplaneReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache}

		_, err := reconcileDP(name)
		Expect(err).NotTo(HaveOccurred())
		dp, err := getDP(name)
		Expect(err).NotTo(HaveOccurred())
		Expect(dp.Status.Members).NotTo(BeNil())
		Expect(*dp.Status.Members).To(Equal(int32(3)))
		Expect(dp.Status.Zones).To(HaveLen(3))
		By("reporting an explicit 0 for the empty zone, never an absent count")
		for i, want := range []int32{2, 1, 0} {
			Expect(dp.Status.Zones[i].Members).NotTo(BeNil(), "zone %s", dp.Status.Zones[i].Name)
			Expect(*dp.Status.Zones[i].Members).To(Equal(want), "zone %s", dp.Status.Zones[i].Name)
		}
		Expect(nodeLists).To(Equal(1), "the NodeList runs once, and only because a member needs the fallback")
	})

	It("lists no Nodes at all when every Member carries spec.zone (#53)", func() {
		const name = "zone-count-zoned"
		nodeLists := 0
		cache := zonedCountingPlane(name, []client.Object{
			planeMember("perf-001", "perf-001-"+name+"-a", zoneAName, ""),
			planeMember("perf-002", "perf-002-"+name+"-a", zoneBName, ""),
		}, &nodeLists)
		r = &DataplaneReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache}

		_, err := reconcileDP(name)
		Expect(err).NotTo(HaveOccurred())
		dp, err := getDP(name)
		Expect(err).NotTo(HaveOccurred())
		Expect(*dp.Status.Members).To(Equal(int32(2)))
		Expect(nodeLists).To(BeZero(), "no member needs the node fallback, so no NodeList runs")
	})

	It("resets every per-zone count, keeping the zone table, when the plane turns unreachable (#53)", func() {
		const name = "zone-count-down"
		cache := zonedCountingPlane(name, []client.Object{
			planeMember("perf-001", "perf-001-"+name+"-a", zoneAName, ""),
			planeMember("perf-002", "perf-002-"+name+"-a", zoneBName, ""),
		}, nil)
		r = &DataplaneReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache}
		_, err := reconcileDP(name)
		Expect(err).NotTo(HaveOccurred())
		dp, err := getDP(name)
		Expect(err).NotTo(HaveOccurred())
		Expect(*dp.Status.Members).To(Equal(int32(2)))

		By("the plane going silent")
		cache.buildSTS = (&fakeSTSBuilder{err: errors.New("offline")}).build
		_, err = reconcileDP(name)
		Expect(err).NotTo(HaveOccurred())
		dp, err = getDP(name)
		Expect(err).NotTo(HaveOccurred())
		Expect(dp.Status.Members).To(BeNil(), "an unreachable plane cannot be counted; no guessed number")
		Expect(dp.Status.Zones).To(HaveLen(3))
		for i := range dp.Status.Zones {
			Expect(dp.Status.Zones[i].Members).To(BeNil(), "zone %s", dp.Status.Zones[i].Name)
			Expect(dp.Status.Zones[i].ID).NotTo(BeEmpty())
			Expect(dp.Status.Zones[i].Name).NotTo(BeEmpty())
			Expect(dp.Status.Zones[i].Subnets).NotTo(BeEmpty())
		}
	})

	It("counts an unzoned plane's Members without listing Nodes (#53)", func() {
		const name = "zone-count-kind"
		nodeLists := 0
		cache := newDataplaneCache(testAWSRegion, "")
		cache.zonesSTS = (&fakeZoneResolver{}).resolve // supported, no zones
		plane := fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(
			planeMember("perf-001", "perf-001-"+name+"-a", "", "worker-x"),
			planeMember("perf-002", "perf-002-"+name+"-a", "", "worker-y"),
			planeMember("other-hub-quorum", "foreign-"+name+"-a", "", "worker-z"),
		).WithObjects(operationalPlaneObjects()...).Build()
		remote := interceptor.NewClient(plane, interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, ok := list.(*corev1.NodeList); ok {
					nodeLists++
				}
				return c.List(ctx, list, opts...)
			},
		})
		cache.buildSTS = (&fakeSTSBuilder{client: remote, endpoint: "https://eqo-" + name}).build
		Expect(k8sClient.Create(ctx, &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + name, RoleARN: testRoleARN},
			},
		})).To(Succeed())
		r = &DataplaneReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache}

		_, err := reconcileDP(name)
		Expect(err).NotTo(HaveOccurred())
		dp, err := getDP(name)
		Expect(err).NotTo(HaveOccurred())
		Expect(*dp.Status.Members).To(Equal(int32(3)))
		Expect(dp.Status.Zones).To(BeEmpty())
		Expect(nodeLists).To(BeZero(), "a plane without zones never lists Nodes")
	})

	It("releases the finalizer at once when nothing is placed on the deleted Dataplane", func() {
		newDP(fixtureEvacDP1)
		_, err := reconcileDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())

		dp, err := getDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Delete(ctx, dp)).To(Succeed())

		_, err = reconcileDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		_, err = getDP(fixtureEvacDP1)
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the object is gone once the finalizer is released")
	})

	It("reports the pending re-selection, writes no spec, and holds the finalizer", func() {
		for _, n := range []string{fixtureEvacDP1, fixtureEvacDP2, fixtureEvacDP3, fixtureEvacDP4} {
			newDP(n)
			_, err := reconcileDP(n) // finalizers
			Expect(err).NotTo(HaveOccurred())
		}
		markReady(fixtureEvacDP4)
		newCluster("evac-c1", true, fixtureEvacDP1, fixtureEvacDP2, fixtureEvacDP3)

		dp, _ := getDP(fixtureEvacDP1)
		Expect(k8sClient.Delete(ctx, dp)).To(Succeed())
		res, err := reconcileDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(requeueEvacuating))

		By("leaving the cluster untouched — its own controller re-selects")
		var c etcdclusterv1alpha1.EtcdCluster
		Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: fixtureNamespace, Name: "evac-c1"}, &c)).To(Succeed())
		Expect(c.OwnerReferences).To(BeEmpty())
		Expect(c.Status.Placement.Current).To(HaveLen(3), "no spec or status is written on the cluster's behalf")

		By("holding the finalizer with the drain reported and nothing blocked")
		dp, err = getDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		Expect(dp.Finalizers).To(ContainElement(dataplaneFinalizer))
		evacuating := meta.FindStatusCondition(dp.Status.Conditions, etcdclusterv1alpha1.ConditionDataplaneEvacuating)
		Expect(evacuating).NotTo(BeNil())
		Expect(evacuating.Status).To(Equal(metav1.ConditionTrue))
		Expect(evacuating.Message).To(ContainSubstring("re-selection onto " + fixtureEvacDP4))
		blocked := meta.FindStatusCondition(dp.Status.Conditions, etcdclusterv1alpha1.ConditionDataplaneEvacuationBlocked)
		Expect(blocked).NotTo(BeNil())
		Expect(blocked.Status).To(Equal(metav1.ConditionFalse))

		By("releasing once the cluster's members have left the plane and no projection remains")
		moveCluster("evac-c1", fixtureEvacDP4)
		_, err = reconcileDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		_, err = getDP(fixtureEvacDP1)
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the object is gone once the finalizer is released")
	})

	It("releases the finalizer once the cluster has left the Dataplane and no projection remains", func() {
		for _, n := range []string{fixtureEvacDP1, fixtureEvacDP4} {
			newDP(n)
			_, err := reconcileDP(n) // finalizers
			Expect(err).NotTo(HaveOccurred())
		}
		markReady(fixtureEvacDP4)
		newCluster("evac-c1", true, fixtureEvacDP1)

		dp, _ := getDP(fixtureEvacDP1)
		Expect(k8sClient.Delete(ctx, dp)).To(Succeed())
		_, err := reconcileDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		Expect(currentPlanes("evac-c1")).To(Equal([]string{fixtureEvacDP1}), "nothing moves until the cluster re-selects")

		By("the cluster controller settling on the new placement without a history entry for evac-dp1")
		moveCluster("evac-c1", fixtureEvacDP4)
		_, err = reconcileDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		_, err = getDP(fixtureEvacDP1)
		Expect(apierrors.IsNotFound(err)).To(BeTrue())
	})

	It("keeps the finalizer and reports NoSpareDataplane when no spare exists", func() {
		for _, n := range []string{fixtureEvacDP1, fixtureEvacDP2, fixtureEvacDP3} {
			newDP(n)
			_, err := reconcileDP(n)
			Expect(err).NotTo(HaveOccurred())
		}
		newCluster("evac-c1", true, fixtureEvacDP1, fixtureEvacDP2, fixtureEvacDP3)

		dp, _ := getDP(fixtureEvacDP1)
		Expect(k8sClient.Delete(ctx, dp)).To(Succeed())
		_, err := reconcileDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())

		Expect(currentPlanes("evac-c1")).To(Equal([]string{fixtureEvacDP1, fixtureEvacDP2, fixtureEvacDP3}))
		dp, err = getDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		Expect(dp.Finalizers).To(ContainElement(dataplaneFinalizer))
		blocked := meta.FindStatusCondition(dp.Status.Conditions, etcdclusterv1alpha1.ConditionDataplaneEvacuationBlocked)
		Expect(blocked).NotTo(BeNil())
		Expect(blocked.Status).To(Equal(metav1.ConditionTrue))
		Expect(blocked.Reason).To(Equal("NoSpareDataplane"))
		Expect(blocked.Message).To(ContainSubstring("default/evac-c1"))
	})

	It("blocks a clusterZone evacuation on NoZoneCompatibleSpare, then proceeds once a compatible zone appears (#8)", func() {
		const retiring, keptB, keptC, spare = "zevac-dp1", "zevac-dp2", "zevac-dp3", "zevac-dp4"
		setZones := func(name string, names ...string) {
			dp, err := getDP(name)
			Expect(err).NotTo(HaveOccurred())
			dp.Status.Zones = nil
			for i, n := range names {
				dp.Status.Zones = append(dp.Status.Zones, etcdclusterv1alpha1.DataplaneZone{ID: fmt.Sprintf("use2-az%d", i+1), Name: n})
			}
			Expect(k8sClient.Status().Update(ctx, dp)).To(Succeed())
		}
		for _, n := range []string{retiring, keptB, keptC, spare} {
			newDP(n)
			_, err := reconcileDP(n)
			Expect(err).NotTo(HaveOccurred())
		}
		markReady(spare)
		// The spare offers only a zone the surviving members hold.
		setZones(spare, zoneBName)

		const clusterName = "zevac-zc"
		c := newCluster(clusterName, true, retiring, keptB, keptC)
		c.Spec.FailureDomain = etcdclusterv1alpha1.FailureDomainClusterZone // no webhook in this suite
		Expect(k8sClient.Update(ctx, c)).To(Succeed())
		c.Status.Conditions[0].ObservedGeneration = c.Generation // the update bumped it; stay settled
		for plane, zone := range byPlane(retiring, zoneAName, keptB, zoneBName, keptC, zoneCName) {
			for i := range c.Status.Placement.Current {
				if c.Status.Placement.Current[i].Name == plane {
					c.Status.Placement.Current[i].Zone = zone
				}
			}
		}
		Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())

		dp, _ := getDP(retiring)
		Expect(k8sClient.Delete(ctx, dp)).To(Succeed())
		res, err := reconcileDP(retiring)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(requeueEvacuating), "a blocked drain re-evaluates on the evacuation requeue")

		By("leaving the placement alone and holding the finalizer")
		Expect(currentPlanes(clusterName)).To(Equal([]string{retiring, keptB, keptC}))
		dp, err = getDP(retiring)
		Expect(err).NotTo(HaveOccurred())
		Expect(dp.Finalizers).To(ContainElement(dataplaneFinalizer))
		blocked := meta.FindStatusCondition(dp.Status.Conditions, etcdclusterv1alpha1.ConditionDataplaneEvacuationBlocked)
		Expect(blocked).NotTo(BeNil())
		Expect(blocked.Status).To(Equal(metav1.ConditionTrue))
		Expect(blocked.Reason).To(Equal(reasonNoZoneCompatibleSpare))
		Expect(blocked.Message).To(And(ContainSubstring("default/"+clusterName), ContainSubstring(spare)))

		By("unblocking once the spare offers the retiring member's zone")
		setZones(spare, zoneBName, zoneAName)
		_, err = reconcileDP(retiring)
		Expect(err).NotTo(HaveOccurred())
		Expect(currentPlanes(clusterName)).To(Equal([]string{retiring, keptB, keptC}),
			"the move stays the cluster controller's; only the block is lifted")
		dp, err = getDP(retiring)
		Expect(err).NotTo(HaveOccurred())
		blocked = meta.FindStatusCondition(dp.Status.Conditions, etcdclusterv1alpha1.ConditionDataplaneEvacuationBlocked)
		Expect(blocked.Status).To(Equal(metav1.ConditionFalse))
	})

	It("does not evacuate a spare that is not ready", func() {
		for _, n := range []string{fixtureEvacDP1, fixtureEvacDP4} {
			newDP(n)
			_, err := reconcileDP(n)
			Expect(err).NotTo(HaveOccurred())
		}
		newCluster("evac-c1", true, fixtureEvacDP1)

		dp, _ := getDP(fixtureEvacDP1)
		Expect(k8sClient.Delete(ctx, dp)).To(Succeed())
		_, err := reconcileDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())

		Expect(currentPlanes("evac-c1")).To(Equal([]string{fixtureEvacDP1}))
	})

	It("waits for an unhealthy cluster instead of risking quorum with a second change", func() {
		for _, n := range []string{fixtureEvacDP1, fixtureEvacDP2, fixtureEvacDP3, fixtureEvacDP4} {
			newDP(n)
			_, err := reconcileDP(n)
			Expect(err).NotTo(HaveOccurred())
		}
		markReady(fixtureEvacDP4)
		newCluster("evac-c1", false, fixtureEvacDP1, fixtureEvacDP2, fixtureEvacDP3)

		dp, _ := getDP(fixtureEvacDP1)
		Expect(k8sClient.Delete(ctx, dp)).To(Succeed())
		_, err := reconcileDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())

		Expect(currentPlanes("evac-c1")).To(Equal([]string{fixtureEvacDP1, fixtureEvacDP2, fixtureEvacDP3}))
		dp, err = getDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		Expect(dp.Finalizers).To(ContainElement(dataplaneFinalizer))
		evacuating := meta.FindStatusCondition(dp.Status.Conditions, etcdclusterv1alpha1.ConditionDataplaneEvacuating)
		Expect(evacuating.Message).To(ContainSubstring("quorum not healthy"))
		blocked := meta.FindStatusCondition(dp.Status.Conditions, etcdclusterv1alpha1.ConditionDataplaneEvacuationBlocked)
		Expect(blocked.Status).To(Equal(metav1.ConditionFalse))
	})

	It("evacuates each affected cluster independently", func() {
		for _, n := range []string{fixtureEvacDP1, fixtureEvacDP2, fixtureEvacDP4, "evac-dp5"} {
			newDP(n)
			_, err := reconcileDP(n)
			Expect(err).NotTo(HaveOccurred())
		}
		markReady(fixtureEvacDP4)
		markReady("evac-dp5")
		newCluster("evac-c1", true, fixtureEvacDP1)
		newCluster("evac-c2", true, fixtureEvacDP1)

		dp, _ := getDP(fixtureEvacDP1)
		Expect(k8sClient.Delete(ctx, dp)).To(Succeed())
		_, err := reconcileDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())

		dp, err = getDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		evacuating := meta.FindStatusCondition(dp.Status.Conditions, etcdclusterv1alpha1.ConditionDataplaneEvacuating)
		Expect(evacuating.Message).To(And(
			ContainSubstring("default/evac-c1"), ContainSubstring("default/evac-c2")),
			"each cluster is reported on its own")

		By("each cluster leaving on its own schedule")
		moveCluster("evac-c1", fixtureEvacDP4)
		_, err = reconcileDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		_, err = getDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred(), "a cluster still placed holds the finalizer")
		moveCluster("evac-c2", "evac-dp5")
		_, err = reconcileDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		_, err = getDP(fixtureEvacDP1)
		Expect(apierrors.IsNotFound(err)).To(BeTrue())
	})

	It("holds the finalizer while a retired plane still carries the cluster's projection", func() {
		// A plane whose API cannot be verified is not guessed clean: the
		// kubeconfig Secret is missing in envtest, so the check errors and
		// the finalizer stays.
		newDP(fixtureEvacDP1)
		_, err := reconcileDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		c := newCluster("evac-c1", true, fixtureEvacDP2)
		c.Status.KnownDataplanes = []etcdclusterv1alpha1.DataplaneReference{{Name: fixtureEvacDP1}, {Name: fixtureEvacDP2}}
		Expect(k8sClient.Status().Update(ctx, c)).To(Succeed())

		dp, _ := getDP(fixtureEvacDP1)
		Expect(k8sClient.Delete(ctx, dp)).To(Succeed())
		res, err := reconcileDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(requeueEvacuating))

		dp, err = getDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		Expect(dp.Finalizers).To(ContainElement(dataplaneFinalizer))
		evacuating := meta.FindStatusCondition(dp.Status.Conditions, etcdclusterv1alpha1.ConditionDataplaneEvacuating)
		Expect(evacuating.Reason).To(Equal("CleaningUp"))
		Expect(evacuating.Message).To(ContainSubstring("cannot yet verify"))
	})

	It("holds the finalizer while the plane still hosts another hub's members (shared Dataplanes)", func() {
		// Dataplanes are cluster-scoped and shared: a namespaced control
		// operator (a second hub on the same fleet) lists only its own
		// namespaces' clusters, so its per-cluster view of a draining
		// plane can be empty while the plane still carries another hub's
		// Members. The release condition must hold on what the plane
		// ITSELF hosts (observed live: the second hub's operator released
		// dp3's finalizer the moment its own quorum left, and the first
		// hub's evacuations deadlocked on the vanished Dataplane).
		remote := map[string]client.Client{}
		cache := newDataplaneCache(testAWSRegion, "")
		cache.buildSTS = func(_ context.Context, cfg awssts.Config) (client.Client, string, error) {
			c, ok := remote[cfg.ClusterName]
			if !ok {
				return nil, "", errors.New("no such plane " + cfg.ClusterName)
			}
			return c, "https://" + cfg.ClusterName, nil
		}
		r = &DataplaneReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache}
		foreign := &memberv1alpha1.Member{
			ObjectMeta: metav1.ObjectMeta{Namespace: "other-hub-quorum", Name: "foreign-dp1-a"},
		}
		remote["eqo-"+fixtureEvacDP1] = fake.NewClientBuilder().WithScheme(remoteScheme()).
			WithObjects(append([]client.Object{foreign}, operationalPlaneObjects()...)...).Build()
		dp := &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: fixtureEvacDP1},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + fixtureEvacDP1, RoleARN: testRoleARN},
			},
		}
		Expect(k8sClient.Create(ctx, dp)).To(Succeed())

		_, err := reconcileDP(fixtureEvacDP1) // finalizer registered
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Delete(ctx, dp)).To(Succeed())

		res, err := reconcileDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(requeueEvacuating), "the other hub's member keeps the finalizer")
		dp, err = getDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		evacuating := meta.FindStatusCondition(dp.Status.Conditions, etcdclusterv1alpha1.ConditionDataplaneEvacuating)
		Expect(evacuating.Message).To(ContainSubstring("member projection"))

		By("the foreign member leaving the plane releases it")
		Expect(remote["eqo-"+fixtureEvacDP1].Delete(ctx, foreign)).To(Succeed())
		_, err = reconcileDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		_, err = getDP(fixtureEvacDP1)
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the object is gone once the plane hosts nothing")
	})

	It("lets a cluster that is itself being deleted tear down its own projection", func() {
		for _, n := range []string{fixtureEvacDP1, fixtureEvacDP4} {
			newDP(n)
			_, err := reconcileDP(n)
			Expect(err).NotTo(HaveOccurred())
		}
		markReady(fixtureEvacDP4)
		c := newCluster("evac-c1", true, fixtureEvacDP1)
		c.Finalizers = []string{"test.example.com/hold"}
		Expect(k8sClient.Update(ctx, c)).To(Succeed())
		Expect(k8sClient.Delete(ctx, c)).To(Succeed())

		dp, _ := getDP(fixtureEvacDP1)
		Expect(k8sClient.Delete(ctx, dp)).To(Succeed())
		_, err := reconcileDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())

		Expect(currentPlanes("evac-c1")).To(Equal([]string{fixtureEvacDP1}), "a deleting cluster is not re-placed")
		dp, err = getDP(fixtureEvacDP1)
		Expect(err).NotTo(HaveOccurred())
		evacuating := meta.FindStatusCondition(dp.Status.Conditions, etcdclusterv1alpha1.ConditionDataplaneEvacuating)
		Expect(evacuating.Message).To(ContainSubstring("being deleted"))
	})
})

// probePlane stands up an STS Dataplane whose plane client answers on a
// fake, so the #59 operational probes run against objects the spec
// controls: hosts lists what the plane starts with, and the returned
// function swaps the live object set.
var _ = Describe("Dataplane operational availability probes (#59)", func() {
	const probeDPName = "probe-dp1"

	newProbeDP := func() {
		Expect(k8sClient.Create(ctx, &etcdclusterv1alpha1.Dataplane{
			ObjectMeta: metav1.ObjectMeta{Name: probeDPName},
			Spec: etcdclusterv1alpha1.DataplaneSpec{
				STS: etcdclusterv1alpha1.STSAuth{ClusterName: "eqo-" + probeDPName, RoleARN: testRoleARN},
			},
		})).To(Succeed())
	}

	planeWith := func(objs ...client.Object) *dataplaneCache {
		cache := newDataplaneCache(testAWSRegion, "")
		plane := fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(objs...).Build()
		cache.buildSTS = (&fakeSTSBuilder{client: plane, endpoint: "https://eqo-" + probeDPName}).build
		return cache
	}

	fetchDP := func() (*etcdclusterv1alpha1.Dataplane, error) {
		var dp etcdclusterv1alpha1.Dataplane
		err := k8sClient.Get(ctx, client.ObjectKey{Name: probeDPName}, &dp)
		return &dp, err
	}

	cond := func(name string) *metav1.Condition {
		dp, err := fetchDP()
		ExpectWithOffset(1, err).NotTo(HaveOccurred())
		return meta.FindStatusCondition(dp.Status.Conditions, name)
	}

	operate := func(r *DataplaneReconciler) {
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: probeDPName}})
		ExpectWithOffset(1, err).NotTo(HaveOccurred())
	}

	AfterEach(func() {
		dp, err := fetchDP()
		if err == nil {
			dp.Finalizers = nil
			Expect(client.IgnoreNotFound(k8sClient.Update(ctx, dp))).To(Succeed())
			Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, dp))).To(Succeed())
		}
	})

	It("reports Available=True/Operational when the API, the member operator and its webhook all answer", func() {
		newProbeDP()
		r := &DataplaneReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: planeWith(operationalPlaneObjects()...)}
		operate(r)
		available := cond(etcdclusterv1alpha1.ConditionDataplaneAvailable)
		Expect(available).NotTo(BeNil())
		Expect(available.Status).To(Equal(metav1.ConditionTrue))
		Expect(available.Reason).To(Equal(reasonOperational))
		ready := cond(etcdclusterv1alpha1.ConditionDataplaneReady)
		Expect(ready.Status).To(Equal(metav1.ConditionTrue))
		Expect(ready.Reason).To(Equal(testReachableReason))
	})

	It("flips Available=False/MemberOperatorUnavailable when the member operator deployment is gone", func() {
		newProbeDP()
		ready := true
		slice := &discoveryv1.EndpointSlice{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: memberOperatorNamespace, Name: memberOperatorWebhookService + "-abc",
				Labels: map[string]string{endpointSliceServiceLabel: memberOperatorWebhookService},
			},
			AddressType: discoveryv1.AddressTypeIPv4,
			Endpoints:   []discoveryv1.Endpoint{{Conditions: discoveryv1.EndpointConditions{Ready: &ready}}},
		}
		r := &DataplaneReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: planeWith(slice)}
		operate(r)
		available := cond(etcdclusterv1alpha1.ConditionDataplaneAvailable)
		Expect(available.Status).To(Equal(metav1.ConditionFalse))
		Expect(available.Reason).To(Equal(reasonMemberOperatorDown))
		Expect(available.Message).To(ContainSubstring("not found"))
		readyCond := cond(etcdclusterv1alpha1.ConditionDataplaneReady)
		Expect(readyCond.Status).To(Equal(metav1.ConditionFalse),
			"a brand-new plane never was Ready: the failure is reported at once, no debounce")
	})

	It("flips Available=False/MemberOperatorUnavailable when the deployment is scaled to 0", func() {
		newProbeDP()
		zero := int32(0)
		r := &DataplaneReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: planeWith(
			&appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Namespace: memberOperatorNamespace, Name: memberOperatorDeployment},
				Spec:       appsv1.DeploymentSpec{Replicas: &zero},
			},
		)}
		operate(r)
		available := cond(etcdclusterv1alpha1.ConditionDataplaneAvailable)
		Expect(available.Status).To(Equal(metav1.ConditionFalse))
		Expect(available.Reason).To(Equal(reasonMemberOperatorDown))
		Expect(available.Message).To(ContainSubstring("scaled to 0"))
	})

	It("flips Available=False/WebhookUnavailable when the webhook service has no ready endpoint", func() {
		newProbeDP()
		one := int32(1)
		notReady := false
		r := &DataplaneReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: planeWith(
			&appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Namespace: memberOperatorNamespace, Name: memberOperatorDeployment},
				Spec:       appsv1.DeploymentSpec{Replicas: &one},
				Status:     appsv1.DeploymentStatus{ReadyReplicas: 1},
			},
			&discoveryv1.EndpointSlice{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: memberOperatorNamespace, Name: memberOperatorWebhookService + "-abc",
					Labels: map[string]string{endpointSliceServiceLabel: memberOperatorWebhookService},
				},
				AddressType: discoveryv1.AddressTypeIPv4,
				Endpoints:   []discoveryv1.Endpoint{{Conditions: discoveryv1.EndpointConditions{Ready: &notReady}}},
			},
		)}
		operate(r)
		available := cond(etcdclusterv1alpha1.ConditionDataplaneAvailable)
		Expect(available.Status).To(Equal(metav1.ConditionFalse))
		Expect(available.Reason).To(Equal(reasonWebhookDown))
		Expect(available.Message).To(ContainSubstring("no ready endpoint"))
	})

	Context("the gap debounce", func() {
		It("holds Ready through a transient probe failure, then restores it when the plane recovers", func() {
			newProbeDP()
			healthy := planeWith(operationalPlaneObjects()...)
			fakeNow := time.Now()
			r := &DataplaneReconciler{
				Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: healthy,
				GapDebounce: time.Hour, now: func() time.Time { return fakeNow },
			}
			operate(r)
			Expect(cond(etcdclusterv1alpha1.ConditionDataplaneReady).Status).To(Equal(metav1.ConditionTrue))

			By("the member operator going down mid-life")
			plane := fake.NewClientBuilder().WithScheme(remoteScheme()).Build()
			// The endpoint participates in the plane client's cache key, so
			// each swap resolves a fresh client against the new fake.
			healthy.buildSTS = (&fakeSTSBuilder{client: plane, endpoint: "https://eqo-" + probeDPName + "-b"}).build
			res, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: probeDPName}})
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).To(Equal(requeueProbeFast), "a debounced failure polls fast")
			available := cond(etcdclusterv1alpha1.ConditionDataplaneAvailable)
			Expect(available.Status).To(Equal(metav1.ConditionFalse), "Available is immediate")
			Expect(available.Reason).To(Equal(reasonMemberOperatorDown))
			ready := cond(etcdclusterv1alpha1.ConditionDataplaneReady)
			Expect(ready.Status).To(Equal(metav1.ConditionTrue), "a single transient blip is no planeGapped")
			Expect(ready.Reason).To(Equal(reasonDegradedTransient))

			By("a second pass inside the window still holds Ready")
			fakeNow = fakeNow.Add(10 * time.Minute)
			operate(r)
			Expect(cond(etcdclusterv1alpha1.ConditionDataplaneReady).Status).To(Equal(metav1.ConditionTrue))

			By("the plane recovering before the debounce elapses")
			healthy.buildSTS = (&fakeSTSBuilder{
				client:   fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(operationalPlaneObjects()...).Build(),
				endpoint: "https://eqo-" + probeDPName + "-c",
			}).build
			operate(r)
			Expect(cond(etcdclusterv1alpha1.ConditionDataplaneReady).Status).To(Equal(metav1.ConditionTrue))
			Expect(cond(etcdclusterv1alpha1.ConditionDataplaneReady).Reason).To(Equal(testReachableReason))
			Expect(cond(etcdclusterv1alpha1.ConditionDataplaneAvailable).Status).To(Equal(metav1.ConditionTrue))

			By("a fresh failure after recovery starts a fresh debounce window")
			plane2 := fake.NewClientBuilder().WithScheme(remoteScheme()).Build()
			healthy.buildSTS = (&fakeSTSBuilder{client: plane2, endpoint: "https://eqo-" + probeDPName + "-d"}).build
			operate(r)
			Expect(cond(etcdclusterv1alpha1.ConditionDataplaneReady).Status).To(Equal(metav1.ConditionTrue),
				"the recovered window restarts; Ready is not flipped on the first new failure")
		})

		It("flips Ready=False once the failure is sustained past the debounce", func() {
			newProbeDP()
			healthy := planeWith(operationalPlaneObjects()...)
			fakeNow := time.Now()
			r := &DataplaneReconciler{
				Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: healthy,
				GapDebounce: time.Minute, now: func() time.Time { return fakeNow },
			}
			operate(r)
			Expect(cond(etcdclusterv1alpha1.ConditionDataplaneReady).Status).To(Equal(metav1.ConditionTrue))

			By("the plane going silent")
			healthy.buildSTS = (&fakeSTSBuilder{err: errors.New("plane went silent")}).build
			operate(r)
			Expect(cond(etcdclusterv1alpha1.ConditionDataplaneReady).Status).To(Equal(metav1.ConditionTrue))

			By("sustainment past the debounce declares the gap")
			fakeNow = fakeNow.Add(r.GapDebounce + time.Second)
			operate(r)
			ready := cond(etcdclusterv1alpha1.ConditionDataplaneReady)
			Expect(ready.Status).To(Equal(metav1.ConditionFalse))
			Expect(ready.Reason).To(Equal(reasonAPIServerUnreachable))
		})
	})

	Context("zone scheduling health (#59, OD-4)", func() {
		const probePodName = "q-a"
		zonedCache := func(extra ...client.Object) *dataplaneCache {
			cache := newDataplaneCache(testAWSRegion, "")
			cache.zonesSTS = (&fakeZoneResolver{zones: []awssts.Zone{
				{ID: zoneAID, Name: zoneAName, Subnets: []string{subnetA1}},
				{ID: zoneBID, Name: zoneBName, Subnets: []string{subnetB}},
			}}).resolve
			objs := append(append([]client.Object{}, operationalPlaneObjects()...), extra...)
			plane := fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(objs...).Build()
			cache.buildSTS = (&fakeSTSBuilder{client: plane, endpoint: "https://eqo-" + probeDPName}).build
			return cache
		}

		memberPod := func(zone string, conditions ...corev1.PodCondition) *corev1.Pod {
			return &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "quorum-ns", Name: probePodName,
					Labels: map[string]string{
						memberManagedByLabel: memberOperatorName,
						memberNameLabel:      probePodName,
					},
				},
				Spec:   corev1.PodSpec{NodeSelector: map[string]string{corev1.LabelTopologyZone: zone}},
				Status: corev1.PodStatus{Phase: corev1.PodPending, Conditions: conditions},
			}
		}

		zoneAvailability := func() map[string]string {
			dp, err := fetchDP()
			ExpectWithOffset(1, err).NotTo(HaveOccurred())
			out := map[string]string{}
			for _, z := range dp.Status.Zones {
				out[z.Name] = z.Availability
			}
			return out
		}

		It("marks a zone Impaired when its member pod is unschedulable, leaving the others Available", func() {
			newProbeDP()
			pod := memberPod(zoneAName, corev1.PodCondition{
				Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
				Reason: corev1.PodReasonUnschedulable, LastTransitionTime: metav1.Now(),
			})
			r := &DataplaneReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: zonedCache(pod)}
			operate(r)
			Expect(zoneAvailability()).To(Equal(map[string]string{
				zoneAName: etcdclusterv1alpha1.ZoneAvailabilityImpaired,
				zoneBName: etcdclusterv1alpha1.ZoneAvailabilityAvailable,
			}))
		})

		It("marks a zone Impaired only after the pending threshold, and by the Member's spec.zone when the node selector carries none", func() {
			newProbeDP()
			fakeNow := time.Now()
			threshold := 3 * time.Minute
			// A pod pending on an arbitrary cluster node (no zone node
			// selector): its zone comes from the Member's spec.zone.
			m := &memberv1alpha1.Member{
				ObjectMeta: metav1.ObjectMeta{Namespace: "quorum-ns", Name: probePodName},
				Spec:       memberv1alpha1.MemberSpec{Zone: zoneBName},
			}
			pending := memberPod("")
			pending.Labels[memberNameLabel] = probePodName
			pending.Spec.NodeSelector = nil
			pending.Status.Conditions = []corev1.PodCondition{{
				Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
				Reason: "ClusterNodeDoesNotFit", LastTransitionTime: metav1.NewTime(fakeNow.Add(-threshold / 2)),
			}}
			r := &DataplaneReconciler{
				Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: zonedCache(pending, m),
				ZonePendingThreshold: threshold, now: func() time.Time { return fakeNow },
			}
			operate(r)
			Expect(zoneAvailability()).To(Equal(map[string]string{
				zoneAName: etcdclusterv1alpha1.ZoneAvailabilityAvailable,
				zoneBName: etcdclusterv1alpha1.ZoneAvailabilityAvailable,
			}), "a pod pending past half the threshold without an Unschedulable verdict is not yet impairment")

			fakeNow = fakeNow.Add(threshold)
			operate(r)
			Expect(zoneAvailability()).To(Equal(map[string]string{
				zoneAName: etcdclusterv1alpha1.ZoneAvailabilityAvailable,
				zoneBName: etcdclusterv1alpha1.ZoneAvailabilityImpaired,
			}), "sustainment past the threshold, attributed through the Member's spec.zone")
		})

		It("reports every zone Available when member pods schedule or run", func() {
			newProbeDP()
			running := memberPod(zoneAName, corev1.PodCondition{
				Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now(),
			})
			running.Status.Phase = corev1.PodRunning
			r := &DataplaneReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: zonedCache(running)}
			operate(r)
			Expect(zoneAvailability()).To(Equal(map[string]string{
				zoneAName: etcdclusterv1alpha1.ZoneAvailabilityAvailable,
				zoneBName: etcdclusterv1alpha1.ZoneAvailabilityAvailable,
			}))
		})

		It("clears the zone verdicts when a probe failure leaves no plane verdict", func() {
			newProbeDP()
			pod := memberPod(zoneAName, corev1.PodCondition{
				Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
				Reason: corev1.PodReasonUnschedulable, LastTransitionTime: metav1.Now(),
			})
			cache := zonedCache(pod)
			r := &DataplaneReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), dataplane: cache}
			operate(r)
			Expect(zoneAvailability()[zoneAName]).To(Equal(etcdclusterv1alpha1.ZoneAvailabilityImpaired))

			cache.buildSTS = (&fakeSTSBuilder{err: errors.New("offline")}).build
			operate(r)
			Expect(zoneAvailability()).To(Equal(map[string]string{zoneAName: "", zoneBName: ""}),
				"an unreachable plane carries no zone verdict to guess from")
		})

		It("accepts OLM's generated member webhook Service name during operational probing", func() {
			newProbeDP()
			one := int32(1)
			ready := true
			olmObjects := []client.Object{
				&appsv1.Deployment{
					ObjectMeta: metav1.ObjectMeta{Namespace: memberOperatorNamespace, Name: memberOperatorDeployment},
					Spec:       appsv1.DeploymentSpec{Replicas: &one},
					Status:     appsv1.DeploymentStatus{ReadyReplicas: 1},
				},
				&discoveryv1.EndpointSlice{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: memberOperatorNamespace, Name: memberOperatorOLMWebhookService + "-xyz",
						Labels: map[string]string{endpointSliceServiceLabel: memberOperatorOLMWebhookService},
					},
					AddressType: discoveryv1.AddressTypeIPv4,
					Endpoints:   []discoveryv1.Endpoint{{Conditions: discoveryv1.EndpointConditions{Ready: &ready}}},
				},
			}
			cache := newDataplaneCache(testAWSRegion, "")
			plane := fake.NewClientBuilder().WithScheme(remoteScheme()).WithObjects(olmObjects...).Build()
			cache.buildSTS = (&fakeSTSBuilder{client: plane, endpoint: "https://eqo-" + probeDPName}).build
			r := &DataplaneReconciler{
				Client:    k8sClient,
				Scheme:    k8sClient.Scheme(),
				dataplane: cache,
			}
			operate(r)
			var got etcdclusterv1alpha1.Dataplane
			Expect(k8sClient.Get(ctx, client.ObjectKey{Name: probeDPName}, &got)).To(Succeed())
			avail := meta.FindStatusCondition(got.Status.Conditions, etcdclusterv1alpha1.ConditionDataplaneAvailable)
			Expect(avail).NotTo(BeNil())
			Expect(avail.Status).To(Equal(metav1.ConditionTrue))
			Expect(avail.Reason).To(Equal(reasonOperational))
		})
	})
})
