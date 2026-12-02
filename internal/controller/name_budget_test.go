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
	"fmt"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	etcdclusterv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/api/v1alpha1"
)

var _ = Describe("member-name admission budget (#60)", func() {
	Describe("the API server enforces the bounds", func() {
		const namespace = "default"

		newCluster := func(name string) *etcdclusterv1alpha1.EtcdCluster {
			return &etcdclusterv1alpha1.EtcdCluster{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
				Spec: etcdclusterv1alpha1.EtcdClusterSpec{
					Members:          1,
					Image:            fixtureImage,
					DeliveredVersion: fixtureDeliveredVersion,
					Endpoint:         etcdclusterv1alpha1.EndpointSpec{Host: fixtureVIPHost},
				},
			}
		}
		newPlane := func(name string) *etcdclusterv1alpha1.Dataplane {
			return &etcdclusterv1alpha1.Dataplane{
				ObjectMeta: metav1.ObjectMeta{Name: name},
				Spec: etcdclusterv1alpha1.DataplaneSpec{
					KubeconfigSecret: etcdclusterv1alpha1.KubeconfigSecretReference{Name: "budget-kubeconfig"},
				},
			}
		}

		It("admits an EtcdCluster at the quorum bound and denies one character more", func() {
			ok := newCluster(strings.Repeat("a", MaxQuorumNameLength()))
			Expect(k8sClient.Create(ctx, ok)).To(Succeed())
			DeferCleanup(func() { Expect(k8sClient.Delete(ctx, ok)).To(Succeed()) })

			err := k8sClient.Create(ctx, newCluster(strings.Repeat("a", MaxQuorumNameLength()+1)))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(
				fmt.Sprintf("name must be at most %d characters", MaxQuorumNameLength())))
		})

		It("admits a Dataplane at the plane bound and denies one character more", func() {
			ok := newPlane(strings.Repeat("a", MaxPlaneNameLength))
			Expect(k8sClient.Create(ctx, ok)).To(Succeed())
			DeferCleanup(func() { Expect(k8sClient.Delete(ctx, ok)).To(Succeed()) })

			err := k8sClient.Create(ctx, newPlane(strings.Repeat("a", MaxPlaneNameLength+1)))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(
				fmt.Sprintf("name must be at most %d characters", MaxPlaneNameLength)))
		})
	})
})
