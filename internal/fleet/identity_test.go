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

package fleet_test

import (
	"regexp"
	"strings"
	"testing"

	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/fleet"
)

const (
	clusterA = "72f2db57-4db1-43ab-8ca4-dc98ae3d61d5"
	clusterB = "0b1c2d3e-4f50-4711-8899-aabbccddeeff"
)

// dns1123Label is the grammar every derived name must satisfy: the plane
// namespace, the target group and the listener tag value all inherit it.
var dns1123Label = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

func TestIdentityShape(t *testing.T) {
	long := strings.Repeat("a", 63)
	tests := []struct {
		name      string
		clusterID string
		namespace string
		object    string
	}{
		{"short", clusterA, "etcd-multicluster", "eqo-one"},
		{"single char", clusterA, "default", "q"},
		{"63-char name", clusterA, "etcd-multicluster", long},
		{"dots and underscores", clusterA, "ns", "Orders.v2_eu"},
		{"uppercase", clusterA, "ns", "EQO-ONE"},
		{"leading and trailing separators", clusterA, "ns", "--eqo..one--"},
		{"no dns characters", clusterA, "ns", "___"},
		{"digits only", clusterA, "ns", "12345"},
		{"hyphen boundary", clusterA, "ns", strings.Repeat("b", 20) + "-"},
		{"empty cluster id", "", "ns", "eqo-one"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := fleet.Identity(tc.clusterID, tc.namespace, tc.object)
			if got == "" {
				t.Fatalf("identity is empty")
			}
			if len(got) > fleet.MaxIDLength {
				t.Errorf("identity %q is %d chars, want <= %d", got, len(got), fleet.MaxIDLength)
			}
			if !dns1123Label.MatchString(got) {
				t.Errorf("identity %q is not a DNS-1123 label", got)
			}
			if tg := fleet.TargetGroupName(got); len(tg) > 32 {
				t.Errorf("target group %q is %d chars, want <= 32", tg, len(tg))
			}
			if again := fleet.Identity(tc.clusterID, tc.namespace, tc.object); again != got {
				t.Errorf("identity is not deterministic: %q then %q", got, again)
			}
		})
	}
}

// TestIdentityMaxLengthTargetGroup pins the arithmetic the ELB cap depends on:
// a maximum-length identity plus the "-tg" suffix is exactly 32 characters, so
// the old conditional (hash again past 32) is gone rather than shortened.
func TestIdentityMaxLengthTargetGroup(t *testing.T) {
	id := fleet.Identity(clusterA, "etcd-multicluster", strings.Repeat("x", 63))
	if len(id) != fleet.MaxIDLength {
		t.Fatalf("identity %q is %d chars, want exactly %d for a long name", id, len(id), fleet.MaxIDLength)
	}
	if tg := fleet.TargetGroupName(id); len(tg) != 32 {
		t.Errorf("target group %q is %d chars, want exactly 32", tg, len(tg))
	}
	if !strings.HasSuffix(fleet.TargetGroupName(id), "-tg") {
		t.Errorf("target group does not carry the -tg suffix the LBC IAM policy globs on")
	}
}

// TestIdentitySeparatesOwners is the whole point of the item: two quorums that
// share a name are distinct fleets when either the management namespace or the
// management cluster differs.
func TestIdentitySeparatesOwners(t *testing.T) {
	base := fleet.Identity(clusterA, "etcd-multicluster", "orders")
	otherNamespace := fleet.Identity(clusterA, "hub2", "orders")
	otherCluster := fleet.Identity(clusterB, "etcd-multicluster", "orders")
	if base == otherNamespace {
		t.Errorf("same cluster, different namespace collides: %q", base)
	}
	if base == otherCluster {
		t.Errorf("different cluster, same namespace and name collides: %q", base)
	}
	if otherNamespace == otherCluster {
		t.Errorf("namespace and cluster variations collide: %q", otherNamespace)
	}
	// Same triple, same identity: a quorum recreated after deletion must land
	// on the namespace its predecessor used.
	if again := fleet.Identity(clusterA, "etcd-multicluster", "orders"); again != base {
		t.Errorf("identity is not stable across calls: %q then %q", base, again)
	}
}

// TestIdentityKeepsTheReadablePrefix guards the operator-ergonomics promise: the
// namespace a human types still starts with the quorum name.
func TestIdentityKeepsTheReadablePrefix(t *testing.T) {
	if got := fleet.Identity(clusterA, "ns", "eqo-one"); !strings.HasPrefix(got, "eqo-one-") {
		t.Errorf("identity %q does not keep the quorum name as a prefix", got)
	}
	if got := fleet.Identity(clusterA, "ns", "Orders.v2_eu"); !strings.HasPrefix(got, "orders-v2-eu-") {
		t.Errorf("identity %q does not sanitize the prefix readably", got)
	}
}

func TestLabelsAndOwnership(t *testing.T) {
	labels := fleet.Labels("etcd-multicluster", "eqo-one")
	if !fleet.Owns(labels, "etcd-multicluster", "eqo-one") {
		t.Errorf("labels %v do not record their own owner", labels)
	}
	if fleet.Owns(labels, "hub2", "eqo-one") {
		t.Errorf("labels %v claim ownership of another namespace's quorum", labels)
	}
	if fleet.Owns(map[string]string{}, "etcd-multicluster", "eqo-one") {
		t.Errorf("an unlabelled namespace must never be adopted")
	}
	for _, key := range []string{fleet.LabelQuorumNamespace, fleet.LabelQuorumName} {
		if !strings.Contains(key, "/") {
			t.Errorf("label key %q is not prefix/name shaped", key)
		}
	}
}
