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

// Package fleet derives a quorum's fleet-global identity (#54, ADR-0049).
//
// A quorum's bare name is not fleet-unique: two management hubs — different
// namespaces on one cluster, or different clusters altogether — can each own an
// EtcdCluster of the same name. Every name the operator creates outside the
// management namespace (the per-quorum namespace on each data plane, the AWS
// target-group name, the listener tag value) is therefore derived from the
// quorum's identity, which is the triple (management cluster, namespace, name),
// rendered as a bounded DNS-1123 label.
package fleet

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"

	memberv1alpha1 "gitlab.cee.redhat.com/scuppett/etcd-multicluster-member-operator/api/v1alpha1"
)

const (
	// MaxIDLength bounds the identity so that the AWS target-group name it
	// seeds ("<id>-tg") stays inside the 32-character ELBv2 cap. It is also
	// well inside the 63-character namespace and DNS-label budgets.
	MaxIDLength = 29

	// maxPrefixLength is the readable part of the identity: the quorum name
	// sanitized and truncated. MaxIDLength leaves room for the separator and
	// the 8-hex digest.
	maxPrefixLength = MaxIDLength - 1 - hashLength

	// hashLength is the hex length of the digest suffix (32 bits).
	hashLength = 8

	// fallbackPrefix is used when the quorum name has no DNS-1123 characters
	// left after sanitization.
	fallbackPrefix = "q"

	// separator joins the readable prefix and the digest.
	separator = "-"

	// NameSuffix is the suffix every fleet-global object name appends to the
	// identity (the AWS target group).
	NameSuffix = "-tg"

	// The ownership stamps on the per-quorum namespace a data plane carries.
	// They are what makes projected residue enumerable after the EtcdCluster
	// itself is gone (the CR is the only other record, and it is deleted
	// first), and the Member webhook checks a projection against them — so the
	// keys live in the member API, the contract both operators share.
	LabelQuorumNamespace = memberv1alpha1.LabelQuorumNamespace
	LabelQuorumName      = memberv1alpha1.LabelQuorumName
	AnnotationQuorumUID  = memberv1alpha1.AnnotationQuorumUID
)

// Identity renders the fleet-global identity of the quorum (namespace, name)
// owned by the management cluster identified by clusterID — the management
// cluster's kube-system Namespace UID, the identity #53 stamps into
// Member.spec.owner.
//
// The result is a DNS-1123 label: a readable prefix (the quorum name, lowercased,
// invalid characters folded to '-', at most 20 characters) and an 8-hex digest
// of the full triple, at most MaxIDLength characters in total. It is stable for
// as long as the triple is, deterministic, and never empty.
//
// An empty clusterID is a programming error on the write path: the reconciler
// refuses the pass before it projects anything, so no plane ever sees the
// identity of an unresolvable management cluster. The function still returns a
// well-formed label for it, which is what keeps unit tests and dry runs honest.
func Identity(clusterID, namespace, name string) string {
	prefix := sanitize(name)
	sum := sha256.Sum256([]byte(clusterID + "\x00" + namespace + "\x00" + name))
	return prefix + separator + hex.EncodeToString(sum[:])[:hashLength]
}

// TargetGroupName is the AWS target-group name of the quorum with this
// identity: always exactly Identity + "-tg", never a second, hashed form (#54,
// ADR-0049 replaced the conditional form ADR-0031 inherited).
func TargetGroupName(id string) string {
	return id + NameSuffix
}

// sanitize folds an arbitrary object name into a DNS-1123 prefix: lowercase
// alphanumerics survive, everything else becomes '-', runs collapse, the edges
// are trimmed, and the result is truncated to the prefix budget.
func sanitize(name string) string {
	var b strings.Builder
	b.Grow(len(name))
	lastDash := false
	for _, r := range strings.ToLower(name) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'):
			b.WriteRune(r)
			lastDash = false
		case !lastDash:
			b.WriteByte('-')
			lastDash = true
		}
	}
	out := strings.Trim(b.String(), separator)
	if len(out) > maxPrefixLength {
		out = strings.Trim(out[:maxPrefixLength], separator)
	}
	if out == "" {
		return fallbackPrefix
	}
	return out
}

// Labels are the ownership labels stamped on the per-quorum namespace.
func Labels(namespace, name string) map[string]string {
	return map[string]string{
		LabelQuorumNamespace: namespace,
		LabelQuorumName:      name,
	}
}

// Owns reports whether the labels of a live namespace belong to the quorum
// (namespace, name). A missing label is not ownership: an unlabelled namespace
// of the same name was created by someone else and must not be adopted.
func Owns(labels map[string]string, namespace, name string) bool {
	return labels[LabelQuorumNamespace] == namespace && labels[LabelQuorumName] == name
}
