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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ConditionMaintenanceDefrag reports the hub-coordinated defrag
// maintenance of a healthy HA quorum (#15): True while a check cycle is
// defragmenting the quorum's voters or waiting out an in-flight action,
// False with the reason a check or action skipped, failed or cooled down.
// A skip is never synonymous with unhealthy: SingleVoter, BackupInFlight,
// RestoreInProgress and MoveInFlight name policy and coordination holds,
// while NoKnownLeader and QuorumUnsettled name an observation this pass
// could not act on. The condition is absent while the effective
// maintenance mode is Disabled: the quorum is not unhealthy, its
// maintenance is simply off.
const ConditionMaintenanceDefrag = "MaintenanceDefrag"

// MaintenanceStatus reports a quorum's hub-coordinated defrag maintenance
// state (#15). The control operator writes it; users read it. It carries
// the durable record of the periodic check and the serialized, leader-last
// defrag cycle it drives: when the thresholds were last evaluated, which
// voters the current cycle still owes a defragment, the in-flight action
// intent persisted before every dispatch, the durable recovery hold an
// uncertain outcome leaves behind, and the cool-down that paces the next
// check after one. All of it survives a control-operator restart, and none
// of it ever reaches a member's effective configuration.
//
// +kubebuilder:validation:MinProperties=1
type MaintenanceStatus struct {
	// lastCheckTime is when the periodic threshold check last evaluated
	// every voter of the quorum. The check runs every ten minutes on a
	// healthy steady HA quorum; a defrag cycle started by a check
	// continues between checks. When omitted, no check has run yet.
	//
	// +optional
	LastCheckTime *metav1.Time `json:"lastCheckTime,omitempty"`

	// pendingMembers are the voters the current check cycle found past
	// both defrag thresholds and has not defragmented yet, ordered
	// followers first and the Raft leader last. One voter is
	// defragmented per pass, behind the full health gate, and a voter
	// that leaves the quorum, becomes a learner or falls back under the
	// thresholds leaves the list. When omitted, no cycle is in progress.
	//
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=3
	PendingMembers []MaintenancePendingMember `json:"pendingMembers,omitempty"`

	// action is the in-flight defrag intent: written before the
	// defragment RPC is dispatched and cleared by its recorded outcome,
	// so a mid-action restart of the control operator cannot lose or
	// duplicate it. Another pass that finds it waits until its deadline
	// and then holds a cool-down, never dispatching a second RPC against
	// the same voter. When omitted, no action is in flight.
	//
	// +optional
	Action MaintenanceAction `json:"action,omitzero"`

	// recovery is the durable hold a defragment whose outcome stayed
	// uncertain leaves behind: the action expired with no recorded
	// outcome, the RPC returned an answer the server never confirmed, or
	// the post-action health confirmation did not hold. It carries the
	// expired claim's exact voter lineage and is written atomically with
	// the claim's resolution, before any prior lock is removed. While it
	// is set, no backup, roll or further maintenance may act on the
	// quorum — the hold survives restarts and maintenance mode changes
	// and is released ONLY by a fresh, fully attributed observation of
	// the voting membership answering, the affected voter included;
	// never by elapsed time alone, and never by the affected voter's
	// absence. When omitted, no outcome is unrecovered; when present, it
	// is a complete record — every required field set — and a present but
	// empty or partial object is refused.
	//
	// + ---
	// Readers hold on MaintenanceRecovery.Held, never on one field: a
	// record the server never admitted, empty or partial, still holds.
	// Evidence may release only a record that is Complete.
	//
	// +optional
	Recovery MaintenanceRecovery `json:"recovery,omitzero"`

	// cooldownUntil is when the quorum's maintenance may act again after
	// a defragment whose outcome stayed uncertain — a timed-out or
	// failed RPC, or an in-flight intent whose deadline passed with no
	// recorded outcome. The cool-down is bounded and paces only the
	// maintenance's own next check; a due backup or any other operation
	// never waits on it. When omitted, the quorum is not cooling down.
	//
	// +optional
	CooldownUntil *metav1.Time `json:"cooldownUntil,omitempty"`
}

// MaintenancePendingMember is one voter a maintenance check cycle still
// owes a defragment (#15). The raft member ID is the identity the cycle
// tracks: a voter whose ID left the live membership, or whose observed
// fragmentation fell back under the thresholds, leaves the pending list
// without a defragment.
//
// +kubebuilder:validation:MinProperties=1
type MaintenancePendingMember struct {
	// memberID is the voter's Raft member ID, in lowercase hexadecimal.
	// It must match ^[0-9a-f]{1,16}$.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	// +kubebuilder:validation:XValidation:rule=`self.matches('^[0-9a-f]{1,16}$')`,message="memberID must be lowercase hexadecimal"
	MemberID string `json:"memberID,omitempty"`

	// name is the voter's member name (quorumName-dataPlane). It must not
	// be empty and must be at most 63 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Name string `json:"name,omitempty"`

	// endpoint is the voter's client URL the check observed. The
	// defragment always dials the voter's own endpoint, never the VIP.
	// It must not be empty and must be at most 1024 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	Endpoint string `json:"endpoint,omitempty"`
}

// MaintenanceAction is the in-flight defrag intent of one voter (#15):
// persisted before the defragment RPC is dispatched, so a restart between
// the write and the outcome leaves a durable record with a deadline, and
// no second RPC can be dispatched against the same voter while the first
// may still be running.
//
// +kubebuilder:validation:MinProperties=1
type MaintenanceAction struct {
	// memberID is the voter's Raft member ID, in lowercase hexadecimal.
	// It must match ^[0-9a-f]{1,16}$.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	// +kubebuilder:validation:XValidation:rule=`self.matches('^[0-9a-f]{1,16}$')`,message="memberID must be lowercase hexadecimal"
	MemberID string `json:"memberID,omitempty"`

	// name is the voter's member name (quorumName-dataPlane). It must not
	// be empty and must be at most 63 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Name string `json:"name,omitempty"`

	// endpoint is the voter's client URL the defragment dials. It must
	// not be empty and must be at most 1024 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	Endpoint string `json:"endpoint,omitempty"`

	// startedAt is when the defragment RPC was dispatched. It is set
	// whenever the action is.
	//
	// +required
	StartedAt *metav1.Time `json:"startedAt,omitempty"`

	// deadline is when the action's outcome stops being waitable: a pass
	// that finds the intent before this time waits; after it, the
	// outcome is uncertain and the quorum cools down. It is set whenever
	// the action is.
	//
	// +required
	Deadline *metav1.Time `json:"deadline,omitempty"`

	// clusterID is the etcd cluster identity, in lowercase hexadecimal,
	// that the probe selecting the voter bound every answer to: the
	// cluster ID the membership listing's own response header named. A
	// raft member ID alone is not a global identity, so the claim's
	// outcome — and any recovery hold it leaves — is bound to this
	// cluster as well. It must match ^[0-9a-f]{1,16}$. When omitted, the
	// intent was recorded before the cluster identity was, and a recovery
	// hold it leaves is bound to the voter's raft member ID and name only.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	// +kubebuilder:validation:XValidation:rule=`self.matches('^[0-9a-f]{1,16}$')`,message="clusterID must be lowercase hexadecimal"
	ClusterID string `json:"clusterID,omitempty"`
}

// Configured reports whether the action is present: the control operator
// always writes the member ID together with the whole intent, so an empty
// one means no action is in flight.
func (a MaintenanceAction) Configured() bool {
	return a.MemberID != ""
}

// MaintenanceRecovery is the durable hold a defragment whose outcome stayed
// uncertain leaves behind (#15): the action's deadline passed with no
// recorded outcome, the RPC's answer never arrived positively, or the
// post-action health confirmation failed. It names the exact claim whose
// outcome is unrecovered — the voter lineage and the dispatch instant and
// deadline — so the release can be bound to a fresh, fully attributed
// observation of THAT voter, and a stale completion can never cancel
// another claim's hold.
//
// The release criterion is operator-side evidence (#15): two consecutive
// probes, each bound to the cluster identity its membership listing's
// response header names, in which every voting member answers with a
// response-header-attributed identity of that cluster, one leader and one
// raft term; the two probes agree on the cluster, the leader, the term and
// the voting roster; the affected voter — the same raft member ID under
// the same name, in the recorded cluster when one is recorded — answers
// both times; and its applied index reaches the commit index the leader
// reported in the first probe. Only the matching recovery hold is cleared.
// Elapsed time alone never releases it, and neither does the affected
// voter's absence: a membership that no longer lists it proves nothing
// about a defragment that may still be running. Releasing the hold of a
// voter removed out of band is a separate administrative decision this
// hold does not make (#15). The defragment call is bounded on the client
// side only; the criterion makes no claim about what the server does with
// a defragment already underway when the client stops waiting.
//
// +kubebuilder:validation:MinProperties=1
type MaintenanceRecovery struct {
	// memberID is the affected voter's Raft member ID, in lowercase
	// hexadecimal. It must match ^[0-9a-f]{1,16}$.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	// +kubebuilder:validation:XValidation:rule=`self.matches('^[0-9a-f]{1,16}$')`,message="memberID must be lowercase hexadecimal"
	MemberID string `json:"memberID,omitempty"`

	// name is the affected voter's member name (quorumName-dataPlane). It
	// must not be empty and must be at most 63 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Name string `json:"name,omitempty"`

	// endpoint is the affected voter's client URL the claim recorded. It
	// must not be empty and must be at most 1024 characters.
	//
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	Endpoint string `json:"endpoint,omitempty"`

	// startedAt is when the unrecovered defragment was dispatched, as the
	// expired claim recorded it. It is set whenever the recovery is.
	//
	// +required
	StartedAt *metav1.Time `json:"startedAt,omitempty"`

	// deadline is when the unrecovered action's outcome stopped being
	// waitable, as the expired claim recorded it. It is set whenever the
	// recovery is.
	//
	// +required
	Deadline *metav1.Time `json:"deadline,omitempty"`

	// clusterID is the etcd cluster identity, in lowercase hexadecimal,
	// the expired claim recorded: the release requires the answering
	// quorum's membership listing to name this same cluster, so evidence
	// from another cluster whose raft member IDs happen to match is never
	// credited to the affected voter. It must match ^[0-9a-f]{1,16}$.
	// When omitted, the claim was recorded before the cluster identity
	// was; the identity is never filled in afterwards, and the release is
	// bound to the affected voter's raft member ID and name only, which
	// the release event states.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=16
	// +kubebuilder:validation:XValidation:rule=`self.matches('^[0-9a-f]{1,16}$')`,message="clusterID must be lowercase hexadecimal"
	ClusterID string `json:"clusterID,omitempty"`
}

// Held reports whether a recovery hold is recorded at all (#15): true for
// every record with any field set. It is the one presence predicate every
// reader holds on — the gate, the backup and update entrypoints, the
// maintenance phase and its claim — and it deliberately does not decide
// presence by any single field. The API server admits only complete
// records (minProperties and every required field), so a partial record
// can exist only in memory, and there it fails closed: it holds, and
// because it is never Complete, no evidence ever releases it.
func (r MaintenanceRecovery) Held() bool {
	return r != (MaintenanceRecovery{})
}

// Complete reports whether the record carries every field the API
// requires (#15): the affected voter's raft member ID, name and endpoint,
// and the claim's dispatch instant and deadline. The cluster identity is
// optional — a hold recorded before it was is complete without it. Only a
// complete record can be matched by recovery evidence and released.
func (r MaintenanceRecovery) Complete() bool {
	return r.MemberID != "" && r.Name != "" && r.Endpoint != "" &&
		r.StartedAt != nil && r.Deadline != nil
}
