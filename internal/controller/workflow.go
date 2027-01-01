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

import "time"

type workflowState string

const (
	workflowDeleting     workflowState = "Deleting"
	workflowPaused       workflowState = "Paused"
	workflowBlocked      workflowState = "Blocked"
	workflowProvisioning workflowState = "Provisioning"
	workflowRestoring    workflowState = "Restoring"
	workflowHeld         workflowState = "Held"
	workflowScaling      workflowState = "Scaling"
	workflowUpdating     workflowState = "Updating"
	workflowDriftRolling workflowState = "DriftRolling"
	workflowMaintaining  workflowState = "Maintaining"
	workflowSteady       workflowState = "Steady"
)

type workflowActionKind string

const (
	workflowWait       workflowActionKind = "Wait"
	workflowResume     workflowActionKind = "Resume"
	workflowStart      workflowActionKind = "Start"
	workflowSteadyPass workflowActionKind = "SteadyPass"
)

type workflowOp string

const (
	workflowOpNone            workflowOp = "None"
	workflowOpInPlaceIntent   workflowOp = "InPlaceIntent"
	workflowOpMaintenanceGate workflowOp = "MaintenanceGate"
	workflowOpDriftResolve    workflowOp = "DriftResolve"
	workflowOpAutoReplacement workflowOp = "AutoReplacement"
	workflowOpDriveSuccessor  workflowOp = "DriveSuccessor"
	workflowOpMembership      workflowOp = "Membership"
	workflowOpFinishRestore   workflowOp = "FinishRestore"
	workflowOpUpdate          workflowOp = "Update"
	workflowOpDrift           workflowOp = "Drift"
	workflowOpSteady          workflowOp = "Steady"
)

type workflowStage uint8

const (
	workflowBeforeResolution workflowStage = iota
	workflowInPlaceHook
	workflowBeforeMembership
	workflowAfterHealth
)

type workflowFacts struct {
	stage                     workflowStage
	deleting, paused, blocked bool

	maintenanceHeld, inPlacePending, driftPending    bool
	driftChecked, membershipHeld, membershipChanged  bool
	restorePending, awaitingScheduling, bootstrapped bool

	probed, allReady, healthy                       bool
	quorumLost, quorumUnknown, rosterUnmeasured     bool
	successorInFlight, autoReplacementEligible      bool
	updateChecked, driftRollChecked, maintenanceDue bool
}

type workflowDecision struct {
	state   workflowState
	action  workflowActionKind
	op      workflowOp
	requeue time.Duration
}

func waitForWorkflow(state workflowState, requeue time.Duration) workflowDecision {
	return workflowDecision{state: state, action: workflowWait, op: workflowOpNone, requeue: requeue}
}

// decideWorkflow orders the durable holds and authorizes one phase at a time.
// A phase can advance to the next decision only after it reports that it did
// not start disruption, or to observation with membershipChanged set.
func decideWorkflow(f workflowFacts) workflowDecision {
	switch {
	case f.deleting:
		return waitForWorkflow(workflowDeleting, 0)
	case f.paused:
		return waitForWorkflow(workflowPaused, 0)
	case f.maintenanceHeld:
		if f.stage == workflowBeforeResolution {
			return workflowDecision{state: workflowHeld, action: workflowResume, op: workflowOpMaintenanceGate}
		}
		return waitForWorkflow(workflowHeld, maintenanceStepRequeue)
	case f.blocked:
		return waitForWorkflow(workflowBlocked, requeuePKI)
	}

	switch f.stage {
	case workflowBeforeResolution:
		if f.inPlacePending {
			return workflowDecision{state: workflowUpdating, action: workflowResume, op: workflowOpInPlaceIntent}
		}
	case workflowInPlaceHook:
		if !f.driftPending {
			return workflowDecision{state: workflowUpdating, action: workflowResume, op: workflowOpInPlaceIntent}
		}
		return waitForWorkflow(workflowHeld, requeuePKI)
	case workflowBeforeMembership:
		switch {
		case f.driftPending && !f.driftChecked:
			return workflowDecision{state: workflowHeld, action: workflowResume, op: workflowOpDriftResolve}
		case f.driftPending, f.inPlacePending:
			return waitForWorkflow(workflowHeld, requeuePKI)
		default:
			return workflowDecision{state: workflowScaling, action: workflowStart, op: workflowOpMembership}
		}
	case workflowAfterHealth:
		return decideObservedWorkflow(f)
	}

	return waitForWorkflow(f.convergenceState(), requeuePKI)
}

func (f workflowFacts) convergenceState() workflowState {
	switch {
	case f.restorePending:
		return workflowRestoring
	case !f.bootstrapped:
		return workflowProvisioning
	default:
		return workflowSteady
	}
}

// decideObservedWorkflow keeps reporting cadence independent of permission to
// act. A recorded drift restart may be checked again for return proof after
// projection, but a late release must defer disruption to the next pass.
func decideObservedWorkflow(f workflowFacts) workflowDecision {
	switch {
	case !f.probed:
		if !f.bootstrapped && !f.allReady {
			return waitForWorkflow(f.convergenceState(), requeuePKI)
		}
		return waitForWorkflow(workflowBlocked, requeueSteady)
	case f.bootstrapped && f.quorumUnknown && f.rosterUnmeasured:
		return waitForWorkflow(workflowHeld, requeuePKI)
	case f.bootstrapped && f.quorumLost:
		return waitForWorkflow(workflowHeld, requeueSteady)
	case f.bootstrapped && f.quorumUnknown:
		if f.driftPending {
			return waitForWorkflow(workflowHeld, requeuePKI)
		}
		return waitForWorkflow(workflowHeld, requeueSteady)
	case f.driftPending:
		if f.allReady && f.healthy {
			return workflowDecision{state: workflowHeld, action: workflowResume, op: workflowOpDriftResolve, requeue: requeuePKI}
		}
		return waitForWorkflow(workflowHeld, requeuePKI)
	case f.membershipHeld || f.inPlacePending:
		return waitForWorkflow(workflowHeld, requeuePKI)
	case f.membershipChanged:
		return waitForWorkflow(workflowScaling, requeueSteady)
	case !f.allReady || !f.healthy:
		return decideDegradedWorkflow(f)
	case f.awaitingScheduling:
		return waitForWorkflow(workflowProvisioning, requeuePKI)
	case f.restorePending:
		return workflowDecision{state: workflowRestoring, action: workflowResume, op: workflowOpFinishRestore, requeue: requeuePKI}
	case !f.updateChecked:
		return workflowDecision{state: workflowUpdating, action: workflowStart, op: workflowOpUpdate}
	case !f.driftRollChecked:
		return workflowDecision{state: workflowDriftRolling, action: workflowStart, op: workflowOpDrift}
	case f.maintenanceDue:
		return workflowDecision{state: workflowMaintaining, action: workflowSteadyPass, op: workflowOpSteady}
	default:
		return workflowDecision{state: workflowSteady, action: workflowSteadyPass, op: workflowOpSteady}
	}
}

func decideDegradedWorkflow(f workflowFacts) workflowDecision {
	requeue := f.healthCadence()
	switch {
	case f.bootstrapped && f.successorInFlight:
		return workflowDecision{state: workflowUpdating, action: workflowResume, op: workflowOpDriveSuccessor, requeue: requeue}
	case f.bootstrapped && f.autoReplacementEligible:
		return workflowDecision{state: workflowUpdating, action: workflowStart, op: workflowOpAutoReplacement, requeue: requeue}
	case !f.bootstrapped:
		return waitForWorkflow(f.convergenceState(), requeue)
	default:
		return waitForWorkflow(workflowHeld, requeue)
	}
}

func (f workflowFacts) healthCadence() time.Duration {
	if !f.allReady || f.awaitingScheduling {
		return requeuePKI
	}
	return requeueSteady
}
