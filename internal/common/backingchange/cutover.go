// Package backingchange defines the ordered effects of a database cutover.
package backingchange

import (
	"slices"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type Step string

const (
	VerifyCandidate Step = "verify_candidate"
	FenceOriginal   Step = "fence_original"
	VerifyFinalData Step = "verify_final_data"
	EnableCandidate Step = "enable_candidate"
	SwitchEndpoint  Step = "switch_endpoint"
	VerifyServing   Step = "verify_serving"
)

const (
	verifyCandidateIndex = iota
	fenceOriginalIndex
	verifyFinalDataIndex
	enableCandidateIndex
	switchEndpointIndex
	verifyServingIndex
)

var steps = [...]Step{
	verifyCandidateIndex: VerifyCandidate,
	fenceOriginalIndex:   FenceOriginal,
	verifyFinalDataIndex: VerifyFinalData,
	enableCandidateIndex: EnableCandidate,
	switchEndpointIndex:  SwitchEndpoint,
	verifyServingIndex:   VerifyServing,
}

// RuntimeGeneration identifies the observed runtime and its exact owned data
// volume. The runtime references immutable evidence for the observed instance,
// including its applied configuration. It is empty only when a grant is
// looking for the candidate or establishing the predecessor's absence.
type RuntimeGeneration struct {
	Runtime  workexecution.Input `json:"runtime,omitzero"`
	VolumeID string              `json:"volume_id,omitempty"`
}

// Effect applies to one exact sealed plan and follows the proof accepted for
// the previous effect. A grant is persisted before any write authority changes.
type Effect struct {
	Plan           workexecution.Input `json:"plan"`
	Sequence       uint64              `json:"sequence"`
	Step           Step                `json:"step"`
	Target         RuntimeGeneration   `json:"target,omitzero"`
	After          workexecution.Input `json:"after,omitzero"`
	CandidateInput workexecution.Input `json:"candidate_input,omitzero"`
	FinalCommit    workexecution.Input `json:"final_commit,omitzero"`
	EndpointEpoch  uint64              `json:"endpoint_epoch,omitempty"`
}

// Receipt references independently verified engine or endpoint evidence for
// the exact effect. FenceOriginal establishes the predecessor's final commit
// boundary. The next grant binds that same boundary to final candidate checks.
// The evidence owner verifies the underlying observations before acknowledging.
type Receipt struct {
	Effect                Effect              `json:"effect"`
	Observed              RuntimeGeneration   `json:"observed,omitzero"`
	Proof                 workexecution.Input `json:"proof"`
	FinalCommit           workexecution.Input `json:"final_commit,omitzero"`
	ObservedEndpointEpoch uint64              `json:"observed_endpoint_epoch,omitempty"`
}

// Cutover is the Controller-owned progress of one forward cutover. Compare its
// stored revision when publishing a grant or accepting a receipt. A pending
// grant survives reconnect so the Agent can inspect that same effect.
type Cutover struct {
	Plan     workexecution.Input `json:"plan"`
	Receipts []Receipt           `json:"receipts,omitempty"`
	Pending  *Effect             `json:"pending,omitempty"`
}

// Validate opens stored progress only against the originally sealed plan.
func (cutover Cutover) Validate(plan Plan) error {
	reference, err := plan.Reference()
	if err != nil {
		return err
	}
	if cutover.Plan != reference || len(cutover.Receipts) > len(steps) {
		return errs.New(errs.KindStateConflict, "database cutover progress differs from its sealed plan")
	}
	for index, receipt := range cutover.Receipts {
		if err := validateReceipt(plan, cutover.effect(plan, index), receipt); err != nil {
			return err
		}
	}
	if cutover.Pending != nil && (len(cutover.Receipts) == len(steps) ||
		*cutover.Pending != cutover.effect(plan, len(cutover.Receipts))) {
		return errs.New(errs.KindStateConflict, "pending database effect differs from the sealed cutover")
	}
	return nil
}

func (cutover Cutover) effect(plan Plan, index int) Effect {
	effect := Effect{Plan: cutover.Plan, Sequence: uint64(index + 1), Step: steps[index]}
	if index > 0 {
		effect.After = cutover.Receipts[index-1].Proof
	}
	switch effect.Step {
	case VerifyCandidate:
		effect.Target.VolumeID = plan.CandidateVolume
		effect.CandidateInput = plan.CandidateInput
	case FenceOriginal:
		effect.Target = originalGeneration(plan)
	case VerifyFinalData:
		effect.Target = cutover.Receipts[verifyCandidateIndex].Observed
		effect.FinalCommit = cutover.Receipts[fenceOriginalIndex].FinalCommit
	case EnableCandidate:
		effect.Target = cutover.Receipts[verifyCandidateIndex].Observed
	case SwitchEndpoint, VerifyServing:
		effect.Target = cutover.Receipts[enableCandidateIndex].Observed
		if plan.Mode == Managed {
			effect.EndpointEpoch = plan.EndpointEpoch + 1
		}
	}
	return effect
}

// Begin grants the next effect. It never grants a replacement for in-flight
// work, even if an Agent disconnects or times out.
func (cutover Cutover) Begin(plan Plan) (Cutover, error) {
	if err := cutover.Validate(plan); err != nil {
		return Cutover{}, err
	}
	if cutover.Pending != nil || len(cutover.Receipts) == len(steps) {
		return Cutover{}, errs.New(errs.KindStateConflict, "database cutover cannot begin another effect")
	}
	effect := cutover.effect(plan, len(cutover.Receipts))
	cutover.Pending = &effect
	return cutover, nil
}

// Acknowledge advances only the granted effect. An exact accepted receipt can
// be replayed after its acknowledgement was lost without advancing anything.
func (cutover Cutover) Acknowledge(plan Plan, receipt Receipt) (Cutover, error) {
	if err := cutover.Validate(plan); err != nil {
		return Cutover{}, err
	}
	sequence := receipt.Effect.Sequence
	if sequence > 0 && sequence <= uint64(len(cutover.Receipts)) && cutover.Receipts[sequence-1] == receipt {
		return cutover, nil
	}
	if cutover.Pending == nil {
		return Cutover{}, errs.New(errs.KindStateConflict, "database cutover receipt has no matching grant")
	}
	if err := validateReceipt(plan, *cutover.Pending, receipt); err != nil {
		return Cutover{}, err
	}
	cutover.Receipts = append(slices.Clone(cutover.Receipts), receipt)
	cutover.Pending = nil
	return cutover, nil
}

// CandidateMayHaveAcceptedWrites is conservative from the instant at which the
// Controller authorizes enabling the candidate. A lost receipt cannot authorize
// restarting the predecessor without reconciliation or accepted data loss.
func (cutover Cutover) CandidateMayHaveAcceptedWrites(plan Plan) (bool, error) {
	if err := cutover.Validate(plan); err != nil {
		return false, err
	}
	return cutover.candidateMayWrite(), nil
}

// PotentialWriter names the only runtime that may be writable in the durable
// state. It is conservative while a fence or enable receipt is pending. An
// executor still needs the exact pending grant to change write access. A
// missing prior runtime requires separate FenceOriginal evidence of absence.
func (cutover Cutover) PotentialWriter(plan Plan) (RuntimeGeneration, bool, error) {
	if err := cutover.Validate(plan); err != nil {
		return RuntimeGeneration{}, false, err
	}
	if cutover.candidateMayWrite() {
		return cutover.candidateGeneration(), true, nil
	}
	if len(cutover.Receipts) <= fenceOriginalIndex && plan.PriorRuntime != nil {
		return originalGeneration(plan), true, nil
	}
	return RuntimeGeneration{}, false, nil
}

func (cutover Cutover) candidateGeneration() RuntimeGeneration {
	if len(cutover.Receipts) > enableCandidateIndex {
		return cutover.Receipts[enableCandidateIndex].Observed
	}
	return cutover.Receipts[verifyCandidateIndex].Observed
}

func (cutover Cutover) candidateMayWrite() bool {
	return len(cutover.Receipts) > enableCandidateIndex ||
		cutover.Pending != nil && cutover.Pending.Step == EnableCandidate
}

func originalGeneration(plan Plan) RuntimeGeneration {
	original := RuntimeGeneration{VolumeID: plan.PriorVolume}
	if plan.PriorRuntime != nil {
		original.Runtime = *plan.PriorRuntime
	}
	return original
}

func validateReceipt(plan Plan, effect Effect, receipt Receipt) error {
	if receipt.Effect != effect || receipt.Proof.Validate() != nil ||
		receipt.ObservedEndpointEpoch != effect.EndpointEpoch {
		return errs.New(errs.KindStateConflict, "database cutover receipt differs from the granted effect")
	}
	switch {
	case effect.Step == VerifyCandidate:
		if receipt.Observed.Runtime.Validate() != nil || receipt.Observed.VolumeID != effect.Target.VolumeID ||
			plan.PriorRuntime != nil && receipt.Observed.Runtime.ID == plan.PriorRuntime.ID {
			return errs.New(errs.KindStateConflict, "verified candidate must have its own runtime and approved volume")
		}
	case effect.Step == EnableCandidate && plan.Operation == ChangeRuntime:
		if receipt.Observed.Runtime.Validate() != nil || receipt.Observed.Runtime == effect.Target.Runtime ||
			receipt.Observed.VolumeID != effect.Target.VolumeID || plan.PriorRuntime == nil ||
			receipt.Observed.Runtime.ID == plan.PriorRuntime.ID {
			return errs.New(
				errs.KindStateConflict,
				"replication cutover requires a distinct serving runtime on the approved candidate volume",
			)
		}
	default:
		if receipt.Observed != effect.Target {
			return errs.New(errs.KindStateConflict, "database cutover receipt observed a different runtime or volume")
		}
	}
	if effect.Step == FenceOriginal && plan.PriorRuntime != nil {
		mustPreserveCurrent := plan.Operation == RestoreDatabase || plan.Operation == ChangeRuntime
		if (mustPreserveCurrent || receipt.FinalCommit != (workexecution.Input{})) &&
			receipt.FinalCommit.Validate() != nil {
			return errs.New(errs.KindStateConflict, "original write fence requires its final commit evidence")
		}
	} else if receipt.FinalCommit != (workexecution.Input{}) {
		return errs.New(errs.KindStateConflict, "database cutover receipt cannot change the fenced commit boundary")
	}
	return nil
}
