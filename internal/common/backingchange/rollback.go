package backingchange

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type RollbackRequest struct {
	ID                     string              `json:"id"`
	Retained               RuntimeGeneration   `json:"retained"`
	EndpointEpoch          uint64              `json:"endpoint_epoch,omitempty"`
	Reconciliation         workexecution.Input `json:"reconciliation,omitzero"`
	DiscardCandidateWrites bool                `json:"discard_candidate_writes,omitempty"`
}

// RollbackPlan binds the authorization to the exact forward ledger, including
// any grant whose receipt was lost.
type RollbackPlan struct {
	Request                 RollbackRequest     `json:"request"`
	ForwardPlan             workexecution.Input `json:"forward_plan"`
	ForwardHistorySHA256    string              `json:"forward_history_sha256"`
	Candidate               RuntimeGeneration   `json:"candidate"`
	CandidateMayHaveWritten bool                `json:"candidate_may_have_written"`
	Mode                    ConnectionMode      `json:"mode"`
}

func IsPostgresRollbackSourceOperation(operation Operation) bool {
	return operation.ReplacesFromRecoveryPoint() || operation == ChangeRuntime
}

func PlanRollback(plan Plan, forward Cutover, request RollbackRequest) (RollbackPlan, error) {
	mayHaveWritten, err := forward.CandidateMayHaveAcceptedWrites(plan)
	if err != nil {
		return RollbackPlan{}, err
	}
	if plan.PriorRuntime == nil || request.Retained != originalGeneration(plan) {
		return RollbackPlan{}, errs.New(
			errs.KindStateConflict,
			"rollback requires the retained original runtime and volume",
		)
	}
	if plan.Mode == Managed {
		safeEpoch := request.EndpointEpoch == plan.EndpointEpoch
		switch {
		case len(forward.Receipts) > switchEndpointIndex:
			safeEpoch = request.EndpointEpoch == plan.EndpointEpoch+1
		case forward.Pending != nil && forward.Pending.Step == SwitchEndpoint:
			safeEpoch = safeEpoch || request.EndpointEpoch == plan.EndpointEpoch+1
		}
		if !safeEpoch {
			return RollbackPlan{}, errs.New(
				errs.KindStateConflict,
				"rollback observed an unexpected endpoint generation",
			)
		}
	}
	candidate := RuntimeGeneration{VolumeID: plan.CandidateVolume}
	if len(forward.Receipts) > verifyCandidateIndex {
		candidate = forward.candidateGeneration()
	}
	history, err := rollbackDigest(forward)
	if err != nil {
		return RollbackPlan{}, err
	}
	rollback := RollbackPlan{
		Request: request, ForwardPlan: forward.Plan, ForwardHistorySHA256: history,
		Candidate: candidate, CandidateMayHaveWritten: mayHaveWritten, Mode: plan.Mode,
	}
	if err := rollback.validate(); err != nil {
		return RollbackPlan{}, err
	}
	return rollback, nil
}

// ValidateForward compares the reviewed plan to the exact forward row. Atomic
// publication also compares the live observed endpoint to Request.EndpointEpoch
// and retires forward grant authority before allowing any rollback effects.
func (plan RollbackPlan) ValidateForward(original Plan, forward Cutover) error {
	expected, err := PlanRollback(original, forward, plan.Request)
	if err != nil {
		return err
	}
	if plan != expected {
		return errs.New(errs.KindStateConflict, "forward cutover changed since rollback was reviewed")
	}
	return nil
}

func (plan RollbackPlan) validate() error {
	request := plan.Request
	history := workexecution.Input{ID: plan.ForwardPlan.ID, SHA256: plan.ForwardHistorySHA256}
	if ids.Validate(ids.KindPlan, request.ID) != nil || request.ID == plan.ForwardPlan.ID ||
		plan.ForwardPlan.Validate() != nil || history.Validate() != nil ||
		request.Retained.Runtime.Validate() != nil || ids.Validate(ids.KindVolume, request.Retained.VolumeID) != nil ||
		ids.Validate(
			ids.KindVolume,
			plan.Candidate.VolumeID,
		) != nil || plan.Candidate.VolumeID == request.Retained.VolumeID {
		return errs.New(errs.KindValidationFailed, "rollback requires distinct planned runtime and volume authority")
	}
	if plan.CandidateMayHaveWritten || plan.Candidate.Runtime != (workexecution.Input{}) {
		if plan.Candidate.Runtime.Validate() != nil || plan.Candidate.Runtime.ID == request.Retained.Runtime.ID {
			return errs.New(errs.KindValidationFailed, "rollback requires the exact candidate runtime")
		}
	}
	if !(plan.Mode == Managed && request.EndpointEpoch > 0 && request.EndpointEpoch < maxExactEndpointEpoch ||
		plan.Mode == Direct && request.EndpointEpoch == 0) {
		return errs.New(errs.KindValidationFailed, "rollback requires a usable observed endpoint generation")
	}
	reconcile := request.Reconciliation != (workexecution.Input{})
	if reconcile && request.Reconciliation.Validate() != nil {
		return errs.New(errs.KindValidationFailed, "rollback reconciliation requires immutable evidence")
	}
	if reconcile && request.DiscardCandidateWrites ||
		plan.CandidateMayHaveWritten != (reconcile || request.DiscardCandidateWrites) {
		return errs.New(
			errs.KindValidationFailed,
			"rollback after possible candidate writes requires either reconciliation or approved data loss",
		)
	}
	return nil
}

func (plan RollbackPlan) Reference() (workexecution.Input, error) {
	if err := plan.validate(); err != nil {
		return workexecution.Input{}, err
	}
	digest, err := rollbackDigest(plan)
	if err != nil {
		return workexecution.Input{}, err
	}
	return workexecution.Input{ID: plan.Request.ID, SHA256: digest}, nil
}

func rollbackDigest(value any) (string, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return "", errs.Wrap(errs.KindInternal, err)
	}
	canonical, err := jcs.Canonicalize(raw)
	if err != nil {
		return "", errs.Wrap(errs.KindInternal, err)
	}
	digest := sha256.Sum256(canonical)
	return hex.EncodeToString(digest[:]), nil
}

type RollbackStep string

const (
	FenceCurrent          RollbackStep = "fence_current"
	VerifyOriginal        RollbackStep = "verify_original"
	EnableOriginal        RollbackStep = "enable_original"
	SwitchToOriginal      RollbackStep = "switch_to_original"
	VerifyOriginalServing RollbackStep = "verify_original_serving"
)

var rollbackSteps = [...]RollbackStep{
	FenceCurrent,
	VerifyOriginal,
	EnableOriginal,
	SwitchToOriginal,
	VerifyOriginalServing,
}

type RollbackEffect struct {
	Plan                  workexecution.Input `json:"plan"`
	Sequence              uint64              `json:"sequence"`
	Step                  RollbackStep        `json:"step"`
	Target                RuntimeGeneration   `json:"target"`
	After                 workexecution.Input `json:"after,omitzero"`
	FinalCommit           workexecution.Input `json:"final_commit,omitzero"`
	Reconciliation        workexecution.Input `json:"reconciliation,omitzero"`
	ExpectedEndpointEpoch uint64              `json:"expected_endpoint_epoch,omitempty"`
	EndpointEpoch         uint64              `json:"endpoint_epoch,omitempty"`
}

// The evidence owner verifies the physical writer fence, final candidate
// commit, restored original, and route observations before acknowledging.
// FenceCurrent requires evidence that the candidate cannot accept writes,
// including through any previously issued grant. If the candidate runtime is
// still unverified, the witness covers all runtimes on its planned volume.
// VerifyOriginal establishes that the retained runtime and reviewed
// configuration are ready and verifies any approved reconciliation against
// the commit captured by FenceCurrent.
type RollbackReceipt struct {
	Effect                 RollbackEffect      `json:"effect"`
	Observed               RuntimeGeneration   `json:"observed"`
	Proof                  workexecution.Input `json:"proof"`
	FinalCommit            workexecution.Input `json:"final_commit,omitzero"`
	VerifiedReconciliation workexecution.Input `json:"verified_reconciliation,omitzero"`
	ObservedEndpointEpoch  uint64              `json:"observed_endpoint_epoch,omitempty"`
}

type RollbackCutover struct {
	Plan     workexecution.Input `json:"plan"`
	Receipts []RollbackReceipt   `json:"receipts,omitempty"`
	Pending  *RollbackEffect     `json:"pending,omitempty"`
}

func (plan RollbackPlan) NewCutover(approved workexecution.Input) (RollbackCutover, error) {
	reference, err := plan.Reference()
	if err != nil {
		return RollbackCutover{}, err
	}
	if reference != approved {
		return RollbackCutover{}, errs.New(errs.KindStateConflict, "rollback differs from the approved plan")
	}
	return RollbackCutover{Plan: reference}, nil
}

func (cutover RollbackCutover) Validate(plan RollbackPlan) error {
	if _, err := plan.NewCutover(cutover.Plan); err != nil {
		return err
	}
	if len(cutover.Receipts) > len(rollbackSteps) {
		return errs.New(errs.KindStateConflict, "rollback has unexpected additional receipts")
	}
	for index, receipt := range cutover.Receipts {
		if err := validateRollbackReceipt(plan, cutover.effect(plan, index), receipt); err != nil {
			return err
		}
	}
	if cutover.Pending != nil && (len(cutover.Receipts) == len(rollbackSteps) ||
		*cutover.Pending != cutover.effect(plan, len(cutover.Receipts))) {
		return errs.New(errs.KindStateConflict, "pending effect differs from the sealed rollback")
	}
	return nil
}

func (cutover RollbackCutover) effect(plan RollbackPlan, index int) RollbackEffect {
	effect := RollbackEffect{
		Plan:     cutover.Plan,
		Sequence: uint64(index + 1),
		Step:     rollbackSteps[index],
		Target:   plan.Request.Retained,
	}
	if index > 0 {
		effect.After = cutover.Receipts[index-1].Proof
	}
	switch effect.Step {
	case FenceCurrent:
		effect.Target = plan.Candidate
	case VerifyOriginal:
		effect.FinalCommit = cutover.Receipts[0].FinalCommit
		effect.Reconciliation = plan.Request.Reconciliation
	case SwitchToOriginal, VerifyOriginalServing:
		if plan.Mode == Managed {
			effect.EndpointEpoch = plan.Request.EndpointEpoch + 1
			if effect.Step == SwitchToOriginal {
				effect.ExpectedEndpointEpoch = plan.Request.EndpointEpoch
			}
		}
	}
	return effect
}

func (cutover RollbackCutover) Begin(plan RollbackPlan) (RollbackCutover, error) {
	if err := cutover.Validate(plan); err != nil {
		return RollbackCutover{}, err
	}
	if cutover.Pending != nil || len(cutover.Receipts) == len(rollbackSteps) {
		return RollbackCutover{}, errs.New(errs.KindStateConflict, "rollback cannot begin another effect")
	}
	effect := cutover.effect(plan, len(cutover.Receipts))
	cutover.Pending = &effect
	return cutover, nil
}

func (cutover RollbackCutover) Acknowledge(plan RollbackPlan, receipt RollbackReceipt) (RollbackCutover, error) {
	if err := cutover.Validate(plan); err != nil {
		return RollbackCutover{}, err
	}
	sequence := receipt.Effect.Sequence
	if sequence > 0 && sequence <= uint64(len(cutover.Receipts)) && cutover.Receipts[sequence-1] == receipt {
		return cutover, nil
	}
	if cutover.Pending == nil {
		return RollbackCutover{}, errs.New(errs.KindStateConflict, "rollback receipt has no matching grant")
	}
	if err := validateRollbackReceipt(plan, *cutover.Pending, receipt); err != nil {
		return RollbackCutover{}, err
	}
	cutover.Receipts = append(slices.Clone(cutover.Receipts), receipt)
	cutover.Pending = nil
	return cutover, nil
}

func validateRollbackReceipt(plan RollbackPlan, effect RollbackEffect, receipt RollbackReceipt) error {
	if effect != receipt.Effect || receipt.Observed != effect.Target || receipt.Proof.Validate() != nil ||
		receipt.ObservedEndpointEpoch != effect.EndpointEpoch || receipt.VerifiedReconciliation != effect.Reconciliation {
		return errs.New(errs.KindStateConflict, "rollback receipt differs from the issued effect")
	}
	if effect.Step == FenceCurrent && plan.Request.Reconciliation != (workexecution.Input{}) {
		if receipt.FinalCommit.Validate() != nil {
			return errs.New(errs.KindStateConflict, "candidate fence requires its final commit for reconciliation")
		}
	} else if receipt.FinalCommit != (workexecution.Input{}) {
		return errs.New(errs.KindStateConflict, "rollback receipt cannot change the fenced commit boundary")
	}
	return nil
}
