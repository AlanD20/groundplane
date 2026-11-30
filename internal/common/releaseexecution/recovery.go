package releaseexecution

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// RecoveryInput binds the shared restoration procedure to a captured cause:
// failed-attempt cleanup, a Group switch-back, or compensation after a Git
// Deploy's edge failed and was restored. Separate restoration retains the
// successful source and its actual later cause.
type RecoveryInput struct {
	Input        Input
	Forward      workexecution.Attempt
	Failure      Failure
	Group        *GroupRestorationAuthority
	Git          *GitRestorationAuthority
	Interruption *RestorationInterruption
	Disposition  agentpb.WorkReleaseRecoveryDisposition
}

func (input RecoveryInput) Validate() error {
	if err := input.ValidateIdentity(); err != nil {
		return err
	}
	if input.PreservesServing() &&
		(input.Input.Release == nil || input.Input.Release.FailurePolicy != agentpb.WorkReleaseFailurePolicy_WORK_RELEASE_FAILURE_POLICY_LEAVE_ACTIVE) {
		return invalidProgress()
	}
	if input.Git != nil &&
		(input.Input.Release == nil || input.Input.Release.Predecessor == nil || input.Input.Release.Predecessor.Absent) {
		return invalidProgress()
	}
	_, err := executionplan.OpenReleaseWorkArtifacts(input.Input.Attempt, input.Input.Release)
	return err
}

func (input RecoveryInput) PreservesServing() bool {
	return input.Disposition == agentpb.WorkReleaseRecoveryDisposition_WORK_RELEASE_RECOVERY_DISPOSITION_PRESERVE_SERVING
}

func (input RecoveryInput) SeparateRestoration() bool {
	return input.Group != nil || input.Git != nil
}

// ValidateIdentity checks the compact journal binding without requiring a copy
// of configuration/artifact bytes. Effect execution also requires Validate.
func (input RecoveryInput) ValidateIdentity() error {
	recovery, forward := input.Input.Attempt, input.Forward
	if input.Disposition != agentpb.WorkReleaseRecoveryDisposition_WORK_RELEASE_RECOVERY_DISPOSITION_RESTORE_CAPTURED &&
		input.Disposition != agentpb.WorkReleaseRecoveryDisposition_WORK_RELEASE_RECOVERY_DISPOSITION_PRESERVE_SERVING ||
		input.PreservesServing() && (input.SeparateRestoration() || forward.Outcome != workexecution.Failed) {
		return invalidProgress()
	}
	if input.Git != nil {
		if input.Group != nil || input.Failure != (Failure{}) {
			return invalidProgress()
		}
		if recovery.Direction == workexecution.Recovery && input.Interruption != nil {
			return input.Interruption.ValidateForGit(recovery, forward, *input.Git)
		}
		if input.Interruption != nil {
			return invalidProgress()
		}
		return input.Git.ValidateFor(recovery, forward)
	}
	if input.Group != nil {
		if input.Failure != (Failure{}) {
			return invalidProgress()
		}
		if recovery.Direction == workexecution.Recovery {
			if input.Interruption == nil {
				return invalidProgress()
			}
			return input.Interruption.ValidateFor(recovery, forward, *input.Group)
		}
		if input.Interruption != nil {
			return invalidProgress()
		}
		return input.Group.ValidateFor(recovery, forward)
	}
	if input.Interruption != nil || recovery.Validate() != nil || forward.Validate() != nil ||
		recovery.Direction != workexecution.Recovery ||
		forward.Direction != workexecution.Forward ||
		recovery.FinishedAt != nil ||
		forward.FinishedAt == nil ||
		forward.Result == nil ||
		forward.Outcome == workexecution.Succeeded ||
		recovery.TaskID != forward.TaskID ||
		recovery.WorkItemID != forward.WorkItemID ||
		recovery.Number <= forward.Number ||
		recovery.Input != forward.Input ||
		recovery.Executor.Executor != workexecution.Agent ||
		forward.Executor.Executor != workexecution.Agent ||
		recovery.Executor.HostID != forward.Executor.HostID ||
		recovery.AssignedAt.Before(*forward.FinishedAt) ||
		!input.Failure.RecordedAt.Equal(*forward.FinishedAt) {
		return invalidProgress()
	}
	_, reference, err := EncodeFailure(forward, input.Failure)
	if err != nil || reference != *forward.Result {
		return invalidProgress()
	}
	return nil
}

type RecoveryPhase string

const (
	QuiesceForward        RecoveryPhase = "quiesce_forward"
	InspectFailedRuntime  RecoveryPhase = "inspect_failed_runtime"
	RestoreConfiguration  RecoveryPhase = "restore_configuration"
	RestoreServingRuntime RecoveryPhase = "restore_serving_runtime"
	RemoveFailedCandidate RecoveryPhase = "remove_failed_candidate"
	VerifyRestoration     RecoveryPhase = "verify_restoration"
	FailureHooks          RecoveryPhase = "failure_hooks"
	RecoveryComplete      RecoveryPhase = "complete"
)

// RecoveryProgress is separate from forward progress. Failure hooks run only
// after restoration is proved. Quiescence precedes any restorative write; replacing
// an Agent generation or observing a timeout is not that proof.
type RecoveryProgress struct {
	AttemptID string               `json:"attempt_id"`
	Phase     RecoveryPhase        `json:"phase"`
	Sequence  uint64               `json:"sequence"`
	Hook      uint32               `json:"hook,omitempty"`
	HookCount uint32               `json:"hook_count"`
	InFlight  bool                 `json:"in_flight"`
	UpdatedAt time.Time            `json:"updated_at"`
	Evidence  *workexecution.Input `json:"evidence,omitempty"`
}

func NewRecoveryProgress(input RecoveryInput, at time.Time) (RecoveryProgress, error) {
	if input.Validate() != nil || input.Input.Attempt.StartedAt == nil || at.Before(*input.Input.Attempt.StartedAt) ||
		!at.Before(input.Input.Attempt.Deadline) {
		return RecoveryProgress{}, invalidProgress()
	}
	return RecoveryProgress{AttemptID: input.Input.Attempt.ID, Phase: QuiesceForward,
		HookCount: uint32(len(input.failureHooks())), UpdatedAt: at.UTC()}, nil
}

func recoveryPhaseIndex(phase RecoveryPhase) (uint64, bool) {
	switch phase {
	case QuiesceForward:
		return 0, true
	case InspectFailedRuntime:
		return 1, true
	case RestoreConfiguration:
		return 2, true
	case RestoreServingRuntime:
		return 3, true
	case RemoveFailedCandidate:
		return 4, true
	case VerifyRestoration:
		return 5, true
	case RecoveryComplete:
		return 6, true
	default:
		return 0, false
	}
}

func (progress RecoveryProgress) Validate(input RecoveryInput) error {
	if err := input.Validate(); err != nil {
		return err
	}
	if progress.HookCount != uint32(len(input.failureHooks())) {
		return invalidProgress()
	}
	return progress.validateEnvelope(input)
}

func (progress RecoveryProgress) validateEnvelope(input RecoveryInput) error {
	if input.ValidateIdentity() != nil || input.Input.Attempt.StartedAt == nil ||
		progress.AttemptID != input.Input.Attempt.ID ||
		progress.UpdatedAt.IsZero() ||
		progress.UpdatedAt.Location() != time.UTC ||
		progress.UpdatedAt.Before(*input.Input.Attempt.StartedAt) ||
		progress.Evidence != nil && progress.Evidence.Validate() != nil {
		return invalidProgress()
	}
	index, valid := recoveryPhaseIndex(progress.Phase)
	if progress.HookCount > 16 {
		return invalidProgress()
	}
	switch progress.Phase {
	case FailureHooks:
		index, valid = 6+uint64(progress.Hook), progress.Hook < progress.HookCount
	case RecoveryComplete:
		index += uint64(progress.HookCount)
		fallthrough
	default:
		if progress.Hook != 0 {
			return invalidProgress()
		}
	}
	sequence := index * 2
	if progress.InFlight {
		sequence++
	}
	if !valid || progress.Sequence != sequence || progress.Phase == RecoveryComplete && progress.InFlight ||
		(progress.Sequence >= 2) != (progress.Evidence != nil) {
		return invalidProgress()
	}
	return nil
}

func (progress RecoveryProgress) Begin(input RecoveryInput, at time.Time) (RecoveryProgress, error) {
	if progress.Validate(input) != nil || progress.InFlight || progress.Phase == RecoveryComplete ||
		at.Before(progress.UpdatedAt) ||
		!at.Before(input.Input.Attempt.Deadline) {
		return RecoveryProgress{}, invalidProgress()
	}
	progress.Sequence++
	progress.InFlight, progress.UpdatedAt = true, at.UTC()
	return progress, nil
}

func (progress RecoveryProgress) Confirm(
	input RecoveryInput,
	evidence workexecution.Input,
	at time.Time,
) (RecoveryProgress, error) {
	if progress.Validate(input) != nil || !progress.InFlight || evidence.Validate() != nil ||
		at.Before(progress.UpdatedAt) ||
		!at.Before(input.Input.Attempt.Deadline) {
		return RecoveryProgress{}, invalidProgress()
	}
	switch progress.Phase {
	case QuiesceForward:
		progress.Phase = InspectFailedRuntime
	case InspectFailedRuntime:
		progress.Phase = RestoreConfiguration
	case RestoreConfiguration:
		progress.Phase = RestoreServingRuntime
	case RestoreServingRuntime:
		progress.Phase = RemoveFailedCandidate
	case RemoveFailedCandidate:
		progress.Phase = VerifyRestoration
	case VerifyRestoration:
		progress.Phase = RecoveryComplete
		if progress.HookCount > 0 {
			progress.Phase = FailureHooks
		}
	case FailureHooks:
		progress.Hook++
		if progress.Hook == progress.HookCount {
			progress.Phase, progress.Hook = RecoveryComplete, 0
		}
	default:
		return RecoveryProgress{}, invalidProgress()
	}
	progress.Sequence++
	progress.InFlight, progress.UpdatedAt, progress.Evidence = false, at.UTC(), &evidence
	return progress, nil
}
