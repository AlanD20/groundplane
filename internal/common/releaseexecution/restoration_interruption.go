package releaseexecution

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// RestorationInterruption is a real failed attempt of the restoration work,
// distinct from the genuinely successful Group or Git source. Explicit Retry keeps
// that source/cause and the same operation input; it does not invent a failure.
type RestorationInterruption struct {
	Attempt workexecution.Attempt `json:"attempt"`
	Failure Failure               `json:"failure"`
}

func (interruption RestorationInterruption) ValidateFor(
	current, source workexecution.Attempt,
	authority GroupRestorationAuthority,
) error {
	if err := interruption.ValidatePrevious(source, authority); err != nil {
		return err
	}
	return interruption.validateNext(current)
}

// ValidateForGit accepts only continuation of the exact failed compensation.
func (interruption RestorationInterruption) ValidateForGit(
	current, source workexecution.Attempt,
	authority GitRestorationAuthority,
) error {
	if err := interruption.ValidatePreviousGit(source, authority); err != nil {
		return err
	}
	return interruption.validateNext(current)
}

func (interruption RestorationInterruption) validateNext(current workexecution.Attempt) error {
	previous := interruption.Attempt
	if current.Validate() != nil ||
		current.Direction != workexecution.Recovery || current.FinishedAt != nil ||
		previous.TaskID != current.TaskID || previous.WorkItemID != current.WorkItemID || previous.Input != current.Input ||
		previous.Number == ^uint64(0) || previous.Number+1 != current.Number ||
		current.Executor.Executor != workexecution.Agent || previous.Executor.HostID != current.Executor.HostID ||
		current.AssignedAt.Before(*previous.FinishedAt) {
		return invalidProgress()
	}
	return nil
}

// ValidatePrevious permits admission before a new attempt exists. The caller
// joins this actual previous attempt/result with the native explicit-Retry CAS.
func (interruption RestorationInterruption) ValidatePrevious(
	source workexecution.Attempt,
	authority GroupRestorationAuthority,
) error {
	if authority.ValidateSource(source) != nil {
		return invalidProgress()
	}
	return interruption.validatePrevious(source, authority.SourceInput, authority.FailedWorkID, "", authority.FailedAt)
}

// ValidatePreviousGit checks the actual persisted native failure before a new
// assignment exists. The sibling edge receipt must still describe restoration.
func (interruption RestorationInterruption) ValidatePreviousGit(
	source workexecution.Attempt,
	authority GitRestorationAuthority,
) error {
	if authority.ValidateSource(source) != nil {
		return invalidProgress()
	}
	previous := interruption.Attempt
	if previous.Number == 1 && previous.Direction != workexecution.Forward ||
		previous.Number > 1 && previous.Direction != workexecution.Recovery ||
		previous.AssignedAt.Before(*source.FinishedAt) {
		return invalidProgress()
	}
	edgeWorkID, edgeAttemptID, settledAt := authority.edgeIdentity()
	return interruption.validatePrevious(source, source.Input, edgeWorkID, edgeAttemptID, settledAt)
}

func (interruption RestorationInterruption) validatePrevious(
	source workexecution.Attempt, sourceInput workexecution.Input, causeWork, causeAttempt string,
	settledAt time.Time,
) error {
	previous := interruption.Attempt
	if previous.Validate() != nil || previous.FinishedAt == nil ||
		previous.Result == nil ||
		previous.Outcome != workexecution.Failed ||
		previous.Executor.Executor != workexecution.Agent ||
		previous.TaskID != source.TaskID ||
		previous.WorkItemID == source.WorkItemID ||
		previous.WorkItemID == causeWork || previous.ID == source.ID || previous.ID == causeAttempt ||
		previous.Executor.HostID != source.Executor.HostID ||
		previous.Input.ID != sourceInput.ID ||
		previous.Input == sourceInput ||
		previous.AssignedAt.Before(settledAt) ||
		!interruption.Failure.RecordedAt.Equal(*previous.FinishedAt) {
		return invalidProgress()
	}
	_, reference, err := EncodeFailure(previous, interruption.Failure)
	if err != nil || reference != *previous.Result {
		return invalidProgress()
	}
	return nil
}

func CloneRestorationInterruption(input *RestorationInterruption) *RestorationInterruption {
	if input == nil {
		return nil
	}
	copy := *input
	copy.Attempt = cloneRestorationAttempt(input.Attempt)
	if input.Failure.Checkpoint != nil {
		checkpoint := *input.Failure.Checkpoint
		copy.Failure.Checkpoint = &checkpoint
	}
	return &copy
}

func EqualRestorationInterruption(left, right *RestorationInterruption) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	if !equalRestorationAttempt(left.Attempt, right.Attempt) {
		return false
	}
	lf, rf := left.Failure, right.Failure
	return lf.AttemptID == rf.AttemptID && lf.Input == rf.Input && lf.Reason == rf.Reason &&
		lf.RecordedAt.Equal(rf.RecordedAt) &&
		(lf.Checkpoint == nil && rf.Checkpoint == nil || lf.Checkpoint != nil && rf.Checkpoint != nil && EqualCheckpoint(*lf.Checkpoint, *rf.Checkpoint))
}

func cloneRestorationAttempt(attempt workexecution.Attempt) workexecution.Attempt {
	if attempt.StartedAt != nil {
		at := *attempt.StartedAt
		attempt.StartedAt = &at
	}
	if attempt.FinishedAt != nil {
		at := *attempt.FinishedAt
		attempt.FinishedAt = &at
	}
	if attempt.Result != nil {
		result := *attempt.Result
		attempt.Result = &result
	}
	return attempt
}

func equalRestorationAttempt(left, right workexecution.Attempt) bool {
	return workexecution.SameAssignment(left, right) && left.Outcome == right.Outcome &&
		(left.StartedAt == nil && right.StartedAt == nil || left.StartedAt != nil && right.StartedAt != nil && left.StartedAt.Equal(*right.StartedAt)) &&
		(left.FinishedAt == nil && right.FinishedAt == nil || left.FinishedAt != nil && right.FinishedAt != nil && left.FinishedAt.Equal(*right.FinishedAt)) &&
		(left.Result == nil && right.Result == nil || left.Result != nil && right.Result != nil && *left.Result == *right.Result)
}
