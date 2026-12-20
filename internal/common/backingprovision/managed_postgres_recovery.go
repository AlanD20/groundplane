package backingprovision

import (
	"bytes"
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// ManagedPostgresRecovery seals the exact failed creation and its last known
// effects. A pending stage names an effect that may have reached the host.
type ManagedPostgresRecovery struct {
	Forward          workexecution.Attempt   `json:"forward"`
	Failure          Failure                 `json:"failure"`
	Evidence         workexecution.Input     `json:"evidence"`
	Boundary         ManagedPostgresProgress `json:"boundary"`
	BoundaryRevision int64                   `json:"boundary_revision"`
	Previous         *workexecution.Attempt  `json:"previous_cleanup,omitempty"`
}

func (recovery ManagedPostgresRecovery) Validate(plan ManagedPostgresProvision) error {
	forward := recovery.Forward
	if forward.Validate() != nil || forward.Direction != workexecution.Forward || forward.StartedAt == nil ||
		forward.FinishedAt == nil || forward.Result == nil || forward.Outcome == workexecution.Succeeded ||
		*forward.Result != recovery.Evidence || !recovery.Failure.RecordedAt.Equal(*forward.FinishedAt) ||
		recovery.Failure.Checkpoint == nil || recovery.BoundaryRevision <= 0 {
		return invalidManagedPostgresProvision()
	}
	_, evidence, err := EncodeManagedPostgresFailure(forward, plan, recovery.Failure)
	if err != nil || evidence != recovery.Evidence {
		return invalidManagedPostgresProvision()
	}
	checkpoint, err := recovery.Boundary.Checkpoint(plan, forward)
	if err != nil || checkpoint != *recovery.Failure.Checkpoint {
		return invalidManagedPostgresProvision()
	}
	if receipts := recovery.Boundary.Receipts; len(receipts) != 0 &&
		receipts[len(receipts)-1].Observation.GrantRevision >= recovery.BoundaryRevision {
		return invalidManagedPostgresProvision()
	}
	if previous := recovery.Previous; previous != nil {
		if previous.Validate() != nil || previous.Direction != workexecution.Recovery || previous.FinishedAt == nil ||
			previous.Result == nil || previous.Outcome != workexecution.Failed || previous.TaskID != forward.TaskID ||
			previous.WorkItemID != forward.WorkItemID || previous.Input != forward.Input || previous.Executor.HostID != forward.Executor.HostID ||
			previous.Number <= forward.Number || previous.AssignedAt.Before(*forward.FinishedAt) {
			return invalidManagedPostgresProvision()
		}
	}
	return nil
}

func (recovery ManagedPostgresRecovery) ValidateFor(
	attempt workexecution.Attempt,
	plan ManagedPostgresProvision,
) error {
	forward := recovery.Forward
	if recovery.Validate(plan) != nil || attempt.Validate() != nil || attempt.Direction != workexecution.Recovery ||
		attempt.FinishedAt != nil || attempt.TaskID != forward.TaskID || attempt.WorkItemID != forward.WorkItemID ||
		attempt.Input != forward.Input || attempt.Executor.Executor != workexecution.Agent || attempt.Executor.HostID != forward.Executor.HostID {
		return invalidManagedPostgresProvision()
	}
	previous := forward
	if recovery.Previous != nil {
		previous = *recovery.Previous
	}
	if previous.Number == ^uint64(0) || attempt.Number != previous.Number+1 ||
		attempt.AssignedAt.Before(*previous.FinishedAt) {
		return invalidManagedPostgresProvision()
	}
	return nil
}

func EncodeManagedPostgresRecovery(recovery ManagedPostgresRecovery, plan ManagedPostgresProvision) ([]byte, error) {
	if err := recovery.Validate(plan); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(recovery)
	if err != nil || len(raw) > 2*MaximumProgressBytes {
		return nil, invalidManagedPostgresProvision()
	}
	return raw, nil
}

func DecodeManagedPostgresRecovery(raw []byte, plan ManagedPostgresProvision) (ManagedPostgresRecovery, error) {
	var zero, recovery ManagedPostgresRecovery
	if len(raw) == 0 || len(raw) > 2*MaximumProgressBytes || json.Unmarshal(raw, &recovery) != nil {
		return zero, invalidManagedPostgresProvision()
	}
	canonical, err := EncodeManagedPostgresRecovery(recovery, plan)
	if err != nil || !bytes.Equal(canonical, raw) {
		return zero, invalidManagedPostgresProvision()
	}
	return recovery, nil
}
