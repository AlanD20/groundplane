package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresLogicalInterruptionObservationKind = "backing-instance-postgres-logical-interruption-observation"

type storedPostgresLogicalInterruptionObservation struct {
	Binding     postgresLogicalInterruptionBinding                           `json:"binding"`
	Observation executionplan.InterruptedPostgresLogicalCandidateObservation `json:"observation"`
	RecordedAt  time.Time                                                    `json:"recorded_at"`
}

type PreparedInterruptedPostgresLogicalCandidateObservation struct {
	Change         workqueue.Change
	Observation    executionplan.InterruptedPostgresLogicalCandidateObservation
	Evidence       workexecution.Input
	ReplayRevision int64
}

// PrepareInterruptedPostgresLogicalCandidateObservation persists a snapshot
// without releasing claims, publishing a candidate, or settling the attempt.
func (repository *Repository) PrepareInterruptedPostgresLogicalCandidateObservation(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity,
	observed executionplan.InterruptedPostgresLogicalCandidateObservation, at time.Time,
) (PreparedInterruptedPostgresLogicalCandidateObservation, error) {
	var zero PreparedInterruptedPostgresLogicalCandidateObservation
	scope, err := repository.ReadInterruptedPostgresLogicalCandidate(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	defer clear(scope.RestoreArtifact)
	defer clear(scope.RuntimeInput)
	defer clear(scope.PriorRuntime)
	result := PreparedInterruptedPostgresLogicalCandidateObservation{Change: scope.Change, Observation: observed}
	if scope.ObservationRevision > 0 {
		if scope.Observation != observed {
			return zero, invalidPostgresLogicalInterruption()
		}
		result.Evidence, result.ReplayRevision = scope.ObservationEvidence, scope.ObservationRevision
		return result, nil
	}
	if !scope.validPostgresLogicalInterruptionObservation(observed, at) ||
		len(scope.Change.Conditions)+1 > keyvalue.MaximumOperations {
		return zero, invalidPostgresLogicalInterruption()
	}
	raw, err := encode(postgresLogicalInterruptionObservationKind, storedPostgresLogicalInterruptionObservation{
		Binding: scope.binding, Observation: observed, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	result.Evidence = evidence(raw, scope.CandidateGrant.Plan)
	result.Change.Mutations = []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresLogicalInterruptionObservationKey(ref, actor), Value: raw,
	}}
	return result, nil
}

func (repository *Repository) readPostgresLogicalInterruptionObservation(ctx context.Context, revision int64,
	scope *InterruptedPostgresLogicalCandidate, at time.Time,
) error {
	key := postgresLogicalInterruptionObservationKey(scope.binding.Attempt, scope.Replacement)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	if row := rows[0]; row != nil {
		saved, err := decode[storedPostgresLogicalInterruptionObservation](
			postgresLogicalInterruptionObservationKind,
			row,
			key,
			revision,
		)
		expected := scope.binding
		expected.ExecutorRevision = saved.Binding.ExecutorRevision
		if err != nil || row.Version != 1 || saved.Binding.ExecutorRevision <= 0 ||
			saved.Binding.ExecutorRevision > scope.binding.ExecutorRevision ||
			row.ModRevision <= max(saved.Binding.ExecutorRevision, scope.ImportRevision, scope.LaunchRevision) ||
			saved.Binding != expected ||
			saved.RecordedAt.After(at) ||
			!scope.validPostgresLogicalInterruptionObservation(saved.Observation, saved.RecordedAt) {
			return invalidPostgresLogicalInterruption()
		}
		scope.Observation, scope.ObservationRevision = saved.Observation, row.ModRevision
		scope.ObservationEvidence = evidence(row.Value, scope.CandidateGrant.Plan)
	}
	scope.Change.Conditions, err = postgresReplicationStandbyGuards(scope.Change.Conditions, key, rows[0])
	return err
}

func (scope InterruptedPostgresLogicalCandidate) validPostgresLogicalInterruptionObservation(
	observed executionplan.InterruptedPostgresLogicalCandidateObservation, at time.Time,
) bool {
	if observed.Validate(scope.Forward, scope.Launch, scope.LaunchRevision, scope.Replacement) != nil ||
		!freshPostgresReplicationStandbyObservation(observed.ObservedAt, scope.Forward.Deadline, at) {
		return false
	}
	if scope.Import == nil || observed.State == executionplan.InterruptedPostgresLogicalCandidateAbsent {
		return true
	}
	return observed.StartedAt.Equal(scope.Import.StartedAt)
}
