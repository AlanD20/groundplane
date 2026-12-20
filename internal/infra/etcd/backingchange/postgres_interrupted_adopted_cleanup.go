package backingchange

import (
	"bytes"
	"context"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresInterruptedAdoptedCleanupGrantKind = "backing-instance-postgres-interrupted-recovered-adoption-grant"

func postgresInterruptedAdoptedCleanupGrantKey(ref AttemptRef, replacement workexecution.Identity) string {
	return StateKey(ref.WorkID) + "/interrupted-postgres-cleanup/" + ref.AttemptID + "/observed-adoption-grant/" +
		strconv.FormatUint(replacement.Generation, 10)
}

type storedPostgresInterruptedAdoptedCleanupGrant struct {
	Attempt                AttemptRef             `json:"attempt"`
	Replacement            workexecution.Identity `json:"replacement"`
	ReplacementProcess     [16]byte               `json:"replacement_process"`
	Plan                   workexecution.Input    `json:"plan"`
	CandidateGrantRevision int64                  `json:"candidate_grant_revision"`
	ObservationRevision    int64                  `json:"observation_revision"`
	ObservationProof       workexecution.Input    `json:"observation_proof"`
	RecordedAt             time.Time              `json:"recorded_at"`
}

// PreparedPostgresAdoptedCleanup carries the exact previously recorded
// recovery observation. Cleanup still has to recheck the physical identities;
// this proof is separate from native forward cutover verification.
type PreparedPostgresAdoptedCleanup struct {
	PreparedPostgresStoppedCleanup
	Observation         InterruptedPostgresAdoptedObservation
	ObservationRevision int64
}

// PrepareInterruptedPostgresAdoptedCleanup issues a one-time grant for the
// current process after independently recorded observation. A later Agent
// generation must reopen the same observation and commit its own grant.
func (repository *Repository) PrepareInterruptedPostgresAdoptedCleanup(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
) (PreparedPostgresAdoptedCleanup, error) {
	var zero PreparedPostgresAdoptedCleanup
	stopped, err := repository.prepareInterruptedPostgresStoppedCleanup(ctx, ref, revision, replacement, at, true)
	if err != nil {
		return zero, err
	}
	defer clearPreparedPostgresStoppedCleanup(stopped)
	recorded, observedRevision, guards, err := repository.readInterruptedPostgresAdoption(ctx, ref, revision, stopped)
	if err != nil {
		return zero, err
	}
	if at.Before(recorded.RecordedAt) {
		return zero, conflict("PostgreSQL adopted cleanup must follow its recorded observation")
	}
	executorKey, grantKey := workqueue.ExecutorKey(
		replacement,
	), postgresInterruptedAdoptedCleanupGrantKey(
		ref,
		replacement,
	)
	rows, err := repository.readExact(ctx, revision, executorKey, grantKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	var executorRevision int64
	for _, guard := range stopped.Change.Conditions {
		if guard.Key == executorKey {
			executorRevision = guard.ModRevision
		}
	}
	executor, err := openPostgresCleanupExecutor(rows[0], executorKey, executorRevision, replacement)
	if err != nil {
		return zero, err
	}
	proof, err := encode(postgresInterruptedAdoptedObservationKind, recorded)
	if err != nil {
		return zero, err
	}
	defer clear(proof)
	expected := storedPostgresInterruptedAdoptedCleanupGrant{Attempt: ref, Replacement: replacement,
		ReplacementProcess: executor.ProcessGeneration, Plan: stopped.Forward.Input, CandidateGrantRevision: stopped.CandidateGrantRevision,
		ObservationRevision: observedRevision, ObservationProof: evidence(proof, stopped.Forward.Input), RecordedAt: at.UTC()}
	combined, err := keyvalue.MergeExactGuards(stopped.Change.Conditions, guards)
	if err != nil {
		return zero, err
	}
	next := workqueue.Change{Conditions: combined}
	var replay int64
	if row := rows[1]; row != nil {
		saved, err := decode[storedPostgresInterruptedAdoptedCleanupGrant](
			postgresInterruptedAdoptedCleanupGrantKind,
			row,
			grantKey,
			revision,
		)
		expected.RecordedAt = saved.RecordedAt
		if err != nil || row.Version != 1 || row.ModRevision <= observedRevision || saved != expected ||
			!recordcodec.IsCanonicalUTC(saved.RecordedAt) || saved.RecordedAt.Before(recorded.RecordedAt) {
			return zero, conflict("PostgreSQL adopted retirement differs from its first process authority")
		}
		replay = row.ModRevision
	} else {
		raw, err := encode(postgresInterruptedAdoptedCleanupGrantKind, expected)
		if err != nil {
			return zero, err
		}
		next.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: grantKey, Value: raw}}
	}
	next.Conditions = append(next.Conditions, keyvalue.Condition{Key: grantKey, ModRevision: replay})
	owned := stopped
	owned.Change, owned.RecordedAt, owned.ReplayRevision = next, expected.RecordedAt, replay
	owned.RestoreArtifact, owned.RuntimeInput = bytes.Clone(stopped.RestoreArtifact), bytes.Clone(stopped.RuntimeInput)
	owned.PriorRuntime, owned.PriorAbsence = bytes.Clone(stopped.PriorRuntime), bytes.Clone(stopped.PriorAbsence)
	return PreparedPostgresAdoptedCleanup{PreparedPostgresStoppedCleanup: owned, Observation: recorded.Observation,
		ObservationRevision: observedRevision}, nil
}

func (repository *Repository) readInterruptedPostgresAdoption(ctx context.Context, ref AttemptRef, revision int64,
	stopped PreparedPostgresStoppedCleanup,
) (storedPostgresInterruptedAdoptedObservation, int64, []keyvalue.Condition, error) {
	var zero storedPostgresInterruptedAdoptedObservation
	key := postgresInterruptedAdoptedObservationKey(ref)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, 0, nil, err
	}
	defer keyvalue.ClearValues(rows)
	observed, err := decode[storedPostgresInterruptedAdoptedObservation](
		postgresInterruptedAdoptedObservationKind,
		rows[0],
		key,
		revision,
	)
	if err != nil || rows[0].Version != 1 || observed.Attempt != ref || observed.Plan != stopped.Forward.Input ||
		observed.Observer.Validate() != nil || observed.Observer.HostID != ref.Executor.HostID ||
		observed.Observer.Generation <= ref.Executor.Generation || observed.Observation.ShutdownRevision != stopped.ShutdownRevision ||
		observed.Observation.InspectionGrantRevision <= stopped.ShutdownRevision || observed.Observation.InspectionGrantRevision >= rows[0].ModRevision ||
		!recordcodec.IsCanonicalUTC(
			observed.RecordedAt,
		) || !recordcodec.IsCanonicalUTC(observed.Observation.ObservedAt) ||
		observed.Observation.ObservedAt.After(observed.RecordedAt) {
		return zero, 0, nil, conflict("PostgreSQL adopted retirement has no valid immutable readback")
	}
	if err := validateInterruptedPostgresAdoptedObservation(stopped, observed.Observation); err != nil {
		return zero, 0, nil, err
	}
	inspectionKey := postgresInterruptedStoppedCleanupGrantKey(ref, observed.Observer)
	inspectionRows, err := repository.readExact(ctx, revision, inspectionKey)
	if err != nil {
		return zero, 0, nil, err
	}
	defer keyvalue.ClearValues(inspectionRows)
	guard, err := openInterruptedPostgresAdoptionInspection(
		ref,
		revision,
		stopped,
		observed,
		inspectionKey,
		inspectionRows[0],
	)
	if err != nil {
		return zero, 0, nil, err
	}
	return observed, rows[0].ModRevision, []keyvalue.Condition{{Key: key, ModRevision: rows[0].ModRevision}, guard}, nil
}

func openInterruptedPostgresAdoptionInspection(ref AttemptRef, revision int64, stopped PreparedPostgresStoppedCleanup,
	observed storedPostgresInterruptedAdoptedObservation, key string, row *keyvalue.KeyValue,
) (keyvalue.Condition, error) {
	inspection, err := decode[storedPostgresInterruptedStoppedCleanupGrant](
		postgresInterruptedStoppedCleanupGrantKind,
		row,
		key,
		revision,
	)
	if err != nil || row.Version != 1 || row.ModRevision != observed.Observation.InspectionGrantRevision ||
		inspection.Attempt != ref || inspection.Plan != stopped.Forward.Input || inspection.Replacement != observed.Observer ||
		inspection.ReplacementProcess == [16]byte{} || inspection.CandidateGrantRevision != stopped.CandidateGrantRevision ||
		inspection.LaunchRevision != stopped.LaunchRevision || inspection.ShutdownRevision != stopped.ShutdownRevision ||
		!recordcodec.IsCanonicalUTC(
			inspection.RecordedAt,
		) || observed.Observation.ObservedAt.Before(inspection.RecordedAt) {
		return keyvalue.Condition{}, conflict(
			"PostgreSQL adopted retirement differs from the original authenticated inspection",
		)
	}
	return keyvalue.Condition{Key: key, ModRevision: row.ModRevision}, nil
}
