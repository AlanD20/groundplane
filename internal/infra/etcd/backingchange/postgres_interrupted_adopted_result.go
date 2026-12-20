package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PrepareInterruptedPostgresAdoptedResult settles the original private grant
// only after cleanup completed for the observed adopted candidate. No normal
// VerifyCandidate receipt is synthesized, and the original stays outside the
// recovery authority.
func (repository *Repository) PrepareInterruptedPostgresAdoptedResult(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	readback executionplan.InterruptedAdoptedPostgresReadback,
	at time.Time,
) (PreparedPostgresCandidateCleanupResult, error) {
	var zero PreparedPostgresCandidateCleanupResult
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view := loaded.view
	if view.Attempt.Attempt.FinishedAt != nil {
		saved, guards, err := repository.readPostgresCandidateCleanupResult(
			ctx,
			view.Work,
			loaded.state,
			loaded.stateRevision,
			ref,
		)
		if err != nil || saved.Replacement != replacement ||
			saved.Readback != readback.InterruptedPostgresCandidateReadback ||
			saved.Adopted == nil ||
			*saved.Adopted != readback.Adopted {
			return zero, conflict("PostgreSQL adopted cleanup replay differs from its settled observation")
		}
		return PreparedPostgresCandidateCleanupResult{
			Change:         workqueue.Change{Conditions: append(loaded.guards(ref), guards...)},
			ReplayRevision: view.Attempt.Revision,
		}, nil
	}
	prepared, err := repository.PrepareInterruptedPostgresAdoptedCleanup(ctx, ref, revision, replacement, at)
	if err != nil {
		return zero, err
	}
	defer clearPreparedPostgresStoppedCleanup(prepared.PreparedPostgresStoppedCleanup)
	grant := prepared.PreparedPostgresCandidateCleanup
	observed := readback.InterruptedPostgresCandidateReadback
	if grant.ReplayRevision <= 0 ||
		!matchesPostgresCandidateCleanupReadback(observed, ref, grant.Plan, grant.CandidateGrantRevision,
			grant.ReplayRevision, grant.Launch.GetContainerId()) ||
		!matchesDormantPostgresRetirement(readback, prepared.Observation.Dormant, prepared.ObservationRevision,
			grant.ReplayRevision, grant.RecordedAt, at) {
		return zero, conflict("PostgreSQL adopted cleanup differs from its committed recovery observation or grant")
	}
	completion, err := repository.work.ReadBackingCandidateCleanupAt(ctx, view, grant.CandidateGrantRevision)
	if err != nil {
		return zero, err
	}
	locks, err := repository.prepareLockRelease(ctx, loaded, nil, ref)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(locks.Mutations)
	outcome := workexecution.Failed
	if view.Work.Task.Task.Stop != nil {
		outcome = view.Work.Task.Task.Stop.Outcome
	} else if view.Work.Item.Item.ForwardRevoked {
		outcome = workexecution.Superseded
	}
	return preparePostgresCandidateCleanupCompletion(completion, grant, locks, storedPostgresInterruptedCleanupResult{
		Attempt: ref, Replacement: replacement, Plan: grant.Forward.Input, Readback: observed, Outcome: outcome,
		RecordedAt: at.UTC(), ShutdownRevision: prepared.ShutdownRevision, Adopted: &readback.Adopted,
	})
}

func (repository *Repository) readPostgresTerminalRecoveredAdoption(
	ctx context.Context,
	result storedPostgresInterruptedCleanupResult,
	value *keyvalue.KeyValue,
	key string,
	revision int64,
) (storedPostgresInterruptedCleanupGrant, []keyvalue.Condition, error) {
	var zero storedPostgresInterruptedCleanupGrant
	retired, err := decode[storedPostgresInterruptedAdoptedCleanupGrant](
		postgresInterruptedAdoptedCleanupGrantKind,
		value,
		key,
		revision,
	)
	if err != nil || value.Version != 1 || retired.Attempt != result.Attempt ||
		retired.Replacement != result.Replacement ||
		retired.Plan != result.Plan ||
		retired.CandidateGrantRevision != result.Readback.CandidateGrantRevision ||
		retired.ObservationRevision != result.Adopted.VerifiedRevision ||
		retired.ObservationRevision >= value.ModRevision ||
		retired.ReplacementProcess == [16]byte{} ||
		!recordcodec.IsCanonicalUTC(retired.RecordedAt) {
		return zero, nil, conflict("PostgreSQL adopted cleanup result lacks its exact replacement grant")
	}
	observationKey := postgresInterruptedAdoptedObservationKey(result.Attempt)
	values, err := repository.readExact(ctx, revision, observationKey)
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(values)
	observed, err := decode[storedPostgresInterruptedAdoptedObservation](
		postgresInterruptedAdoptedObservationKind,
		values[0],
		observationKey,
		revision,
	)
	if err != nil || values[0].Version != 1 || values[0].ModRevision != retired.ObservationRevision ||
		retired.ObservationProof != evidence(values[0].Value, result.Plan) || observed.Attempt != result.Attempt ||
		observed.Plan != result.Plan || observed.Observation.ShutdownRevision != result.ShutdownRevision ||
		observed.Observation.InspectionGrantRevision <= result.ShutdownRevision ||
		observed.Observation.InspectionGrantRevision >= retired.ObservationRevision ||
		observed.Observer.Validate() != nil || observed.Observer.HostID != retired.Replacement.HostID ||
		observed.Observer.Generation <= result.Attempt.Executor.Generation ||
		!recordcodec.IsCanonicalUTC(observed.RecordedAt) || observed.RecordedAt.After(retired.RecordedAt) ||
		!matchesDormantPostgresRetirement(
			executionplan.InterruptedAdoptedPostgresReadback{
				InterruptedPostgresCandidateReadback: result.Readback, Adopted: *result.Adopted},
			observed.Observation.Dormant,
			retired.ObservationRevision,
			value.ModRevision,
			retired.RecordedAt,
			result.RecordedAt,
		) {
		return zero, nil, conflict("PostgreSQL adopted cleanup lost the exact retired candidate observation")
	}
	inspectionKey := postgresInterruptedStoppedCleanupGrantKey(result.Attempt, observed.Observer)
	inspections, err := repository.readExact(ctx, revision, inspectionKey)
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(inspections)
	origin, err := decode[storedPostgresInterruptedStoppedCleanupGrant](
		postgresInterruptedStoppedCleanupGrantKind,
		inspections[0],
		inspectionKey,
		revision,
	)
	if err != nil || inspections[0].Version != 1 ||
		inspections[0].ModRevision != observed.Observation.InspectionGrantRevision ||
		origin.Attempt != result.Attempt ||
		origin.Replacement != observed.Observer ||
		origin.Plan != result.Plan ||
		origin.ReplacementProcess == [16]byte{} ||
		origin.CandidateGrantRevision != retired.CandidateGrantRevision ||
		!recordcodec.IsCanonicalUTC(origin.RecordedAt) ||
		!recordcodec.IsCanonicalUTC(observed.Observation.ObservedAt) ||
		observed.Observation.ObservedAt.Before(origin.RecordedAt) ||
		observed.Observation.ObservedAt.After(observed.RecordedAt) {
		return zero, nil, conflict("PostgreSQL adopted cleanup lost the original inspection scope")
	}
	guards, err := repository.readPostgresTerminalStoppedCheckpoint(
		ctx,
		result,
		origin,
		inspections[0].ModRevision,
		revision,
		nil,
	)
	if err != nil {
		return zero, nil, err
	}
	grant := origin.storedPostgresInterruptedCleanupGrant
	grant.Replacement, grant.ReplacementProcess, grant.RecordedAt = retired.Replacement, retired.ReplacementProcess, retired.RecordedAt
	return grant, append(guards, keyvalue.Condition{Key: observationKey, ModRevision: retired.ObservationRevision},
		keyvalue.Condition{Key: inspectionKey, ModRevision: inspections[0].ModRevision}), nil
}
