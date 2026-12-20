package backingchange

import (
	"context"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (repository *Repository) PrepareInterruptedPostgresLogicalCleanupResult(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	final executionplan.InterruptedPostgresLogicalCleanupResult,
	candidateRevision, importRevision int64,
	at time.Time,
) (PreparedPostgresCandidateCleanupResult, error) {
	var zero PreparedPostgresCandidateCleanupResult
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view, plan := loaded.view, loaded.state.Plan
	observed := final.Observation
	if candidateRevision != loaded.stateRevision ||
		observed.State != executionplan.InterruptedPostgresLogicalCandidateAbsent ||
		observed.StagePresent ||
		observed.Actor != actor ||
		!observed.StartedAt.IsZero() ||
		!observed.ExitedAt.IsZero() ||
		!recordcodec.IsCanonicalUTC(at) ||
		observed.ObservedAt.After(at) {
		return zero, invalidPostgresLogicalInterruption()
	}
	readback := executionplan.InterruptedPostgresCandidateReadback{
		ForwardAttemptID: ref.AttemptID, RecoveryPointID: plan.RecoveryPoint, CandidateGrantRevision: loaded.stateRevision,
		CleanupGrantRevision: final.GrantRevision, RetainedContainerID: observed.ContainerID,
		CandidateStageVolume: "gp-pg-instance-" + strings.ToLower(
			ref.AttemptID,
		), SourceRecoveryKey: final.SourceRecoveryKey, ObservedAt: observed.ObservedAt,
	}
	if view.Attempt.Attempt.FinishedAt != nil {
		saved, guards, err := repository.readPostgresCandidateCleanupResult(
			ctx,
			view.Work,
			loaded.state,
			loaded.stateRevision,
			ref,
		)
		if err != nil || saved.Replacement != actor || saved.Readback != readback ||
			saved.LogicalObservationRevision <= 0 || saved.LogicalLaunchRevision != observed.LaunchRevision || saved.LogicalImportRevision != importRevision ||
			saved.LogicalPayload != observed.Payload {
			return zero, invalidPostgresLogicalInterruption()
		}
		return PreparedPostgresCandidateCleanupResult{
			Change:         workqueue.Change{Conditions: append(loaded.guards(ref), guards...)},
			ReplayRevision: view.Attempt.Revision,
		}, nil
	}
	scope, err := repository.ReadInterruptedPostgresLogicalCandidate(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	defer clear(scope.RestoreArtifact)
	defer clear(scope.RuntimeInput)
	defer clear(scope.PriorRuntime)
	if scope.ObservationRevision <= scope.LaunchRevision || scope.ImportRevision != importRevision {
		return zero, invalidPostgresLogicalInterruption()
	}
	prepared, err := repository.prepareInterruptedPostgresLogicalCleanup(ctx, ref, revision, scope, at)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	if prepared.ReplayRevision <= scope.ObservationRevision || prepared.ReplayRevision != final.GrantRevision ||
		observed.Validate(scope.Forward, scope.Launch, scope.LaunchRevision, actor) != nil ||
		!matchesPostgresCandidateCleanupReadback(
			readback,
			ref,
			plan,
			scope.CandidateGrantRevision,
			final.GrantRevision,
			scope.Launch.GetContainerId(),
		) ||
		!freshPostgresReplicationStandbyObservation(observed.ObservedAt, prepared.Grant.AdmittedAt, at) {
		return zero, invalidPostgresLogicalInterruption()
	}
	completion, err := repository.work.ReadBackingCandidateCleanupAt(ctx, view, scope.CandidateGrantRevision)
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
	return preparePostgresCandidateCleanupCompletion(completion, PreparedPostgresCandidateCleanup{
		Change: prepared.Change, Forward: scope.Forward, CandidateGrantRevision: scope.CandidateGrantRevision,
	}, locks, storedPostgresInterruptedCleanupResult{
		Attempt: ref, Replacement: actor, Plan: scope.Forward.Input, Readback: readback, Outcome: outcome, RecordedAt: at,
		LogicalObservationRevision: scope.ObservationRevision, LogicalLaunchRevision: scope.LaunchRevision, LogicalImportRevision: scope.ImportRevision,
		LogicalPayload: observed.Payload,
	})
}
