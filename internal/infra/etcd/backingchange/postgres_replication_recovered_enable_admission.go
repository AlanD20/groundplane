package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

const postgresReplicationRecoveredEnableKind = "backing-change-postgres-replication-recovered-enable"

type storedPostgresReplicationRecoveredEnable struct {
	Attempt     AttemptRef                                        `json:"attempt"`
	Actor       workexecution.Identity                            `json:"actor"`
	Observation change.PostgresReplicationPrePromotionObservation `json:"observation"`
	ScopeSHA256 string                                            `json:"scope_sha256"`
}

func postgresReplicationRecoveredEnableKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-recovered-enable"
}

// AdmitInterruptedPostgresReplicationEnableCandidate records the ordinary
// EnableCandidate parent and the authenticated standby readback together.
// The parent alone cannot promote the private standby.
func (repository *Repository) AdmitInterruptedPostgresReplicationEnableCandidate(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition,
	scope InterruptedPostgresReplicationEnableCandidate, observed change.PostgresReplicationPrePromotionObservation,
	scopeSHA256 string, at time.Time,
) (int64, workexecution.Input, error) {
	var zero workexecution.Input
	if scope.WriterFence.Replacement != actor || !slices.Equal(scope.Conditions, scope.deliveryGuards) ||
		!slices.Contains(scope.deliveryGuards, keyvalue.Condition{Key: GrantKey(ref.WorkID, 4)}) ||
		scope.ReplayRevision <= scope.GrantRevision || scope.EnableStage.Pending == nil ||
		*scope.EnableStage.Pending != scope.Enable || scope.Enable.Step != change.EnableCandidate ||
		scope.Enable.Sequence != 4 || len(scope.Stage.Receipts) != 2 || scope.Stage.Pending == nil ||
		!freshPostgresReplicationStandbyObservation(observed.ObservedAt, scope.ReplayRecordedAt, at) ||
		observed.ObservedAt.Before(scope.WriterFence.Forward.Deadline) ||
		at.Sub(observed.ObservedAt) > postgresReplicationWriterFencePreflightAge {
		return 0, zero, invalidInterruptedPostgresReplicationEnableCandidate()
	}
	fence := scope.Stage.Receipts[1]
	plan := scope.WriterFence.Plan
	cutoff, err := change.OpenPostgresReplicationCutoff(plan, fence.Effect, fence.Proof, scope.CutoffEvidence,
		scope.Cutoff.Cutoff, scope.WriterFence.Standby.Standby.SourceFloor)
	if err != nil || observed.Validate(scope.ReplayRevision, scope.ReplayEvidence, cutoff.Identity) != nil {
		return 0, zero, invalidInterruptedPostgresReplicationEnableCandidate()
	}
	replayed, err := change.OpenPostgresReplicationReplayCandidate(plan, scope.Stage, scope.ReplayEvidence,
		scope.Replay.Proof, scope.Cutoff.Cutoff)
	if err != nil || !observed.ContinuesReplay(replayed.Replay) {
		return 0, zero, invalidInterruptedPostgresReplicationEnableCandidate()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return 0, zero, err
	}
	checkpoint, current := loaded.view.Checkpoint.Record, loaded.state.Cutover
	if loaded.stateRevision != scope.ReplayRevision || checkpoint == nil || checkpoint.Sequence != 6 ||
		!checkpoint.RecordedAt.Equal(scope.ReplayRecordedAt) || len(current.Receipts) != 3 ||
		!slices.Equal(current.Receipts, scope.EnableStage.Receipts) ||
		!slices.Equal(current.Receipts[:2], scope.Stage.Receipts) || current.Receipts[2] != scope.ReplayReceipt ||
		current.Receipts[2].Proof != scope.ReplayEvidence || current.Receipts[1].FinalCommit != scope.CutoffEvidence {
		return 0, zero, invalidInterruptedPostgresReplicationEnableCandidate()
	}
	grant, err := encode(grantKind, storedGrant{Attempt: ref, Effect: scope.Enable})
	if err != nil {
		return 0, zero, err
	}
	defer clear(grant)
	key := postgresReplicationRecoveredEnableKey(ref.WorkID)
	guards, err := joinPostgresCredentialReadConditionsWithin(keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		scope.Conditions, session, []keyvalue.Condition{{Key: key}})
	if err != nil {
		return 0, zero, err
	}
	transition, err := prepareInterruptedReplayTransition(ref, loaded, guards, scope.EnableStage, scope.Enable,
		GrantKey(ref.WorkID, 4), grant, 7, at)
	if err != nil {
		return 0, zero, err
	}
	defer func() { keyvalue.ClearMutationValues(transition.Mutations) }()
	observation, err := encode(postgresReplicationRecoveredEnableKind, storedPostgresReplicationRecoveredEnable{
		Attempt: ref, Actor: actor, Observation: observed, ScopeSHA256: scopeSHA256,
	})
	if err != nil {
		return 0, zero, err
	}
	transition.Mutations = append(
		transition.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: observation},
	)
	result, err := repository.commitPostgresServingPublication(ctx, transition, nil)
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return 0, zero, err
	}
	if !result.Succeeded || result.Revision <= scope.ReplayRevision {
		return 0, zero, invalidInterruptedPostgresReplicationEnableCandidate()
	}
	return result.Revision, evidence(grant, scope.Enable.Plan), nil
}

func (repository *Repository) ReplayInterruptedPostgresReplicationEnableCandidate(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition,
	effect change.Effect, observed change.PostgresReplicationPrePromotionObservation, scopeSHA256 string, at time.Time,
) (int64, workexecution.Input, error) {
	var zero workexecution.Input
	interrupted, err := repository.ReadPostgresReplicationInterruption(ctx, ref, revision, actor, at)
	if err != nil {
		return 0, zero, err
	}
	if interrupted.Phase != PostgresReplicationInterruptedEnableCandidate ||
		interrupted.GrantRevision <= observed.PriorRevision ||
		interrupted.GrantRevision != interrupted.CheckpointRevision {
		return 0, zero, invalidInterruptedPostgresReplicationEnableCandidate()
	}
	grantKey, observationKey := GrantKey(ref.WorkID, 4), postgresReplicationRecoveredEnableKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, grantKey, observationKey)
	if err != nil {
		return 0, zero, err
	}
	defer keyvalue.ClearValues(rows)
	for _, row := range rows {
		if row == nil || row.Version != 1 || row.ModRevision != interrupted.GrantRevision {
			return 0, zero, invalidInterruptedPostgresReplicationEnableCandidate()
		}
	}
	grant, err := decode[storedGrant](grantKind, rows[0], grantKey, revision)
	if err != nil || grant != (storedGrant{Attempt: ref, Effect: effect}) || effect.Step != change.EnableCandidate ||
		effect.After != observed.PriorEvidence {
		return 0, zero, invalidInterruptedPostgresReplicationEnableCandidate()
	}
	saved, err := decode[storedPostgresReplicationRecoveredEnable](
		postgresReplicationRecoveredEnableKind,
		rows[1],
		observationKey,
		revision,
	)
	if err != nil || saved != (storedPostgresReplicationRecoveredEnable{
		Attempt: ref, Actor: actor, Observation: observed, ScopeSHA256: scopeSHA256,
	}) {
		return 0, zero, invalidInterruptedPostgresReplicationEnableCandidate()
	}
	conditions, err := joinPostgresCredentialReadConditionsWithin(keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		interrupted.Conditions, session, []keyvalue.Condition{{Key: observationKey, ModRevision: rows[1].ModRevision}})
	if err != nil {
		return 0, zero, err
	}
	if err := repository.confirmGrantReplay(ctx, conditions, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm); err != nil {
		return 0, zero, err
	}
	return rows[0].ModRevision, evidence(rows[0].Value, grant.Effect.Plan), nil
}
