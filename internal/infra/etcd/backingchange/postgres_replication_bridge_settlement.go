package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationBridgeSettlementKind = "postgres-replication-bridge-settlement"

type storedPostgresReplicationBridgeSettlement struct {
	Forward         AttemptRef             `json:"forward"`
	Actor           workexecution.Identity `json:"actor"`
	ExecutorRev     int64                  `json:"executor_revision"`
	VerifyRevision  int64                  `json:"verify_revision"`
	ReceiptRevision int64                  `json:"receipt_revision"`
	ReceiptProof    workexecution.Input    `json:"receipt_proof"`
	Outcome         workexecution.Outcome  `json:"outcome"`
	RecordedAt      time.Time              `json:"recorded_at"`
}

type PreparedPostgresReplicationBridgeSettlement struct {
	postgresReplicationStandbyAccessHandoff
	Change                            workqueue.Change
	Evidence                          workexecution.Input
	Grant                             change.PostgresReplicationPrivateBridgeRetirementGrant
	Observation                       change.PostgresReplicationPrivateBridgeRetirementObservation
	ReceiptRevision                   int64
	ReplayRevision                    int64
	ProtectedSourceTLSRetiredRevision int64
	ProtectedSourceTLSRetiredEvidence workexecution.Input
}

func postgresReplicationBridgeSettlementKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-bridge-settlement"
}

// PrepareInterruptedPostgresReplicationBridgeSettlement joins physical
// retirement and settlement under one CAS unless the original WAL policy
// still needs to be restored. A nil observation can account for an already
// committed retirement receipt. Replay only reopens evidence.
func (repository *Repository) PrepareInterruptedPostgresReplicationBridgeSettlement(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	observed *change.PostgresReplicationPrivateBridgeRetirementObservation,
	at time.Time,
) (PreparedPostgresReplicationBridgeSettlement, error) {
	var zero PreparedPostgresReplicationBridgeSettlement
	if repository == nil || keyvalue.ValidateContext(ctx) != nil || !recordcodec.IsCanonicalUTC(at) ||
		!validBridgeRetirementActor(ref.Executor, actor, actor) {
		return zero, invalidPostgresReplicationBridgeRetirement()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if loaded.view.Attempt.Attempt.FinishedAt != nil {
		return repository.replayPostgresReplicationBridgeSettlement(ctx, ref, loaded, actor, observed, at)
	}
	retired, err := repository.PrepareInterruptedPostgresReplicationBridgeRetired(
		ctx,
		ref,
		revision,
		actor,
		observed,
		at,
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(retired.Change.Mutations)
	walKeys := postgresReplicationWALPolicyKeys(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, walKeys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil || rows[1] != nil {
		_, wal, err := repository.readHistoricalPostgresReplicationWAL(
			ctx,
			ref,
			loaded,
			retired.Change.Conditions,
			nil,
			at, retired.postgresReplicationStandbyAccessHandoff,
		)
		if err != nil {
			return zero, err
		}
		if wal.InstalledRevision == 0 || wal.InstalledRevision >= retired.Grant.Preflight.CreatedReceiptRevision {
			return zero, invalidPostgresReplicationBridgeRetirement()
		}
		change := workqueue.Change{Conditions: wal.Guards, Mutations: keyvalue.CloneMutations(retired.Change.Mutations)}
		if len(change.Mutations) != 0 || retired.StandbyAccessRetiredRevision == 0 {
			if err := repository.validatePostgresReplicationCleanupBounds(ctx, change, retired.StandbyAccessRetiredRevision > 0); err != nil {
				keyvalue.ClearMutationValues(change.Mutations)
				return zero, err
			}
		}
		return PreparedPostgresReplicationBridgeSettlement{
			Change:                                  change,
			Evidence:                                retired.Evidence,
			Grant:                                   retired.Grant,
			Observation:                             retired.Observation,
			ReceiptRevision:                         retired.ReplayRevision,
			ReplayRevision:                          retired.ReplayRevision,
			ProtectedSourceTLSRetiredRevision:       retired.ProtectedSourceTLSRetiredRevision,
			ProtectedSourceTLSRetiredEvidence:       retired.ProtectedSourceTLSRetiredEvidence,
			postgresReplicationStandbyAccessHandoff: retired.postgresReplicationStandbyAccessHandoff,
		}, nil
	}
	retired.Change.Conditions, err = retired.joinReplicationCleanupConditions(
		retired.Change.Conditions,
		[]keyvalue.Condition{{Key: walKeys[0]}, {Key: walKeys[1]}},
	)
	if err != nil {
		return zero, err
	}
	completion, err := repository.work.ReadInterruptedBackingPreparationAt(ctx, loaded.view)
	if err != nil {
		return zero, err
	}
	outcome := workexecution.Failed
	if stop := loaded.view.Work.Task.Task.Stop; stop != nil {
		outcome = stop.Outcome
	} else if loaded.view.Work.Item.Item.ForwardRevoked {
		outcome = workexecution.Superseded
	}
	marker := storedPostgresReplicationBridgeSettlement{
		Forward:         ref,
		Actor:           actor,
		ExecutorRev:     loaded.view.ExecutorRevision,
		VerifyRevision:  loaded.stateRevision,
		ReceiptRevision: retired.ReplayRevision,
		ReceiptProof:    retired.Evidence,
		Outcome:         outcome,
		RecordedAt:      at,
	}
	raw, err := encode(postgresReplicationBridgeSettlementKind, marker)
	if err != nil {
		return zero, err
	}
	defer clear(raw)
	completion.At = at
	completion.Result = workexecution.Completion{
		Outcome:        outcome,
		Evidence:       evidence(raw, loaded.state.Cutover.Plan),
		EffectsSettled: true,
	}
	settled, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(settled.Mutations)
	protected := retired.ProtectedSourceTLSRetiredRevision > 0
	locks, err := repository.preparePostgresReplicationCleanupLockRelease(
		ctx,
		loaded,
		retired.Change.Conditions,
		protected,
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(locks.Mutations)
	release, err := repository.preparePostgresReplicationReviewedBridgeRelease(ctx, loaded)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(release.Mutations)
	key := postgresReplicationBridgeSettlementKey(ref.WorkID)
	result, err := workqueue.JoinChanges(settled, locks, retired.Change, release, workqueue.Change{
		Conditions: []keyvalue.Condition{{Key: key}, {Key: postgresReplicationEmptyPreparationKey(ref.WorkID)}},
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}},
	})
	if err != nil {
		return zero, err
	}
	if err := repository.validatePostgresReplicationCleanupBounds(ctx, result, protected); err != nil {
		return zero, err
	}
	result.Mutations = keyvalue.CloneMutations(result.Mutations)
	return PreparedPostgresReplicationBridgeSettlement{Change: result, Evidence: retired.Evidence, Grant: retired.Grant,
		Observation: retired.Observation, ReceiptRevision: retired.ReplayRevision,
		postgresReplicationStandbyAccessHandoff: retired.postgresReplicationStandbyAccessHandoff,
		ProtectedSourceTLSRetiredRevision:       retired.ProtectedSourceTLSRetiredRevision, ProtectedSourceTLSRetiredEvidence: retired.ProtectedSourceTLSRetiredEvidence}, nil
}

func (repository *Repository) replayPostgresReplicationBridgeSettlement(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	actor workexecution.Identity,
	observed *change.PostgresReplicationPrivateBridgeRetirementObservation,
	at time.Time,
) (PreparedPostgresReplicationBridgeSettlement, error) {
	var zero PreparedPostgresReplicationBridgeSettlement
	current := workqueue.ExecutorKey(actor)
	rows, err := repository.readExact(
		ctx,
		loaded.view.Work.ReadRevision,
		current,
		postgresReplicationWALRestoredKey(ref.WorkID),
		postgresReplicationBridgeRetiredKey(ref.WorkID),
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if loaded.view.CurrentExecutor {
		return zero, invalidPostgresReplicationBridgeRetirement()
	}
	if _, err := openPostgresCleanupExecutor(rows[0], current, loaded.view.ExecutorRevision, actor); err != nil {
		return zero, err
	}
	var result PreparedPostgresReplicationBridgeSettlement
	var savedActor workexecution.Identity
	if rows[1] == nil {
		result, savedActor, err = repository.readPostgresReplicationBridgeSettlement(ctx, ref, loaded)
	} else {
		settled, readErr := repository.readInterruptedPostgresReplicationWALRestored(ctx, ref, loaded)
		if readErr != nil {
			return zero, readErr
		}
		if rows[2] == nil || settled.Scope.BridgeRetiredRevision != rows[2].ModRevision {
			return zero, invalidPostgresReplicationBridgeRetirement()
		}
		historical := loaded
		historical.view.ExecutorRevision = settled.Scope.executorRevision
		var receipt storedPostgresReplicationBridgeRetired
		result, _, receipt, err = repository.readPostgresReplicationBridgeRetiredForWAL(
			ctx, ref, historical, settled.Restored.Actor, rows[2], *loaded.view.Attempt.Attempt.FinishedAt,
		)
		if err != nil {
			return zero, err
		}
		if result.Evidence != settled.Scope.BridgeRetiredEvidence {
			return zero, invalidPostgresReplicationBridgeRetirement()
		}
		savedActor = receipt.Actor
		result.Change.Conditions, err = settled.Scope.joinReplicationCleanupConditions(result.Change.Conditions, settled.Change.Conditions)
	}
	if err != nil {
		return zero, err
	}
	if !validBridgeRetirementActor(ref.Executor, actor, savedActor) ||
		at.Before(*loaded.view.Attempt.Attempt.FinishedAt) ||
		observed != nil && *observed != result.Observation {
		return zero, invalidPostgresReplicationBridgeRetirement()
	}
	result.Change.Conditions = append(
		result.Change.Conditions,
		keyvalue.Condition{Key: current, ModRevision: loaded.view.ExecutorRevision},
	)
	return result, nil
}

func (repository *Repository) readPostgresReplicationBridgeSettlement(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
) (
	PreparedPostgresReplicationBridgeSettlement, workexecution.Identity, error,
) {
	var zero PreparedPostgresReplicationBridgeSettlement
	var noActor workexecution.Identity
	attempt, revision := loaded.view.Attempt.Attempt, loaded.view.Work.ReadRevision
	if !isPostgresReplicationEmptyPreparationBoundary(loaded) || attempt.FinishedAt == nil || attempt.Result == nil ||
		!validRollbackZeroEffectOutcome(attempt.Outcome) || loaded.view.Work.Item.Item.Phase != workexecution.Settled ||
		loaded.view.Work.Item.Item.ActiveAttemptID != "" || loaded.view.Work.Item.Item.Cleanup != workexecution.CleanupNone ||
		loaded.view.Work.Item.Item.Outcome != attempt.Outcome || loaded.view.Work.Item.Item.Result == nil ||
		*loaded.view.Work.Item.Item.Result != *attempt.Result || loaded.view.Attempt.Revision != loaded.view.Work.Item.Revision {
		return zero, noActor, invalidPostgresReplicationBridgeRetirement()
	}
	key, grantKey, receiptKey := postgresReplicationBridgeSettlementKey(ref.WorkID),
		postgresReplicationBridgeRetirementKey(ref.WorkID), postgresReplicationBridgeRetiredKey(ref.WorkID)
	emptyKey := postgresReplicationEmptyPreparationKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key, grantKey, receiptKey, emptyKey)
	if err != nil {
		return zero, noActor, err
	}
	defer keyvalue.ClearValues(rows)
	marker, err := decode[storedPostgresReplicationBridgeSettlement](
		postgresReplicationBridgeSettlementKind,
		rows[0],
		key,
		revision,
	)
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != loaded.view.Attempt.Revision || rows[3] != nil ||
		marker.Forward != ref || marker.Outcome != attempt.Outcome || marker.VerifyRevision != loaded.stateRevision ||
		marker.ExecutorRev <= marker.VerifyRevision || marker.ExecutorRev >= rows[0].ModRevision ||
		!recordcodec.IsCanonicalUTC(marker.RecordedAt) || !marker.RecordedAt.Equal(*attempt.FinishedAt) ||
		!validBridgeRetirementActor(ref.Executor, marker.Actor, marker.Actor) ||
		*attempt.Result != evidence(rows[0].Value, loaded.state.Cutover.Plan) {
		return zero, noActor, invalidPostgresReplicationBridgeRetirement()
	}
	scope, err := repository.readPostgresReplicationBridgeRetirementHistory(
		ctx,
		ref,
		loaded,
		marker.Actor,
		marker.ExecutorRev,
		marker.RecordedAt,
		postgresReplicationProtectedRecoveryBridge,
	)
	if err != nil {
		return zero, noActor, err
	}
	grant, grantActor, err := openStoredPostgresReplicationBridgeRetirement(
		ref,
		revision,
		marker.Actor,
		scope,
		rows[1],
		marker.RecordedAt,
	)
	if err != nil {
		return zero, noActor, err
	}
	receipt, err := openStoredPostgresReplicationBridgeRetired(
		ref,
		revision,
		marker.Actor,
		grant,
		rows[2],
		marker.RecordedAt,
	)
	if err != nil || !validBridgeRetirementActor(ref.Executor, receipt.Actor, grantActor) {
		return zero, noActor, invalidPostgresReplicationBridgeRetirement()
	}
	receiptRevision := marker.ReceiptRevision
	if receiptRevision == 0 {
		receiptRevision = rows[0].ModRevision
		if receipt.Actor != marker.Actor || !receipt.RecordedAt.Equal(marker.RecordedAt) {
			return zero, noActor, invalidPostgresReplicationBridgeRetirement()
		}
	} else if receiptRevision >= rows[0].ModRevision {
		return zero, noActor, invalidPostgresReplicationBridgeRetirement()
	}
	if rows[2].ModRevision != receiptRevision || marker.ReceiptProof != evidence(rows[2].Value, grant.Preflight.Scope) {
		return zero, noActor, invalidPostgresReplicationBridgeRetirement()
	}
	native := []keyvalue.Condition{
		{Key: key, ModRevision: rows[0].ModRevision}, {Key: grantKey, ModRevision: rows[1].ModRevision},
		{
			Key:         receiptKey,
			ModRevision: receiptRevision,
		}, {Key: emptyKey}, {Key: GrantKey(ref.WorkID, 1), ModRevision: marker.VerifyRevision},
	}
	conditions, err := scope.joinReplicationCleanupConditions(loaded.guards(ref), scope.Conditions, native)
	if err != nil {
		return zero, noActor, err
	}
	conditions, err = repository.requirePostgresReplicationProtectedSetupAbsenceWithin(
		ctx,
		revision,
		scope.replicationCleanupGuardLimit(),
		conditions,
		postgresReplicationWALPolicyKeys(ref.WorkID)...)
	if err != nil {
		return zero, noActor, err
	}
	return PreparedPostgresReplicationBridgeSettlement{
		Change: workqueue.Change{
			Conditions: conditions,
		}, Evidence: marker.ReceiptProof, Grant: grant, Observation: receipt.Observation,
		ReceiptRevision: receiptRevision, ReplayRevision: rows[0].ModRevision,
		ProtectedSourceTLSRetiredRevision:       scope.ProtectedSourceTLSRetiredRevision,
		ProtectedSourceTLSRetiredEvidence:       scope.ProtectedSourceTLSRetiredEvidence,
		postgresReplicationStandbyAccessHandoff: scope.postgresReplicationStandbyAccessHandoff,
	}, marker.Actor, nil
}

func (repository *Repository) prepareInterruptedPostgresReplicationPreparationFinish(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
) (
	workqueue.Change, error,
) {
	key := postgresReplicationBridgeSettlementKey(ref.WorkID)
	walKey := postgresReplicationWALRestoredKey(ref.WorkID)
	rows, err := repository.readExact(ctx, loaded.view.Work.ReadRevision, key, walKey)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[1] != nil {
		settled, err := repository.readInterruptedPostgresReplicationWALRestored(ctx, ref, loaded)
		return settled.Change, err
	}
	if rows[0] != nil {
		settled, _, err := repository.readPostgresReplicationBridgeSettlement(ctx, ref, loaded)
		return settled.Change, err
	}
	settled, err := repository.prepareInterruptedPostgresReplicationEmptyPreparationFinish(ctx, ref, loaded)
	if err != nil {
		return workqueue.Change{}, err
	}
	settled.Conditions = append(settled.Conditions, keyvalue.Condition{Key: key})
	return settled, nil
}
