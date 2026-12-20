package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationEmptyPreparationKind = "postgres-replication-empty-preparation"

type postgresReplicationEmptyPreparation struct {
	Attempt       AttemptRef             `json:"attempt"`
	Replacement   workexecution.Identity `json:"replacement"`
	ExecutorRev   int64                  `json:"executor_revision"`
	GrantRevision int64                  `json:"verify_candidate_revision"`
	Plan          workexecution.Input    `json:"plan"`
	Outcome       workexecution.Outcome  `json:"outcome"`
	RecordedAt    time.Time              `json:"recorded_at"`
}

func postgresReplicationEmptyPreparationKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-empty-preparation"
}

// PrepareInterruptedPostgresReplicationEmptyPreparation accounts for the
// parent VerifyCandidate grant when no private resource could have been
// created. The caller must commit with the replacement's authenticated
// session fences. Pending or committed child authority keeps all claims.
func (repository *Repository) PrepareInterruptedPostgresReplicationEmptyPreparation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
) (workqueue.Change, bool, error) {
	var zero workqueue.Change
	status, err := repository.ReadPostgresReplicationInterruption(ctx, ref, revision, replacement, at)
	if err != nil {
		return zero, false, err
	}
	if status.Phase != PostgresReplicationInterruptedVerifyCandidate || status.GrantRevision <= 0 ||
		status.GrantRevision != status.CheckpointRevision {
		return zero, false, nil
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, false, err
	}
	if !isPostgresReplicationEmptyPreparationBoundary(loaded) || loaded.view.ExecutorRevision <= status.GrantRevision {
		return zero, false, invalidPostgresReplicationEmptyPreparation()
	}
	absence, empty, err := repository.readPostgresReplicationEmptyPreparation(ctx, ref.WorkID, revision)
	if err != nil || !empty {
		return zero, false, err
	}
	completion, err := repository.work.ReadInterruptedBackingPreparationAt(ctx, loaded.view)
	if err != nil {
		return zero, false, err
	}
	outcome := workexecution.Failed
	if stop := loaded.view.Work.Task.Task.Stop; stop != nil {
		outcome = stop.Outcome
	} else if loaded.view.Work.Item.Item.ForwardRevoked {
		outcome = workexecution.Superseded
	}
	proof, err := encode(postgresReplicationEmptyPreparationKind, postgresReplicationEmptyPreparation{
		Attempt: ref, Replacement: replacement, ExecutorRev: loaded.view.ExecutorRevision, GrantRevision: status.GrantRevision,
		Plan: loaded.state.Cutover.Plan, Outcome: outcome, RecordedAt: at,
	})
	if err != nil {
		return zero, false, err
	}
	defer clear(proof)
	completion.At = at
	completion.Result = workexecution.Completion{
		Outcome:        outcome,
		Evidence:       evidence(proof, loaded.state.Cutover.Plan),
		EffectsSettled: true,
	}
	settled, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		return zero, false, err
	}
	defer keyvalue.ClearMutationValues(settled.Mutations)
	guards, err := JoinPostgresCredentialReadConditions(status.Conditions, absence)
	if err != nil {
		return zero, false, err
	}
	locks, err := repository.prepareOwnedLockRelease(ctx, loaded, guards)
	if err != nil {
		return zero, false, err
	}
	defer keyvalue.ClearMutationValues(locks.Mutations)
	release, err := repository.preparePostgresReplicationReviewedBridgeRelease(ctx, loaded)
	if err != nil {
		return zero, false, err
	}
	defer keyvalue.ClearMutationValues(release.Mutations)
	key := postgresReplicationEmptyPreparationKey(ref.WorkID)
	result, err := workqueue.JoinChanges(
		settled,
		locks,
		release,
		workqueue.Change{Conditions: []keyvalue.Condition{{Key: key}},
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: proof}}},
	)
	if err != nil {
		return zero, false, err
	}
	if err := backupruntime.ValidateBackupRuntimeTransactionBounds(result.Conditions, result.Mutations); err != nil {
		return zero, false, err
	}
	result.Mutations = keyvalue.CloneMutations(result.Mutations)
	return result, true, nil
}

func isPostgresReplicationEmptyPreparationBoundary(loaded snapshot) bool {
	cutover, checkpoint := loaded.state.Cutover, loaded.view.Checkpoint
	return loaded.state.Plan.Operation == change.ChangeRuntime && len(cutover.Receipts) == 0 &&
		cutover.Pending != nil && cutover.Pending.Step == change.VerifyCandidate && cutover.Pending.Sequence == 1 &&
		checkpoint.Record != nil && checkpoint.Record.Sequence == 1 && checkpoint.Revision == loaded.stateRevision
}

func postgresReplicationPreparationAfterBridgeKeys(workID string) []string {
	keys := []string{postgresReplicationSlotActionKey(workID), postgresReplicationSlotReceiptKey(workID)}
	keys = append(keys, postgresReplicationSlotCleanupKeys(workID)...)
	return append(keys, postgresReplicationPreparationAfterSlotKeys(workID)...)
}

func postgresReplicationSlotCleanupKeys(workID string) []string {
	return []string{
		postgresReplicationSlotRecoveryObservationKey(workID),
		postgresReplicationSeedHelperRetirementKey(workID), postgresReplicationSeedHelperRetiredKey(workID),
		postgresReplicationSlotRetirementKey(workID), postgresReplicationSlotRetiredKey(workID),
		postgresReplicationSeedStageRetirementKey(workID), postgresReplicationSeedStageRetiredKey(workID),
		postgresReplicationAdmittedSeedStageKey(workID), postgresReplicationAdmittedSeedStageRetiredKey(workID),
	}
}

func postgresReplicationPreparationAfterSlotKeys(workID string) []string {
	keys := []string{postgresReplicationSeedLaunchKey(workID), postgresReplicationSeedReceiptKey(workID)}
	keys = append(keys, postgresReplicationAdmittedSeedCustodyKeys(workID)...)
	return append(keys, postgresReplicationPreparationAfterSeedKeys(workID)...)
}

func postgresReplicationPreparationAfterSeedKeys(workID string) []string {
	return append(
		[]string{postgresReplicationProtectedMaterialsKey(workID), postgresReplicationProtectedSourceInstallKey(workID),
			postgresReplicationProtectedSourceReceiptKey(
				workID,
			)},
		postgresReplicationPreparationAfterProtectedSourceKeys(workID)...)
}

func postgresReplicationPreparationAfterProtectedSourceKeys(workID string) []string {
	return []string{
		postgresReplicationStandbyCreateKey(workID), postgresReplicationStandbyCreatedKey(workID),
		postgresReplicationStandbyLaunchKey(
			workID,
		), postgresReplicationStandbyObservationKey(workID), postgresReplicationVerifiedStandbyKey(workID),
		ReceiptKey(workID, 1), GrantKey(workID, 2), postgresReplicationPublicationKey(workID),
	}
}

func (repository *Repository) readPostgresReplicationEmptyPreparation(
	ctx context.Context,
	workID string,
	revision int64,
) (
	[]keyvalue.Condition, bool, error,
) {
	bridge := postgresReplicationBridgeKeys(workID)
	keys := append(bridge[:], postgresReplicationPreparationAfterBridgeKeys(workID)...)
	keys = append(keys, postgresReplicationWALPolicyKeys(workID)...)
	keys = append(
		keys,
		postgresReplicationBridgeAttachObservationKey(workID),
		postgresReplicationBridgeDetachKey(workID),
		postgresReplicationBridgeDetachedKey(
			workID,
		),
		postgresReplicationBridgeRetirementKey(workID),
		postgresReplicationBridgeRetiredKey(workID),
	)
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return nil, false, err
	}
	defer keyvalue.ClearValues(rows)
	guards := make([]keyvalue.Condition, len(keys))
	for index, row := range rows {
		if row != nil {
			return nil, false, nil
		}
		guards[index].Key = keys[index]
	}
	return guards, true, nil
}

func (repository *Repository) prepareInterruptedPostgresReplicationEmptyPreparationFinish(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
) (
	workqueue.Change, error,
) {
	var zero workqueue.Change
	attempt, revision := loaded.view.Attempt.Attempt, loaded.view.Work.ReadRevision
	if !isPostgresReplicationEmptyPreparationBoundary(loaded) || !validRollbackZeroEffectOutcome(attempt.Outcome) ||
		attempt.FinishedAt == nil || attempt.Result == nil {
		return zero, invalidPostgresReplicationEmptyPreparation()
	}
	key := postgresReplicationEmptyPreparationKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	marker, err := decode[postgresReplicationEmptyPreparation](
		postgresReplicationEmptyPreparationKind,
		rows[0],
		key,
		revision,
	)
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != loaded.view.Attempt.Revision ||
		marker.Attempt != ref || marker.Plan != loaded.state.Cutover.Plan || marker.Outcome != attempt.Outcome ||
		!recordcodec.IsCanonicalUTC(marker.RecordedAt) || !marker.RecordedAt.Equal(*attempt.FinishedAt) ||
		marker.GrantRevision != loaded.stateRevision || marker.ExecutorRev <= marker.GrantRevision || marker.ExecutorRev >= rows[0].ModRevision ||
		marker.Replacement.Validate() != nil || marker.Replacement.Executor != workexecution.Agent ||
		marker.Replacement.HostID != ref.Executor.HostID || marker.Replacement.Generation <= ref.Executor.Generation ||
		*attempt.Result != evidence(rows[0].Value, marker.Plan) {
		return zero, invalidPostgresReplicationEmptyPreparation()
	}
	absence, empty, err := repository.readPostgresReplicationEmptyPreparation(ctx, ref.WorkID, revision)
	if err != nil {
		return zero, err
	}
	if !empty {
		return zero, invalidPostgresReplicationEmptyPreparation()
	}
	guards := append(loaded.guards(ref), keyvalue.Condition{Key: key, ModRevision: rows[0].ModRevision},
		keyvalue.Condition{Key: GrantKey(ref.WorkID, 1), ModRevision: marker.GrantRevision})
	return workqueue.Change{Conditions: append(guards, absence...)}, nil
}

func invalidPostgresReplicationEmptyPreparation() error {
	return conflict("interrupted PostgreSQL replication preparation does not prove that no host effect was authorized")
}
