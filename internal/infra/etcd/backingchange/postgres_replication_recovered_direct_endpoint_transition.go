package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type recoveredDirectEndpointCommitScope struct {
	loaded        snapshot
	active        PreparedPostgresReplicationEnableCandidate
	pending       change.Cutover
	grantRevision int64
	guards        []keyvalue.Condition
}

func (repository *Repository) readRecoveredDirectEndpointCommitScope(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
	activationRevision int64,
	observation executionplan.PostgresReplicationDirectEndpointObservation,
	justAdmitted int64,
) (recoveredDirectEndpointCommitScope, error) {
	var zero recoveredDirectEndpointCommitScope
	interrupted, err := repository.ReadPostgresReplicationInterruption(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if interrupted.Phase != PostgresReplicationInterruptedSwitchEndpoint || interrupted.Plan.Mode != change.Direct ||
		at.Before(interrupted.Forward.Deadline) {
		return zero, invalidPostgresReplicationDirectEndpoint()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	delivery, err := repository.ReadInterruptedPostgresReplicationDirectEndpoint(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	active := delivery.Activation
	checkpoint := loaded.view.Checkpoint
	if active.ReplayRevision != activationRevision || checkpoint.Record == nil ||
		loaded.view.Work.Item.Item.Phase != workexecution.Running || len(loaded.state.Cutover.Receipts) != 4 ||
		(justAdmitted == 0 && observation.Serving.ObservedAt.Before(checkpoint.Record.RecordedAt)) ||
		(justAdmitted > 0 && (interrupted.GrantRevision != justAdmitted || justAdmitted != revision ||
			!checkpoint.Record.RecordedAt.Equal(at) || observation.Serving.ObservedAt.Before(active.EnableRecordedAt))) ||
		!validRecoveredPostgresReplicationDirectEndpointObservation(observation, active, loaded, at, at) {
		return zero, invalidPostgresReplicationDirectEndpoint()
	}
	pending := loaded.state.Cutover
	if interrupted.GrantRevision == 0 {
		if checkpoint.Record.Sequence != 8 || checkpoint.Revision != activationRevision || pending.Pending != nil {
			return zero, invalidPostgresReplicationDirectEndpoint()
		}
		pending, err = pending.Begin(loaded.state.Plan)
		if err != nil {
			return zero, err
		}
	} else if checkpoint.Record.Sequence != 9 || checkpoint.Revision != interrupted.GrantRevision ||
		interrupted.GrantRevision <= activationRevision {
		return zero, invalidPostgresReplicationDirectEndpoint()
	}
	if interrupted.GrantRevision > 0 {
		rows, err := repository.readExact(ctx, revision, GrantKey(ref.WorkID, 5))
		if err != nil {
			return zero, err
		}
		defer keyvalue.ClearValues(rows)
		if rows[0] == nil || rows[0].Version != 1 || rows[0].ModRevision != interrupted.GrantRevision {
			return zero, invalidPostgresReplicationDirectEndpoint()
		}
	}
	if pending.Pending == nil || !matchesPostgresReplicationDirectEndpointEffect(*pending.Pending, active) {
		return zero, invalidPostgresReplicationDirectEndpoint()
	}
	guards, err := repository.readRecoveredDirectEndpointCommitGuards(ctx, ref, loaded, interrupted, delivery.guards)
	if err != nil {
		return zero, err
	}
	return recoveredDirectEndpointCommitScope{loaded: loaded, active: active,
		pending: pending, grantRevision: interrupted.GrantRevision, guards: guards}, nil
}

func (repository *Repository) readRecoveredDirectEndpointCommitGuards(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	interrupted PostgresReplicationInterruption,
	delivery []keyvalue.Condition,
) ([]keyvalue.Condition, error) {
	locks, publication, err := repository.readLocks(ctx, loaded)
	if err != nil {
		return nil, err
	}
	reservations, err := repository.readReservations(ctx, loaded, publication)
	if err != nil {
		return nil, err
	}
	bridge, err := repository.preparePostgresReplicationReviewedBridgeRelease(ctx, loaded)
	if err != nil {
		return nil, err
	}
	keyvalue.ClearMutationValues(bridge.Mutations)
	guards, err := joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		interrupted.Conditions, delivery, locks, reservations, bridge.Conditions)
	if err != nil {
		return nil, err
	}
	return repository.requirePostgresReplicationProtectedSetupAbsenceWithin(ctx, loaded.view.Work.ReadRevision,
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, guards, recoveredDirectEndpointLaterKeys(ref.WorkID)...)
}

func recoveredDirectEndpointLaterKeys(workID string) []string {
	return append(
		[]string{
			postgresReplicationDirectEndpointKey(workID),
			ReceiptKey(workID, 5),
			GrantKey(workID, 6),
			ReceiptKey(workID, 6),
			postgresReplicationVerifiedServingKey(workID),
			postgresReplicationOriginalRetirementKey(workID),
			postgresReplicationOriginalRetiredKey(workID),
			postgresReplicationReplacementRestartKey(workID),
			postgresReplicationReplacementRestartedKey(workID),
			postgresReplicationPublicationKey(workID),
		},
		managedPostgresEndpointEffectKeys(workID)...)
}

func (repository *Repository) commitRecoveredDirectEndpointGrant(ctx context.Context, ref AttemptRef,
	scope recoveredDirectEndpointCommitScope, session []keyvalue.Condition, at time.Time,
) (int64, error) {
	loaded := scope.loaded
	if scope.grantRevision != 0 || loaded.view.Work.Task.Task.Stop != nil || loaded.view.Work.Item.Item.ForwardRevoked {
		return 0, invalidPostgresReplicationDirectEndpoint()
	}
	guards, err := repository.requirePostgresReplicationProtectedSetupAbsenceWithin(
		ctx,
		loaded.view.Work.ReadRevision,
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		scope.guards,
		workqueue.HostForwardFenceKey(ref.Executor.HostID),
	)
	if err != nil {
		return 0, err
	}
	grant := storedGrant{Attempt: ref, Effect: *scope.pending.Pending}
	raw, err := encode(grantKind, grant)
	if err != nil {
		return 0, err
	}
	defer clear(raw)
	loaded.state.Cutover = scope.pending
	transaction, err := loaded.prepareTransition(grant.Effect, GrantKey(ref.WorkID, 5), raw, 9, at, loaded.guards(ref))
	if err != nil {
		return 0, err
	}
	return repository.commitRecoveredPostgresEndpointTransition(
		ctx,
		transaction,
		guards,
		session,
		scope.loaded.stateRevision,
	)
}

func (repository *Repository) commitRecoveredDirectEndpointReceipt(ctx context.Context, ref AttemptRef,
	scope recoveredDirectEndpointCommitScope, actor workexecution.Identity, session []keyvalue.Condition,
	observation executionplan.PostgresReplicationDirectEndpointObservation, scopeSHA256 string, at time.Time,
) (int64, change.Receipt, error) {
	var zero change.Receipt
	loaded, effect := scope.loaded, *scope.pending.Pending
	proof, err := observation.Reference(effect)
	if err != nil {
		return 0, zero, err
	}
	receipt := change.Receipt{Effect: effect, Observed: effect.Target, Proof: proof}
	next, err := scope.pending.Acknowledge(loaded.state.Plan, receipt)
	if err != nil {
		return 0, zero, err
	}
	native, err := encode(
		receiptKind,
		storedReceipt{Attempt: ref, Report: Report{Receipt: receipt, GrantRevision: scope.grantRevision}},
	)
	if err != nil {
		return 0, zero, err
	}
	defer clear(native)
	index, err := encode(postgresReplicationDirectEndpointKind, storedPostgresReplicationDirectEndpoint{
		Attempt: ref, GrantRevision: scope.grantRevision, Observation: observation, RecordedAt: at,
		Recovery: &storedPostgresReplicationRecoveredDirectEndpoint{
			Actor:              actor,
			ExecutorRevision:   loaded.view.ExecutorRevision,
			ActivationRevision: scope.active.ReplayRevision,
			ActivationEvidence: scope.active.Receipt.Proof,
			ScopeSHA256:        scopeSHA256,
		},
	})
	if err != nil {
		return 0, zero, err
	}
	loaded.state.Cutover = next
	transaction, err := loaded.prepareTransition(effect, ReceiptKey(ref.WorkID, 5), native, 10, at, loaded.guards(ref))
	if err != nil {
		clear(index)
		return 0, zero, err
	}
	transaction.Mutations = append(transaction.Mutations, keyvalue.Mutation{Type: keyvalue.MutationPut,
		Key: postgresReplicationDirectEndpointKey(ref.WorkID), Value: index})
	revision, err := repository.commitRecoveredPostgresEndpointTransition(
		ctx,
		transaction,
		scope.guards,
		session,
		scope.grantRevision,
	)
	if err != nil {
		return 0, zero, err
	}
	return revision, receipt, nil
}

func (repository *Repository) commitRecoveredPostgresEndpointTransition(
	ctx context.Context,
	transaction workqueue.Change,
	guards, session []keyvalue.Condition,
	predecessor int64,
) (int64, error) {
	defer keyvalue.ClearMutationValues(transaction.Mutations)
	var err error
	transaction.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, transaction.Conditions, guards, session)
	if err != nil {
		return 0, err
	}
	committed, err := repository.commitPostgresServingPublication(ctx, transaction, nil)
	keyvalue.ClearValues(committed.FailureReads)
	if err != nil {
		return 0, err
	}
	if !committed.Succeeded || committed.Revision <= predecessor {
		return 0, invalidPostgresReplicationDirectEndpoint()
	}
	return committed.Revision, nil
}
