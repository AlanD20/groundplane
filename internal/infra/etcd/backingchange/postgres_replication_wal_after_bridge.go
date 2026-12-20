package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (repository *Repository) readInterruptedPostgresReplicationWALHistory(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	actor workexecution.Identity,
	guards []keyvalue.Condition,
	at time.Time,
) (PostgresReplicationBridgeRetirement, postgresReplicationWALPolicyHistory, error) {
	var zero PostgresReplicationBridgeRetirement
	var noHistory postgresReplicationWALPolicyHistory
	revision := loaded.view.Work.ReadRevision
	receiptKey := postgresReplicationBridgeRetiredKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, receiptKey)
	if err != nil {
		return zero, noHistory, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] == nil {
		return repository.readHistoricalPostgresReplicationWAL(ctx, ref, loaded, guards,
			postgresReplicationWALBeforeBridgeExclusions(ref.WorkID), at, postgresReplicationStandbyAccessHandoff{})
	}
	bridge, createRevision, receipt, err := repository.readPostgresReplicationBridgeRetiredForWAL(
		ctx, ref, loaded, actor, rows[0], at)
	if err != nil {
		return zero, noHistory, err
	}
	guards, err = bridge.joinReplicationCleanupConditions(guards, bridge.Change.Conditions)
	if err != nil {
		return zero, noHistory, err
	}
	review, history, err := repository.readHistoricalPostgresReplicationWAL(
		ctx,
		ref,
		loaded,
		guards,
		[]string{
			postgresReplicationBridgeSettlementKey(ref.WorkID),
			postgresReplicationEmptyPreparationKey(ref.WorkID),
		},
		at, bridge.postgresReplicationStandbyAccessHandoff,
	)
	if err != nil {
		return zero, noHistory, err
	}
	if history.InstalledRevision == 0 || history.InstalledRevision >= createRevision {
		return zero, noHistory, invalidPostgresReplicationWALRecovery()
	}
	history.BridgeRetiredRevision = bridge.ReceiptRevision
	history.BridgeRetiredEvidence = bridge.Evidence
	history.BridgeRetiredAt = receipt.Observation.ObservedAt
	review.postgresReplicationStandbyAccessHandoff = bridge.postgresReplicationStandbyAccessHandoff
	review.ProtectedSourceTLSRetiredRevision = bridge.ProtectedSourceTLSRetiredRevision
	review.ProtectedSourceTLSRetiredEvidence = bridge.ProtectedSourceTLSRetiredEvidence
	return review, history, nil
}

// readPostgresReplicationBridgeRetiredForWAL reopens the existing retirement
// chain, including exact Slot and stage dispositions if reached originally.
// The receipt has no meaning without that chain and the protected-effect CAS.
func (repository *Repository) readPostgresReplicationBridgeRetiredForWAL(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	actor workexecution.Identity,
	row *keyvalue.KeyValue,
	at time.Time,
) (PreparedPostgresReplicationBridgeSettlement, int64, storedPostgresReplicationBridgeRetired, error) {
	var zero PreparedPostgresReplicationBridgeSettlement
	var noReceipt storedPostgresReplicationBridgeRetired
	scope, err := repository.readPostgresReplicationBridgeRetirementHistory(
		ctx,
		ref,
		loaded,
		actor,
		loaded.view.ExecutorRevision,
		at,
		postgresReplicationProtectedRecoveryWAL,
	)
	if err != nil {
		return zero, 0, noReceipt, err
	}
	revision, grantKey := loaded.view.Work.ReadRevision, postgresReplicationBridgeRetirementKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, grantKey)
	if err != nil {
		return zero, 0, noReceipt, err
	}
	defer keyvalue.ClearValues(rows)
	grant, grantActor, err := openStoredPostgresReplicationBridgeRetirement(ref, revision, actor, scope, rows[0], at)
	if err != nil {
		return zero, 0, noReceipt, err
	}
	receipt, err := openStoredPostgresReplicationBridgeRetired(ref, revision, actor, grant, row, at)
	if err != nil || !validBridgeRetirementActor(ref.Executor, receipt.Actor, grantActor) {
		return zero, 0, noReceipt, invalidPostgresReplicationBridgeRetirement()
	}
	guards, err := scope.joinReplicationCleanupConditions(scope.Conditions, []keyvalue.Condition{
		{
			Key:         grantKey,
			ModRevision: grant.Revision,
		}, {Key: postgresReplicationBridgeRetiredKey(ref.WorkID), ModRevision: row.ModRevision},
	})
	if err != nil {
		return zero, 0, noReceipt, err
	}
	zero.Change.Conditions, zero.Grant, zero.Observation = guards, grant, receipt.Observation
	zero.ReceiptRevision, zero.ReplayRevision = row.ModRevision, row.ModRevision
	zero.Evidence = evidence(row.Value, grant.Preflight.Scope)
	zero.postgresReplicationStandbyAccessHandoff = scope.postgresReplicationStandbyAccessHandoff
	zero.ProtectedSourceTLSRetiredRevision = scope.ProtectedSourceTLSRetiredRevision
	zero.ProtectedSourceTLSRetiredEvidence = scope.ProtectedSourceTLSRetiredEvidence
	return zero, scope.Create.Revision, receipt, nil
}
