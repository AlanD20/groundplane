package backingchange

import (
	"context"
	"encoding/json"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

const postgresReplicationBridgeRecoveredCreatedKind = "postgres-replication-bridge-recovered-created"

type storedPostgresReplicationBridgeRecoveredCreated struct {
	postgresReplicationBridgeBoundRecord
	Actor            workexecution.Identity                         `json:"actor"`
	ExecutorRevision int64                                          `json:"executor_revision"`
	Report           change.PostgresReplicationCreatedPrivateBridge `json:"report"`
}

// ReadInterruptedPostgresReplicationBridgeCreate selects only an admitted
// Create with no later effect authority. The saved Create is readback-only.
// The ordinary Created receipt belongs to the direct retirement route.
func (repository *Repository) ReadInterruptedPostgresReplicationBridgeCreate(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
) (PostgresReplicationBridgeRetirement, error) {
	var zero PostgresReplicationBridgeRetirement
	scope, err := repository.readInterruptedPostgresReplicationBridgeCreate(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if scope.CreatedRevision != 0 {
		if scope.createdActor == (workexecution.Identity{}) {
			return zero, invalidPostgresReplicationBridgeRecovery()
		}
		return scope, nil
	}
	if scope.executorRevision <= scope.Create.Revision {
		return zero, invalidPostgresReplicationBridgeRecovery()
	}
	scope.Conditions, err = repository.requirePostgresReplicationProtectedSetupAbsence(ctx, revision, scope.Conditions,
		postgresReplicationBridgeRetirementKey(ref.WorkID), postgresReplicationBridgeRetiredKey(ref.WorkID),
		postgresReplicationBridgeSettlementKey(ref.WorkID), postgresReplicationEmptyPreparationKey(ref.WorkID))
	if err != nil {
		return zero, err
	}
	return scope, nil
}

// PrepareInterruptedPostgresReplicationBridgeCreated accepts the replacement
// Agent's physical readback of its retained Docker ID. The original creation
// timestamp must still be inside the original one-use grant.
func (repository *Repository) PrepareInterruptedPostgresReplicationBridgeCreated(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	observed *change.PostgresReplicationCreatedPrivateBridge,
	at time.Time,
) (PreparedPostgresReplicationPrivateBridgeReceipt[change.PostgresReplicationCreatedPrivateBridge], error) {
	var zero PreparedPostgresReplicationPrivateBridgeReceipt[change.PostgresReplicationCreatedPrivateBridge]
	scope, err := repository.ReadInterruptedPostgresReplicationBridgeCreate(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	result := PreparedPostgresReplicationPrivateBridgeReceipt[change.PostgresReplicationCreatedPrivateBridge]{}
	result.Change.Conditions = scope.Conditions
	if scope.CreatedRevision > 0 {
		if observed != nil && *observed != scope.Created {
			return zero, invalidPostgresReplicationBridgeRecovery()
		}
		result.Receipt, result.RecordedAt = scope.Created, scope.createdRecordedAt
		result.Evidence, result.ReplayRevision = scope.createdEvidence, scope.CreatedRevision
		return result, nil
	}
	if observed == nil || !validRecoveredPostgresReplicationBridgeCreated(*observed, scope.Create, at) {
		return zero, invalidPostgresReplicationBridgeRecovery()
	}
	bound := postgresReplicationBridgeBoundRecord{Attempt: ref, VerifyCandidateRevision: scope.VerifyCandidateRevision,
		ReviewRevision: scope.reviewRevision, RecordedAt: at}
	raw, err := encode(postgresReplicationBridgeRecoveredCreatedKind, storedPostgresReplicationBridgeRecoveredCreated{
		postgresReplicationBridgeBoundRecord: bound, Actor: actor, ExecutorRevision: scope.executorRevision, Report: *observed,
	})
	if err != nil {
		return zero, err
	}
	result.Receipt, result.RecordedAt = *observed, at
	result.Evidence = evidence(raw, scope.Create.Preflight.Scope)
	result.Change.Mutations = []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationBridgeKeys(ref.WorkID)[1], Value: raw,
	}}
	return result, nil
}

func (progress *postgresReplicationBridgeProgress) openInterruptedBridgeCreated(
	row *keyvalue.KeyValue,
	revision int64,
	at time.Time,
) (
	workexecution.Identity, error,
) {
	var noActor workexecution.Identity
	if row == nil {
		return noActor, nil
	}
	var envelope struct {
		Kind string `json:"kind"`
	}
	if len(row.Value) > maxRecord || json.Unmarshal(row.Value, &envelope) != nil {
		return noActor, invalidPostgresReplicationBridgeRecovery()
	}
	if envelope.Kind == postgresReplicationBridgeCreatedKind {
		return noActor, progress.openCreated(row, revision, at)
	}
	saved, err := decode[storedPostgresReplicationBridgeRecoveredCreated](
		postgresReplicationBridgeRecoveredCreatedKind,
		row,
		progress.Keys[1],
		revision,
	)
	scope := progress.Scope
	if err != nil || saved.postgresReplicationBridgeBoundRecord != scope.record(saved.RecordedAt) ||
		saved.RecordedAt.After(at) || saved.RecordedAt.Before(scope.VerifiedAt) ||
		saved.ExecutorRevision <= progress.Create.Revision || saved.ExecutorRevision >= row.ModRevision ||
		!validBridgeRetirementActor(scope.Attempt.Executor, saved.Actor, saved.Actor) ||
		!validRecoveredPostgresReplicationBridgeCreated(saved.Report, progress.Create, saved.RecordedAt) {
		return noActor, invalidPostgresReplicationBridgeRecovery()
	}
	progress.Created, progress.CreatedRevision, progress.CreatedRecordedAt = saved.Report, row.ModRevision, saved.RecordedAt
	progress.CreatedEvidence = evidence(row.Value, scope.Ref)
	return saved.Actor, nil
}

func validRecoveredPostgresReplicationBridgeCreated(observed change.PostgresReplicationCreatedPrivateBridge,
	grant change.PostgresReplicationPrivateBridgeGrant, at time.Time,
) bool {
	return grant.Replay && observed.Validate(grant) == nil &&
		backupruntime.ValidBackupRuntimeInstant(observed.CreatedAt) &&
		freshPostgresReplicationStandbyObservation(observed.ObservedAt, grant.AdmittedAt, at)
}

func invalidPostgresReplicationBridgeRecovery() error {
	return conflict(
		"PostgreSQL private bridge recovery requires its exact consumed Create and fresh replacement readback",
	)
}
