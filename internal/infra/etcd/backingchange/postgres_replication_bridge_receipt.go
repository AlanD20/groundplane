package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type PreparedPostgresReplicationPrivateBridgeReceipt[T comparable] struct {
	Change         workqueue.Change
	Receipt        T
	Evidence       workexecution.Input
	RecordedAt     time.Time
	ReplayRevision int64
}

// PreparePostgresReplicationPrivateBridgeCreated records the exact owned
// Docker bridge returned by the one authorized Create. A nil request looks up
// an existing receipt and cannot authorize a Docker effect.
func (repository *Repository) PreparePostgresReplicationPrivateBridgeCreated(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	request *change.PostgresReplicationCreatedPrivateBridge,
	at time.Time,
) (PreparedPostgresReplicationPrivateBridgeReceipt[change.PostgresReplicationCreatedPrivateBridge], error) {
	var zero PreparedPostgresReplicationPrivateBridgeReceipt[change.PostgresReplicationCreatedPrivateBridge]
	progress, err := repository.loadPostgresReplicationBridgeProgress(ctx, ref, revision, verifyCandidateRevision, at)
	if err != nil {
		return zero, err
	}
	if progress.Create.Revision == 0 {
		return zero, invalidPostgresReplicationBridge()
	}
	return preparePostgresReplicationBridgeReceipt(
		progress.Scope,
		progress.Keys[1],
		postgresReplicationBridgeCreatedKind,
		progress.Created,
		progress.CreatedRevision,
		progress.CreatedRecordedAt,
		progress.CreatedEvidence,
		request,
		at,
		func(report change.PostgresReplicationCreatedPrivateBridge) bool {
			return validPostgresReplicationCreatedBridgeReport(progress.Create, report, progress.Scope.Deadline, at)
		},
	)
}

// PreparePostgresReplicationPrivateBridgeAttached records the original's exact
// private endpoint, preserving the complete Create receipt as lineage. The
// receipt is independent of future TLS and standby creation effects.
func (repository *Repository) PreparePostgresReplicationPrivateBridgeAttached(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	request *change.PostgresReplicationAttachedPrivateBridge,
	at time.Time,
) (PreparedPostgresReplicationPrivateBridgeReceipt[change.PostgresReplicationAttachedPrivateBridge], error) {
	var zero PreparedPostgresReplicationPrivateBridgeReceipt[change.PostgresReplicationAttachedPrivateBridge]
	progress, err := repository.loadPostgresReplicationBridgeProgress(ctx, ref, revision, verifyCandidateRevision, at)
	if err != nil {
		return zero, err
	}
	if progress.Attach.Revision == 0 {
		return zero, invalidPostgresReplicationBridge()
	}
	return preparePostgresReplicationBridgeReceipt(
		progress.Scope,
		progress.Keys[3],
		postgresReplicationBridgeAttachedKind,
		progress.Attached,
		progress.AttachedRevision,
		progress.AttachedRecordedAt,
		progress.AttachedEvidence,
		request,
		at,
		func(report change.PostgresReplicationAttachedPrivateBridge) bool {
			return validPostgresReplicationAttachedBridgeReport(
				progress.Attach,
				progress.Created,
				report,
				progress.Scope.Deadline,
				at,
			)
		},
	)
}

func preparePostgresReplicationBridgeReceipt[T comparable](
	scope postgresReplicationBridgeScope,
	key, kind string,
	existing T,
	revision int64,
	recordedAt time.Time,
	existingEvidence workexecution.Input,
	request *T,
	at time.Time,
	valid func(T) bool,
) (PreparedPostgresReplicationPrivateBridgeReceipt[T], error) {
	var zero PreparedPostgresReplicationPrivateBridgeReceipt[T]
	prepared := PreparedPostgresReplicationPrivateBridgeReceipt[T]{Change: workqueue.Change{Conditions: scope.Guards}}
	if revision > 0 {
		if existingEvidence.Validate() != nil || request != nil && *request != existing {
			return zero, invalidPostgresReplicationBridge()
		}
		prepared.Receipt, prepared.Evidence, prepared.RecordedAt, prepared.ReplayRevision = existing, existingEvidence, recordedAt, revision
		return prepared, nil
	}
	if request == nil || !valid(*request) {
		return zero, invalidPostgresReplicationBridge()
	}
	raw, err := encode(
		kind,
		storedPostgresReplicationBridgeReceipt[T]{
			postgresReplicationBridgeBoundRecord: scope.record(at),
			Report:                               *request,
		},
	)
	if err != nil {
		return zero, err
	}
	prepared.Receipt, prepared.Evidence, prepared.RecordedAt = *request, evidence(raw, scope.Ref), at
	prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return prepared, nil
}

func validPostgresReplicationCreatedBridgeReport(
	grant change.PostgresReplicationPrivateBridgeGrant,
	created change.PostgresReplicationCreatedPrivateBridge,
	deadline, at time.Time,
) bool {
	return created.Validate(grant) == nil && backupruntime.ValidBackupRuntimeInstant(created.CreatedAt) &&
		at.Before(deadline) &&
		freshPostgresReplicationStandbyObservation(created.ObservedAt, grant.AdmittedAt, at)
}

func validPostgresReplicationAttachedBridgeReport(
	grant change.PostgresReplicationPrivateBridgeGrant,
	created change.PostgresReplicationCreatedPrivateBridge,
	attached change.PostgresReplicationAttachedPrivateBridge,
	deadline, at time.Time,
) bool {
	return attached.Validate(grant, created) == nil && at.Before(deadline) &&
		freshPostgresReplicationStandbyObservation(attached.ObservedAt, grant.AdmittedAt, at)
}
