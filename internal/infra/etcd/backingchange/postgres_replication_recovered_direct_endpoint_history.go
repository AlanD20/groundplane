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

func validStoredPostgresReplicationDirectEndpoint(
	saved storedPostgresReplicationDirectEndpoint,
	active PreparedPostgresReplicationEnableCandidate,
	loaded snapshot,
	ref AttemptRef,
	receiptRevision int64,
	at time.Time,
) bool {
	recovered := saved.Recovery
	if recovered == nil {
		return validPostgresReplicationDirectEndpointObservation(
			saved.Observation,
			active,
			loaded,
			saved.RecordedAt,
			at,
		)
	}
	return validBridgeRetirementActor(ref.Executor, recovered.Actor, recovered.Actor) &&
		recovered.ExecutorRevision > 0 && recovered.ExecutorRevision < receiptRevision &&
		recovered.ActivationRevision == active.ReplayRevision && recovered.ActivationEvidence == active.Receipt.Proof &&
		validPostgresReplicationProtectedSetupDigest(recovered.ScopeSHA256) &&
		validRecoveredPostgresReplicationDirectEndpointObservation(
			saved.Observation,
			active,
			loaded,
			saved.RecordedAt,
			at,
		)
}

func (repository *Repository) confirmRecoveredDirectEndpoint(ctx context.Context, ref AttemptRef, revision int64,
	actor workexecution.Identity, session []keyvalue.Condition, activationRevision int64,
	observation executionplan.PostgresReplicationDirectEndpointObservation, scopeSHA256 string, at time.Time,
) (int64, change.Receipt, error) {
	var zero change.Receipt
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return 0, zero, err
	}
	active, authority, err := repository.readPostgresReplicationDirectEndpointAuthority(ctx, ref, revision, loaded, at)
	if err != nil {
		return 0, zero, err
	}
	saved, receipt, committed, history, err := repository.readPostgresReplicationDirectEndpoint(
		ctx,
		ref,
		revision,
		loaded,
		active,
		at,
	)
	if err != nil {
		return 0, zero, err
	}
	recovered := saved.Recovery
	if recovered == nil || recovered.Actor != actor || loaded.view.ExecutorRevision < recovered.ExecutorRevision ||
		recovered.ActivationRevision != activationRevision || saved.Observation != observation ||
		recovered.ScopeSHA256 != scopeSHA256 {
		return 0, zero, invalidPostgresReplicationDirectEndpoint()
	}
	executor := workqueue.ExecutorKey(actor)
	rows, err := repository.readExact(ctx, revision, executor)
	if err != nil {
		return 0, zero, err
	}
	defer keyvalue.ClearValues(rows)
	if _, err := openPostgresCleanupExecutor(rows[0], executor, loaded.view.ExecutorRevision, actor); err != nil {
		return 0, zero, err
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, authority, history, loaded.guards(ref), session,
		[]keyvalue.Condition{{Key: executor, ModRevision: loaded.view.ExecutorRevision}})
	if err != nil {
		return 0, zero, err
	}
	if err := repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm); err != nil {
		return 0, zero, err
	}
	return committed, receipt, nil
}
