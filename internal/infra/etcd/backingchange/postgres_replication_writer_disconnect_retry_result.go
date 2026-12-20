package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// CommitInterruptedPostgresReplicationWriterDisconnectContinuationResult
// seals isolated state from the one-shot recovery grant without advancing Work.
func (repository *Repository) CommitInterruptedPostgresReplicationWriterDisconnectContinuationResult(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	requested change.PostgresReplicationWriterDisconnectRetryGrant,
	observed change.PostgresReplicationWriterFenceRecoveryObservation,
	scopeSHA256 string,
	at time.Time,
	resolve PostgresReplicationWriterFenceRecoveryAuthority,
	session []keyvalue.Condition,
) (PreparedInterruptedPostgresReplicationWriterFenceRecoveryObservation, int64, error) {
	var zero PreparedInterruptedPostgresReplicationWriterFenceRecoveryObservation
	if len(session) == 0 || requested.Replay || requested.Recovery.Actor != actor ||
		requested.Recovery.ScopeSHA256 != scopeSHA256 ||
		observed.State != change.PostgresReplicationWriterIsolated || observed.DisconnectRetryRevision != requested.Revision ||
		observed.GrantRevision != requested.OriginalGrant.Revision || observed.ObservedAt.Before(requested.AdmittedAt) ||
		!observed.ObservedAt.Before(requested.ExpiresAt) || observed.ObservedAt.After(at) {
		return zero, 0, invalidInterruptedPostgresReplicationWriterFence()
	}
	scope, err := repository.ReadInterruptedPostgresReplicationWriterFence(ctx, ref, revision, actor, at, resolve)
	if err != nil {
		return zero, 0, err
	}
	requested.Replay = true
	if scope.DisconnectContinuation == nil || *scope.DisconnectContinuation != requested {
		return zero, 0, invalidInterruptedPostgresReplicationWriterFence()
	}
	return repository.commitFreshInterruptedWriterIsolationResult(ctx, ref, revision, actor, scope, observed,
		scopeSHA256, at, resolve, session)
}
