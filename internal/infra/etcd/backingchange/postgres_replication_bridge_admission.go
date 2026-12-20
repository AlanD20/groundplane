package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type PreparedPostgresReplicationPrivateBridgeGrant struct {
	Change workqueue.Change
	Grant  change.PostgresReplicationPrivateBridgeGrant
}

// PreparePostgresReplicationPrivateBridgeAdmission prepares exactly one
// native Create or Attach mutation. The authenticated channel owner must
// merge current session conditions and commit it before assigning Revision
// and delivering a fresh grant. A replay has no mutation and must confirm
// current guards before the observation-only grant is delivered.
func (repository *Repository) PreparePostgresReplicationPrivateBridgeAdmission(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	action change.PostgresReplicationBridgeAction,
	request *change.PostgresReplicationPrivateBridgePreflight,
	at time.Time,
) (PreparedPostgresReplicationPrivateBridgeGrant, error) {
	var zero PreparedPostgresReplicationPrivateBridgeGrant
	if action != change.PostgresReplicationBridgeCreate && action != change.PostgresReplicationBridgeAttach {
		return zero, invalidPostgresReplicationBridge()
	}
	progress, err := repository.loadPostgresReplicationBridgeProgress(ctx, ref, revision, verifyCandidateRevision, at)
	if err != nil {
		return zero, err
	}
	index, existing := 0, progress.Create
	if action == change.PostgresReplicationBridgeAttach {
		index, existing = 2, progress.Attach
	}
	prepared := PreparedPostgresReplicationPrivateBridgeGrant{
		Change: workqueue.Change{Conditions: progress.Scope.Guards},
	}
	if existing.Revision > 0 {
		if request != nil && *request != existing.Preflight {
			return zero, invalidPostgresReplicationBridge()
		}
		prepared.Grant = existing
		return prepared, nil
	}
	if request == nil || !progress.validPreflight(action, *request, at) {
		return zero, invalidPostgresReplicationBridge()
	}
	expires := progress.Scope.expires(at)
	raw, err := encode(postgresReplicationBridgeAdmissionKind, storedPostgresReplicationBridgeAdmission{
		postgresReplicationBridgeBoundRecord: progress.Scope.record(at), Preflight: *request, ExpiresAt: expires,
	})
	if err != nil {
		return zero, err
	}
	prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: progress.Keys[index], Value: raw}}
	prepared.Grant = change.PostgresReplicationPrivateBridgeGrant{
		Preflight:  *request,
		AdmittedAt: at,
		ExpiresAt:  expires,
	}
	return prepared, nil
}
