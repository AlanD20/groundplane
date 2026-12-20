package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type MySQLFenceActionLookup struct {
	GrantRevision int64
	Action        change.MySQLFenceAction
	Storage       change.MySQLFenceStorage
}

type PreparedMySQLFenceActionLookup struct {
	Observation *change.MySQLFenceActionRequest
	Revision    int64
	GrantedAt   time.Time
	Conditions  []keyvalue.Condition
}

// PrepareMySQLFenceActionLookup returns an immutable earlier action and its
// original log baseline, or an exact absence compare. The caller must fence
// the authenticated session and confirm all compares before responding.
func (repository *Repository) PrepareMySQLFenceActionLookup(ctx context.Context, ref AttemptRef, revision int64,
	request MySQLFenceActionLookup, at time.Time,
) (PreparedMySQLFenceActionLookup, error) {
	var zero PreparedMySQLFenceActionLookup
	if request.GrantRevision <= 0 || !request.Storage.Valid() ||
		(request.Action != change.MySQLFenceDisableRestart && request.Action != change.MySQLFenceRequestShutdown) {
		return zero, conflict("MySQL predecessor lookup requires a closed action and its native grant")
	}
	authority, err := repository.loadMySQLFence(ctx, ref, revision, request.GrantRevision, at)
	if err != nil {
		return zero, err
	}
	prior := authority.prior.Runtime
	if prior == nil || prior.ServingRevision >= request.GrantRevision ||
		mySQLFenceStorageOverlaps(request.Storage, authority.candidate) {
		return zero, conflict("MySQL predecessor action lookup does not belong to the original live runtime")
	}
	actions, err := repository.readMySQLFenceActions(
		ctx,
		ref,
		revision,
		request.GrantRevision,
		prior.Target,
		request.Storage,
	)
	if err != nil {
		return zero, err
	}
	guards, err := keyvalue.MergeExactGuards(authority.grant.Change.Conditions, actions.conditions)
	if err != nil {
		return zero, err
	}
	prepared := PreparedMySQLFenceActionLookup{GrantedAt: authority.grantedAt, Conditions: guards}
	if request.Action == change.MySQLFenceDisableRestart && actions.disabledRevision > 0 {
		prepared.Observation = &change.MySQLFenceActionRequest{GrantRevision: request.GrantRevision,
			Action: request.Action, Target: prior.Target, Storage: request.Storage}
		prepared.Revision = actions.disabledRevision
	}
	if request.Action == change.MySQLFenceRequestShutdown && actions.shutdownRevision > 0 {
		prepared.Observation = &actions.shutdown
		prepared.Revision = actions.shutdownRevision
	}
	return prepared, nil
}
