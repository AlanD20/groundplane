package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const mysqlFenceActionKind = "backing-change-mysql-fence-action"

type PreparedMySQLFenceAction struct {
	Change         workqueue.Change
	ReplayRevision int64
}

type storedMySQLFenceAction struct {
	Attempt AttemptRef                     `json:"attempt"`
	Request change.MySQLFenceActionRequest `json:"request"`
}

type mysqlFenceActionSet struct {
	conditions       []keyvalue.Condition
	disabledRevision int64
	shutdownRevision int64
	shutdown         change.MySQLFenceActionRequest
}

func mysqlFenceActionKey(workID string, action change.MySQLFenceAction) string {
	return StateKey(workID) + "/mysql-fence/" + string(action)
}

// PrepareMySQLFenceAction reserves one exact action on the originally reviewed
// live runtime. A replay only authorizes inspection. The caller must fence its
// authenticated session before dispatching any first action.
func (repository *Repository) PrepareMySQLFenceAction(ctx context.Context, ref AttemptRef, revision int64,
	request change.MySQLFenceActionRequest, at time.Time,
) (PreparedMySQLFenceAction, error) {
	var zero PreparedMySQLFenceAction
	request.Target.StartedAt = request.Target.StartedAt.UTC()
	if !request.Valid() {
		return zero, conflict("MySQL predecessor action requires its exact storage, grant and shutdown baseline")
	}
	authority, err := repository.loadMySQLFence(ctx, ref, revision, request.GrantRevision, at)
	if err != nil {
		return zero, err
	}
	prior := authority.prior.Runtime
	if prior == nil || prior.Target != request.Target || prior.ServingRevision >= request.GrantRevision ||
		mySQLFenceStorageOverlaps(request.Storage, authority.candidate) {
		return zero, conflict(
			"MySQL predecessor action differs from the original serving runtime or aliases the candidate",
		)
	}
	prepared, err := repository.prepareMySQLFenceAction(ctx, ref, revision, request)
	if err != nil {
		return zero, err
	}
	prepared.Change.Conditions, err = keyvalue.MergeExactGuards(
		authority.grant.Change.Conditions,
		prepared.Change.Conditions,
	)
	if err != nil {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, err
	}
	return prepared, nil
}

func (repository *Repository) prepareMySQLFenceAction(ctx context.Context, ref AttemptRef, revision int64,
	request change.MySQLFenceActionRequest,
) (PreparedMySQLFenceAction, error) {
	var zero PreparedMySQLFenceAction
	actions, err := repository.readMySQLFenceActions(
		ctx,
		ref,
		revision,
		request.GrantRevision,
		request.Target,
		request.Storage,
	)
	if err != nil {
		return zero, err
	}
	restartOff := mysqlOriginalRestartDisabled(request.Target)
	if request.Action == change.MySQLFenceDisableRestart && restartOff ||
		request.Action == change.MySQLFenceRequestShutdown && !restartOff && actions.disabledRevision == 0 {
		return zero, conflict("MySQL shutdown requires its predecessor restart exclusion")
	}
	replay := actions.disabledRevision
	if request.Action == change.MySQLFenceRequestShutdown {
		replay = actions.shutdownRevision
		if replay != 0 && actions.shutdown != request {
			return zero, conflict("MySQL shutdown replay changed its first immutable log baseline")
		}
	}
	prepared := PreparedMySQLFenceAction{
		Change:         workqueue.Change{Conditions: actions.conditions},
		ReplayRevision: replay,
	}
	if replay != 0 {
		return prepared, nil
	}
	raw, err := encode(mysqlFenceActionKind, storedMySQLFenceAction{Attempt: ref, Request: request})
	if err != nil {
		return zero, err
	}
	prepared.Change.Mutations = []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: mysqlFenceActionKey(ref.WorkID, request.Action), Value: raw,
	}}
	return prepared, nil
}

func (repository *Repository) readMySQLFenceActions(ctx context.Context, ref AttemptRef, revision, grantRevision int64,
	target change.FenceTarget, storage change.MySQLFenceStorage,
) (mysqlFenceActionSet, error) {
	var set mysqlFenceActionSet
	actions := [2]change.MySQLFenceAction{change.MySQLFenceDisableRestart, change.MySQLFenceRequestShutdown}
	keys := []string{mysqlFenceActionKey(ref.WorkID, actions[0]), mysqlFenceActionKey(ref.WorkID, actions[1])}
	values, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return set, err
	}
	defer keyvalue.ClearValues(values)
	for index, action := range actions {
		condition := keyvalue.Condition{Key: keys[index]}
		if value := values[index]; value != nil {
			record, err := decode[storedMySQLFenceAction](mysqlFenceActionKind, value, keys[index], revision)
			saved := record.Request
			if err != nil || value.Version != 1 || value.ModRevision <= grantRevision || record.Attempt != ref ||
				target.ContainerID == "" || saved.GrantRevision != grantRevision || saved.Target != target ||
				saved.Action != action || saved.Storage != storage || !saved.Valid() {
				return mysqlFenceActionSet{}, conflict(
					"MySQL fence action changed or belongs to another original runtime",
				)
			}
			condition.ModRevision = value.ModRevision
			if action == change.MySQLFenceDisableRestart {
				set.disabledRevision = value.ModRevision
			} else {
				set.shutdownRevision, set.shutdown = value.ModRevision, saved
			}
		}
		set.conditions = append(set.conditions, condition)
	}
	if set.disabledRevision > 0 && mysqlOriginalRestartDisabled(target) ||
		set.shutdownRevision != 0 && !mysqlOriginalRestartDisabled(target) &&
			(set.disabledRevision == 0 || set.shutdownRevision <= set.disabledRevision) {
		return mysqlFenceActionSet{}, conflict("MySQL shutdown reservation lacks its first exact restart exclusion")
	}
	return set, nil
}

func mysqlOriginalRestartDisabled(target change.FenceTarget) bool {
	return target.RestartPolicy.Name == "" || target.RestartPolicy.Name == "no"
}

func mySQLFenceStorageOverlaps(storage change.MySQLFenceStorage, candidate executionplan.DormantBackingCandidate) bool {
	return storage.Device == candidate.DataDevice && storage.Inode == candidate.DataInode
}
