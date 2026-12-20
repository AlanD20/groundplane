package backingchange

import (
	"context"
	"slices"
	"strings"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ReadUnassignedPostgresRollbackMode identifies the native ledger before a
// rollback has an attempt. Admission still guards the selected ledger.
func (repository *Repository) ReadUnassignedPostgresRollbackMode(
	ctx context.Context,
	view workqueue.View,
) (change.ConnectionMode, error) {
	task, item := view.Task.Task, view.Item.Item
	if task.Action != workexecution.ActionRollback || item.Operation != workexecution.BackingChange ||
		item.TaskID != task.ID || item.AttemptNumber != 0 || item.ActiveAttemptID != "" {
		return "", conflict("PostgreSQL rollback assignment requires its unassigned Work")
	}
	return repository.readPostgresRollbackModeForWork(ctx, item.ID, view.ReadRevision)
}

func (repository *Repository) readUnassignedManagedPostgresRollback(
	ctx context.Context,
	view workqueue.View,
	requireCurrent bool,
) ([]keyvalue.Condition, error) {
	initial, err := repository.readManagedPostgresRollbackZeroEffect(ctx, view, "")
	if err != nil || !requireCurrent {
		return initial.guards, err
	}
	state, item := initial.state, view.Item.Item
	executorKey := workqueue.ExecutorKey(
		workexecution.Identity{Executor: workexecution.Agent, HostID: item.Placement.HostID},
	)
	executors, err := repository.readExact(ctx, view.ReadRevision, executorKey)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(executors)
	if executors[0] == nil || executors[0].Key != executorKey || executors[0].ModRevision <= 0 ||
		executors[0].ModRevision > view.ReadRevision {
		return nil, unavailableManagedPostgresRollbackAgent()
	}
	executor, err := workqueue.DecodeExecutor(executors[0].Value)
	if err != nil || executor.Identity.HostID != item.Placement.HostID || !executor.AllowsManagedPostgresRollback() {
		return nil, unavailableManagedPostgresRollbackAgent()
	}
	source, err := repository.readManagedPostgresRollback(ctx, state.Forward, view.ReadRevision, state.Plan.Request.ID,
		state.Plan.Request.DiscardCandidateWrites)
	if err != nil {
		return nil, err
	}
	defer clearManagedPostgresRollbackSource(&source)
	if source.Plan != state.Plan || source.Approval != state.Approval || source.Authority != state.Authority ||
		source.ForwardAttempt != state.Forward || source.Original.HostID != item.Placement.HostID ||
		source.Forward.Environment != view.Task.Task.Scope.EnvironmentID || source.Forward.Service != item.TargetID {
		return nil, conflict("Managed PostgreSQL rollback changed from its approved source or retained Host")
	}
	owner, err := repository.readPostgresRollbackOwnerGuards(
		ctx,
		workqueue.ResumeView{Work: view},
		state.storedPostgresRollback,
		initial.revision,
	)
	if err != nil {
		return nil, err
	}
	// Guard the entire ledger namespace because no effect has authority until
	// assignment and Start. The sealed initial state itself is outside it.
	effects := managedPostgresRollbackStateKey(item.ID) + "/"
	read, err := repository.store.Range(
		ctx,
		keyvalue.RangeRequest{Prefix: effects, Limit: 1, Revision: view.ReadRevision},
	)
	if err != nil {
		return nil, err
	}
	if read == nil {
		return nil, conflict("Managed PostgreSQL rollback effect authority could not be read before assignment")
	}
	defer keyvalue.ClearRangeValues(read.Values)
	if read.ReadRevision != view.ReadRevision || len(read.Values) != 0 || read.More {
		return nil, conflict("Managed PostgreSQL rollback has stored effect authority before assignment")
	}
	guards := slices.DeleteFunc(initial.guards, func(guard keyvalue.Condition) bool {
		return guard.Prefix || guard.ModRevision == 0 && strings.HasPrefix(guard.Key, effects)
	})
	guards, err = JoinPostgresCredentialReadConditions(guards, owner, source.Conditions, []keyvalue.Condition{
		{Key: executorKey, ModRevision: executors[0].ModRevision},
	})
	if err != nil {
		return nil, err
	}
	return append(guards, keyvalue.Condition{Key: effects, Prefix: true},
		keyvalue.Condition{Key: postgresRollbackStateKey(item.ID) + "/", Prefix: true}), nil
}

func unavailableManagedPostgresRollbackAgent() error {
	return errs.New(
		errs.KindAgentReadinessChanged,
		"The Agent retaining PostgreSQL storage does not support Managed rollback",
	)
}
