package backingchange

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func postgresReplicationRuntimeInputKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-runtime-input"
}

// PreparePostgresReplicationRuntimeInput publishes the exact reviewed
// executable bytes with native Work and state. Managed Work also publishes
// its separately approved endpoint authority in the same transaction.
func PreparePostgresReplicationRuntimeInput(item workexecution.Item, plan change.Plan, runtime []byte,
	managed *change.ManagedEndpointAuthority, managedApproval workexecution.Input,
) (workqueue.Change, error) {
	var zero workqueue.Change
	approved, err := plan.Reference()
	if err != nil {
		return zero, err
	}
	if !matchesPostgresReplicationRuntimeItem(item, plan, approved) || item.Validate() != nil ||
		item.AttemptNumber != 0 || item.Phase != workexecution.Ready && item.Phase != workexecution.Waiting {
		return zero, invalidPostgresReplicationRuntimeInput()
	}
	if _, err := openPostgresReplicationRuntimeInput(plan, item.Placement.HostID, runtime, managed, managedApproval); err != nil {
		return zero, err
	}
	key := postgresReplicationRuntimeInputKey(item.ID)
	fragment := workqueue.Change{Conditions: []keyvalue.Condition{{Key: StateKey(item.ID)}, {Key: key}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: slices.Clone(runtime)}}}
	if managed == nil {
		fragment.Conditions = append(fragment.Conditions, keyvalue.Condition{Key: managedEndpointAuthorityKey(item.ID)})
	} else {
		endpoint, err := PrepareManagedEndpointPublication(item, plan, *managed, managedApproval)
		if err != nil {
			keyvalue.ClearMutationValues(fragment.Mutations)
			return zero, err
		}
		joined, err := workqueue.JoinChanges(fragment, endpoint)
		if err != nil {
			keyvalue.ClearMutationValues(fragment.Mutations)
			keyvalue.ClearMutationValues(endpoint.Mutations)
			return zero, err
		}
		fragment = joined
	}
	if err := backupruntime.ValidateBackupRuntimeTransactionBounds(fragment.Conditions, fragment.Mutations); err != nil {
		keyvalue.ClearMutationValues(fragment.Mutations)
		return zero, err
	}
	return fragment, nil
}

// ReadPostgresReplicationRuntimeInput reopens executable review inputs for the
// active authenticated attempt. The caller must apply the returned guards
// while granting any effects.
func (repository *Repository) ReadPostgresReplicationRuntimeInput(ctx context.Context, ref AttemptRef, revision int64) (
	*agentpb.BackingInstanceRuntime, []keyvalue.Condition, error,
) {
	if repository == nil || keyvalue.ValidateContext(ctx) != nil {
		return nil, nil, invalidPostgresReplicationRuntimeInput()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return nil, nil, err
	}
	return repository.readPostgresReplicationRuntimeInput(ctx, ref, revision, loaded)
}

func (repository *Repository) readPostgresReplicationRuntimeInput(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
) (
	*agentpb.BackingInstanceRuntime, []keyvalue.Condition, error,
) {
	if !loaded.view.CurrentExecutor {
		return nil, nil, invalidPostgresReplicationRuntimeInput()
	}
	return repository.readPublishedPostgresReplicationRuntimeInput(ctx, ref, revision, loaded)
}

// readPublishedPostgresReplicationRuntimeInput reopens immutable approval.
// Historical receipt callers supply their own authenticated result authority.
func (repository *Repository) readPublishedPostgresReplicationRuntimeInput(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
) (
	*agentpb.BackingInstanceRuntime, []keyvalue.Condition, error,
) {
	if !loaded.view.ActiveAttempt {
		return nil, nil, invalidPostgresReplicationRuntimeInput()
	}
	return repository.readPostgresReplicationRuntimeEvidence(ctx, ref, revision, loaded)
}

// Rollback reopens a committed switch after the forward attempt has settled.
// Only evidence readers can use its successful result in place of active work.
func (repository *Repository) readPostgresReplicationRuntimeEvidence(
	ctx context.Context, ref AttemptRef, revision int64, loaded snapshot,
) (*agentpb.BackingInstanceRuntime, []keyvalue.Condition, error) {
	item, attempt, plan := loaded.view.Work.Item.Item, loaded.view.Attempt.Attempt, loaded.state.Plan
	if !loaded.view.ActiveAttempt && (item.Phase != workexecution.Settled || item.Outcome != workexecution.Succeeded ||
		attempt.FinishedAt == nil || attempt.Outcome != workexecution.Succeeded || attempt.Result == nil ||
		item.Result == nil || *attempt.Result != *item.Result || loaded.view.Work.Task.Task.Outcome != workexecution.Succeeded) {
		return nil, nil, invalidPostgresReplicationRuntimeInput()
	}
	if loaded.view.Work.ReadRevision != revision ||
		loaded.state.WorkID != ref.WorkID || loaded.state.TaskID != ref.TaskID || item.ID != ref.WorkID || item.TaskID != ref.TaskID ||
		attempt.ID != ref.AttemptID || attempt.Executor != ref.Executor || item.Placement.HostID != ref.Executor.HostID ||
		!matchesPostgresReplicationRuntimeItem(
			item,
			plan,
			loaded.state.Cutover.Plan,
		) || attempt.Input != loaded.state.Cutover.Plan {
		return nil, nil, invalidPostgresReplicationRuntimeInput()
	}
	return repository.readReviewedPostgresReplicationRuntimeInput(ctx, ref, revision, loaded)
}

func (repository *Repository) readReviewedPostgresReplicationRuntimeInput(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
) (*agentpb.BackingInstanceRuntime, []keyvalue.Condition, error) {
	plan := loaded.state.Plan
	publication := loaded.state.LockRevision
	if publication == 0 {
		publication = loaded.stateRevision
	}
	key, endpointKey := postgresReplicationRuntimeInputKey(ref.WorkID), managedEndpointAuthorityKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key, endpointKey)
	if err != nil {
		return nil, nil, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil || row.Key != key || row.Version != 1 || row.ModRevision != publication || publication <= 0 ||
		publication > revision {
		return nil, nil, invalidPostgresReplicationRuntimeInput()
	}
	var authority *change.ManagedEndpointAuthority
	var approval workexecution.Input
	endpointGuard := keyvalue.Condition{Key: endpointKey}
	if plan.Mode == change.Managed {
		endpoint := rows[1]
		selected, err := decode[change.ManagedEndpointAuthority](
			managedEndpointAuthorityKind,
			endpoint,
			endpointKey,
			revision,
		)
		if err != nil || endpoint.Version != 1 || endpoint.ModRevision != publication {
			return nil, nil, invalidPostgresReplicationRuntimeInput()
		}
		approval, err = selected.Reference(plan)
		if err != nil {
			return nil, nil, err
		}
		authority, endpointGuard.ModRevision = &selected, publication
	} else if rows[1] != nil {
		return nil, nil, invalidPostgresReplicationRuntimeInput()
	}
	runtime, err := openPostgresReplicationRuntimeInput(plan, ref.Executor.HostID, row.Value, authority, approval)
	if err != nil {
		return nil, nil, err
	}
	return runtime, []keyvalue.Condition{{Key: key, ModRevision: publication}, endpointGuard}, nil
}

func matchesPostgresReplicationRuntimeItem(
	item workexecution.Item,
	plan change.Plan,
	approved workexecution.Input,
) bool {
	return plan.Operation == change.ChangeRuntime && item.Operation == workexecution.BackingChange &&
		item.TargetID == plan.Service &&
		item.Input != nil &&
		*item.Input == approved &&
		item.Placement.Executor == workexecution.Agent &&
		ids.Validate(ids.KindHost, item.Placement.HostID) == nil &&
		slices.Contains(item.Claims, workexecution.Claim{ScopeID: plan.Environment}) &&
		slices.Contains(item.Claims, workexecution.Claim{ScopeID: plan.Service})
}

func openPostgresReplicationRuntimeInput(plan change.Plan, hostID string, encoded []byte,
	managed *change.ManagedEndpointAuthority, approval workexecution.Input,
) (*agentpb.BackingInstanceRuntime, error) {
	var runtime *agentpb.BackingInstanceRuntime
	var err error
	switch {
	case plan.Mode == change.Direct && managed == nil && approval == (workexecution.Input{}):
		runtime, err = executionplan.OpenBackingInstanceRuntime(encoded, plan)
	case plan.Mode == change.Managed && managed != nil && approval.Validate() == nil:
		runtime, err = executionplan.OpenManagedPostgresPreparation(plan, *managed, approval, hostID, encoded)
	default:
		return nil, invalidPostgresReplicationRuntimeInput()
	}
	if err != nil {
		return nil, err
	}
	if !backingcatalog.ValidPinnedImage(runtime.GetImageReference()) ||
		!backingcatalog.ValidImage("postgres", "16", runtime.GetImageReference()) {
		return nil, invalidPostgresReplicationRuntimeInput()
	}
	return runtime, nil
}

func invalidPostgresReplicationRuntimeInput() error {
	return conflict("PostgreSQL runtime change requires its immutable approved candidate and native Work")
}
