package blueprint

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/core/blueprintreconcile"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprintunits"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	servicerecord "github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// A selected inactive Service saves the authored configuration and keeps its
// runtime intent. The same waiting Work receives a Controller decision before
// any executable Agent input is published.
func (owner *ServiceWorkPreparation) settleSelectedInactiveService(ctx context.Context, work workqueue.View,
	snapshot blueprintunits.Snapshot, graph keyvalue.Versioned[blueprintunits.CapturedGraph],
	unit blueprintunits.Unit, dependencies []workqueue.ItemSnapshot,
) (bool, error) {
	task, item := work.Task.Task, work.Item.Item
	selected, err := owner.units.ReadSelectedService(ctx, task, work.ReadRevision)
	if err != nil || selected != item.TargetID {
		return false, err
	}
	current, err := owner.service.repository.GetService(ctx, selected)
	if err != nil {
		return true, err
	}
	runtime := servicerecord.ServiceRuntimeCondition(current)
	if current.Record.EnvironmentID != task.Scope.EnvironmentID || current.Record.Desired.ID != selected ||
		current.Revision <= 0 || current.Revision > work.ReadRevision || runtime.ModRevision > work.ReadRevision {
		return true, errs.New(errs.KindStateConflict, "Selected Service changed during preparation")
	}
	if current.Record.Runtime.RuntimeIntent == core.ServiceRuntimeIntentRunning {
		return false, nil
	}
	projection, found, err := owner.service.repository.ReadBlueprintRuntimeProjection(
		ctx, task.Scope.EnvironmentID, task.ID, work.ReadRevision,
	)
	if err != nil || !found {
		return true, err
	}
	dependencyGuards, err := workqueue.DependencyConditions(item, dependencies)
	if err != nil {
		return true, err
	}
	now := time.Now().UTC()
	if !now.Before(task.Deadline) || !now.Before(item.Deadline) {
		return true, errs.New(errs.KindStateConflict, "Selected Service preparation exceeded its deadline")
	}
	change, err := workqueue.PrepareInputDecision(
		work, task.Intent, workexecution.Succeeded, "Configuration saved; Service runtime intent was preserved", now,
	)
	if err != nil {
		return true, err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	change.Conditions = append(change.Conditions, dependencyGuards...)
	change.Conditions = append(
		change.Conditions,
		runtime,
		keyvalue.Condition{
			Key:         blueprints.EnvironmentBlueprintRootKey(snapshot.EnvironmentID, task.ID),
			ModRevision: projection.Revision,
		},
		keyvalue.Condition{
			Key:         blueprintunits.CapturedGraphKey(snapshot.EnvironmentID, task.ID),
			ModRevision: graph.Revision,
		},
		keyvalue.Condition{
			Key:         blueprints.EnvironmentBlueprintHeadKey(snapshot.EnvironmentID),
			ModRevision: snapshot.HeadRevision,
		},
		keyvalue.Condition{Key: blueprintunits.EpochKey(snapshot.EnvironmentID), ModRevision: snapshot.EpochRevision},
		keyvalue.Condition{
			Key:         blueprintunits.DesiredPlanKey(snapshot.EnvironmentID),
			ModRevision: snapshot.Desired.Revision,
		},
	)
	for _, claim := range item.Claims {
		change.Conditions = append(change.Conditions, keyvalue.Condition{Key: workqueue.ClaimKey(claim)})
	}
	selection, err := blueprintunits.Select(snapshot)
	if err != nil {
		return true, err
	}
	if !slices.Contains(
		selection.Satisfied,
		blueprintreconcile.ResourceKey{Kind: unit.Target.Kind, ID: unit.Target.ID},
	) {
		receipt, err := blueprintunits.PrepareControllerServiceConfigurationSettlement(
			snapshot, unit, ids.DeriveAt(ids.KindOperation, item.CreatedAt, item.ID, "service-configuration"),
			projection.Revision, runtime.ModRevision,
		)
		if err != nil {
			return true, err
		}
		defer receipt.Clear()
		change, err = workqueue.JoinChanges(change, workqueue.Change{
			Conditions: receipt.Conditions(), Mutations: receipt.Mutations(),
		})
		if err != nil {
			return true, err
		}
	}
	result, err := owner.queue.Commit(ctx, change)
	keyvalue.ClearValues(result.FailureReads)
	if err == nil && !result.Succeeded {
		err = errs.New(errs.KindStateConflict, "Selected Service runtime or configuration changed before settlement")
	}
	return true, err
}
