package backingprovisionwork

import (
	"bytes"
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingruntimepublication"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PrepareManagedPostgresCompleted joins native completion, observed runtime
// publication, protected configuration acknowledgement and Environment readiness.
// The authenticated channel must join its session comparisons before commit.
func (repository *Repository) PrepareManagedPostgresCompleted(ctx context.Context, owners *backingservices.Repository,
	view workqueue.ResumeView, topology backingchange.ManagedPostgresTopology, envoyReadback []byte, at time.Time,
) (workqueue.Change, workexecution.Input, error) {
	var zero workqueue.Change
	var noResult workexecution.Input
	task, item, attempt := view.Work.Task.Task, view.Work.Item.Item, view.Attempt.Attempt
	revision := view.Work.ReadRevision
	if ctx == nil || owners == nil || !view.CurrentExecutor || !view.ActiveAttempt || !view.CanSettleResult() ||
		!task.PublicationComplete || task.Stop != nil || item.ForwardRevoked || item.Phase != workexecution.Running ||
		task.Action != workexecution.ActionCreate || item.Operation != workexecution.BackingProvision ||
		attempt.Direction != workexecution.Forward || attempt.StartedAt == nil || attempt.FinishedAt != nil || view.Checkpoint.Record == nil ||
		topology.ObservedAt.After(at) || !topology.ObservedAt.Before(attempt.Deadline) {
		return zero, noResult, invalid("Managed PostgreSQL completion requires the assigned active creation attempt")
	}
	owner, err := owners.ReadManagedPostgresProvisionOwner(ctx, task.Scope.ProjectID, task.ID, revision)
	if err != nil {
		return zero, noResult, err
	}
	selected, found, err := blueprints.ReadCurrentProjection(ctx, repository.store, owner.EnvironmentID, revision)
	if err != nil {
		return zero, noResult, err
	}
	plan := selected.Record.ManagedPostgresProvision
	if !found || selected.ReadRevision != revision || selected.Revision != topology.OwnerHeadRevision || plan == nil ||
		task.Scope != (workexecution.Scope{ProjectID: plan.ProjectID, EnvironmentID: plan.EnvironmentID}) ||
		task.ID != plan.TaskID || task.Intent != attempt.Input || task.TargetID != plan.ServiceID ||
		item.ID != plan.WorkItemID || item.TaskID != task.ID || item.TargetID != plan.ServiceID ||
		item.Input == nil || *item.Input != attempt.Input || item.Placement != plan.Placement || !slices.Equal(item.Claims, plan.Claims()) {
		return zero, noResult, invalid(
			"Managed PostgreSQL completion differs from the accepted Blueprint and native work",
		)
	}
	input, inputGuard, err := repository.Load(ctx, view.Work)
	if err != nil {
		return zero, noResult, err
	}
	defer clear(input.Wire)
	captured, reference, err := input.ManagedPostgresProcedure()
	if err != nil || reference != attempt.Input || !bytes.Equal(captured.Compose, selected.Record.ComposeArtifact) {
		return zero, noResult, invalid(
			"Managed PostgreSQL completion lost its captured work and protected configuration",
		)
	}
	stages, err := repository.loadManagedPostgresProgress(ctx, view, captured)
	if err != nil {
		return zero, noResult, err
	}
	if !stages.Progress.MatchesInstallation(topology) {
		return zero, noResult, invalid("Managed PostgreSQL completion differs from its committed installation effects")
	}
	if _, err := repository.loadManagedPostgresConfiguration(ctx, input, revision); err != nil {
		return zero, noResult, err
	}
	sources, err := runtimeconfiguration.New(repository.store)
	if err != nil {
		return zero, noResult, err
	}
	configurationGuards, configurationHead, err := sources.PrepareInitialAcknowledgement(
		ctx,
		input.Managed.Configuration,
		revision,
	)
	if err != nil {
		return zero, noResult, err
	}
	defer clear(configurationHead.Value)
	configuration := workqueue.Change{Conditions: []keyvalue.Condition{inputGuard, stages.Guard,
		{Key: workqueue.CheckpointKey(attempt.ID), ModRevision: view.Checkpoint.Revision}},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: configurationHead.Key, Value: configurationHead.Value},
		}}
	for _, condition := range configurationGuards {
		configuration.Conditions = append(
			configuration.Conditions,
			keyvalue.Condition{Key: condition.Key, ModRevision: condition.ModRevision},
		)
	}
	result, err := backingchange.CaptureManagedPostgresInstallationEvidence(topology, attempt.Input.ID, envoyReadback)
	if err != nil {
		return zero, noResult, err
	}
	queue, err := workqueue.NewRepository(repository.store)
	if err != nil {
		return zero, noResult, err
	}
	completion, err := queue.ReadCompletionAt(ctx, view)
	if err != nil {
		return zero, noResult, err
	}
	completion.At = at.UTC()
	completion.Result = workexecution.Completion{
		Outcome:        workexecution.Succeeded,
		Evidence:       result,
		EffectsSettled: true,
	}
	_, terminal, err := workexecution.Finish(item, attempt, completion.Result, completion.At)
	if err != nil {
		return zero, noResult, err
	}
	receipt, err := prepareManagedPostgresResult(terminal, *view.Checkpoint.Record, topology, envoyReadback)
	if err != nil {
		return zero, noResult, err
	}
	defer clear(receipt.Value)
	publication := workqueue.Change{
		Conditions: []keyvalue.Condition{{Key: receipt.Key}},
		Mutations:  []keyvalue.Mutation{receipt},
	}
	settled, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		return zero, noResult, err
	}
	defer keyvalue.ClearMutationValues(settled.Mutations)
	runtime, err := backingruntimepublication.PrepareManagedPostgresInstallation(
		ctx,
		repository.store,
		owner,
		selected.Record,
		backingservices.ManagedPostgresInstallation{InstalledBy: terminal, Topology: topology},
		envoyReadback,
	)
	if err != nil {
		return zero, noResult, err
	}
	defer keyvalue.ClearMutationValues(runtime.Mutations)
	ready, err := repository.prepareDirectoryState(ctx, view.Work, Input{Environment: owner.Environment}, true)
	if err != nil {
		return zero, noResult, err
	}
	defer keyvalue.ClearMutationValues(ready.Mutations)
	joined, err := workqueue.JoinChanges(settled, runtime, ready, configuration, publication)
	if err != nil {
		return zero, noResult, err
	}
	joined.Mutations = keyvalue.CloneMutations(joined.Mutations)
	return joined, result, nil
}
