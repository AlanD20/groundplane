package backingchange

import (
	"bytes"
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// PrepareInstanceTaskFinish joins the exact operation-owned terminal evidence
// to generic Task and protected replay settlement. Effects which might have
// started remain owned by the native ledger until reconciled.
func (repository *Repository) PrepareInstanceTaskFinish(
	ctx context.Context,
	finished workqueue.FinishedWork,
) (workqueue.Change, error) {
	task := finished.Task.Task
	if ctx == nil || repository == nil ||
		(task.Action != workexecution.ActionRestore && task.Action != workexecution.ActionUpdate) ||
		task.ExpectedItems != 1 ||
		len(finished.Items) != 1 ||
		task.FinishedAt != nil ||
		task.CollectionStartedAt != nil ||
		!task.PublicationComplete ||
		finished.Task.Revision <= 0 ||
		finished.ReadRevision < finished.Task.Revision {
		return workqueue.Change{}, conflict(
			"Backing Service restore completion requires one published settled work item",
		)
	}
	item := finished.Items[0]
	if item.Revision <= 0 || item.Revision > finished.ReadRevision ||
		item.Item.Operation != workexecution.BackingChange ||
		item.Item.TaskID != task.ID ||
		item.Item.Phase != workexecution.Settled ||
		item.Item.ActiveAttemptID != "" ||
		item.Item.Input == nil ||
		item.Item.Result == nil ||
		item.Item.Cleanup != workexecution.CleanupNone {
		return workqueue.Change{}, conflict("Backing Service restore still has unresolved execution or cleanup")
	}
	if item.Item.AttemptNumber == 0 {
		return repository.prepareUnassignedInstanceFinish(ctx, finished, item)
	}
	view, attempt, err := repository.work.ReadAttempt(
		ctx,
		task.ID,
		item.Item.ID,
		item.Item.AttemptNumber,
		finished.ReadRevision,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	if view.Task.Revision != finished.Task.Revision || view.Item.Revision != item.Revision ||
		attempt.Revision != item.Revision || attempt.Attempt.FinishedAt == nil || attempt.Attempt.Result == nil ||
		view.Item.Item.Phase != workexecution.Settled || view.Item.Item.Result == nil ||
		attempt.Attempt.Direction != workexecution.Forward || attempt.Attempt.Outcome != view.Item.Item.Outcome ||
		*attempt.Attempt.Result != *view.Item.Item.Result {
		return workqueue.Change{}, conflict("Backing Service restore outcome differs from the exact terminal attempt")
	}
	ref := AttemptRef{
		TaskID:    task.ID,
		WorkID:    item.Item.ID,
		AttemptID: attempt.Attempt.ID,
		Executor:  attempt.Attempt.Executor,
	}
	loaded, err := repository.load(ctx, ref, finished.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if task.Action == workexecution.ActionUpdate {
		if loaded.state.Plan.Operation != change.ChangeRuntime {
			return workqueue.Change{}, invalidPostgresReplicationPublication()
		}
		if attempt.Attempt.Outcome == workexecution.Succeeded {
			return repository.preparePostgresReplicationTaskFinish(ctx, ref, loaded)
		}
		if isPostgresReplicationEmptyPreparationBoundary(loaded) {
			return repository.prepareInterruptedPostgresReplicationPreparationFinish(ctx, ref, loaded)
		}
		if loaded.state.Cutover.Pending != nil || len(loaded.state.Cutover.Receipts) > 0 {
			return workqueue.Change{}, conflict(
				"interrupted PostgreSQL runtime change requires verified recovery before completion",
			)
		}
		return repository.prepareInterruptedInstanceTaskFinish(ctx, ref, loaded)
	}
	mode := loaded.state.Plan.Mode
	if !loaded.state.Plan.Operation.ReplacesFromRecoveryPoint() || (mode != change.Direct && mode != change.Managed) {
		return workqueue.Change{}, conflict("Backing Service restore terminal operation is unsupported")
	}
	if attempt.Attempt.Outcome == workexecution.Succeeded {
		if mode == change.Managed {
			return repository.prepareManagedPostgresInstanceTaskFinish(ctx, ref, loaded)
		}
		inputs, inputGuard, err := repository.readInstanceInputs(ctx, ref, finished.ReadRevision, loaded)
		if err != nil {
			return workqueue.Change{}, err
		}
		defer clearInterruptedPostgresServingInputs(inputs)
		if loaded.state.Plan.Operation == change.ReplaceWithDatabase {
			runtime, err := executionplan.OpenBackingInstanceRuntime(inputs.Runtime, loaded.state.Plan)
			if err != nil {
				return workqueue.Change{}, err
			}
			return repository.preparePostgresInstanceTaskFinish(
				ctx,
				ref,
				loaded,
				inputs,
				runtime,
				[]keyvalue.Condition{inputGuard},
			)
		}
		artifact, err := executionplan.OpenBackupInstanceRestoreArtifact(
			inputs.Artifact,
			*loaded.state.Plan.RestoreArtifact,
		)
		if err != nil {
			return workqueue.Change{}, err
		}
		switch artifact.GetArchive().GetFormat() {
		case agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1:
			runtime, err := executionplan.OpenBackingInstanceRuntime(inputs.Runtime, loaded.state.Plan)
			if err != nil {
				return workqueue.Change{}, err
			}
			return repository.preparePostgresInstanceTaskFinish(
				ctx,
				ref,
				loaded,
				inputs,
				runtime,
				[]keyvalue.Condition{inputGuard},
			)
		case agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1:
			return repository.prepareMySQLInstanceTaskFinish(ctx, ref, loaded, inputs, inputGuard)
		default:
			return workqueue.Change{}, conflict("Backing Service restore has an unsupported terminal archive format")
		}
	}
	if isManagedOriginalRecoveryState(loaded.state) {
		proof, guards, err := repository.readManagedOriginalPublication(
			ctx,
			view,
			loaded.state,
			loaded.stateRevision,
			ref,
		)
		if err != nil || !proof.RecordedAt.Equal(*attempt.Attempt.FinishedAt) {
			return workqueue.Change{}, conflict(
				"Managed PostgreSQL original recovery differs from the terminal attempt",
			)
		}
		return workqueue.Change{Conditions: append(loaded.guards(ref), guards...)}, nil
	}
	if mode == change.Managed && !isManagedPostgresPrePlacementCleanupState(loaded.state) &&
		dormantCleanupCheckpointSequence(loaded.state) == 0 &&
		(loaded.state.Cutover.Pending != nil || len(loaded.state.Cutover.Receipts) > 0) {
		return workqueue.Change{}, conflict(
			"interrupted Managed PostgreSQL restore retains its effect evidence and lifecycle locks",
		)
	}
	return repository.prepareInterruptedInstanceTaskFinish(ctx, ref, loaded)
}

func (repository *Repository) prepareUnassignedInstanceFinish(ctx context.Context, finished workqueue.FinishedWork,
	item workqueue.ItemSnapshot,
) (workqueue.Change, error) {
	view, err := repository.work.ReadWork(ctx, finished.Task.Task.ID, item.Item.ID, finished.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if view.Task.Revision != finished.Task.Revision || view.Item.Revision != item.Revision ||
		view.Item.Item.AttemptNumber != 0 {
		return workqueue.Change{}, conflict("unassigned Backing Service restore changed before completion")
	}
	guards, err := repository.work.UnassignedRevocationConditions(ctx, view)
	if err != nil {
		return workqueue.Change{}, err
	}
	stateKey, grantKey := StateKey(item.Item.ID), GrantKey(item.Item.ID, 1)
	publication := PostgresServingPublicationKey(item.Item.ID)
	operation := change.RestoreInstance
	if finished.Task.Task.Action == workexecution.ActionUpdate {
		publication = postgresReplicationPublicationKey(item.Item.ID)
		operation = change.ChangeRuntime
	}
	values, err := repository.readExact(ctx, view.ReadRevision, stateKey, grantKey, publication)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(values)
	state, err := decode[storedState](stateKind, values[0], stateKey, view.ReadRevision)
	if err != nil || state.TaskID != view.Task.Task.ID || state.WorkID != view.Item.Item.ID || state.Attempt != nil ||
		(state.Plan.Operation != operation && !(operation == change.RestoreInstance && state.Plan.Operation == change.ReplaceWithDatabase)) ||
		(state.Plan.Mode != change.Direct && state.Plan.Mode != change.Managed) ||
		state.LockRevision != 0 ||
		state.Cutover.Pending != nil || len(state.Cutover.Receipts) != 0 || state.Cutover.Validate(state.Plan) != nil ||
		validateWork(state.Plan, state.Cutover.Plan, view.Task.Task, view.Item.Item) != nil ||
		validateLocks(
			state.TaskID,
			state.Plan.Environment,
			state.Locks,
		) != nil || values[1] != nil || values[2] != nil {
		return workqueue.Change{}, conflict("unassigned Backing Service restore cannot prove there were no effects")
	}
	guards = append(guards, keyvalue.Condition{Key: workqueue.TaskKey(state.TaskID), ModRevision: view.Task.Revision},
		keyvalue.Condition{Key: workqueue.ItemKey(state.WorkID), ModRevision: view.Item.Revision},
		keyvalue.Condition{Key: stateKey, ModRevision: values[0].ModRevision},
		keyvalue.Condition{Key: grantKey}, keyvalue.Condition{Key: publication})
	loaded := snapshot{view: workqueue.ResumeView{Work: view}, state: state, stateRevision: values[0].ModRevision}
	if operation != change.ChangeRuntime {
		return repository.prepareOwnedLockRelease(ctx, loaded, guards)
	}
	noEffects, err := repository.readUnassignedPostgresRuntimeChangeNoEffects(ctx, view)
	if err != nil {
		return workqueue.Change{}, err
	}
	locks, err := repository.prepareOwnedLockRelease(ctx, loaded, append(guards, noEffects...))
	if err != nil {
		return workqueue.Change{}, err
	}
	release, err := repository.preparePostgresReplicationBeforeBridgeRelease(ctx, loaded)
	if err != nil {
		keyvalue.ClearMutationValues(locks.Mutations)
		return workqueue.Change{}, err
	}
	joined, err := workqueue.JoinChanges(locks, release)
	if err != nil {
		keyvalue.ClearMutationValues(locks.Mutations)
		keyvalue.ClearMutationValues(release.Mutations)
		return workqueue.Change{}, err
	}
	return joined, nil
}

func (repository *Repository) prepareInterruptedInstanceTaskFinish(ctx context.Context, ref AttemptRef, loaded snapshot,
) (workqueue.Change, error) {
	view := loaded.view
	if loaded.state.Cutover.Pending != nil && loaded.state.Cutover.Pending.Step == change.EnableCandidate &&
		!(loaded.state.Plan.Mode == change.Managed && loaded.state.Plan.PriorAbsence != nil) {
		proof, guards, err := repository.readOriginalRecoveryRestoralResult(
			ctx,
			view.Work,
			loaded.state,
			loaded.stateRevision,
			ref,
		)
		if err != nil || !proof.RecordedAt.Equal(*view.Attempt.Attempt.FinishedAt) {
			return workqueue.Change{}, conflict(
				"interrupted PostgreSQL original restoral differs from terminal attempt",
			)
		}
		return workqueue.Change{Conditions: append(loaded.guards(ref), guards...)}, nil
	}
	if loaded.state.Cutover.Pending != nil && loaded.state.Cutover.Pending.Step == change.VerifyCandidate {
		proof, guards, err := repository.readPostgresCandidateCleanupResult(
			ctx,
			view.Work,
			loaded.state,
			loaded.stateRevision,
			ref,
		)
		if err != nil {
			return workqueue.Change{}, err
		}
		if !proof.RecordedAt.Equal(*view.Attempt.Attempt.FinishedAt) {
			return workqueue.Change{}, conflict(
				"interrupted PostgreSQL cleanup proof differs from the terminal attempt",
			)
		}
		return workqueue.Change{Conditions: append(loaded.guards(ref), guards...)}, nil
	}
	if dormantCleanupCheckpointSequence(loaded.state) != 0 {
		proof, guards, err := repository.readInterruptedDormantCleanupResult(
			ctx,
			view.Work,
			loaded.state,
			loaded.stateRevision,
			ref,
		)
		if err != nil {
			return workqueue.Change{}, err
		}
		if !proof.RecordedAt.Equal(*view.Attempt.Attempt.FinishedAt) {
			return workqueue.Change{}, conflict(
				"interrupted PostgreSQL dormant cleanup proof differs from the terminal attempt",
			)
		}
		return workqueue.Change{Conditions: append(loaded.guards(ref), guards...)}, nil
	}
	if loaded.state.Cutover.Pending != nil || len(loaded.state.Cutover.Receipts) != 0 {
		return workqueue.Change{}, conflict(
			"interrupted Backing Service restore retains its effect evidence and lifecycle locks",
		)
	}
	proofKey, grantKey := interruptedBeforeGrantKey(ref), GrantKey(ref.WorkID, 1)
	values, err := repository.readExact(ctx, view.Work.ReadRevision, proofKey, grantKey)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(values)
	proof, err := decode[interruptedBeforeGrant](
		interruptedBeforeGrantKind,
		values[0],
		proofKey,
		view.Work.ReadRevision,
	)
	attempt := view.Attempt.Attempt
	if err != nil || values[0].Version != 1 || values[0].ModRevision != view.Attempt.Revision ||
		values[1] != nil || proof.Attempt != ref || proof.Plan != loaded.state.Cutover.Plan ||
		proof.Outcome != attempt.Outcome || !proof.RecordedAt.Equal(*attempt.FinishedAt) ||
		proof.Replacement.Validate() != nil || proof.Replacement.HostID != ref.Executor.HostID ||
		proof.Replacement.Generation <= ref.Executor.Generation || proof.ExecutorRev <= 0 ||
		*attempt.Result != evidence(values[0].Value, proof.Plan) {
		return workqueue.Change{}, conflict(
			"interrupted Backing Service restore has no exact zero-effect settlement proof",
		)
	}
	return workqueue.Change{Conditions: append(loaded.guards(ref),
		keyvalue.Condition{Key: proofKey, ModRevision: values[0].ModRevision}, keyvalue.Condition{Key: grantKey})}, nil
}

func (repository *Repository) preparePostgresInstanceTaskFinish(ctx context.Context, ref AttemptRef, loaded snapshot,
	inputs InstanceInputs, runtime *agentpb.BackingInstanceRuntime, inputGuards []keyvalue.Condition,
) (workqueue.Change, error) {
	view, plan := loaded.view, loaded.state.Plan
	revision := view.Work.ReadRevision
	_, serving, proofGuards, err := repository.readVerifiedPostgresServing(ctx, ref, revision, loaded)
	if err != nil {
		return workqueue.Change{}, err
	}
	if *view.Attempt.Attempt.Result != serving.Proof {
		return workqueue.Change{}, conflict("Backing Service restore outcome differs from the verified serving receipt")
	}
	keys := []string{
		PostgresServingPublicationKey(ref.WorkID),
		blueprints.EnvironmentBlueprintRootKey(plan.Environment, ref.TaskID),
		blueprints.EnvironmentBlueprintEffectiveProjectionKey(plan.Environment, ref.TaskID),
	}
	values, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(values)
	guards := append(loaded.guards(ref), proofGuards...)
	for i, value := range values {
		if value == nil || value.Key != keys[i] || value.Version != 1 || value.ModRevision != view.Attempt.Revision {
			return workqueue.Change{}, conflict(
				"Backing Service restore publication was not committed with terminal work",
			)
		}
		guards = append(guards, keyvalue.Condition{Key: value.Key, ModRevision: value.ModRevision})
	}
	history, err := decode[PostgresServingPublication](postgresServingPublicationKind, values[0], keys[0], revision)
	if err != nil || history.Attempt != ref || history.ServiceID != plan.Service ||
		history.ServingProof != serving.Proof ||
		history.OriginalDesiredRev <= 0 ||
		history.OriginalDesiredRev >= view.Attempt.Revision {
		return workqueue.Change{}, conflict(
			"Backing Service restore publication differs from its immutable serving proof",
		)
	}
	accessGuards, err := repository.requirePostgresReplacementHistory(
		ctx,
		ref,
		revision,
		loaded.state,
		history,
		values[0],
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	guards = append(guards, accessGuards...)
	if !bytes.Equal(history.OriginalRuntime, inputs.PriorRuntime) ||
		!bytes.Equal(history.OriginalAbsence, inputs.PriorAbsence) {
		return workqueue.Change{}, conflict("Backing Service restore changed its original runtime lineage")
	}
	artifact, err := (proto.MarshalOptions{Deterministic: true}).Marshal(runtime.GetCompose())
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clear(artifact)
	compiled, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(values[2].Value)
	if err != nil || compiled.EnvironmentID != plan.Environment || compiled.RevisionID != ref.TaskID ||
		compiled.BackingRuntime != nil || compiled.RenderGeneration != runtime.GetRenderGeneration() ||
		!bytes.Equal(compiled.ComposeArtifact, artifact) {
		return workqueue.Change{}, conflict(
			"Backing Service restore immutable Blueprint differs from its verified runtime",
		)
	}
	seal, err := blueprints.DecodeEnvironmentBlueprintSeal(values[1].Value)
	if err != nil || seal.RevisionID != ref.TaskID || seal.EnvironmentID != plan.Environment ||
		seal.RenderGeneration != compiled.RenderGeneration {
		return workqueue.Change{}, conflict(
			"Backing Service restore Blueprint seal differs from its immutable publication",
		)
	}
	// Delayed settlement follows this Task's immutable publication. The
	// current PostgreSQL runtime and the Blueprint head may have since advanced.
	return workqueue.Change{Conditions: append(guards, inputGuards...)}, nil
}
