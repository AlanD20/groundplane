package backingchange

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PreparePostgresRollbackTaskFinish verifies the immutable Direct PostgreSQL
// publication before the caller joins public Task finish and pin release.
// Live serving records and the Blueprint head can advance independently.
func (repository *Repository) PreparePostgresRollbackTaskFinish(
	ctx context.Context,
	finished workqueue.FinishedWork,
) (workqueue.Change, error) {
	var zero workqueue.Change
	task := finished.Task.Task
	if ctx == nil || repository == nil || task.Action != workexecution.ActionRollback ||
		task.Actor != workexecution.OperatorActor ||
		task.Scope.TenantID != "" ||
		task.TargetID != task.Scope.ProjectID ||
		task.FinishedAt != nil ||
		task.CollectionStartedAt != nil ||
		task.Stop != nil ||
		!task.PublicationComplete ||
		task.ExpectedItems != 1 ||
		task.Progress != (workexecution.Progress{Succeeded: 1}) ||
		len(finished.Items) != 1 ||
		finished.Task.Revision <= 0 ||
		finished.ReadRevision < finished.Task.Revision {
		return zero, conflict("PostgreSQL rollback Task finish requires exactly one successful native work item")
	}
	item := finished.Items[0]
	if item.Revision <= 0 || item.Revision > finished.ReadRevision ||
		item.Item.Operation != workexecution.BackingChange ||
		item.Item.TaskID != task.ID ||
		item.Item.AttemptNumber == 0 {
		return zero, conflict("PostgreSQL rollback Task finish has no native terminal attempt")
	}
	view, terminal, err := repository.work.ReadAttempt(
		ctx,
		task.ID,
		item.Item.ID,
		item.Item.AttemptNumber,
		finished.ReadRevision,
	)
	if err != nil {
		return zero, err
	}
	attempt, item := terminal.Attempt, view.Item
	if view.Task.Revision != finished.Task.Revision || view.ReadRevision != finished.ReadRevision ||
		item.Revision != finished.Items[0].Revision || terminal.Revision != item.Revision ||
		item.Item.Operation != workexecution.BackingChange || item.Item.Phase != workexecution.Settled || item.Item.ActiveAttemptID != "" ||
		item.Item.Cleanup != workexecution.CleanupNone || item.Item.Outcome != workexecution.Succeeded || item.Item.Input == nil ||
		item.Item.Result == nil || attempt.Direction != workexecution.Forward || attempt.Executor.Executor != workexecution.Agent ||
		attempt.StartedAt == nil || attempt.FinishedAt == nil || attempt.Outcome != workexecution.Succeeded || attempt.Result == nil ||
		*item.Item.Result != *attempt.Result || *item.Item.Input != attempt.Input || view.Task.Task.Intent != attempt.Input {
		return zero, conflict("PostgreSQL rollback Task outcome differs from the exact terminal attempt")
	}
	ref := AttemptRef{TaskID: task.ID, WorkID: item.Item.ID, AttemptID: attempt.ID, Executor: attempt.Executor}
	mode, err := repository.ReadPostgresRollbackMode(ctx, ref, view.ReadRevision)
	if err != nil {
		return zero, err
	}
	if mode == change.Managed {
		return repository.prepareManagedPostgresRollbackTaskFinish(ctx, finished, terminal, ref)
	}
	keys := []string{postgresRollbackStateKey(ref.WorkID), workqueue.CheckpointKey(ref.AttemptID),
		postgresRollbackOriginalEndpointKey(ref.WorkID), postgresRollbackOriginalServingKey(ref.WorkID),
		postgresRollbackPublicationKey(
			ref.WorkID,
		), blueprints.EnvironmentBlueprintRootKey(task.Scope.EnvironmentID, task.ID),
		blueprints.EnvironmentBlueprintEffectiveProjectionKey(task.Scope.EnvironmentID, task.ID)}
	values, err := repository.readExact(ctx, view.ReadRevision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	guards := []keyvalue.Condition{{Key: workqueue.TaskKey(task.ID), ModRevision: view.Task.Revision},
		{
			Key:         workqueue.ItemKey(ref.WorkID),
			ModRevision: item.Revision,
		}, {Key: workqueue.AttemptKey(ref.AttemptID), ModRevision: terminal.Revision}}
	for index, value := range values {
		if value == nil || value.Key != keys[index] || value.ModRevision <= 0 || value.ModRevision > view.ReadRevision {
			return zero, conflict("PostgreSQL rollback Task finish lacks immutable publication or serving proof")
		}
		guards = append(guards, keyvalue.Condition{Key: value.Key, ModRevision: value.ModRevision})
	}
	state, witness, err := verifyPostgresRollbackFinishWitness(
		task,
		ref,
		terminal,
		values[0],
		values[1],
		values[2],
		values[3],
		view.ReadRevision,
	)
	if err != nil {
		return zero, err
	}
	if err := verifyPostgresRollbackFinishPublication(task, item.Item.TargetID, ref, terminal, state, witness, values[4], values[5], values[6], view.ReadRevision); err != nil {
		return zero, err
	}
	pins, err := repository.work.BackingRollbackFinishRetentionConditions(
		ctx,
		finished.Task,
		state.Forward.TaskID,
		view.ReadRevision,
	)
	if err != nil {
		return zero, err
	}
	return workqueue.Change{Conditions: append(guards, pins...)}, nil
}

func verifyPostgresRollbackFinishWitness(task workexecution.Task, ref AttemptRef, terminal workqueue.AttemptSnapshot,
	stateRow, checkpointRow, endpointRow, servingRow *keyvalue.KeyValue, revision int64,
) (storedPostgresRollback, storedPostgresRollbackOriginalServing, error) {
	var zeroState storedPostgresRollback
	var zeroServing storedPostgresRollbackOriginalServing
	if stateRow.ModRevision >= terminal.Revision || checkpointRow.ModRevision != stateRow.ModRevision ||
		endpointRow.ModRevision != stateRow.ModRevision || servingRow.ModRevision != stateRow.ModRevision ||
		endpointRow.Version != 1 || servingRow.Version != 1 {
		return zeroState, zeroServing, conflict(
			"PostgreSQL rollback serving evidence was not committed with its native checkpoint",
		)
	}
	state, err := decode[storedPostgresRollback](
		postgresRollbackStateKind,
		stateRow,
		postgresRollbackStateKey(ref.WorkID),
		revision,
	)
	if err != nil || state.TaskID != ref.TaskID || state.WorkID != ref.WorkID || state.Forward.validate() != nil ||
		state.Forward.TaskID == task.ID || state.Forward.Executor.HostID != ref.Executor.HostID || state.Plan.Mode != change.Direct ||
		state.Progress.Plan != terminal.Attempt.Input || state.Progress.Pending != nil || len(state.Progress.Receipts) != 5 ||
		state.Progress.Validate(state.Plan) != nil {
		return zeroState, zeroServing, conflict(
			"PostgreSQL rollback cutover differs from its approved terminal attempt",
		)
	}
	endpointReceipt, servingReceipt := state.Progress.Receipts[3], state.Progress.Receipts[4]
	witness, err := decode[storedPostgresRollbackOriginalServing](postgresRollbackOriginalServingKind, servingRow,
		postgresRollbackOriginalServingKey(ref.WorkID), revision)
	if err != nil || witness.Attempt != ref || witness.EndpointProof != endpointReceipt.Proof ||
		servingReceipt.Proof != evidence(
			servingRow.Value,
			state.Progress.Plan,
		) || servingReceipt.Proof != *terminal.Attempt.Result {
		return zeroState, zeroServing, conflict("PostgreSQL rollback serving evidence differs from the terminal proof")
	}
	endpoint, err := decode[storedPostgresRollbackOriginalEndpoint](postgresRollbackOriginalEndpointKind, endpointRow,
		postgresRollbackOriginalEndpointKey(ref.WorkID), revision)
	if err != nil || endpoint != rollbackEndpointRecord(ref, witness.Request, witness.RecordedAt) ||
		endpointReceipt.Proof != evidence(endpointRow.Value, state.Progress.Plan) {
		return zeroState, zeroServing, conflict(
			"PostgreSQL rollback serving evidence differs from the accepted Direct endpoint",
		)
	}
	checkpoint, err := workqueue.DecodeCheckpoint(checkpointRow.Value)
	if err != nil || checkpoint.AttemptID != ref.AttemptID || checkpoint.Sequence != 6 ||
		checkpoint.Evidence != servingReceipt.Proof ||
		checkpoint.StageID != postgresRollbackStageID(task, change.VerifyOriginalServing) ||
		!checkpoint.RecordedAt.Equal(witness.RecordedAt) ||
		checkpoint.RecordedAt.Before(*terminal.Attempt.StartedAt) ||
		checkpoint.RecordedAt.After(*terminal.Attempt.FinishedAt) {
		return zeroState, zeroServing, conflict("PostgreSQL rollback serving proof differs from its native checkpoint")
	}
	return state, witness, nil
}

func verifyPostgresRollbackFinishPublication(
	task workexecution.Task,
	service string,
	ref AttemptRef,
	terminal workqueue.AttemptSnapshot,
	state storedPostgresRollback,
	witness storedPostgresRollbackOriginalServing,
	publicationRow, root, projection *keyvalue.KeyValue,
	revision int64,
) error {
	for _, value := range []*keyvalue.KeyValue{publicationRow, root, projection} {
		if value.Version != 1 || value.ModRevision != terminal.Revision {
			return conflict("PostgreSQL rollback publication was not committed with terminal work")
		}
	}
	publication, err := decode[postgresRollbackPublication](postgresRollbackPublicationKind, publicationRow,
		postgresRollbackPublicationKey(ref.WorkID), revision)
	desiredDigest := sha256.Sum256(projection.Value)
	if err != nil || publication.Attempt != ref || publication.ServiceID != service ||
		publication.Proof != *terminal.Attempt.Result ||
		publication.OriginalVolumeID != state.Plan.Request.Retained.VolumeID ||
		publication.ArtifactSHA256 != witness.Request.Original.ArtifactSHA256 ||
		publication.DesiredSHA256 != hex.EncodeToString(desiredDigest[:]) {
		return conflict("PostgreSQL rollback publication differs from its exact serving proof or desired bytes")
	}
	compiled, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(projection.Value)
	if err != nil || compiled.EnvironmentID != task.Scope.EnvironmentID || compiled.RevisionID != task.ID ||
		compiled.BackingRuntime != nil ||
		len(compiled.DesiredServices) != 1 ||
		compiled.DesiredServices[0].Desired.ID != service {
		return conflict(
			"PostgreSQL rollback immutable desired configuration differs from its approved service or volume",
		)
	}
	if err := validatePostgresRollbackVolumes(compiled, publication.OriginalVolumeID, publication.OriginalVolumeKey); err != nil {
		return err
	}
	artifactDigest := sha256.Sum256(compiled.ComposeArtifact)
	seal, err := blueprints.DecodeEnvironmentBlueprintSeal(root.Value)
	if err != nil || seal.EnvironmentID != compiled.EnvironmentID || seal.RevisionID != compiled.RevisionID ||
		seal.RenderGeneration != compiled.RenderGeneration || publication.ArtifactSHA256 != hex.EncodeToString(artifactDigest[:]) {
		return conflict("PostgreSQL rollback Blueprint seal or retained physical artifact differs from its publication")
	}
	return nil
}
