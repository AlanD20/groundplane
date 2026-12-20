package backingchange

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PostgresRollbackSource reopens the prior configuration and exact volumes at
// one revision. Conditions must join rollback admission before host work can
// fence the candidate or start the predecessor.
type PostgresRollbackSource struct {
	ReadRevision              int64
	ForwardAttempt            AttemptRef
	ForwardTask               workqueue.TaskSnapshot
	Plan                      change.RollbackPlan
	Forward                   change.Plan
	Cutover                   change.Cutover
	OriginalRuntime           change.DirectPredecessor
	OriginalReplication       *change.PostgresReplicationRuntimePin
	OriginalReplicationFence  *change.PostgresReplicationWriterFenceObservation
	OriginalFence             PostgresFencePresent
	Serving                   executionplan.PostgresServingObservation
	OriginalPostgres          backingpostgresruntime.Record
	OriginalApplied           environmentprojection.EnvironmentComposeProjection
	OriginalDesired           environmentprojection.EnvironmentDesiredInput
	Conditions                []keyvalue.Condition
	replacementAccessRevision int64
	originalRetentionProof    workexecution.Input
	forwardPublicationProof   workexecution.Input
	replicationCleanup        *change.PostgresRollbackReplicationCleanup
}

// ReadDirectPostgresRollback selects the exact still-current replacement by
// its public Task. The caller cannot supply a different runtime or executor.
// A caller can explicitly accept loss of candidate writes. An arbitrary input
// reference does not qualify as a verified data reconciliation.
func (repository *Repository) ReadDirectPostgresRollback(ctx context.Context, projectID, taskID, reviewID string,
	discardCandidateWrites bool,
) (PostgresRollbackSource, error) {
	ref, revision, err := repository.readSuccessfulPostgresRollbackAttempt(ctx, projectID, taskID)
	if err != nil {
		return PostgresRollbackSource{}, err
	}
	return repository.readDirectPostgresRollback(ctx, ref, revision, reviewID, discardCandidateWrites)
}

func (repository *Repository) readSuccessfulPostgresRollbackAttempt(
	ctx context.Context,
	projectID, taskID string,
) (AttemptRef, int64, error) {
	var zero AttemptRef
	task, revision, err := repository.work.ReadTask(ctx, taskID, 0)
	if err != nil {
		return zero, 0, err
	}
	if ids.Validate(ids.KindProject, projectID) != nil || task.Task.TargetID != projectID ||
		task.Task.Scope.ProjectID != projectID ||
		task.Task.Scope.TenantID != "" ||
		task.Task.ExpectedItems != 1 ||
		task.Task.Outcome != workexecution.Succeeded ||
		task.Task.CollectionStartedAt != nil {
		return zero, 0, conflict("PostgreSQL rollback requires a successful replacement Task for this Backing Service")
	}
	if task.Task.Action != workexecution.ActionRestore && task.Task.Action != workexecution.ActionUpdate {
		return zero, 0, conflict("PostgreSQL rollback requires a successful replacement Task for this Backing Service")
	}
	page, err := repository.work.ListWork(ctx, taskID, "", 1, revision)
	if err != nil {
		return zero, 0, err
	}
	if page.More || len(page.Items) != 1 {
		return zero, 0, conflict("PostgreSQL rollback requires exactly one replacement work item")
	}
	item := page.Items[0].Item
	workID := item.ID
	matchesPurpose := func(purpose string) bool {
		return workID == ids.DeriveAt(ids.KindWorkItem, task.Task.CreatedAt, taskID, purpose)
	}
	if task.Task.Action == workexecution.ActionRestore &&
		!(matchesPurpose("backing-instance-restore") || matchesPurpose(workqueue.BackingDatabaseReplacementPreparationKind)) ||
		task.Task.Action == workexecution.ActionUpdate && !matchesPurpose("backing-postgres-runtime-change") {
		return zero, 0, conflict("PostgreSQL rollback work differs from the accepted replacement action")
	}
	if item.Operation != workexecution.BackingChange || item.Phase != workexecution.Settled ||
		item.Outcome != workexecution.Succeeded ||
		item.AttemptNumber == 0 {
		return zero, 0, conflict("PostgreSQL rollback requires settled replacement work")
	}
	attempts, err := repository.work.ListAttempts(ctx, taskID, workID, item.AttemptNumber-1, 1, revision)
	if err != nil {
		return zero, 0, err
	}
	if attempts.More || len(attempts.Attempts) != 1 || attempts.Attempts[0].Attempt.Number != item.AttemptNumber {
		return zero, 0, conflict("PostgreSQL rollback could not find the exact successful attempt")
	}
	attempt := attempts.Attempts[0].Attempt
	ref := AttemptRef{TaskID: taskID, WorkID: workID, AttemptID: attempt.ID, Executor: attempt.Executor}
	return ref, revision, nil
}

func (repository *Repository) readDirectPostgresRollback(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	reviewID string,
	discardCandidateWrites bool,
) (PostgresRollbackSource, error) {
	var zero PostgresRollbackSource
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	forward, attempt := loaded.state.Plan, loaded.view.Attempt
	if forward.Operation == change.ChangeRuntime {
		return repository.readDirectPostgresReplicationRollback(ctx, ref, loaded, reviewID, discardCandidateWrites)
	}
	if forward.Mode != change.Direct || !forward.Operation.ReplacesFromRecoveryPoint() || forward.PriorRuntime == nil ||
		attempt.Attempt.Outcome != workexecution.Succeeded || attempt.Attempt.FinishedAt == nil || attempt.Attempt.Result == nil {
		return zero, conflict("PostgreSQL rollback requires a completed Direct restore and retained predecessor")
	}
	witness, serving, proofGuards, err := repository.readVerifiedPostgresServing(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	if *attempt.Attempt.Result != serving.Proof {
		return zero, conflict("PostgreSQL rollback result differs from the committed serving receipt")
	}
	rollback, err := change.PlanRollback(forward, loaded.state.Cutover, change.RollbackRequest{ID: reviewID,
		Retained:               change.RuntimeGeneration{Runtime: *forward.PriorRuntime, VolumeID: forward.PriorVolume},
		DiscardCandidateWrites: discardCandidateWrites})
	if err != nil {
		return zero, err
	}
	publicationKey := PostgresServingPublicationKey(ref.WorkID)
	postgresKey := backingpostgresruntime.Key(forward.Environment, forward.Service)
	appliedKey := environmentprojection.EnvironmentComposeProjectionStorageKey(forward.Environment)
	headKey := blueprints.EnvironmentBlueprintHeadKey(forward.Environment)
	values, err := repository.readExact(ctx, revision, publicationKey, postgresKey, appliedKey, headKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	guards := append(loaded.guards(ref), proofGuards...)
	for _, value := range values {
		if value == nil || value.ModRevision != attempt.Revision {
			return zero, conflict("PostgreSQL rollback target is no longer the current serving publication")
		}
		guards = append(guards, keyvalue.Condition{Key: value.Key, ModRevision: value.ModRevision})
	}
	history, err := decode[PostgresServingPublication](
		postgresServingPublicationKind,
		values[0],
		publicationKey,
		revision,
	)
	if err != nil || history.Attempt != ref || history.ServiceID != forward.Service ||
		history.ServingProof != serving.Proof ||
		len(history.OriginalRuntime) == 0 ||
		len(history.OriginalAbsence) != 0 ||
		history.OriginalPostgresRev <= 0 ||
		history.OriginalPostgresRev >= attempt.Revision ||
		history.OriginalAppliedRev <= 0 ||
		history.OriginalAppliedRev >= attempt.Revision {
		return zero, conflict("PostgreSQL rollback history does not identify the exact retained predecessor")
	}
	current, err := backingpostgresruntime.Decode(values[1].Value)
	if err != nil || current.Restore == nil || current.Restore.Restore == nil ||
		current.Restore.Restore.Plan.ID != forward.ID ||
		!workexecution.SameAssignment(current.Restore.Attempt, attempt.Attempt) ||
		current.Restore.Restore.Witness != witness {
		return zero, conflict("PostgreSQL rollback target runtime differs from its serving proof")
	}
	applied, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(values[2].Value)
	if err != nil || applied.RevisionID != attempt.Attempt.TaskID ||
		!bytes.Equal(applied.ComposeArtifact, current.Artifact) {
		return zero, conflict("PostgreSQL rollback target applied configuration has changed")
	}
	head, err := idempotency.DecodeTaskReference(values[3].Value)
	if err != nil || head != applied.RevisionID {
		return zero, conflict("PostgreSQL rollback target Blueprint differs from its serving publication")
	}
	source, err := openRetainedPostgresRollback(history, forward, applied, ref.Executor.HostID)
	if err != nil {
		return zero, err
	}
	fence, _, fenceGuards, err := readPostgresRestoreEvidence[storedPostgresFenceReceipt](
		ctx,
		repository,
		ref,
		revision,
		loaded.state.Cutover.Receipts[1],
		postgresFenceReceiptKey(ref.WorkID),
		postgresFenceReceiptKind,
	)
	if err != nil {
		return zero, err
	}
	if fence.Attempt != ref || fence.Request.Present == nil || !fence.Request.Present.Storage.Valid() ||
		fence.Request.Present.ContainerID != source.OriginalRuntime.Target.ContainerID ||
		!fence.Request.Present.StartedAt.Equal(source.OriginalRuntime.Target.StartedAt) {
		return zero, conflict("PostgreSQL rollback requires the exact original fenced data directory")
	}
	source.OriginalFence = *fence.Request.Present
	guards = append(guards, fenceGuards...)
	prior, found, err := blueprints.ReadDesiredInputRevision(
		ctx,
		repository.store,
		forward.Environment,
		history.OriginalDesiredID,
		revision,
	)
	if err != nil {
		return zero, err
	}
	if !found || prior.Revision != history.OriginalDesiredRev || prior.Record.RevisionID != history.OriginalDesiredID {
		return zero, conflict("PostgreSQL rollback original Blueprint revision is unavailable")
	}
	source.Plan, source.OriginalDesired = rollback, prior.Record
	source.ReadRevision, source.ForwardAttempt = revision, ref
	source.ForwardTask = loaded.view.Work.Task
	source.Forward, source.Cutover, source.Serving = forward, loaded.state.Cutover, witness.Observation
	retainedKey := PostgresRetainedPhysicalKey(forward.Environment, forward.PriorVolume, ref.WorkID)
	retained, err := repository.readExact(ctx, revision, retainedKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(retained)
	_, retainedGuard, err := readPostgresRetainedOriginal(source, retained[0], attempt.Revision, revision)
	if err != nil {
		return zero, err
	}
	guards = append(guards, retainedGuard)
	accessGuards, err := repository.verifyPostgresLogicalRollbackAccess(ctx, ref, loaded)
	if err != nil {
		return zero, err
	}
	if forward.Operation == change.ReplaceWithDatabase {
		source.replacementAccessRevision = attempt.Revision
	}
	guards = append(guards, keyvalue.Condition{
		Key: blueprints.EnvironmentBlueprintRootKey(
			forward.Environment,
			history.OriginalDesiredID,
		), ModRevision: history.OriginalDesiredRev,
	})
	// Each retained Attach row and ownership index belongs to the native
	// rollback decision and must remain compared through its atomic commit.
	source.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, guards, accessGuards)
	if err != nil {
		return zero, err
	}
	return source, nil
}

func openRetainedPostgresRollback(history PostgresServingPublication, plan change.Plan,
	current environmentprojection.EnvironmentComposeProjection, hostID string,
) (PostgresRollbackSource, error) {
	var zero PostgresRollbackSource
	previous, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(history.OriginalApplied)
	if err != nil || previous.EnvironmentID != plan.Environment || len(previous.DesiredServices) != 1 ||
		previous.DesiredServices[0].Desired.ID != plan.Service ||
		!slices.ContainsFunc(previous.Volumes, func(volume environmentprojection.EnvironmentVolumeIdentity) bool {
			return volume.ID == plan.PriorVolume
		}) ||
		ids.Validate(ids.KindTask, history.OriginalDesiredID) != nil || history.OriginalDesiredRev <= 0 {
		return zero, conflict("PostgreSQL rollback original applied configuration is invalid")
	}
	postgres, err := backingpostgresruntime.Decode(history.OriginalPostgres)
	if err != nil || postgres.EnvironmentID != plan.Environment || postgres.ServiceID != plan.Service {
		return zero, conflict("PostgreSQL rollback original runtime record is invalid")
	}
	artifact, workload, err := backingpostgresruntime.Select(postgres)
	if err != nil || artifact.GetAuthorizedVolumeDir() == "" {
		return zero, conflict("PostgreSQL rollback original runtime storage is invalid")
	}
	socket, err := postgres16protocol.SelectSocketVolume(artifact, workload)
	if err != nil || socket == nil {
		return zero, conflict(
			"PostgreSQL rollback requires a retained runtime with an attested managed database socket",
		)
	}
	previousRuntime, err := executionplan.OpenBackingInstancePredecessorFromVolumeDirectory(history.OriginalRuntime,
		plan, hostID, artifact.GetAuthorizedVolumeDir())
	digest := sha256.Sum256(postgres.Artifact)
	if err != nil || previousRuntime.ServingRevision != history.OriginalPostgresRev ||
		previousRuntime.AppliedArtifactSHA256 != hex.EncodeToString(digest[:]) ||
		len(current.DesiredServices) != 1 ||
		current.DesiredServices[0].Desired.Name != previous.DesiredServices[0].Desired.Name {
		return zero, conflict("PostgreSQL rollback original runtime differs from its reviewed predecessor")
	}
	return PostgresRollbackSource{
		OriginalRuntime:  *previousRuntime,
		OriginalApplied:  previous,
		OriginalPostgres: postgres,
	}, nil
}
