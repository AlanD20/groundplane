package etcd

import (
	"bytes"
	"context"

	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
)

func (ledger *ReleaseLedger) gitRestorationFinishResourceConditions(ctx context.Context, view workqueue.View,
	attempt workqueue.AttemptSnapshot, checkpoint workexecution.Checkpoint, sources GitReleaseRestorationSources,
) ([]keyvalue.Condition, error) {
	task, revision := view.Task.Task, view.ReadRevision
	runtime, err := ledger.LoadAcknowledgedServiceRuntimesAtRevision(
		ctx,
		task.Scope.EnvironmentID,
		[]string{task.TargetID},
		revision,
	)
	if err != nil {
		return nil, err
	}
	serving, err := ledger.ResolveServing(ctx, task.Scope.EnvironmentID, task.TargetID, revision)
	if err != nil {
		return nil, err
	}
	predecessor := sources.Release.Predecessors[0]
	render := sources.Release.Rollout.Record.Render
	if !matchesGitRestoredRuntime(runtime[0], attempt, checkpoint, sources) ||
		serving.ProjectionRevision != attempt.Revision || serving.IntentRevision <= 0 || serving.IntentRevision >= attempt.Revision ||
		serving.Projection.Revision == 0 || serving.Projection.ActiveOperationID != "" ||
		serving.Projection.ServingReleaseID != predecessor.Serving.ServingReleaseID ||
		serving.Projection.ServingSlot != render.PriorSlot ||
		serving.Projection.CurrentSuccessfulReleaseID != sources.Release.Intent.PriorSuccessfulReleaseID {
		return nil, invalidGitReleaseRestoration(
			"Git compensation Work, restored runtime and serving projection did not settle together",
		)
	}
	config, err := ledger.readGitCompensationConfigurationHead(
		ctx,
		sources.Release.Input.Configuration,
		revision,
		attempt.Revision,
	)
	if err != nil {
		return nil, err
	}
	return []keyvalue.Condition{
		config,
		{Key: serviceruntimerecord.Key(task.TargetID), ModRevision: runtime[0].Revision},
		{Key: releases.ReleaseProjectionKey(task.TargetID), ModRevision: serving.ProjectionRevision},
		{
			Key:         releases.ReleaseIntentStagingKey("", serving.Projection.ServingReleaseID),
			ModRevision: serving.IntentRevision,
		},
	}, nil
}

func matchesGitRestoredRuntime(
	runtime keyvalue.Versioned[serviceruntimerecord.Record],
	attempt workqueue.AttemptSnapshot,
	checkpoint workexecution.Checkpoint,
	sources GitReleaseRestorationSources,
) bool {
	predecessor := sources.Release.Predecessors[0]
	restored, receipt := runtime.Record, attempt.Attempt
	ack := restored.Source
	return runtime.Revision == attempt.Revision &&
		restored.Runtime.ReleaseID == predecessor.Serving.ServingReleaseID &&
		restored.Runtime.Target == string(predecessor.Serving.Target) &&
		bytes.Equal(restored.Runtime.CurrentArtifact, predecessor.CurrentArtifact) &&
		bytes.Equal(restored.Runtime.RetainedPriorArtifact, predecessor.RetainedPriorArtifact) &&
		ack.TaskID == receipt.TaskID && ack.WorkItemID == receipt.WorkItemID && ack.AttemptID == receipt.ID &&
		ack.Executor == receipt.Executor && ack.Input == receipt.Input &&
		ack.RenderGeneration == sources.Release.Rollout.Record.Render.Projection.RenderGeneration &&
		receipt.FinishedAt != nil && ack.AcknowledgedAt.Equal(*receipt.FinishedAt) &&
		releaseexecution.EqualCheckpoint(ack.Checkpoint, checkpoint) &&
		exactGitRestoredConfiguration(restored.Configuration, sources.PriorConfiguration)
}

func exactGitRestoredConfiguration(actual, expected *runtimeconfiguration.Reference) bool {
	if expected == nil {
		return actual == nil
	}
	return actual != nil && *actual == *expected
}

func (ledger *ReleaseLedger) readGitCompensationConfigurationHead(
	ctx context.Context,
	capture runtimeconfiguration.WorkCapture,
	revision, settledRevision int64,
) (keyvalue.Condition, error) {
	var empty keyvalue.Condition
	key := runtimeconfiguration.HeadKey(capture.Current.EnvironmentID)
	read, err := ledger.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return empty, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 {
		return empty, invalidGitReleaseRestoration("Git compensation configuration head read is incomplete")
	}
	defer keyvalue.ClearValues(read.Values)
	expectedRevision := capture.PriorRevision
	// When the prior head was absent, the compensation deleted the candidate
	// head in its settlement. Absence is represented by the zero-version CAS.
	if capture.Prior != nil && len(capture.Destinations) != 0 && *capture.Prior != capture.Current {
		expectedRevision = settledRevision
	}
	if !matchesGitReleaseFileHead(read.Values[0], key, capture.Prior, expectedRevision) {
		return empty, invalidGitReleaseRestoration(
			"Git compensation does not own the exact restored configuration head",
		)
	}
	if _, _, err := ledger.LoadCapturedRestorationConfiguration(ctx, capture, revision); err != nil {
		return empty, err
	}
	return keyvalue.Condition{Key: key, ModRevision: expectedRevision}, nil
}
