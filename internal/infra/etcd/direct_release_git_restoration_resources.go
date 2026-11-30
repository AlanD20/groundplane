package etcd

import (
	"context"
	"math"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/etcd/gitgroupauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
)

// prepareGitRestoredResources is used only after full native recovery proof.
// It keeps the successful candidate as immutable history while publishing the
// exact earlier serving state, with acknowledgement of the compensating attempt.
func (ledger *ReleaseLedger) prepareGitRestoredResources(ctx context.Context, view workqueue.ResumeView,
	sources GitReleaseRestorationSources, at time.Time,
) (workqueue.Change, error) {
	var empty workqueue.Change
	capture := sources.Release
	if len(capture.Predecessors) != 1 || capture.Predecessors[0].Serving == nil || view.Checkpoint.Record == nil {
		return empty, invalidGitReleaseRestoration("Git restoration has no captured predecessor or final checkpoint")
	}
	predecessor := capture.Predecessors[0]
	serving, err := ledger.ResolveServing(
		ctx,
		capture.Intent.EnvironmentID,
		capture.Intent.ServiceID,
		view.Work.ReadRevision,
	)
	if err != nil {
		return empty, err
	}
	projection := serving.Projection
	if serving.ProjectionRevision != sources.Source.Revision || projection.ServingReleaseID != capture.Intent.ID ||
		projection.CurrentSuccessfulReleaseID != capture.Intent.ID || projection.ActiveOperationID != "" ||
		projection.Revision == math.MaxUint64 {
		return empty, invalidGitReleaseRestoration(
			"Git restoration no longer owns the acknowledged candidate projection",
		)
	}
	projection.ServingReleaseID = predecessor.Serving.ServingReleaseID
	projection.ServingSlot = capture.Rollout.Record.Render.PriorSlot
	projection.CurrentSuccessfulReleaseID = capture.Intent.PriorSuccessfulReleaseID
	projection.Revision++
	attempt := view.Attempt.Attempt
	record, err := serviceruntimerecord.Restore(
		projection.EnvironmentID, projection.ServiceID, projection.ServingReleaseID, string(predecessor.Serving.Target),
		predecessor.CurrentArtifact, predecessor.RetainedPriorArtifact, serviceruntimerecord.Acknowledgement{
			TaskID: attempt.TaskID, WorkItemID: attempt.WorkItemID, AttemptID: attempt.ID, Executor: attempt.Executor,
			Input: attempt.Input, Checkpoint: *view.Checkpoint.Record,
			RenderGeneration: capture.Rollout.Record.Render.Projection.RenderGeneration, AcknowledgedAt: at,
		},
	)
	if err != nil {
		return empty, err
	}
	record.Configuration = sources.PriorConfiguration
	if err := serviceruntimerecord.Validate(record); err != nil {
		return empty, err
	}
	runtimeValue, err := releases.EncodeReleaseRecord("service-acknowledged-runtime", record)
	if err != nil {
		return empty, err
	}
	projectionValue, err := releases.EncodeReleaseRecord("service-release-projection", projection)
	if err != nil {
		clear(runtimeValue)
		return empty, err
	}
	change := workqueue.Change{
		Conditions: []keyvalue.Condition{
			{Key: releases.ReleaseProjectionKey(projection.ServiceID), ModRevision: serving.ProjectionRevision},
		},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: serviceruntimerecord.Key(projection.ServiceID), Value: runtimeValue},
			{
				Type:  keyvalue.MutationPut,
				Key:   releases.ReleaseProjectionKey(projection.ServiceID),
				Value: projectionValue,
			},
		},
	}
	config, err := prepareGitRestoredConfiguration(capture.Input.Configuration)
	if err != nil {
		keyvalue.ClearMutationValues(change.Mutations)
		return empty, err
	}
	if config != nil {
		change.Mutations = append(change.Mutations, *config)
	}
	mutations, err := gitgroupauthority.AppendMutations(
		change.Mutations,
		gitgroupauthority.Environment(projection.EnvironmentID),
	)
	if err != nil {
		keyvalue.ClearMutationValues(change.Mutations)
		return empty, err
	}
	change.Mutations = mutations
	return change, nil
}

func prepareGitRestoredConfiguration(capture runtimeconfiguration.WorkCapture) (*keyvalue.Mutation, error) {
	if len(capture.Destinations) == 0 || capture.Prior != nil && *capture.Prior == capture.Current {
		return nil, nil
	}
	key := runtimeconfiguration.HeadKey(capture.Current.EnvironmentID)
	if capture.Prior == nil {
		return &keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: key}, nil
	}
	value, err := runtimeconfiguration.EncodeReference(*capture.Prior)
	if err != nil {
		return nil, err
	}
	return &keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: value}, nil
}
