package backingservices

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	blueprints "github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	projectionrecord "github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	idempotencyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"

	"github.com/AlanD20/groundplane/internal/adapters"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/desiredrevision"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	taskplanning "github.com/AlanD20/groundplane/internal/controller/taskplanning"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func backingCreationDesiredService(
	input apiTypes.BackingServiceCreate,
	adapter adapters.Adapter,
	spec adapters.CreationSpec,
	serviceID, zone string,
	volume *core.Volume,
) core.Service {
	var mounts []core.Mount
	if volume != nil {
		mounts = []core.Mount{{Volume: volume.ID, Mount: spec.MountPath}}
	}
	return core.Service{
		ID: serviceID, Name: spec.ServiceName, Image: spec.Image,
		Zones: []string{zone}, Healthcheck: core.Healthcheck{Test: append([]string(nil), spec.HealthCommand...)},
		Strategy: core.StrategyRecreate, OnFailure: core.OnFailureLeaveActive, Replicas: 1,
		Command: append([]string(nil), spec.Command...), Mounts: mounts,
		Expose: append([]string(nil), spec.Expose...), Restart: "unless-stopped",
		Adapter: input.Adapter, AdapterVersion: input.AdapterVersion, Authentication: core.BackingAuthentication(input.Authentication),
		FactsPrefix: adapter.FactsPrefix(), Label: input.Name, Resources: spec.Resources,
		Hooks: taskplanning.BackingHookConfigurationFromAPI(input.Hooks),
	}
}

func (service *CreationService) publishBackingServiceCreation(
	ctx context.Context,
	snapshot workqueue.TaskSnapshot,
	capturedAt time.Time,
	bundle core.BlueprintBundle,
	desiredInput projectionrecord.EnvironmentDesiredInput,
	selection etcd.BackingServiceCreation,
) (taskdependencies.Prepared, error) {
	capturedTask, item, err := selection.Work.Input.Work()
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	task := snapshot.Task
	task.Intent, task.ExpectedItems, task.UpdatedAt = capturedTask.Intent, 1, capturedAt
	projectionEvidence, err := desiredrevision.PreflightProjection(selection.Projection)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	revision := desiredrevision.BlueprintRevision(
		selection.Environment.ID,
		task.ID,
		selection.Stage.Record.CreatedAt,
		bundle,
	)
	if _, err := service.repository.StageEnvironmentBlueprintRevision(ctx, blueprints.EnvironmentBlueprintStageRequest{
		Claim: selection.Claim, Blueprint: &revision, DesiredInput: desiredInput,
		DependencyDigest: projectionEvidence.DependencyDigest,
	}); err != nil {
		return taskdependencies.Prepared{}, err
	}
	responseBody, err := json.Marshal(apiTypes.TaskAccepted{TaskID: task.ID})
	if err != nil {
		return taskdependencies.Prepared{}, errs.Wrap(errs.KindInternal, err)
	}
	response := idempotencyrecord.IdempotencyResponse{
		Status:      http.StatusAccepted,
		ContentKind: "application/json",
		Body:        responseBody,
	}
	marker := idempotencyrecord.IdempotencyMarker{
		Kind: idempotencyrecord.IdempotencyMarkerTask, State: idempotencyrecord.IdempotencyMarkerPending,
		Locator: selection.Stage.Record.Locator, Intent: selection.Claim.Intent, Response: response,
		TaskID: task.ID, CreatedAt: task.CreatedAt, UpdatedAt: task.CreatedAt,
	}
	selection.Revision = blueprints.EnvironmentDesiredRevisionIdentity{
		EnvironmentID: selection.Environment.ID,
		RevisionID:    task.ID,
	}
	selection.Task, selection.Marker = task, marker
	authority, err := service.repository.PrepareBackingServiceCreation(ctx, selection)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	return taskdependencies.Prepared{
		BackingCreation: true,
		Task:            task,
		Graph:           []workexecution.Item{item},
		Authority:       authority,
		Finalize: func(ctx context.Context, applied bool) error {
			if applied {
				return nil
			}
			return selection.Work.AbandonUnpublished(ctx)
		},
	}, nil
}
