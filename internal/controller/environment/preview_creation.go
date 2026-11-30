package environment

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const previewCreationKind = "environment-create-preview"

type previewCreationAuthority struct {
	ID         string
	Generation uint64
	Guards     []keyvalue.Condition
}

type acceptedPreviewCreation struct {
	Input     CreateEnvironmentInput
	Authority previewCreationAuthority
}

func (service *environmentCreationService) CreatePreviewEnvironment(
	ctx context.Context, input CreateEnvironmentInput, idempotencyKey string, guards []keyvalue.Condition,
	previewID string, generation uint64, dedicatedPool string,
) (idempotency.IdempotencyResponse, error) {
	if input.NetworkPool != "" {
		return idempotency.IdempotencyResponse{}, errs.New(
			errs.KindValidationFailed, "preview Environment CIDR is allocated by the Controller",
		)
	}
	input.NetworkPool = dedicatedPool
	input.preview = &previewCreationAuthority{
		ID: previewID, Generation: generation, Guards: append([]keyvalue.Condition(nil), guards...),
	}
	if err := validatePreviewCreation(input); err != nil {
		return idempotency.IdempotencyResponse{}, err
	}
	return service.createEnvironment(ctx, input, idempotencyKey)
}

func validatePreviewCreation(input CreateEnvironmentInput) error {
	if !networkreservations.ValidPreviewOwner(input.preview.ID, input.preview.Generation) ||
		!networkreservations.ValidPreviewPoolCIDR(input.NetworkPool) || len(input.preview.Guards) == 0 {
		return errs.New(errs.KindValidationFailed, "preview Environment creation requires exact allocation authority")
	}
	seen := make(map[string]int64, len(input.preview.Guards))
	guards := input.preview.Guards[:0]
	for _, guard := range input.preview.Guards {
		revision, duplicate := seen[guard.Key]
		if guard.Key == "" || guard.ModRevision < 0 || guard.Prefix || duplicate && revision != guard.ModRevision {
			return errs.New(errs.KindValidationFailed, "preview Environment creation requires consistent exact guards")
		}
		if !duplicate {
			seen[guard.Key] = guard.ModRevision
			guards = append(guards, guard)
		}
	}
	input.preview.Guards = guards
	return nil
}

func (service *environmentCreationService) prepareAcceptedPreviewCreation(
	ctx context.Context,
	snapshot workqueue.TaskSnapshot,
	revision int64,
	at time.Time,
	accepted acceptedPreviewCreation,
) (taskdependencies.Prepared, error) {
	input := accepted.Input
	input.preview = &accepted.Authority
	if err := validatePreviewCreation(input); err != nil {
		return taskdependencies.Prepared{}, err
	}
	return service.prepareAcceptedCreation(ctx, snapshot, revision, at, input)
}

func (service *environmentCreationService) prepareEnvironmentCIDR(
	ctx context.Context,
	task workexecution.Task,
	input CreateEnvironmentInput,
) (keyvalue.Versioned[networkreservations.EnvironmentPoolRegistry], networkreservations.PreviewEnvironmentAllocation, string, error) {
	if input.preview == nil {
		registry, err := service.repository.GetEnvironmentPoolRegistry(ctx)
		if err == nil {
			registry.Record, _, err = registry.Record.Reserve(service.environmentPool, task.TargetID, input.NetworkPool)
		}
		return registry, networkreservations.PreviewEnvironmentAllocation{}, input.NetworkPool, err
	}
	identity := networkreservations.PreviewLeaseIdentity{
		TenantID: task.Scope.TenantID, ProjectID: task.Scope.ProjectID,
		PreviewID: input.preview.ID, Generation: input.preview.Generation,
		EnvironmentID: task.TargetID, CreateTaskID: task.ID,
	}
	allocation, err := service.repository.PreparePreviewEnvironmentAllocation(
		ctx, service.environmentPool, identity, input.NetworkPool, 0,
	)
	return allocation.Environments, allocation, allocation.Lease.NetworkPool, err
}
