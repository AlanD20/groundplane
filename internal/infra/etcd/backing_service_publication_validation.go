package etcd

import (
	"bytes"
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	backingpostgresrelease "github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresrelease"
	entries "github.com/AlanD20/groundplane/internal/infra/etcd/entries"
	hierarchyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	idempotencyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	networkreservations "github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	secretrecord "github.com/AlanD20/groundplane/internal/infra/etcd/secrets"
	servicerecord "github.com/AlanD20/groundplane/internal/infra/etcd/services"
	zonerecord "github.com/AlanD20/groundplane/internal/infra/etcd/zones"
	"github.com/AlanD20/groundplane/pkg/errs"
	"google.golang.org/protobuf/proto"
)

func validateBackingServicePublicationBudget(
	conditions []etcdstore.Condition,
	mutations []etcdstore.Mutation,
) error {
	return validateBackingServicePublicationOperationCounts(
		len(conditions),
		len(mutations),
		0,
	)
}

func validateBackingServicePublicationOperationCounts(
	comparisons int,
	successMutations int,
	failureReads int,
) error {
	selectedOperations := comparisons + successMutations
	requestOperations := selectedOperations + failureReads
	if selectedOperations > maximumBackingServiceTransactionOperations ||
		requestOperations > maximumBackingServiceTransactionRequestOperations {
		return errs.Newf(
			errs.KindValidationFailed,
			"Backing-service publication exceeds transaction bounds (%d/%d/%d; selected %d/%d; request %d/%d)",
			comparisons,
			successMutations,
			failureReads,
			selectedOperations,
			maximumBackingServiceTransactionOperations,
			requestOperations,
			maximumBackingServiceTransactionRequestOperations,
		)
	}
	return nil
}

func validateBackingServiceCreation(ctx context.Context, creation BackingServiceCreation) error {
	if err := etcdstore.ValidateContext(ctx); err != nil {
		return err
	}
	if err := hierarchyrecord.ValidateProject(creation.Project); err != nil {
		return err
	}
	if creation.Project.Kind != hierarchyrecord.ProjectKindBacking || creation.Project.TenantID != "" {
		return errs.New(errs.KindValidationFailed, "Backing-service Project ownership is invalid")
	}
	if err := validateBackingServiceCreationStage(creation.Stage.Record); err != nil {
		return err
	}
	if creation.Stage.Revision <= 0 || creation.Stage.ReadRevision < creation.Stage.Revision ||
		creation.Stage.Record.ProjectID != creation.Project.ID ||
		creation.Stage.Record.EnvironmentID != creation.Environment.ID ||
		creation.Stage.Record.TaskID != creation.Task.ID || creation.Stage.Record.Locator != creation.Marker.Locator {
		return errs.New(errs.KindValidationFailed, "Backing-service creation stage does not match publication")
	}
	if err := hierarchyrecord.ValidateEnvironment(creation.Environment); err != nil {
		return err
	}
	if creation.Environment.ProjectID != creation.Project.ID || creation.Environment.Name != "main" ||
		creation.Environment.ProvisioningState != hierarchyrecord.EnvironmentProvisioningProvisioning ||
		creation.Environment.CreateTaskID != creation.Task.ID ||
		creation.Task.CreatedAt.After(creation.Environment.CreatedAt) {
		return errs.New(errs.KindValidationFailed, "Backing-service Environment lifecycle is invalid")
	}
	if err := hierarchyrecord.ValidateEnvironmentVolumeDir(creation.VolumeRoot, creation.Project, creation.Environment); err != nil {
		return err
	}
	if err := validateBackingServiceComponents(creation.Components); err != nil {
		return err
	}
	if creation.ManagedPlacement == nil {
		if creation.PoolRegistry.Revision < 0 ||
			creation.PoolRegistry.ReadRevision < creation.PoolRegistry.Revision ||
			creation.PoolRegistry.Record.Reservations[creation.Environment.ID] != creation.Environment.NetworkPool {
			return errs.New(errs.KindValidationFailed, "Backing-service Environment pool reservation is invalid")
		}
		if err := networkreservations.ValidateEnvironmentPoolRegistry(creation.PoolRegistry.Record); err != nil {
			return err
		}
	} else if err := validateManagedBackingCreationNetworks(creation); err != nil {
		return err
	}
	if err := zonerecord.ValidateRecord(creation.Zone); err != nil {
		return err
	}
	if creation.Zone.EnvironmentID != creation.Environment.ID ||
		creation.Zone.Desired.OwnerKind != "backing_project" ||
		creation.Zone.Desired.OwnerID != creation.Project.ID {
		return errs.New(errs.KindValidationFailed, "Backing-service Zone ownership is invalid")
	}
	if _, err := (networkreservations.ZonePoolRegistry{Reservations: map[string]string{}}).Reserve(creation.Environment, creation.Zone); err != nil {
		return err
	}
	if err := servicerecord.ValidateServiceRecord(creation.Service); err != nil {
		return err
	}
	if creation.Service.EnvironmentID != creation.Environment.ID || creation.Service.Desired.Adapter == "" ||
		creation.Service.BackingNetworkID != creation.Zone.Desired.ID {
		return errs.New(errs.KindValidationFailed, "Backing-service adapter Service is invalid")
	}
	customCreation := creation.Service.Desired.Adapter == "custom"
	if creation.Service.Desired.Adapter == "postgres" {
		if creation.PostgresRelease == nil ||
			backingpostgresrelease.Validate(*creation.PostgresRelease) != nil ||
			creation.PostgresRelease.EnvironmentID != creation.Environment.ID ||
			creation.PostgresRelease.ServiceID != creation.Service.Desired.ID ||
			creation.PostgresRelease.Release.DatabaseImage != creation.Service.Desired.Image ||
			creation.PostgresRelease.Release.Image != creation.Service.Runtime.PostgresToolsImage {
			return errs.New(
				errs.KindValidationFailed,
				"managed PostgreSQL creation release does not match Backing Service",
			)
		}
	} else if creation.PostgresRelease != nil {
		return errs.New(errs.KindValidationFailed, "non-PostgreSQL Backing cannot publish a managed release")
	}
	if err := validateBackingServiceAdapterCreationShape(creation.Service.Desired, customCreation); err != nil {
		return err
	}
	if len(creation.Entries) != len(creation.EntryValues) || customCreation != (len(creation.Entries) == 0) {
		return errs.New(errs.KindValidationFailed, "Backing-service bootstrap entries are invalid")
	}
	seenEntries := make(map[string]struct{}, len(creation.Entries))
	for index, entry := range creation.Entries {
		if entry.EnvironmentID != creation.Environment.ID {
			return errs.New(errs.KindValidationFailed, "Backing-service bootstrap Entry ownership is invalid")
		}
		if entry.Entry.Source.Kind == core.SourceEntryRef {
			return errs.New(
				errs.KindValidationFailed,
				"Backing-service bootstrap Entries must own their value generation",
			)
		}
		if _, exists := seenEntries[entry.Entry.ID]; exists {
			return errs.New(errs.KindValidationFailed, "Backing-service bootstrap Entry identity is duplicated")
		}
		seenEntries[entry.Entry.ID] = struct{}{}
		_, value, err := entries.PrepareEntryGeneration(entry, creation.EntryValues[index])
		if err != nil {
			return err
		}
		clear(value)
	}
	if len(creation.Secrets) != len(creation.SecretValues) || customCreation != (len(creation.Secrets) == 0) {
		return errs.New(errs.KindValidationFailed, "Backing-service bootstrap Secrets are invalid")
	}
	seenSecrets := make(map[string]struct{}, len(creation.Secrets))
	for index, secret := range creation.Secrets {
		if secret.Secret.ProjectID != creation.Project.ID || secret.Secret.Scope != "project" ||
			secret.Secret.ID != creation.SecretValues[index].SecretID {
			return errs.New(errs.KindValidationFailed, "Backing-service bootstrap Secret ownership is invalid")
		}
		if _, exists := seenSecrets[secret.Secret.ID]; exists {
			return errs.New(errs.KindValidationFailed, "Backing-service bootstrap Secret identity is duplicated")
		}
		seenSecrets[secret.Secret.ID] = struct{}{}
		if err := secretrecord.ValidateRecord(secret); err != nil {
			return err
		}
		if err := secretrecord.ValidateStoredValue(creation.SecretValues[index]); err != nil {
			return err
		}
	}
	if err := validateBackingServiceProjection(creation); err != nil {
		return err
	}
	if err := validateBackingCreationRuntime(creation); err != nil {
		return err
	}
	task, item, err := creation.Work.Input.Work()
	if err != nil {
		return err
	}
	if creation.Task.Validate() != nil || creation.Work.Input.Environment != creation.Environment ||
		creation.Task.ID != task.ID ||
		creation.Task.Intent != task.Intent ||
		creation.Task.Scope != task.Scope ||
		creation.Task.Action != workexecution.ActionCreate ||
		creation.Task.Actor != workexecution.OperatorActor ||
		creation.Task.TargetID != task.TargetID ||
		creation.Task.TargetName != task.TargetName ||
		creation.Task.CreatedAt.After(task.CreatedAt) ||
		!creation.Task.UpdatedAt.Equal(task.CreatedAt) ||
		creation.Task.Deadline.Before(task.Deadline) ||
		creation.Task.ExpectedItems != 1 ||
		creation.Task.PublicationComplete ||
		creation.Task.Stop != nil ||
		creation.Task.FinishedAt != nil ||
		creation.Task.Progress.Total() != 0 ||
		item.Operation != workexecution.BackingProvision {
		return errs.New(errs.KindValidationFailed, "backing creation native work differs from its facade")
	}
	if creation.Marker.Kind != idempotencyrecord.IdempotencyMarkerTask ||
		creation.Marker.State != idempotencyrecord.IdempotencyMarkerPending ||
		creation.Marker.TaskID != creation.Task.ID ||
		creation.Marker.Locator.ScopeKind != idempotencyrecord.IdempotencyScopePlatform ||
		creation.Marker.Locator.ScopeID != "-" ||
		!creation.Marker.CreatedAt.Equal(creation.Task.CreatedAt) ||
		!creation.Marker.UpdatedAt.Equal(creation.Marker.CreatedAt) {
		return errs.New(errs.KindValidationFailed, "Backing-service creation marker is invalid")
	}
	if err := idempotencyrecord.ValidateIdempotencyMarker(creation.Marker); err != nil {
		return err
	}
	return nil
}

func validateBackingCreationRuntime(creation BackingServiceCreation) error {
	input := creation.Work.Input
	if input.Managed != nil || creation.ManagedPlacement != nil || creation.Projection.ManagedPostgresProvision != nil {
		return validateManagedBackingCreationRuntime(creation)
	}
	procedure, err := input.Procedure()
	if err != nil {
		return err
	}
	if procedure.VolumeRoot != creation.VolumeRoot || procedure.ServiceId != creation.Service.Desired.ID ||
		procedure.Runtime.Networks[0].NetworkId != creation.Zone.Desired.ID ||
		(procedure.AfterStart != nil) != (creation.Service.Desired.Hooks != nil && creation.Service.Desired.Hooks.AfterStart != nil) {
		return errs.New(errs.KindValidationFailed, "backing creation native work differs from its facade")
	}
	runtime, err := (proto.MarshalOptions{Deterministic: true}).Marshal(procedure.Runtime)
	if err != nil || !bytes.Equal(runtime, creation.Projection.ComposeArtifact) {
		return errs.New(errs.KindValidationFailed, "backing creation runtime differs from its desired projection")
	}
	return nil
}

func validateManagedBackingCreationRuntime(creation BackingServiceCreation) error {
	if creation.ManagedPlacement == nil || creation.Projection.ManagedPostgresProvision == nil ||
		creation.PostgresRelease == nil ||
		creation.Service.Desired.Adapter != "postgres" ||
		creation.Service.Desired.AdapterVersion != "16" ||
		creation.Service.Desired.Hooks != nil {
		return invalidManagedBackingCreation()
	}
	plan, reference, err := creation.Work.Input.ManagedPostgresProcedure()
	if err != nil || creation.ManagedPlacement.VerifyProvision(plan) != nil || plan.VolumeRoot != creation.VolumeRoot ||
		plan.ServiceID != creation.Service.Desired.ID || plan.ConsumerID != creation.Zone.Desired.ID ||
		!bytes.Equal(creation.Projection.ComposeArtifact, plan.Compose) {
		return invalidManagedBackingCreation()
	}
	selected := *creation.Projection.ManagedPostgresProvision
	if len(selected.Compose) != 0 {
		return invalidManagedBackingCreation()
	}
	selected.Compose = creation.Projection.ComposeArtifact
	_, expected, err := backingprovision.CaptureManagedPostgresProvision(selected)
	if err != nil || expected != reference {
		return invalidManagedBackingCreation()
	}
	return nil
}
