package backingprovisionwork

import (
	"context"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// ManagedPostgresInput keeps the immutable bootstrap source membership beside
// the same native work input that owns the physical installation plan.
type ManagedPostgresInput struct {
	Configuration runtimeconfiguration.Reference `json:"configuration"`
	Deadline      time.Time                      `json:"deadline"`
}

type ManagedPostgresCreationCapture struct {
	Environment hierarchy.EnvironmentRecord
	TargetName  string
	Wire        []byte
	File        taskmaterialization.Record
	Deadline    time.Time
}

func (repository *Repository) PrepareManagedPostgresCreation(
	ctx context.Context,
	capture ManagedPostgresCreationCapture,
) (Publication, error) {
	plan, reference, err := backingprovision.DecodeManagedPostgresProvision(capture.Wire)
	if err != nil {
		return Publication{}, err
	}
	file, err := validateManagedPostgresConfigurationFile(plan, capture.File)
	if err != nil {
		return Publication{}, err
	}
	configurationID, err := backingprovision.ManagedPostgresBootstrapConfigurationID(reference.ID)
	if err != nil {
		return Publication{}, err
	}
	input := Input{
		PlanID:      plan.PlanID,
		TargetName:  capture.TargetName,
		Wire:        slices.Clone(capture.Wire),
		Environment: capture.Environment,
		Managed: &ManagedPostgresInput{Deadline: capture.Deadline,
			Configuration: runtimeconfiguration.Reference{
				ID:            configurationID,
				EnvironmentID: plan.EnvironmentID,
				Generation:    1,
			}},
	}
	if err := input.validateManagedPostgresEnvironment(plan); err != nil {
		return Publication{}, err
	}
	sources, err := runtimeconfiguration.New(repository.store)
	if err != nil {
		return Publication{}, err
	}
	configuration, err := sources.Stage(
		ctx,
		runtimeconfiguration.Snapshot{ID: configurationID, EnvironmentID: plan.EnvironmentID,
			Generation: 1, Files: []taskmaterialization.Record{file}},
	)
	if err != nil {
		return Publication{}, err
	}
	input.Managed.Configuration = configuration
	change, err := PreparePublication(input)
	if err != nil {
		return Publication{}, err
	}
	return Publication{Input: input, Change: change, store: repository.store}, nil
}

func (input Input) ManagedPostgresProcedure() (backingprovision.ManagedPostgresProvision, workexecution.Input, error) {
	var zero backingprovision.ManagedPostgresProvision
	var noReference workexecution.Input
	if input.Managed == nil || input.Hook != nil ||
		runtimeconfiguration.ValidateReference(input.Managed.Configuration) != nil {
		return zero, noReference, invalid("Managed PostgreSQL requires its captured bootstrap configuration")
	}
	plan, reference, err := backingprovision.DecodeManagedPostgresProvision(input.Wire)
	if err != nil {
		return zero, noReference, err
	}
	if err := input.validateManagedPostgresEnvironment(plan); err != nil {
		return zero, noReference, err
	}
	configurationID, err := backingprovision.ManagedPostgresBootstrapConfigurationID(plan.PlanID)
	if err != nil || input.Managed.Configuration.ID != configurationID ||
		input.Managed.Configuration.EnvironmentID != plan.EnvironmentID || input.Managed.Configuration.Generation != 1 {
		return zero, noReference, invalid("Managed PostgreSQL configuration belongs to a different installation")
	}
	return plan, reference, nil
}

func (input Input) validateManagedPostgresEnvironment(plan backingprovision.ManagedPostgresProvision) error {
	environment := input.Environment
	if input.PlanID != plan.PlanID || input.TargetName == "" || len(input.TargetName) > 256 ||
		!utf8.ValidString(input.TargetName) ||
		hierarchy.ValidateEnvironment(environment) != nil ||
		environment.ID != plan.EnvironmentID ||
		environment.ProjectID != plan.ProjectID ||
		environment.ProvisioningState != hierarchy.EnvironmentProvisioningProvisioning ||
		environment.CreateTaskID != plan.TaskID ||
		!input.Managed.Deadline.After(environment.CreatedAt) ||
		input.Managed.Deadline.Sub(environment.CreatedAt) > 24*time.Hour ||
		input.Managed.Deadline.Location() != time.UTC {
		return invalid("Managed PostgreSQL creation capture differs from its provisioning Environment")
	}
	var artifact agentpb.ComposeArtifact
	if proto.Unmarshal(plan.Compose, &artifact) != nil || artifact.AuthorizedVolumeDir != environment.VolumeDir {
		return invalid("Managed PostgreSQL creation capture differs from its owned storage")
	}
	return nil
}

func (input Input) managedPostgresWork() (workexecution.Task, workexecution.Item, error) {
	plan, reference, err := input.ManagedPostgresProcedure()
	if err != nil {
		return workexecution.Task{}, workexecution.Item{}, err
	}
	at := input.Environment.CreatedAt
	task := workexecution.Task{ID: plan.TaskID, Actor: workexecution.OperatorActor, Action: workexecution.ActionCreate,
		Scope: workexecution.Scope{
			ProjectID:     plan.ProjectID,
			EnvironmentID: plan.EnvironmentID,
		}, TargetID: plan.ServiceID, TargetName: input.TargetName,
		Intent: reference, CreatedAt: at, UpdatedAt: at, Deadline: input.Managed.Deadline, ExpectedItems: 1}
	item := workexecution.Item{
		ID:        plan.WorkItemID,
		TaskID:    task.ID,
		Operation: workexecution.BackingProvision,
		TargetID:  plan.ServiceID,
		Placement: plan.Placement,
		Phase:     workexecution.Ready,
		Input:     &reference,
		Cleanup:   workexecution.CleanupNone,
		CreatedAt: at,
		UpdatedAt: at,
		Deadline:  task.Deadline,
		Claims:    plan.Claims(),
	}
	if err := task.Validate(); err != nil {
		return workexecution.Task{}, workexecution.Item{}, err
	}
	return task, item, item.Validate()
}

func validateManagedPostgresConfigurationFile(
	plan backingprovision.ManagedPostgresProvision,
	file taskmaterialization.Record,
) (taskmaterialization.Record, error) {
	var descriptor agentpb.MaterializeFile
	if proto.Unmarshal(plan.Environment, &descriptor) != nil {
		return taskmaterialization.Record{}, invalid("Managed PostgreSQL bootstrap descriptor is unavailable")
	}
	step, err := backingprovision.StageID(plan.WorkItemID, backingprovision.WriteConfiguration)
	if err != nil {
		return taskmaterialization.Record{}, err
	}
	actual, err := taskmaterialization.BuildFileDescriptor(file, descriptor.ArtifactId)
	if err != nil || file.StepID != step || file.Source.Kind != taskmaterialization.SourceGeneratedEnvironment ||
		!proto.Equal(actual, &descriptor) {
		return taskmaterialization.Record{}, invalid(
			"Managed PostgreSQL bootstrap sources differ from the sealed file descriptor",
		)
	}
	return file, nil
}
