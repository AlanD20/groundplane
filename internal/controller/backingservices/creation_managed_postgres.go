package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/adapters"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	"github.com/AlanD20/groundplane/internal/core"
	releasedomain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingprovisionwork"
	projectionrecord "github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	servicerecord "github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresCreationSources struct {
	Placement  ManagedPostgresPlacementSource
	LocalHost  func(context.Context) (hostbindings.Binding, error)
	ProxyImage func(serviceproxy.Implementation, string, string, string) (releasedomain.ProxyImage, error)
}

func validateBackingConnectionMode(input apiTypes.BackingServiceCreate) error {
	switch input.ConnectionMode {
	case "", "direct":
		return nil
	case "managed":
		if input.Adapter == "postgres" && input.AdapterVersion == "16" {
			return nil
		}
		return errs.New(errs.KindValidationFailed, "Managed connection mode requires PostgreSQL 16")
	default:
		return errs.New(errs.KindValidationFailed, "connection mode must be direct or managed")
	}
}

func (service *CreationService) createManagedPostgres(
	ctx context.Context,
	input apiTypes.BackingServiceCreate,
	adapter adapters.Adapter,
	spec adapters.CreationSpec,
	bundle core.BlueprintBundle,
	snapshot workqueue.TaskSnapshot,
	serviceID string,
	capturedAt time.Time,
	selection etcd.BackingServiceCreation,
	resolved map[string]string,
) (taskdependencies.Prepared, error) {
	sources := service.managedPostgres
	if sources.Placement == nil || sources.LocalHost == nil || sources.ProxyImage == nil {
		return taskdependencies.Prepared{}, errs.New(errs.KindInternal, "Managed PostgreSQL creation is unavailable")
	}
	host, err := sources.LocalHost(ctx)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	images, err := service.selectManagedPostgresCreationImages(ctx, spec.Image, host, sources.ProxyImage)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	tools, err := postgres16protocol.CompiledManagedRelease()
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	spec.Image = images.PostgresReference
	prepared, err := PrepareManagedPostgresCreation(ctx, sources.Placement, ManagedPostgresCreationCapture{
		Claim: selection.Claim, PreparedAt: capturedAt, Project: selection.Project, ServiceID: serviceID, VolumeRoot: selection.VolumeRoot,
		EnvironmentRoot: service.environmentPool, EnvironmentPool: selection.Environment.NetworkPool,
		Consumer: ManagedPostgresConsumerNetwork{
			Name:     input.Zone.Name,
			Subnet:   input.Zone.Subnet,
			Internal: input.Zone.Internal,
		},
		Spec: spec, Images: images, Tools: tools, Entries: selection.Entries, Resolved: resolved,
	})
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	defer clear(prepared.Provision.Wire)
	environment, zone := prepared.Placement.Environment, prepared.Placement.Networks.Consumer
	desired := backingCreationDesiredService(input, adapter, spec, serviceID, zone.Desired.Name, &prepared.DataVolume)
	record, err := servicerecord.NewServiceRecord(environment.ID, desired, zone.Desired.ID)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	record.Runtime.PostgresToolsImage = prepared.Release.Release.Image
	projection, err := prepared.ComposeProjection(spec, record, selection.Entries)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	desiredInput, err := projectionrecord.NewEnvironmentDesiredInput(
		environment.ID,
		selection.Claim.RevisionID,
		selection.Claim.RenderGeneration,
		core.BlueprintDesiredInput{
			NormalizedCompose: projection.NormalizedCompose,
			NetworkPool:       environment.NetworkPool,
		},
	)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	captured, err := service.workInputs.PrepareManagedPostgresCreation(
		ctx,
		backingprovisionwork.ManagedPostgresCreationCapture{
			Environment: environment, TargetName: input.Name, Wire: prepared.Provision.Wire, File: prepared.Materialization,
			Deadline: acceptedaction.ExecutionDeadline(snapshot.Task, capturedAt, 930*time.Second),
		},
	)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	defer captured.Clear()
	selection.ManagedPlacement = &prepared.Placement
	selection.Environment, selection.Zone, selection.Service = environment, zone, record
	selection.Projection, selection.Work, selection.PostgresRelease = projection, captured, &prepared.Release
	return service.publishBackingServiceCreation(ctx, snapshot, capturedAt, bundle, desiredInput, selection)
}
