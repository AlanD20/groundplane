package backingservices

import (
	"context"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/adapters"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	materialization "github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/composeidentity"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/internal/controller/desiredrevision"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresrelease"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/entries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/internal/infra/etcd/zones"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresConsumerNetwork struct {
	Name     string
	Subnet   string
	Internal bool
}

type ManagedPostgresCreationCapture struct {
	Claim           blueprints.EnvironmentBlueprintStageClaim
	PreparedAt      time.Time
	Project         hierarchy.ProjectRecord
	ServiceID       string
	VolumeRoot      string
	EnvironmentRoot netip.Prefix
	EnvironmentPool string
	Consumer        ManagedPostgresConsumerNetwork
	Spec            adapters.CreationSpec
	Images          backingrecords.ManagedPostgresPlacementImages
	Tools           postgres16protocol.ManagedReleaseIndex
	Entries         []entries.Record
	Resolved        map[string]string
}

type ManagedPostgresCreationPreparation struct {
	Placement       backingrecords.ManagedPostgresPlacement
	Provision       ManagedPostgresProvisionPlan
	Claims          []workexecution.Claim
	Materialization materialization.Record
	Release         backingpostgresrelease.Record
	DataVolume      core.Volume
}

type ManagedPostgresPlacementSource interface {
	PrepareManagedPostgresPlacement(context.Context, backingrecords.ManagedPostgresPlacementInput) (
		backingrecords.ManagedPostgresPlacement, error,
	)
}

// ComposeProjection publishes one logical Backing Service and its consumer
// network. Its private primary and proxy are owned by the sealed provision plan.
func (prepared ManagedPostgresCreationPreparation) ComposeProjection(
	spec adapters.CreationSpec,
	service services.ServiceRecord,
	entries []entries.Record,
) (environmentprojection.EnvironmentComposeProjection, error) {
	var zero environmentprojection.EnvironmentComposeProjection
	plan, environment, zone := prepared.Provision.Basis, prepared.Placement.Environment, prepared.Placement.Networks.Consumer
	volume := prepared.DataVolume
	if service.EnvironmentID != environment.ID || service.Desired.ID != plan.ServiceID ||
		service.Desired.Name != spec.ServiceName ||
		service.Desired.Image != spec.Image ||
		service.BackingNetworkID != zone.Desired.ID ||
		prepared.Release.ServiceID != plan.ServiceID ||
		prepared.Release.Release.DatabaseImage != spec.Image {
		return zero, invalidManagedPostgresCreation()
	}
	authored, err := composerender.MarshalNormalizedEnvironmentProject(
		backingDesiredComposeProject(spec, zone.Desired, &volume, environment),
	)
	if err != nil {
		return zero, err
	}
	projection := buildBackingServiceCreationProjection(
		environment.ID,
		plan.TaskID,
		composeidentity.Snapshot{Volumes: []composeidentity.Resource{{ID: volume.ID, Name: volume.Key}}},
		map[string]string{volume.Key: volume.Slug},
		[]environmentprojection.EnvironmentServiceVolumeMount{
			{ServiceID: plan.ServiceID, VolumeID: volume.ID, Target: spec.MountPath},
		},
		plan.Compose,
		authored,
		zone,
		service,
		entries,
	)
	plan.Compose = nil
	plan.Environment = slices.Clone(plan.Environment)
	projection.ManagedPostgresProvision = &plan
	if err := environmentprojection.ValidateEnvironmentProjection(projection, environmentprojection.EnvironmentArtifactCapturedRuntime); err != nil {
		return zero, err
	}
	return projection, nil
}

// PrepareManagedPostgresCreation joins initial placement, owned resources and
// protected configuration to the exact native provisioning input. The caller
// already owns the accepted action, desired stage and image selection. Join
// the placement CAS, claims and immutable inputs to the native publication
// before dispatching any host work.
func PrepareManagedPostgresCreation(ctx context.Context, source ManagedPostgresPlacementSource,
	capture ManagedPostgresCreationCapture,
) (ManagedPostgresCreationPreparation, error) {
	var zero ManagedPostgresCreationPreparation
	claim, spec := capture.Claim, capture.Spec
	taskLocator := claim.Locator
	taskLocator.ScopeKind, taskLocator.ScopeID = idempotency.IdempotencyScopePlatform, "-"
	if ctx == nil || source == nil || blueprints.ValidateEnvironmentBlueprintStageClaim(claim) != nil ||
		claim.SourceKind != blueprints.EnvironmentBlueprintSourceApply || claim.BaselineHeadRevision != 0 ||
		capture.PreparedAt.IsZero() || capture.PreparedAt.Before(claim.CreatedAt) ||
		claim.RenderGeneration != 1 || claim.TaskID != claim.RevisionID ||
		taskLocator.Method != http.MethodPost || taskLocator.Route != backingServiceCreateRoute ||
		claim.TaskLocator == nil || *claim.TaskLocator != taskLocator ||
		capture.Project.Kind != hierarchy.ProjectKindBacking || capture.Project.DeletionTaskID != "" ||
		ids.Validate(ids.KindService, capture.ServiceID) != nil || spec.Image != capture.Images.PostgresReference ||
		!postgres16protocol.ValidDatabaseImage(spec.Image) || spec.MountPath != backingchange.Postgres.DataPath() ||
		spec.VolumeSlug == "" || validateManagedPostgresBootstrap(capture) != nil {
		return zero, invalidManagedPostgresCreation()
	}
	allocator, err := desiredrevision.NewBlueprintIdentityAllocator(claim)
	if err != nil {
		return zero, err
	}
	environment, err := hierarchy.NewProvisioningEnvironment(capture.VolumeRoot, capture.Project, claim.EnvironmentID,
		"main", capture.EnvironmentPool, claim.TaskID, capture.PreparedAt)
	if err != nil {
		return zero, err
	}
	consumer, err := zones.NewRecord(environment.ID, core.Zone{
		ID: allocator.Named(ids.KindNetwork, "managed-postgres-consumer"), Name: capture.Consumer.Name,
		Subnet: capture.Consumer.Subnet, Internal: capture.Consumer.Internal,
		OwnerKind: core.ZoneOwnerBackingProject, OwnerID: capture.Project.ID,
	})
	if err != nil {
		return zero, err
	}
	tools := capture.Tools
	tools.Images = slices.Clone(tools.Images)
	tools.DatabaseImage = spec.Image
	if _, err := tools.Select(capture.Images.PostgresManifest.Architecture); err != nil {
		return zero, err
	}
	release, err := backingpostgresrelease.New(environment.ID, capture.ServiceID, tools)
	if err != nil {
		return zero, err
	}
	upstreamID := allocator.Named(ids.KindNetwork, "managed-postgres-private-upstream")
	placement, err := source.PrepareManagedPostgresPlacement(ctx, backingrecords.ManagedPostgresPlacementInput{
		Root: capture.EnvironmentRoot, Environment: environment, Consumer: consumer, UpstreamID: upstreamID, Images: capture.Images,
	})
	if err != nil {
		return zero, err
	}
	if placement.Environment != environment || placement.Images != capture.Images ||
		placement.Networks.Consumer != consumer ||
		placement.Placement.HostID != capture.Images.Host.HostID ||
		placement.Networks.Upstream.EnvironmentID != environment.ID ||
		placement.Networks.Upstream.Desired.ID != upstreamID ||
		placement.Networks.Upstream.Desired.Name != managedBackingUpstreamName(upstreamID) ||
		!placement.Networks.Upstream.Desired.Internal ||
		placement.Networks.Upstream.Desired.OwnerKind != core.ZoneOwnerBackingProject ||
		placement.Networks.Upstream.Desired.OwnerID != capture.Project.ID ||
		len(placement.Change.Conditions) == 0 ||
		len(placement.Change.Mutations) == 0 {
		return zero, invalidManagedPostgresCreation()
	}
	upstream, err := netip.ParsePrefix(placement.Networks.Upstream.Desired.Subnet)
	if err != nil {
		return zero, err
	}
	primaryID := allocator.Named(ids.KindService, "managed-postgres-primary")
	proxyID := allocator.Named(ids.KindService, "managed-postgres-proxy")
	volumeID := allocator.Named(ids.KindVolume, "managed-postgres-data")
	workID := allocator.Named(ids.KindWorkItem, "backing-create")
	file, descriptor, err := backingEnvironmentMaterialization(
		environment.ID,
		allocator.Named(ids.KindConfig, "compose-artifact"),
		workID,
		capture.Entries,
		capture.Resolved,
		allocator,
	)
	if err != nil {
		return zero, err
	}
	file.ServiceID, file.ServiceName = primaryID, "gp-db-instance-"+strings.ToLower(primaryID)
	file.Destination, err = entrymaterialization.GeneratedEnvDestination(environment.ID, file.ServiceName)
	if err != nil {
		return zero, err
	}
	if err := materialization.ValidateRecord(file, 1); err != nil {
		return zero, err
	}
	descriptor, err = materialization.BuildFileDescriptor(file, descriptor.ArtifactId)
	if err != nil {
		return zero, err
	}
	provision, err := CompileManagedPostgresProvision(ManagedPostgresProvisionCapture{
		PlanID: allocator.Named(ids.KindPlan, "execution-plan"), WorkItemID: workID,
		Placement: placement.Placement, VolumeRoot: capture.VolumeRoot,
		Architecture: capture.Images.PostgresManifest.Architecture, Variant: capture.Images.PostgresManifest.Variant,
		Topology: ManagedBackingTopologyInput{
			ServiceID: capture.ServiceID, Environment: environment, Adapter: "postgres", Version: "16", CandidateSpec: spec,
			Candidate: ManagedBackingRuntimeIdentity{
				ID: primaryID, ReleaseID: allocator.Named(ids.KindDeployment, "managed-postgres-primary-release"),
				VolumeID: volumeID, UpstreamIP: placement.Networks.PrimaryIP,
			},
			PostgresToolsImage: release.Release.Image, CandidateImageID: capture.Images.Postgres.LocalImageID,
			ConsumerZone: consumer.Desired, UpstreamNetworkID: upstreamID, UpstreamSubnet: upstream,
			ProxyID: proxyID, ProxyImageID: capture.Images.Envoy.LocalImageID, ProxyUpstreamIP: placement.Networks.ProxyIP,
			ProxyGeneration: 1, ProxyTargetRuntimeID: primaryID,
		},
		SpareIP: placement.Networks.SpareIP, Environment: descriptor,
	})
	if err != nil {
		return zero, err
	}
	if err := placement.VerifyProvision(provision.Basis); err != nil {
		return zero, err
	}
	return ManagedPostgresCreationPreparation{
		Placement: placement, Provision: provision, Claims: provision.Basis.Claims(), Materialization: file,
		Release: release, DataVolume: core.Volume{ID: volumeID, Key: managedBackingVolumeKey(volumeID), Slug: spec.VolumeSlug},
	}, nil
}

func validateManagedPostgresBootstrap(capture ManagedPostgresCreationCapture) error {
	if len(capture.Entries) == 0 || len(capture.Entries) != len(capture.Spec.Environment) ||
		len(capture.Entries) != len(capture.Resolved) || environmentpath.ValidateRoot(capture.VolumeRoot) != nil {
		return invalidManagedPostgresCreation()
	}
	declared := make(map[string]adapters.CreationEnvironment, len(capture.Entries))
	for _, entry := range capture.Spec.Environment {
		declared[entry.Name] = entry
	}
	resolved := make(map[string]struct{}, len(capture.Entries))
	for _, record := range capture.Entries {
		entry := record.Entry
		declaration, matched := declared[entry.Key]
		value, present := capture.Resolved[entry.ID]
		_, repeated := resolved[entry.ID]
		if entries.ValidateRecord(record) != nil || record.EnvironmentID != capture.Claim.EnvironmentID ||
			entry.Kind != core.EntryKindEnv || !entry.ExposesAll() || !matched || !present || value == "" || repeated ||
			entry.Encrypted() != declaration.Secret ||
			declaration.BootstrapKey == "" && (entry.Source.Kind != core.SourceLiteral ||
				value != declaration.Literal || entry.Source.Literal != value) ||
			declaration.BootstrapKey != "" && entry.Source.Kind != core.SourceSecretRef {
			return invalidManagedPostgresCreation()
		}
		delete(declared, entry.Key)
		resolved[entry.ID] = struct{}{}
	}
	return nil
}

func invalidManagedPostgresCreation() error {
	return errs.New(
		errs.KindValidationFailed,
		"Managed PostgreSQL requires its initial Backing creation claim and complete protected bootstrap configuration",
	)
}
