package backingservices

import (
	"context"
	"net/netip"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type DirectPostgresReplicationEndpointCapture struct {
	Owner      BackupOwner
	Target     executionplan.PostgresRecoveryCatalogTarget
	Subnet     netip.Prefix
	Conditions []keyvalue.Condition
}

// ReadDirectPostgresReplicationEndpointCapture binds the protected observation
// to an ordinary acknowledged Direct runtime at the review's fixed revision.
// Call while the original still only owns its consumer endpoint.
func (repository *Repository) ReadDirectPostgresReplicationEndpointCapture(ctx context.Context,
	source PostgresReplicationWriterFenceSource, volumeRoot string,
) (DirectPostgresReplicationEndpointCapture, error) {
	var zero DirectPostgresReplicationEndpointCapture
	if repository == nil || keyvalue.ValidateContext(ctx) != nil || source.Revision <= 0 ||
		source.WorkInput.Validate() != nil || ids.Validate(ids.KindHost, source.HostID) != nil ||
		source.Original.Target.ProjectID != source.ProjectID || source.Original.Target.EnvironmentID != source.EnvironmentID ||
		source.Original.Target.ServiceID != source.ServiceID {
		return zero, invalidPostgresReplicationWriterFenceSource()
	}
	if _, err := source.Original.Reference(source.WorkInput.ID); err != nil {
		return zero, err
	}
	owner, err := repository.ReadBackupOwner(ctx, source.ProjectID, source.Revision)
	if err != nil {
		return zero, err
	}
	if owner.ReadRevision != source.Revision || owner.EnvironmentID != source.EnvironmentID ||
		owner.ServiceID != source.ServiceID ||
		owner.Adapter != "postgres" ||
		owner.AdapterVersion != "16" ||
		!owner.OwnsRetainedVolume(source.Original.Target.DataVolumeID, source.Original.Target.DataVolumeKey) {
		return zero, invalidPostgresReplicationWriterFenceSource()
	}
	if _, managed, err := repository.FindManagedPostgresInstallation(ctx, owner); err != nil {
		return zero, err
	} else if managed {
		return zero, invalidPostgresReplicationWriterFenceSource()
	}
	current, artifact, artifactSHA, runtimeGuards, err := repository.readPostgresReplicationAppliedRuntime(
		ctx,
		owner,
		source.Original,
	)
	if err != nil {
		return zero, err
	}
	defer clear(current.Artifact)
	defer clear(artifact.CanonicalYaml)
	if !ordinaryDirectPostgresReplicationRuntime(source, current, artifact, artifactSHA) ||
		owner.Environment.VolumeDir != artifact.GetAuthorizedVolumeDir() ||
		executionplan.ValidateDirectBackingStorage(source.Original.Target, artifact, owner.BackingNetworkID) != nil {
		return zero, invalidPostgresReplicationWriterFenceSource()
	}
	reading := keyvalue.Condition{Key: backingpostgresruntime.Key(owner.EnvironmentID, owner.ServiceID)}
	for _, guard := range runtimeGuards {
		if guard.Key == reading.Key {
			reading = guard
			break
		}
	}
	subnet, zoneGuard, err := repository.readDirectPostgresReplicationConsumerZone(ctx, owner)
	if err != nil {
		return zero, err
	}
	at, err := ids.Timestamp(ids.KindPlan, source.WorkInput.ID)
	if err != nil || reading.ModRevision <= 0 {
		return zero, invalidPostgresReplicationWriterFenceSource()
	}
	inputID := ids.DeriveAt(ids.KindPlan, at, source.WorkInput.ID, "postgres-direct-replication-endpoint")
	rawPrior, priorRef, err := executionplan.CaptureBackingInstancePredecessor(inputID, volumeRoot,
		executionplan.BackingInstancePredecessorCapture{Target: source.Original.Target, HostID: source.HostID,
			ServingRevision: reading.ModRevision, ConsumerNetworkID: owner.BackingNetworkID, Applied: artifact})
	if err != nil {
		return zero, err
	}
	defer clear(rawPrior)
	target, err := executionplan.OpenPostgresRecoveryCatalogTarget(rawPrior, priorRef, volumeRoot)
	if err != nil {
		return zero, err
	}
	conditions, err := keyvalue.MergeExactGuards(owner.Conditions, append(runtimeGuards, zoneGuard,
		keyvalue.Condition{Key: ManagedPostgresInstallationKey(owner.ProjectID)}))
	if err != nil {
		return zero, err
	}
	return DirectPostgresReplicationEndpointCapture{
		Owner:      owner,
		Target:     target,
		Subnet:     subnet,
		Conditions: conditions,
	}, nil
}

func ordinaryDirectPostgresReplicationRuntime(
	source PostgresReplicationWriterFenceSource,
	current backingpostgresruntime.Record,
	artifact *agentpb.ComposeArtifact,
	artifactSHA string,
) bool {
	if current.Restoral != nil || artifact == nil || len(artifact.GetServices()) != 1 {
		return false
	}
	target := source.Original.Target
	if provision := current.Provisioning; provision != nil {
		return provision.ManagedProvision == nil && provision.Attempt.Executor.HostID == source.HostID &&
			provision.Attempt.Input.ID == target.AppliedPlanID && provision.RenderGeneration == target.RenderGeneration &&
			provision.Observation.ContainerID == target.ContainerID && provision.ArtifactSHA256 == artifactSHA
	}
	if deploy := current.Deployment; deploy != nil {
		return deploy.Executor.HostID == source.HostID && deploy.RenderGeneration == target.RenderGeneration
	}
	return false
}

func (repository *Repository) readDirectPostgresReplicationConsumerZone(ctx context.Context, owner BackupOwner,
) (netip.Prefix, keyvalue.Condition, error) {
	var zero netip.Prefix
	projection, found, err := blueprints.ReadCurrentProjection(
		ctx,
		repository.store,
		owner.EnvironmentID,
		owner.ReadRevision,
	)
	if err != nil {
		return zero, keyvalue.Condition{}, err
	}
	if !found || projection.ReadRevision != owner.ReadRevision || projection.Revision <= 0 ||
		len(projection.Record.DesiredZones) != 1 || projection.Record.ManagedPostgresProvision != nil {
		return zero, keyvalue.Condition{}, invalidPostgresReplicationWriterFenceSource()
	}
	zone := projection.Record.DesiredZones[0]
	subnet, err := netip.ParsePrefix(zone.Desired.Subnet)
	guard := keyvalue.Condition{
		Key:         blueprints.EnvironmentBlueprintHeadKey(owner.EnvironmentID),
		ModRevision: projection.Revision,
	}
	if err != nil || zone.EnvironmentID != owner.EnvironmentID || zone.Desired.ID != owner.BackingNetworkID ||
		zone.Desired.OwnerKind != core.ZoneOwnerBackingProject || zone.Desired.OwnerID != owner.ProjectID ||
		!executionplan.ValidManagedPostgresAdoptionSubnet(subnet) || subnet.String() != zone.Desired.Subnet ||
		!slices.Contains(owner.Conditions, guard) {
		return zero, keyvalue.Condition{}, invalidPostgresReplicationWriterFenceSource()
	}
	return subnet, guard, nil
}

func validDirectPostgresReplicationWork(item workexecution.Item, source PostgresReplicationWriterFenceSource) bool {
	return item.Validate() == nil && item.ID == source.WorkID && item.TaskID == source.TaskID &&
		item.Operation == workexecution.BackingChange &&
		item.TargetID == source.ServiceID &&
		item.Input != nil &&
		*item.Input == source.WorkInput &&
		item.Placement == (workexecution.Placement{Executor: workexecution.Agent, HostID: source.HostID}) &&
		item.AttemptNumber == 0 &&
		item.Phase == workexecution.Ready &&
		slices.Contains(item.Claims, workexecution.Claim{ScopeID: source.EnvironmentID}) &&
		slices.Contains(item.Claims, workexecution.Claim{ScopeID: source.ServiceID})
}
