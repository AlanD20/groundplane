package backingservices

import (
	"context"
	"math"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// NewDirectMySQLRestoreRuntimeReviewer reads the deployed MySQL Compose and
// protected configuration at the original Review/Apply MVCC revision. The
// read-only observer must prove the original generation or a positive census.
func NewDirectMySQLRestoreRuntimeReviewer(
	store directRestoreSnapshotReader,
	releases *releasequeries.Reader,
	sources *runtimeconfiguration.Repository,
	volumeRoot string,
	observe DirectBackingRestoreObserver,
	resolve ResolveBackingRestoreImage,
) (InstanceRestoreRuntimeReviewer, error) {
	if store == nil || releases == nil || sources == nil || observe == nil || resolve == nil {
		return nil, errs.New(errs.KindInternal, "Direct MySQL restore reviewer dependencies are incomplete")
	}
	if err := environmentpath.ValidateRoot(volumeRoot); err != nil {
		return nil, err
	}
	return func(ctx context.Context, request InstanceRestoreRuntimeRequest) (InstanceRestoreRuntimeReview, error) {
		owner := request.Owner
		if ctx == nil || owner.ReadRevision <= 0 || owner.Adapter != "mysql" || owner.AdapterVersion != "8.4" {
			return InstanceRestoreRuntimeReview{}, invalidDirectMySQLRestoreReview()
		}
		desired, found, err := blueprints.ReadCurrentProjection(ctx, store, owner.EnvironmentID, owner.ReadRevision)
		if err != nil {
			return InstanceRestoreRuntimeReview{}, err
		}
		if !found {
			return InstanceRestoreRuntimeReview{}, invalidDirectMySQLRestoreReview()
		}
		applied, found, err := releases.GetAppliedProjectionAt(ctx, owner.EnvironmentID, owner.ReadRevision)
		if err != nil {
			return InstanceRestoreRuntimeReview{}, err
		}
		if !found {
			return InstanceRestoreRuntimeReview{}, invalidDirectMySQLRestoreReview()
		}
		configuration, configRevision, err := sources.ReadAcknowledged(ctx, owner.EnvironmentID, owner.ReadRevision)
		if err != nil {
			return InstanceRestoreRuntimeReview{}, err
		}
		return reviewAcknowledgedDirectMySQL(
			ctx,
			request,
			desired,
			applied,
			configuration,
			configRevision,
			volumeRoot,
			observe,
			resolve,
		)
	}, nil
}

func reviewAcknowledgedDirectMySQL(ctx context.Context, request InstanceRestoreRuntimeRequest,
	desired, applied keyvalue.Versioned[environmentprojection.EnvironmentComposeProjection],
	configuration runtimeconfiguration.Snapshot, configRevision int64, volumeRoot string,
	observe DirectBackingRestoreObserver, resolve ResolveBackingRestoreImage,
) (InstanceRestoreRuntimeReview, error) {
	var zero InstanceRestoreRuntimeReview
	owner, wanted, incumbent := request.Owner, desired.Record, applied.Record
	if desired.ReadRevision != owner.ReadRevision || desired.Revision <= 0 || desired.Revision > owner.ReadRevision ||
		applied.ReadRevision != owner.ReadRevision || applied.Revision <= 0 || applied.Revision > owner.ReadRevision ||
		configRevision <= 0 || configRevision > owner.ReadRevision ||
		wanted.EnvironmentID != owner.EnvironmentID || incumbent.EnvironmentID != owner.EnvironmentID ||
		len(wanted.DesiredServices) != 1 || len(wanted.DesiredZones) != 1 || len(wanted.Volumes) != 1 ||
		wanted.RenderGeneration == 0 || incumbent.RenderGeneration == 0 {
		return zero, invalidDirectMySQLRestoreReview()
	}
	generation := max(wanted.RenderGeneration, incumbent.RenderGeneration)
	if generation == math.MaxUint64 {
		return zero, invalidDirectMySQLRestoreReview()
	}
	service, zone, volume := wanted.DesiredServices[0], wanted.DesiredZones[0], wanted.Volumes[0]
	if service.EnvironmentID != owner.EnvironmentID || service.Desired.ID != owner.ServiceID ||
		service.Desired.Adapter != owner.Adapter || service.Desired.AdapterVersion != owner.AdapterVersion ||
		service.BackingNetworkID != owner.BackingNetworkID || zone.EnvironmentID != owner.EnvironmentID ||
		zone.Desired.ID != owner.BackingNetworkID || !owner.OwnsRetainedVolume(volume.ID, volume.Key) ||
		len(service.Desired.Mounts) != 1 || service.Desired.Mounts[0].Volume != volume.ID {
		return zero, invalidDirectMySQLRestoreReview()
	}
	source := incumbent.BackingRuntime
	if source == nil || source.Adapter != "mysql" || source.Restore != nil || source.Rollback != nil ||
		source.Attempt.Outcome != workexecution.Succeeded {
		return zero, invalidDirectMySQLRestoreReview()
	}
	artifact, workload, err := environmentprojection.SelectBackingRuntime(incumbent, owner.ServiceID)
	if err != nil {
		return zero, err
	}
	if len(artifact.GetServices()) != 1 || len(artifact.GetNetworks()) != 1 ||
		artifact.GetNetworks()[0].GetNetworkId() != owner.BackingNetworkID || workload.GetPostgresToolsImage() != "" ||
		artifact.GetAuthorizedVolumeDir() != owner.Environment.VolumeDir {
		return zero, invalidDirectMySQLRestoreReview()
	}
	if err := executionplan.ValidateDirectBackingStorage(backingchange.FenceTarget{
		Engine: backingchange.MySQL, ImageID: source.LocalImageID, ProjectID: owner.ProjectID, EnvironmentID: owner.EnvironmentID,
		ServiceID: owner.ServiceID, ComposeName: workload.GetComposeName(), DataVolumeID: volume.ID, DataVolumeKey: volume.Key,
	}, artifact, owner.BackingNetworkID); err != nil {
		return zero, err
	}
	image, err := captureBackingRestoreImage(
		ctx,
		service.Desired,
		workload,
		source.LocalImageID,
		"mysql",
		"8.4",
		resolve,
	)
	if err != nil {
		return zero, err
	}
	file, err := captureDirectRestoreFile(wanted, configuration, request.CandidateArtifactID)
	if err != nil {
		return zero, err
	}
	containerID := source.Observation.ContainerID
	if source.MySQLRestore != nil {
		containerID = source.MySQLRestore.Candidate.ContainerID
	}
	observed, err := captureDirectBackingPredecessor(
		ctx,
		request,
		applied.Revision,
		backingchange.MySQL,
		directBackingGeneration{
			HostID: source.Attempt.Executor.HostID, PlanID: source.Attempt.Input.ID, ContainerID: containerID,
			ImageID: source.LocalImageID, RenderGeneration: source.RenderGeneration,
		},
		artifact,
		workload,
		volume,
		volumeRoot,
		observe,
	)
	if err != nil {
		return zero, err
	}
	if len(observed.Conditions) == 0 {
		return zero, invalidDirectMySQLRestoreReview()
	}
	runtime, err := RenderDirectInstanceRestoreCompose(request, InstanceRestoreDirectProfile{
		Service: service.Desired, Zone: zone.Desired, RenderGeneration: generation + 1,
		Image: image, LocalImageID: source.LocalImageID, Files: []*agentpb.MaterializeFile{file},
	})
	if err != nil {
		return zero, err
	}
	guards, err := keyvalue.MergeExactGuards([]keyvalue.Condition{
		{Key: blueprints.EnvironmentBlueprintHeadKey(owner.EnvironmentID), ModRevision: desired.Revision},
		{
			Key:         environmentprojection.EnvironmentComposeProjectionStorageKey(owner.EnvironmentID),
			ModRevision: applied.Revision,
		},
		{Key: runtimeconfiguration.HeadKey(owner.EnvironmentID), ModRevision: configRevision},
	}, observed.Conditions)
	if err != nil {
		return zero, err
	}
	return InstanceRestoreRuntimeReview{ProjectID: owner.ProjectID, ReadRevision: owner.ReadRevision,
		Mode: backingchange.Direct, Maintenance: true, Predecessor: observed, Compose: runtime, Conditions: guards}, nil
}

func invalidDirectMySQLRestoreReview() error {
	return errs.New(
		errs.KindStateConflict,
		"Direct MySQL restore requires the exact acknowledged serving artifact, configuration and predecessor",
	)
}
