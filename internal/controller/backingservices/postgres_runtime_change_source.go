package backingservices

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type postgresRuntimeChangeRuntimeReader interface {
	GetPostgresRuntimeAt(
		context.Context,
		string,
		string,
		int64,
	) (keyvalue.Versioned[backingpostgresruntime.Record], bool, error)
}

type postgresRuntimeChangeInstallationReader interface {
	FindManagedPostgresInstallation(
		context.Context,
		backingrecords.BackupOwner,
	) (backingrecords.ManagedPostgresInstallationSnapshot, bool, error)
}

type postgresRuntimeChangePlacement interface {
	Resolve(context.Context, string, int64, ...workexecution.Operation) (hostplacement.Snapshot, error)
}

type PostgresRuntimeChangePrimary struct {
	Applied    *agentpb.ComposeArtifact
	Source     backingchange.PostgresReplicationRuntimePin
	Placement  hostplacement.Snapshot
	Managed    *backingrecords.ManagedPostgresInstallationSnapshot
	Conditions []keyvalue.Condition
}

type PostgresRuntimeChangePrimaryReader struct {
	store         directRestoreSnapshotReader
	runtimes      postgresRuntimeChangeRuntimeReader
	installations postgresRuntimeChangeInstallationReader
	placement     postgresRuntimeChangePlacement
	channel       directBackingGenerationChannel
}

func NewPostgresRuntimeChangePrimaryReader(
	store directRestoreSnapshotReader,
	runtimes postgresRuntimeChangeRuntimeReader,
	installations postgresRuntimeChangeInstallationReader,
	placement postgresRuntimeChangePlacement,
	channel directBackingGenerationChannel,
) (*PostgresRuntimeChangePrimaryReader, error) {
	if store == nil || runtimes == nil || installations == nil || placement == nil || channel == nil {
		return nil, errs.New(
			errs.KindInternal,
			"PostgreSQL runtime change needs acknowledged runtime and Agent observation",
		)
	}
	return &PostgresRuntimeChangePrimaryReader{
		store:         store,
		runtimes:      runtimes,
		installations: installations,
		placement:     placement,
		channel:       channel,
	}, nil
}

// Read binds the acknowledged applied runtime to the exact running process
// and mounted data directory observed by the selected authenticated Agent.
func (reader *PostgresRuntimeChangePrimaryReader) Read(ctx context.Context, owner backingrecords.BackupOwner) (
	PostgresRuntimeChangePrimary, error,
) {
	var zero PostgresRuntimeChangePrimary
	if reader == nil || ctx == nil || owner.ReadRevision <= 0 || owner.Adapter != "postgres" ||
		owner.AdapterVersion != "16" ||
		len(owner.Conditions) == 0 {
		return zero, invalidPostgresRuntimeChangeReview()
	}
	serving, found, err := reader.runtimes.GetPostgresRuntimeAt(
		ctx,
		owner.EnvironmentID,
		owner.ServiceID,
		owner.ReadRevision,
	)
	if err != nil {
		return zero, err
	}
	if !found || serving.ReadRevision != owner.ReadRevision || serving.Revision <= 0 ||
		serving.Revision > owner.ReadRevision {
		return zero, invalidPostgresRuntimeChangeReview()
	}
	defer clear(serving.Record.Artifact)
	applied, workload, err := backingpostgresruntime.Select(serving.Record)
	if err != nil {
		return zero, err
	}
	primary := PostgresRuntimeChangePrimary{Applied: applied}
	keep := false
	defer func() {
		if !keep {
			clear(applied.CanonicalYaml)
		}
	}()
	installation, managed, err := reader.installations.FindManagedPostgresInstallation(ctx, owner)
	if err != nil {
		return zero, err
	}
	installationGuards := []keyvalue.Condition{{Key: backingrecords.ManagedPostgresInstallationKey(owner.ProjectID)}}
	if managed {
		primary.Managed = &installation
		installationGuards = installation.Conditions
	}
	volume, err := reader.readPrimaryDataVolume(ctx, owner, applied, workload)
	if err != nil {
		return zero, err
	}
	hostID, expected, target, err := postgresRuntimeChangePrimaryTarget(
		owner,
		serving.Record,
		applied,
		workload,
		volume,
		primary.Managed,
	)
	if err != nil {
		return zero, err
	}
	primary.Placement, err = reader.placement.Resolve(ctx, hostID, owner.ReadRevision, workexecution.BackingChange)
	if err != nil {
		return zero, err
	}
	if primary.Placement.Identity.HostID != hostID || primary.Placement.ReadRevision != owner.ReadRevision ||
		len(primary.Placement.Conditions) == 0 {
		return zero, invalidPostgresRuntimeChangeReview()
	}
	probe := target.GetPostgresGenerationProbe()
	var discovered *agentpb.PostgresGenerationObservation
	if probe.ContainerId == "" {
		// A patch acknowledgement can predate an exact container ID.
		// Freeze the single acknowledged workload before requesting storage.
		discovered, err = reader.observePrimary(ctx, primary.Placement, target)
		if err != nil {
			return zero, err
		}
		probe.ContainerId = discovered.GetContainerId()
	}
	probe.ReplicationSource = &agentpb.PostgresReplicationSourceVolume{
		VolumeId:  volume.VolumeId,
		VolumeKey: volume.ComposeName,
	}
	observed, err := reader.observePrimary(ctx, primary.Placement, target)
	if err != nil {
		return zero, err
	}
	if discovered != nil && (!observed.GetStartedAt().AsTime().Equal(discovered.GetStartedAt().AsTime()) ||
		observed.GetRestartPolicy() != discovered.GetRestartPolicy() || observed.GetMaximumRestartRetries() != discovered.GetMaximumRestartRetries()) {
		return zero, invalidPostgresRuntimeChangeReview()
	}
	evidence := observed.GetReplicationSource()
	primary.Source = backingchange.PostgresReplicationRuntimePin{
		Target: backingchange.FenceTarget{
			Engine:           backingchange.Postgres,
			ContainerID:      observed.GetContainerId(),
			ImageID:          observed.GetLocalImageId(),
			StartedAt:        observed.GetStartedAt().AsTime(),
			ProjectID:        owner.ProjectID,
			EnvironmentID:    owner.EnvironmentID,
			ServiceID:        workload.GetServiceId(),
			ComposeName:      workload.GetComposeName(),
			AppliedPlanID:    target.Workloads[0].PlanId,
			RenderGeneration: target.Workloads[0].RenderGeneration,
			DataVolumeID:     volume.VolumeId,
			DataVolumeKey:    volume.ComposeName,
			RestartPolicy: backingchange.RestartPolicy{
				Name:              observed.GetRestartPolicy(),
				MaximumRetryCount: int(observed.GetMaximumRestartRetries()),
			},
		},
		Storage: backingchange.PostgresStorageIdentity{
			Device: evidence.GetDataDevice(),
			Inode:  evidence.GetDataInode(),
		},
		ConfigHash: hex.EncodeToString(evidence.GetConfigSha256()),
	}
	if _, err := primary.Source.Reference(target.Workloads[0].PlanId); err != nil {
		return zero, err
	}
	if primary.Source.Target.RestartPolicy.Name != "unless-stopped" ||
		!expected.IsZero() && !expected.Equal(primary.Source.Target.StartedAt) ||
		managed && (primary.Source.Target != installation.Installation.Topology.Primary ||
			primary.Source.Storage != installation.Installation.Topology.PrimaryStorage) {
		return zero, invalidPostgresRuntimeChangeReview()
	}
	primary.Conditions, err = native.JoinPostgresCredentialReadConditions(
		owner.Conditions,
		installationGuards,
		primary.Placement.Conditions,
		[]keyvalue.Condition{
			{Key: backingpostgresruntime.Key(owner.EnvironmentID, owner.ServiceID), ModRevision: serving.Revision},
		},
	)
	if err != nil {
		return zero, err
	}
	if err := keyvalue.CheckExactConditions(ctx, reader.store, primary.Conditions, 0); err != nil {
		return zero, err
	}
	keep = true
	return primary, nil
}

func (reader *PostgresRuntimeChangePrimaryReader) readPrimaryDataVolume(
	ctx context.Context,
	owner backingrecords.BackupOwner,
	artifact *agentpb.ComposeArtifact,
	workload *agentpb.ComposeService,
) (*agentpb.ComposeVolume, error) {
	volumes := artifact.GetVolumes()
	if len(volumes) == 1 {
		return volumes[0], nil
	}
	if len(volumes) == 0 {
		return nil, invalidPostgresRuntimeChangeReview()
	}
	wanted, err := readPostgresDataVolume(ctx, reader.store, owner, artifact, workload)
	if err != nil {
		return nil, err
	}
	for _, volume := range volumes {
		if volume.GetVolumeId() == wanted.ID && volume.GetComposeName() == wanted.Key {
			return volume, nil
		}
	}
	return nil, invalidPostgresRuntimeChangeReview()
}

func postgresRuntimeChangePrimaryTarget(owner backingrecords.BackupOwner, record backingpostgresruntime.Record,
	artifact *agentpb.ComposeArtifact, workload *agentpb.ComposeService, volume *agentpb.ComposeVolume,
	managed *backingrecords.ManagedPostgresInstallationSnapshot,
) (string, time.Time, *agentpb.ServiceObservationTarget, error) {
	if artifact.GetAuthorizedVolumeDir() != owner.Environment.VolumeDir ||
		artifact.GetOwnerId() != owner.EnvironmentID ||
		!owner.OwnsRetainedVolume(volume.GetVolumeId(), volume.GetComposeName()) {
		return "", time.Time{}, nil, invalidPostgresRuntimeChangeReview()
	}
	plan, generation := postgresRuntimeChangeAppliedContext(workload)
	if err := executionplan.ValidateCapturedArtifact(plan, generation, artifact); err != nil {
		return "", time.Time{}, nil, err
	}
	host, expectedPlan, container, expectedGeneration := directPostgresAppliedIdentity(record)
	var startedAt time.Time
	if receipt := record.RuntimeChange; receipt != nil && receipt.RuntimeChange != nil && managed == nil {
		native := receipt.RuntimeChange.Restarted.Serving.Candidate
		host, expectedPlan, container, expectedGeneration = receipt.Attempt.Executor.HostID, receipt.RuntimeChange.Plan.ID,
			native.Prepared.ContainerID, receipt.RenderGeneration
		startedAt = native.StartedAt
	}
	if managed != nil {
		topology := managed.Installation.Topology
		digest := sha256.Sum256(record.Artifact)
		if managed.ReadRevision != owner.ReadRevision || topology.PrimaryArtifactID != artifact.GetArtifactId() ||
			topology.PrimaryArtifactSHA256 != hex.EncodeToString(
				digest[:],
			) || topology.Primary.ServiceID != workload.GetServiceId() ||
			topology.Primary.ImageID != record.LocalImageID || topology.Primary.DataVolumeID != volume.VolumeId ||
			topology.Primary.DataVolumeKey != volume.ComposeName {
			return "", time.Time{}, nil, invalidPostgresRuntimeChangeReview()
		}
		host, expectedPlan, container, expectedGeneration = topology.HostID, topology.Primary.AppliedPlanID,
			topology.Primary.ContainerID, topology.Primary.RenderGeneration
		startedAt = topology.Primary.StartedAt
	} else if workload.GetServiceId() != owner.ServiceID {
		return "", time.Time{}, nil, invalidPostgresRuntimeChangeReview()
	}
	if ids.Validate(ids.KindHost, host) != nil || expectedPlan != "" && plan != expectedPlan ||
		generation != expectedGeneration {
		return "", time.Time{}, nil, invalidPostgresRuntimeChangeReview()
	}
	role, release := "backing", ""
	if workload.GetRole() == agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_RECREATE_SINGLETON {
		role = "singleton"
		for _, label := range workload.GetExpectedLabels() {
			if label.GetKey() == "com.groundplane.release-id" {
				release = label.GetValue()
				break
			}
		}
	}
	return host, startedAt, &agentpb.ServiceObservationTarget{
		EnvironmentId: owner.EnvironmentID,
		ServiceId:     workload.GetServiceId(),
		RuntimeRole:   role,
		ReleaseId:     release,
		Workloads: []*agentpb.ServiceWorkloadObservation{{
			PlanId: plan, RenderGeneration: generation, ComposeName: workload.GetComposeName(),
		}},
		PostgresGenerationProbe: &agentpb.PostgresGenerationProbe{
			ArtifactId:     artifact.GetArtifactId(),
			ProjectId:      owner.ProjectID,
			ComposeProject: artifact.GetProjectName(),
			ContainerId:    container,
			LocalImageId:   record.LocalImageID,
		},
	}, nil
}

func (reader *PostgresRuntimeChangePrimaryReader) observePrimary(ctx context.Context, selected hostplacement.Snapshot,
	target *agentpb.ServiceObservationTarget,
) (*agentpb.PostgresGenerationObservation, error) {
	targets := []*agentpb.ServiceObservationTarget{target}
	result, err := reader.channel.ObserveServicesForProcess(
		ctx,
		selected.Identity.AgentID,
		selected.Identity.Generation,
		selected.ProcessGeneration,
		targets,
	)
	if err != nil {
		return nil, err
	}
	request := &agentpb.ObserveServices{RequestId: result.GetRequestId(), Targets: targets}
	if err := serviceobservation.ValidateResult(request, result); err != nil {
		return nil, err
	}
	row := result.GetObservations()[0]
	if row.GetPostgresGeneration() == nil || len(row.GetContainers()) != 1 ||
		!slices.Contains([]string{"healthy", "none"}, row.GetContainers()[0].GetHealth()) ||
		row.GetContainers()[0].GetState() != "running" {
		return nil, invalidPostgresRuntimeChangeReview()
	}
	return row.GetPostgresGeneration(), nil
}
