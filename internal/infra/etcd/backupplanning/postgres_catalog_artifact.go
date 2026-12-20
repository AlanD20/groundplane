package backupplanning

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentfence"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// OpenAcknowledgedPostgresRecoveryArtifact returns owned, protected bytes
// from the current native serving record. The authenticated channel supplies
// executor and process identity and seals the bytes before sending them.
func (planner *Planner) OpenAcknowledgedPostgresRecoveryArtifact(
	ctx context.Context,
	executor workexecution.Identity,
	process [16]byte,
	volumeRoot string,
	request executionplan.PostgresRecoveryCatalogRequest,
) ([]byte, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return nil, err
	}
	if planner == nil || planner.store == nil || executor.Validate() != nil ||
		executor.Executor != workexecution.Agent ||
		process == [16]byte{} ||
		executor.HostID != request.Target.Predecessor.HostID ||
		request.Target.Validate(volumeRoot) != nil {
		return nil, invalidPostgresReplacementCatalog()
	}
	target := request.Target.Predecessor.Target
	logicalServiceID := target.ServiceID
	if request.Target.Managed.InstallationRevision != 0 {
		logicalServiceID = request.Target.Managed.Topology.ServiceID
	}
	owners, err := backingservices.NewRepository(planner.store)
	if err != nil {
		return nil, err
	}
	owner, err := owners.ReadBackupOwner(ctx, target.ProjectID, 0)
	if err != nil {
		return nil, err
	}
	if owner.ReadRevision < request.ReadRevision || owner.EnvironmentID != target.EnvironmentID ||
		owner.ServiceID != logicalServiceID || !owner.OwnsRetainedVolume(target.DataVolumeID, target.DataVolumeKey) {
		return nil, invalidPostgresReplacementCatalog()
	}
	if request.ManagedAdoptionConsumerSubnet.IsValid() {
		if _, installed, err := owners.FindManagedPostgresInstallation(ctx, owner); err != nil {
			return nil, err
		} else if installed {
			return nil, invalidPostgresReplacementCatalog()
		}
		if err := planner.requireCurrentPostgresAdoptionNetwork(ctx, owner, request.ManagedAdoptionConsumerSubnet); err != nil {
			return nil, err
		}
	}
	snapshot := &restoreSnapshot{
		fixedSnapshotStore: fixedSnapshotStore{store: planner.store, revision: owner.ReadRevision},
		conditions:         make(map[string]int64),
	}
	if _, err := environmentfence.LoadOrdinary(ctx, snapshot, owner.EnvironmentID, owner.ReadRevision); err != nil {
		return nil, err
	}
	authority, err := readDatabaseReplacementRuntime(ctx, snapshot, owner)
	if err != nil {
		return nil, err
	}
	approved := DatabaseReplacementInventoryRequest{ReadRevision: request.ReadRevision, Authority: authority}
	if !validPostgresReplacementAuthority(approved) || !postgresReplacementTargetMatches(authority, request.Target) ||
		authority.RuntimeSHA256 != request.RuntimeSHA256.String() || authority.IntentRevision != request.IntentRevision ||
		authority.IntentSHA256 != request.IntentSHA256.String() {
		return nil, invalidPostgresReplacementCatalog()
	}
	runtimeKey := backingpostgresruntime.Key(owner.EnvironmentID, owner.ServiceID)
	read, err := snapshot.GetMany(
		ctx,
		keyvalue.GetManyRequest{Keys: []string{workqueue.ExecutorKey(executor), runtimeKey}},
	)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(read.Values)
	active, retained := read.Values[0], read.Values[1]
	if active == nil || retained == nil || retained.ModRevision != authority.RuntimeRevision ||
		sha256.Sum256(retained.Value) != [32]byte(request.RuntimeSHA256) {
		return nil, invalidPostgresReplacementCatalog()
	}
	bound, err := workqueue.DecodeExecutor(active.Value)
	if err != nil || bound.Identity != executor || bound.ProcessGeneration != process ||
		!bound.Allows(workexecution.BackingChange) ||
		request.Target.Managed.InstallationRevision != 0 && !bound.BackingPostgresManaged {
		return nil, errs.New(
			errs.KindAgentReadinessChanged,
			"PostgreSQL recovery catalog executor is no longer authorized",
		)
	}
	record, err := backingpostgresruntime.Decode(retained.Value)
	if err != nil {
		return nil, err
	}
	defer clear(record.Artifact)
	return exactAcknowledgedPostgresCatalogBytes(record, executor.HostID, request)
}

func exactAcknowledgedPostgresCatalogBytes(record backingpostgresruntime.Record, hostID string,
	request executionplan.PostgresRecoveryCatalogRequest,
) ([]byte, error) {
	prior := request.Target.Predecessor
	target := prior.Target
	digest := sha256.Sum256(record.Artifact)
	if request.Target.Managed.InstallationRevision != 0 {
		topology := request.Target.Managed.Topology
		if len(record.Artifact) == 0 || len(record.Artifact) > executionplan.MaximumPlanBytes ||
			hostID != topology.HostID ||
			record.EnvironmentID != target.EnvironmentID ||
			record.ServiceID != topology.ServiceID ||
			record.LocalImageID != target.ImageID ||
			hex.EncodeToString(digest[:]) != topology.PrimaryArtifactSHA256 {
			return nil, invalidPostgresReplacementCatalog()
		}
		artifact, workload, err := backingpostgresruntime.Select(record)
		if err != nil || artifact.GetArtifactId() != topology.PrimaryArtifactID ||
			workload.GetServiceId() != target.ServiceID ||
			workload.GetComposeName() != target.ComposeName ||
			artifact.GetAuthorizedVolumeDir() != prior.AuthorizedVolumeDirectory {
			return nil, invalidPostgresReplacementCatalog()
		}
		return slices.Clone(record.Artifact), nil
	}
	if len(record.Artifact) == 0 || len(record.Artifact) > executionplan.MaximumPlanBytes ||
		record.EnvironmentID != target.EnvironmentID || record.ServiceID != target.ServiceID || record.LocalImageID != target.ImageID ||
		hex.EncodeToString(
			digest[:],
		) != prior.AppliedArtifactSHA256 || !postgresCatalogServingHostMatches(record, hostID, target.ContainerID) ||
		record.RuntimeChange != nil && !postgresCatalogRuntimeChangeMatches(record, prior) {
		return nil, invalidPostgresReplacementCatalog()
	}
	return slices.Clone(record.Artifact), nil
}

func postgresCatalogServingHostMatches(record backingpostgresruntime.Record, hostID, containerID string) bool {
	switch {
	case record.Restoral != nil:
		return record.Restoral.Predecessor.HostID == hostID && record.Restoral.Original.ContainerID == containerID
	case record.Provisioning != nil:
		return record.Provisioning.Attempt.Executor.HostID == hostID &&
			record.Provisioning.Observation.ContainerID == containerID
	case record.Restore != nil:
		return record.Restore.Attempt.Executor.HostID == hostID &&
			record.Restore.Restore.Witness.Observation.Candidate.Prepared.ContainerID == containerID
	case record.RuntimeChange != nil && record.RuntimeChange.RuntimeChange != nil:
		current := record.RuntimeChange
		return current.Attempt.Executor.HostID == hostID &&
			current.RuntimeChange.Restarted.Serving.Candidate.Prepared.ContainerID == containerID
	case record.Rollback != nil:
		return record.Rollback.Attempt.Executor.HostID == hostID &&
			record.Rollback.Rollback.Witness.Request.Original.ContainerID == containerID
	case record.ManagedRollback != nil:
		return record.ManagedRollback.Attempt.Executor.HostID == hostID &&
			record.ManagedRollback.ManagedRollback.Assignment.Started.OriginalContainerID == containerID
	case record.Deployment != nil:
		return record.Deployment.Executor.HostID == hostID
	default:
		return false
	}
}

// The runtime record has already reopened its terminal evidence. Match the
// protected request to the same container boot and retained Compose volume,
// including the observed restart policy that differs from the staged artifact.
func postgresCatalogRuntimeChangeMatches(
	record backingpostgresruntime.Record,
	prior backingchange.DirectPredecessor,
) bool {
	source, target := record.RuntimeChange, prior.Target
	proof := source.RuntimeChange
	if proof == nil || proof.Plan.Mode != backingchange.Direct || proof.ManagedEndpoint != nil ||
		proof.Plan.Environment != target.EnvironmentID || proof.Plan.BackingProject != target.ProjectID ||
		proof.Plan.Service != target.ServiceID || proof.Plan.ID != target.AppliedPlanID ||
		source.RenderGeneration != target.RenderGeneration || source.Attempt.Executor.HostID != prior.HostID ||
		source.ArtifactSHA256 != prior.AppliedArtifactSHA256 ||
		prior.ConsumerNetworkID != proof.RestartGrant.OriginalGrant.Basis.Fence.Intent.Binding.Serving.Network {
		return false
	}
	started := proof.Restarted.Serving.Candidate
	activeStart := started.StartedAt
	if record.Restoral != nil {
		activeStart = record.Restoral.Original.StartedAt
	}
	candidate := started.Prepared
	if !target.StartedAt.Equal(activeStart) || target.RestartPolicy != proof.Restarted.Policy ||
		candidate.ContainerID != target.ContainerID || candidate.LocalImageID != target.ImageID ||
		candidate.ArtifactID != prior.AppliedArtifactID || candidate.DataVolumeID != target.DataVolumeID ||
		proof.Plan.CandidateVolume != target.DataVolumeID {
		return false
	}
	artifact := &agentpb.ComposeArtifact{}
	return proto.Unmarshal(record.Artifact, artifact) == nil &&
		artifact.GetArtifactId() == candidate.ArtifactID && artifact.GetAuthorizedVolumeDir() == prior.AuthorizedVolumeDirectory &&
		len(artifact.GetServices()) == 1 && artifact.GetServices()[0].GetServiceId() == target.ServiceID &&
		artifact.GetServices()[0].GetComposeName() == target.ComposeName &&
		slices.ContainsFunc(artifact.GetVolumes(), func(volume *agentpb.ComposeVolume) bool {
			return volume.GetVolumeId() == target.DataVolumeID && volume.GetComposeName() == target.DataVolumeKey &&
				volume.GetDockerName() == candidate.DataDockerName
		})
}
