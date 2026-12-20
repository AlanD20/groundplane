package backingservices

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"slices"
	"strconv"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"gopkg.in/yaml.v3"
)

type PostgresReplicationWriterFenceSource struct {
	ProjectID     string
	EnvironmentID string
	ServiceID     string
	HostID        string
	Revision      int64
	Original      backingchange.PostgresReplicationRuntimePin
	TaskID        string
	WorkID        string
	WorkInput     workexecution.Input
}

// ReadPostgresReplicationWriterFenceBinding derives the original serving
// endpoint solely from acknowledged runtime facts at the Work's fixed view.
// The new private replication bridge is outside this endpoint authority.
func (repository *Repository) ReadPostgresReplicationWriterFenceBinding(
	ctx context.Context,
	source PostgresReplicationWriterFenceSource,
) (backingchange.PostgresReplicationWriterFenceBinding, []keyvalue.Condition, error) {
	var zero backingchange.PostgresReplicationWriterFenceBinding
	target := source.Original.Target
	if repository == nil || ctx == nil || source.Revision <= 0 ||
		ids.Validate(ids.KindHost, source.HostID) != nil || ids.Validate(ids.KindService, source.ServiceID) != nil ||
		source.ProjectID != target.ProjectID || source.EnvironmentID != target.EnvironmentID {
		return zero, nil, invalidPostgresReplicationWriterFenceSource()
	}
	if _, err := source.Original.Reference(target.AppliedPlanID); err != nil {
		return zero, nil, err
	}
	owner, err := repository.ReadBackupOwner(ctx, source.ProjectID, source.Revision)
	if err != nil {
		return zero, nil, err
	}
	if owner.ReadRevision != source.Revision || owner.EnvironmentID != source.EnvironmentID ||
		owner.ServiceID != source.ServiceID ||
		owner.Adapter != "postgres" ||
		owner.AdapterVersion != "16" ||
		!owner.OwnsRetainedVolume(target.DataVolumeID, target.DataVolumeKey) {
		return zero, nil, invalidPostgresReplicationWriterFenceSource()
	}
	installed, managed, err := repository.FindManagedPostgresInstallation(ctx, owner)
	if err != nil {
		return zero, nil, err
	}
	current, artifact, artifactSHA, runtimeGuards, err := repository.readPostgresReplicationAppliedRuntime(
		ctx,
		owner,
		source.Original,
	)
	if err != nil {
		return zero, nil, err
	}
	defer clear(current.Artifact)
	defer clear(artifact.GetCanonicalYaml())
	var binding backingchange.PostgresReplicationWriterFenceBinding
	guards := owner.Conditions
	if managed {
		binding, err = managedPostgresReplicationWriterFenceBinding(source, owner, installed, artifact, artifactSHA)
		guards = installed.Conditions
	} else if ordinaryDirectPostgresReplicationRuntime(source, current, artifact, artifactSHA) {
		return repository.readDirectPostgresReplicationEndpoint(ctx, source, owner, artifact, artifactSHA, runtimeGuards)
	} else {
		binding, err = directPostgresReplicationWriterFenceBinding(source, owner, current, artifact, artifactSHA)
		guards = append(slices.Clone(guards), keyvalue.Condition{Key: ManagedPostgresInstallationKey(owner.ProjectID)})
	}
	if err != nil {
		return zero, nil, err
	}
	guards, err = keyvalue.MergeExactGuards(guards, runtimeGuards)
	if err != nil {
		return zero, nil, err
	}
	return binding, guards, nil
}

func (repository *Repository) readPostgresReplicationAppliedRuntime(ctx context.Context, owner BackupOwner,
	source backingchange.PostgresReplicationRuntimePin,
) (backingpostgresruntime.Record, *agentpb.ComposeArtifact, string, []keyvalue.Condition, error) {
	var zero backingpostgresruntime.Record
	target := source.Target
	keys := []string{environmentprojection.EnvironmentComposeProjectionStorageKey(owner.EnvironmentID),
		backingpostgresruntime.Key(owner.EnvironmentID, owner.ServiceID)}
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Revision: owner.ReadRevision, Keys: keys})
	if err != nil {
		return zero, nil, "", nil, err
	}
	if read == nil || read.ReadRevision != owner.ReadRevision || len(read.Values) != len(keys) {
		return zero, nil, "", nil, invalidPostgresReplicationWriterFenceSource()
	}
	defer keyvalue.ClearValues(read.Values)
	guards := make([]keyvalue.Condition, len(keys))
	for index, row := range read.Values {
		if row == nil || row.Key != keys[index] || row.ModRevision <= 0 || row.ModRevision > owner.ReadRevision {
			return zero, nil, "", nil, invalidPostgresReplicationWriterFenceSource()
		}
		guards[index] = keyvalue.Condition{Key: row.Key, ModRevision: row.ModRevision}
	}
	applied, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(read.Values[0].Value)
	if err != nil {
		return zero, nil, "", nil, err
	}
	defer clear(applied.ComposeArtifact)
	current, err := backingpostgresruntime.Decode(read.Values[1].Value)
	if err != nil {
		return zero, nil, "", nil, err
	}
	if current.EnvironmentID != owner.EnvironmentID || current.ServiceID != owner.ServiceID ||
		applied.EnvironmentID != owner.EnvironmentID ||
		current.LocalImageID != target.ImageID ||
		len(applied.DesiredServices) != 1 ||
		applied.DesiredServices[0].Desired.ID != owner.ServiceID ||
		applied.DesiredServices[0].BackingNetworkID != owner.BackingNetworkID ||
		!slices.ContainsFunc(applied.Volumes, func(volume environmentprojection.EnvironmentVolumeIdentity) bool {
			return volume.ID == target.DataVolumeID && volume.Key == target.DataVolumeKey
		}) {
		clear(current.Artifact)
		return zero, nil, "", nil, invalidPostgresReplicationWriterFenceSource()
	}
	if current.Deployment != nil && current.Restoral == nil {
		acknowledged, err := repository.readOrdinaryPostgresPatchAcknowledgement(
			ctx,
			owner,
			current,
			guards[1].ModRevision,
		)
		if err != nil {
			clear(current.Artifact)
			return zero, nil, "", nil, err
		}
		guards = append(guards, acknowledged)
	} else if !bytes.Equal(current.Artifact, applied.ComposeArtifact) {
		clear(current.Artifact)
		return zero, nil, "", nil, invalidPostgresReplicationWriterFenceSource()
	}
	artifact, workload, err := backingpostgresruntime.Select(current)
	if err != nil || workload.GetServiceId() != target.ServiceID || workload.GetComposeName() != target.ComposeName ||
		artifact.GetAuthorizedVolumeDir() == "" {
		clear(current.Artifact)
		return zero, nil, "", nil, invalidPostgresReplicationWriterFenceSource()
	}
	if !matchesPostgresReplicationAppliedWorkload(workload, target) {
		clear(current.Artifact)
		return zero, nil, "", nil, invalidPostgresReplicationWriterFenceSource()
	}
	digest := sha256.Sum256(current.Artifact)
	return current, artifact, hex.EncodeToString(digest[:]), guards, nil
}

func matchesPostgresReplicationAppliedWorkload(
	workload *agentpb.ComposeService,
	target backingchange.FenceTarget,
) bool {
	expected := map[string]string{
		"com.groundplane.managed": "true", "com.groundplane.kind": "service", "com.groundplane.project-id": target.ProjectID,
		"com.groundplane.environment-id": target.EnvironmentID, "com.groundplane.service-id": target.ServiceID,
		"com.groundplane.plan-id": target.AppliedPlanID, "com.groundplane.render-generation": strconv.FormatUint(target.RenderGeneration, 10),
	}
	matched := make(map[string]bool, len(expected))
	for _, pair := range workload.GetExpectedLabels() {
		if value, ok := expected[pair.GetKey()]; ok {
			if pair.GetValue() != value || matched[pair.GetKey()] {
				return false
			}
			matched[pair.GetKey()] = true
		}
	}
	return len(matched) == len(expected)
}

func managedPostgresReplicationWriterFenceBinding(source PostgresReplicationWriterFenceSource, owner BackupOwner,
	installed ManagedPostgresInstallationSnapshot, artifact *agentpb.ComposeArtifact, artifactSHA string,
) (backingchange.PostgresReplicationWriterFenceBinding, error) {
	var zero backingchange.PostgresReplicationWriterFenceBinding
	topology := installed.Installation.Topology
	if installed.ReadRevision != owner.ReadRevision || installed.Revision <= 0 ||
		installed.Reference.Validate() != nil ||
		topology.HostID != source.HostID ||
		topology.ServiceID != owner.ServiceID ||
		topology.Primary != source.Original.Target ||
		topology.PrimaryStorage != source.Original.Storage ||
		topology.PrimaryArtifactID != artifact.GetArtifactId() ||
		topology.PrimaryArtifactSHA256 != artifactSHA ||
		topology.ConsumerNetwork.ID != owner.BackingNetworkID ||
		!postgresReplicationArtifactContainsNetwork(artifact, topology.UpstreamNetwork.ID) &&
			!managedPostgresReplicationArtifactUsesEndpoint(artifact, topology) {
		return zero, invalidPostgresReplicationWriterFenceSource()
	}
	return postgresReplicationWriterFenceBinding(
		backingchange.Managed,
		topology.UpstreamNetwork.ID,
		topology.UpstreamNetwork.DockerID,
		topology.PrimaryEndpointID,
		topology.Route.Upstream,
		installed.Reference,
	)
}

func managedPostgresReplicationArtifactUsesEndpoint(
	artifact *agentpb.ComposeArtifact,
	topology backingchange.ManagedPostgresTopology,
) bool {
	physical, err := networkname.New(topology.UpstreamNetwork.ID)
	if err != nil {
		return false
	}
	// Managed Compose attaches to a network created outside the artifact.
	// Its exact external declaration and service address are in the sealed YAML.
	var document struct {
		Services map[string]struct {
			Networks map[string]struct {
				Address string `yaml:"ipv4_address"`
			} `yaml:"networks"`
		} `yaml:"services"`
		Networks map[string]struct {
			Name     string `yaml:"name"`
			External bool   `yaml:"external"`
		} `yaml:"networks"`
	}
	if yaml.Unmarshal(artifact.GetCanonicalYaml(), &document) != nil {
		return false
	}
	for key, attachment := range document.Services[topology.Primary.ComposeName].Networks {
		network := document.Networks[key]
		if network.External && network.Name == physical && attachment.Address == topology.Route.Upstream.String() {
			return true
		}
	}
	return false
}

func directPostgresReplicationWriterFenceBinding(source PostgresReplicationWriterFenceSource, owner BackupOwner,
	current backingpostgresruntime.Record, artifact *agentpb.ComposeArtifact, artifactSHA string,
) (backingchange.PostgresReplicationWriterFenceBinding, error) {
	var zero backingchange.PostgresReplicationWriterFenceBinding
	target := source.Original.Target
	name, err := networkname.New(owner.BackingNetworkID)
	if err != nil || target.ServiceID != owner.ServiceID ||
		!postgresReplicationArtifactContainsNetwork(artifact, owner.BackingNetworkID) {
		return zero, invalidPostgresReplicationWriterFenceSource()
	}
	var published *environmentprojection.BackingRuntimeReceipt
	var started executionplan.StartedBackingPostgresCandidate
	switch {
	case current.Restore != nil && current.Restore.Restore != nil && current.Restore.Restore.Plan.Mode == backingchange.Direct:
		published = current.Restore
		started = published.Restore.Witness.Observation.Candidate
	case current.RuntimeChange != nil && current.RuntimeChange.RuntimeChange != nil &&
		current.RuntimeChange.RuntimeChange.Plan.Mode == backingchange.Direct:
		published = current.RuntimeChange
		started = published.RuntimeChange.Restarted.Serving.Candidate
	}
	if published != nil {
		prepared := started.Prepared
		storage := backingchange.PostgresStorageIdentity{Device: prepared.DataDevice, Inode: prepared.DataInode}
		address, err := netip.ParseAddr(started.Address)
		if err != nil || published.Attempt.Result == nil || published.Attempt.Executor.HostID != source.HostID ||
			started.Network != name ||
			prepared.ContainerID != target.ContainerID ||
			prepared.LocalImageID != target.ImageID ||
			!started.StartedAt.Equal(target.StartedAt) ||
			prepared.ArtifactID != artifact.GetArtifactId() ||
			published.ArtifactSHA256 != artifactSHA ||
			prepared.DataVolumeID != target.DataVolumeID ||
			storage != source.Original.Storage ||
			hex.EncodeToString(prepared.ConfigSHA256[:]) != source.Original.ConfigHash {
			return zero, invalidPostgresReplicationWriterFenceSource()
		}
		return postgresReplicationWriterFenceBinding(backingchange.Direct, owner.BackingNetworkID, started.NetworkID,
			started.EndpointID, address, *published.Attempt.Result)
	}
	if current.Rollback != nil && current.Rollback.Rollback != nil {
		proof := current.Rollback
		rollback := proof.Rollback
		started := rollback.Witness.Request.Original
		address, err := netip.ParseAddr(started.Address)
		if err != nil || proof.Attempt.Result == nil || proof.Attempt.Executor.HostID != source.HostID ||
			rollback.Witness.Request.NetworkName != name ||
			started.ContainerID != target.ContainerID ||
			started.LocalImageID != target.ImageID ||
			!started.StartedAt.Equal(target.StartedAt) ||
			started.ArtifactSHA256 != artifactSHA ||
			rollback.Original.AppliedArtifactID != artifact.GetArtifactId() ||
			rollback.Original.Target.DataVolumeID != target.DataVolumeID ||
			started.Storage != source.Original.Storage {
			return zero, invalidPostgresReplicationWriterFenceSource()
		}
		return postgresReplicationWriterFenceBinding(backingchange.Direct, owner.BackingNetworkID, started.NetworkID,
			started.EndpointID, address, *proof.Attempt.Result)
	}
	return zero, errs.New(
		errs.KindStrategyNotImplemented,
		"Direct PostgreSQL writer fence requires a durable consumer endpoint observation for this serving incarnation",
	)
}

func postgresReplicationArtifactContainsNetwork(artifact *agentpb.ComposeArtifact, networkID string) bool {
	name, err := networkname.New(networkID)
	if err != nil {
		return false
	}
	return slices.ContainsFunc(artifact.GetNetworks(), func(network *agentpb.ComposeNetwork) bool {
		return network.GetNetworkId() == networkID && network.GetDockerName() == name
	})
}

func postgresReplicationWriterFenceBinding(mode backingchange.ConnectionMode,
	network, networkID, endpointID string, address netip.Addr, authority workexecution.Input,
) (backingchange.PostgresReplicationWriterFenceBinding, error) {
	endpoint := backingchange.PostgresReplicationEndpoint{
		Network:    network,
		NetworkID:  networkID,
		EndpointID: endpointID,
		Address:    address,
	}
	if endpoint.Validate() != nil || authority.Validate() != nil {
		return backingchange.PostgresReplicationWriterFenceBinding{}, invalidPostgresReplicationWriterFenceSource()
	}
	return backingchange.PostgresReplicationWriterFenceBinding{Mode: mode, Serving: endpoint, Authority: authority}, nil
}

func invalidPostgresReplicationWriterFenceSource() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL replication writer fence requires the exact acknowledged primary artifact, storage and serving endpoint",
	)
}
