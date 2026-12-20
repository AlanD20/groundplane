package backingservices

import (
	"slices"
	"strings"
	"testing"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPostgresReplicationWriterFenceSelectsOnlyTheInstalledManagedPrimary(t *testing.T) {
	installed, _ := managedPromotionFixture(t)
	installed.ReadRevision, installed.Revision = 42, 40
	topology := installed.Installation.Topology
	owner := BackupOwner{ReadRevision: installed.ReadRevision, Record: Record{
		ProjectID: topology.Primary.ProjectID, EnvironmentID: topology.Primary.EnvironmentID, ServiceID: topology.ServiceID,
		BackingNetworkID: topology.ConsumerNetwork.ID,
	}}
	source := PostgresReplicationWriterFenceSource{ProjectID: owner.ProjectID, EnvironmentID: owner.EnvironmentID,
		ServiceID: owner.ServiceID, HostID: topology.HostID, Revision: owner.ReadRevision,
		Original: change.PostgresReplicationRuntimePin{
			Target:     topology.Primary,
			Storage:    topology.PrimaryStorage,
			ConfigHash: strings.Repeat("c", 64),
		}}
	artifact := replicationFenceArtifactFixture(
		t,
		topology.PrimaryArtifactID,
		topology.ConsumerNetwork.ID,
		topology.UpstreamNetwork.ID,
	)
	binding, err := managedPostgresReplicationWriterFenceBinding(
		source,
		owner,
		installed,
		artifact,
		topology.PrimaryArtifactSHA256,
	)
	if err != nil || binding.Mode != change.Managed || binding.Authority != installed.Reference ||
		binding.Serving.Network != topology.UpstreamNetwork.ID || binding.Serving.NetworkID != topology.UpstreamNetwork.DockerID ||
		binding.Serving.EndpointID != topology.PrimaryEndpointID || binding.Serving.Address != topology.Route.Upstream {
		t.Fatalf("installed primary upstream was not selected exactly: %+v %v", binding, err)
	}
	for _, mutate := range []func(*PostgresReplicationWriterFenceSource, *ManagedPostgresInstallationSnapshot, *agentpb.ComposeArtifact){
		func(source *PostgresReplicationWriterFenceSource, _ *ManagedPostgresInstallationSnapshot, _ *agentpb.ComposeArtifact) {
			source.HostID = ids.New(ids.KindHost)
		},
		func(source *PostgresReplicationWriterFenceSource, _ *ManagedPostgresInstallationSnapshot, _ *agentpb.ComposeArtifact) {
			source.Original.Storage.Inode++
		},
		func(_ *PostgresReplicationWriterFenceSource, installed *ManagedPostgresInstallationSnapshot, _ *agentpb.ComposeArtifact) {
			installed.ReadRevision++
		},
		func(_ *PostgresReplicationWriterFenceSource, _ *ManagedPostgresInstallationSnapshot, artifact *agentpb.ComposeArtifact) {
			artifact.ArtifactId = ids.New(ids.KindConfig)
		},
		func(_ *PostgresReplicationWriterFenceSource, _ *ManagedPostgresInstallationSnapshot, artifact *agentpb.ComposeArtifact) {
			artifact.Networks = slices.Delete(artifact.Networks, 1, 2)
		},
	} {
		badSource, badInstalled, badArtifact := source, installed, proto.CloneOf(artifact)
		mutate(&badSource, &badInstalled, badArtifact)
		if _, err := managedPostgresReplicationWriterFenceBinding(badSource, owner, badInstalled, badArtifact, topology.PrimaryArtifactSHA256); err == nil {
			t.Fatal("foreign primary evidence selected a Managed disconnect")
		}
	}
}

func TestPostgresReplicationWriterFenceRequiresRetainedDirectEndpointObservation(t *testing.T) {
	installed, _ := managedPromotionFixture(t)
	topology := installed.Installation.Topology
	owner := BackupOwner{Record: Record{ServiceID: topology.ServiceID, BackingNetworkID: topology.ConsumerNetwork.ID}}
	target := topology.Primary
	target.ServiceID = owner.ServiceID
	source := PostgresReplicationWriterFenceSource{HostID: topology.HostID,
		Original: change.PostgresReplicationRuntimePin{
			Target:     target,
			Storage:    topology.PrimaryStorage,
			ConfigHash: strings.Repeat("c", 64),
		}}
	artifact := replicationFenceArtifactFixture(t, topology.PrimaryArtifactID, owner.BackingNetworkID)
	current := backingpostgresruntime.Record{Provisioning: &environmentprojection.BackingRuntimeReceipt{}}
	_, err := directPostgresReplicationWriterFenceBinding(
		source,
		owner,
		current,
		artifact,
		topology.PrimaryArtifactSHA256,
	)
	if kind, ok := errs.KindOf(err); !ok || kind != errs.KindStrategyNotImplemented {
		t.Fatalf("Direct provisioning without endpoint evidence should fail closed: %v", err)
	}
	current.Provisioning = nil
	result := workexecution.Input{ID: target.AppliedPlanID, SHA256: strings.Repeat("b", 64)}
	current.Rollback = &environmentprojection.BackingRuntimeReceipt{
		Attempt: workexecution.Attempt{Executor: workexecution.Identity{HostID: topology.HostID}, Result: &result},
		Rollback: &environmentprojection.BackingRollbackRuntimeReceipt{
			Original: change.DirectPredecessor{Target: target, AppliedArtifactID: artifact.ArtifactId},
			Witness: environmentprojection.BackingPostgresRollbackWitness{
				Request: environmentprojection.BackingPostgresRollbackServing{
					NetworkName: artifact.Networks[0].DockerName, Original: environmentprojection.BackingPostgresRollbackStarted{
						ContainerID: target.ContainerID, LocalImageID: target.ImageID, StartedAt: target.StartedAt,
						Storage: source.Original.Storage, ArtifactSHA256: topology.PrimaryArtifactSHA256, NetworkID: topology.ConsumerNetwork.DockerID,
						EndpointID: topology.ConsumerEndpointID, Address: topology.ConsumerIP.String(),
					},
				},
			},
		},
	}
	binding, err := directPostgresReplicationWriterFenceBinding(
		source,
		owner,
		current,
		artifact,
		topology.PrimaryArtifactSHA256,
	)
	if err != nil || binding.Mode != change.Direct || binding.Authority != result ||
		binding.Serving.EndpointID != topology.ConsumerEndpointID {
		t.Fatalf("exact retained Direct rollback endpoint was not selected: %+v %v", binding, err)
	}
	current.Rollback.Rollback.Witness.Request.Original.Storage.Inode++
	if _, err := directPostgresReplicationWriterFenceBinding(source, owner, current, artifact, topology.PrimaryArtifactSHA256); err == nil {
		t.Fatal("old Direct endpoint proof was accepted for another storage inode")
	}
}

func replicationFenceArtifactFixture(t *testing.T, artifactID string, networkIDs ...string) *agentpb.ComposeArtifact {
	t.Helper()
	artifact := &agentpb.ComposeArtifact{ArtifactId: artifactID}
	for _, id := range networkIDs {
		name, err := networkname.New(id)
		if err != nil {
			t.Fatal(err)
		}
		artifact.Networks = append(artifact.Networks, &agentpb.ComposeNetwork{NetworkId: id, DockerName: name})
	}
	return artifact
}
