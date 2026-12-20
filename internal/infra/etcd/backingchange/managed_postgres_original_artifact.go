package backingchange

import (
	"bytes"
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type ManagedPostgresOriginalArtifact struct {
	Artifact   []byte
	Conditions []keyvalue.Condition
}

// ReadManagedPostgresOriginalArtifact supplies the exact old applied physical
// configuration for the original restart, while retaining the owning restore
// Task's locked topology. It does not render a new candidate or issue Start.
func (repository *Repository) ReadManagedPostgresOriginalArtifact(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity,
) (ManagedPostgresOriginalArtifact, error) {
	var zero ManagedPostgresOriginalArtifact
	scope, err := repository.ReadManagedPostgresOriginalRecovery(ctx, ref, revision, replacement)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	return repository.readManagedPostgresOriginalArtifact(ctx, revision, scope)
}

func (repository *Repository) readManagedPostgresOriginalArtifact(ctx context.Context, revision int64,
	scope ManagedPostgresOriginalRecovery,
) (ManagedPostgresOriginalArtifact, error) {
	var zero ManagedPostgresOriginalArtifact
	original, plan := scope.Original, scope.Plan
	appliedKey := environmentprojection.EnvironmentComposeProjectionStorageKey(plan.Environment)
	postgresKey := backingpostgresruntime.Key(plan.Environment, plan.Service)
	rows, err := repository.readExact(ctx, revision, appliedKey, postgresKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] == nil {
		return zero, conflict("Managed PostgreSQL original start requires its retained applied Compose artifact")
	}
	applied, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(rows[0].Value)
	if err != nil || applied.EnvironmentID != plan.Environment ||
		applied.RenderGeneration != original.RenderGeneration ||
		len(applied.DesiredServices) != 1 ||
		applied.DesiredServices[0].Desired.ID != plan.Service ||
		applied.DesiredServices[0].BackingNetworkID != original.ConsumerNetwork.ID ||
		managedRollbackArtifactSHA(applied.ComposeArtifact) != original.PrimaryArtifactSHA256 ||
		!slices.ContainsFunc(applied.Volumes, func(volume environmentprojection.EnvironmentVolumeIdentity) bool {
			return volume.ID == original.Primary.DataVolumeID && volume.Key == original.Primary.DataVolumeKey
		}) {
		return zero, conflict("Managed PostgreSQL original start differs from the sealed retained primary artifact")
	}
	artifact := &agentpb.ComposeArtifact{}
	if proto.Unmarshal(applied.ComposeArtifact, artifact) != nil ||
		artifact.GetArtifactId() != original.PrimaryArtifactID ||
		artifact.GetAuthorizedVolumeDir() == "" {
		return zero, conflict("Managed PostgreSQL original start is missing the reviewed physical Compose identity")
	}
	var workload *agentpb.ComposeService
	for _, service := range artifact.GetServices() {
		if service.GetServiceId() == original.Primary.ServiceID &&
			service.GetComposeName() == original.Primary.ComposeName {
			if workload != nil {
				return zero, conflict("Managed PostgreSQL original start found duplicate physical workload ownership")
			}
			workload = service
		}
	}
	if workload == nil {
		return zero, conflict("Managed PostgreSQL original start found no exact physical workload")
	}
	if socket, err := postgres16protocol.SelectSocketVolume(artifact, workload); err != nil || socket == nil {
		return zero, conflict("Managed PostgreSQL original start requires its reviewed private socket")
	}
	postgresGuard := keyvalue.Condition{Key: postgresKey}
	if row := rows[1]; row != nil {
		runtime, err := backingpostgresruntime.Decode(row.Value)
		if err != nil || runtime.EnvironmentID != plan.Environment || runtime.ServiceID != plan.Service ||
			runtime.LocalImageID != original.Primary.ImageID || !bytes.Equal(runtime.Artifact, applied.ComposeArtifact) {
			return zero, conflict("Managed PostgreSQL original start found conflicting physical runtime ownership")
		}
		postgresGuard.ModRevision = row.ModRevision
	}
	guards, err := keyvalue.MergeExactGuards(scope.Conditions, []keyvalue.Condition{
		{Key: appliedKey, ModRevision: rows[0].ModRevision}, postgresGuard})
	if err != nil {
		return zero, err
	}
	return ManagedPostgresOriginalArtifact{Artifact: bytes.Clone(applied.ComposeArtifact), Conditions: guards}, nil
}
