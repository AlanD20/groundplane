package backingservices

import (
	"bytes"
	"testing"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// BACK-16 covers the retained image and storage contract. Exercise rollback's
// separate desired render so it cannot replace the retained physical artifact.
func TestManagedPostgresRollbackDesiredRetainsFacadeAndDoesNotRerenderPhysicalWorkloads(t *testing.T) {
	capture, _ := managedPostgresCreationFixture(t)
	prepared, err := PrepareManagedPostgresCreation(t.Context(), &managedPostgresCreationPlacement{}, capture)
	if err != nil {
		t.Fatal(err)
	}
	plan := prepared.Provision.Basis
	environment, zone := prepared.Placement.Environment, prepared.Placement.Networks.Consumer
	service, err := services.NewServiceRecord(
		environment.ID,
		core.Service{ID: plan.ServiceID, Name: capture.Spec.ServiceName,
			Image: capture.Spec.Image, Adapter: "postgres", AdapterVersion: "16", Zones: []string{zone.Desired.Name}, Replicas: 1,
			Restart: "unless-stopped", Healthcheck: core.Healthcheck{Test: capture.Spec.HealthCommand}, Expose: capture.Spec.Expose,
			Mounts: []core.Mount{{Volume: plan.DataVolumeID, Mount: capture.Spec.MountPath}}},
		plan.ConsumerID,
	)
	if err != nil {
		t.Fatal(err)
	}
	projection, err := prepared.ComposeProjection(capture.Spec, service, capture.Entries)
	if err != nil {
		t.Fatal(err)
	}
	owned, err := environmentprojection.OwnedIdentitiesFromProjection(projection)
	if err != nil {
		t.Fatal(err)
	}
	desired, err := environmentprojection.NewEnvironmentDesiredInput(
		environment.ID,
		plan.TaskID,
		1,
		core.BlueprintDesiredInput{
			NormalizedCompose: projection.NormalizedCompose, NetworkPool: environment.NetworkPool,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	historical := postgresRollbackDesired{desired: desired, projection: projection, owned: owned}
	baseline := instanceRestoreDesiredBaseline{volumeDir: environment.VolumeDir}
	baseline.desired.Record.RenderGeneration = 2
	source := backingchange.ManagedPostgresRollbackSource{
		Forward: change.Plan{Environment: environment.ID, BackingProject: plan.ProjectID},
		Plan:    change.RollbackPlan{Request: change.RollbackRequest{ID: ids.New(ids.KindPlan)}},
	}
	taskID := ids.New(ids.KindTask)
	compiled, err := renderManagedRollbackDesired(t.Context(), baseline, historical, source, taskID)
	if err != nil {
		t.Fatal(err)
	}
	var artifact agentpb.ComposeArtifact
	if err := proto.Unmarshal(compiled.Projection.ComposeArtifact, &artifact); err != nil {
		t.Fatal(err)
	}
	if compiled.Desired.RevisionID != taskID || compiled.Desired.RenderGeneration != 3 ||
		compiled.Projection.RenderGeneration != 3 ||
		!bytes.Equal(compiled.Desired.Input.NormalizedCompose, projection.NormalizedCompose) ||
		compiled.Owned.Services[0] != owned.Services[0] ||
		compiled.Owned.Networks[0] != owned.Networks[0] ||
		compiled.Owned.Volumes[0] != owned.Volumes[0] ||
		compiled.Projection.VolumeMounts[0] != projection.VolumeMounts[0] ||
		compiled.Projection.DesiredServices[0].Desired.Image != capture.Spec.Image ||
		compiled.Projection.BackingRuntime != nil ||
		compiled.Projection.ManagedPostgresProvision != nil ||
		len(artifact.GetServices()) != 1 ||
		artifact.GetServices()[0].GetServiceId() != plan.ServiceID ||
		bytes.Equal(compiled.Projection.ComposeArtifact, projection.ComposeArtifact) ||
		!bytes.Equal(projection.ComposeArtifact, plan.Compose) {
		t.Fatal("rollback changed the restored logical Blueprint or asserted a new physical runtime")
	}
	repeated, err := renderManagedRollbackDesired(t.Context(), baseline, historical, source, taskID)
	if err != nil || !bytes.Equal(compiled.Projection.ComposeArtifact, repeated.Projection.ComposeArtifact) {
		t.Fatalf("same reviewed desired input did not render deterministically: %v", err)
	}
}
