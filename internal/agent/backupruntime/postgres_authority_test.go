package backupruntime

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/docker/postgres16execution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestManagedAttachPostgresBackupAndRestoreUseCapturedPrimary(t *testing.T) {
	capture, fact, artifact, _ := managedPostgresInstanceAuthorityFixture(t)
	postgres := capture.GetInstance().GetPostgres()
	primary := postgres.GetManagedPrimary()
	const database, role = "application", "application_role"
	capture.Source = &agentpb.BackupCaptureAuthority_Postgres{Postgres: &agentpb.BackupPostgresCaptureAuthority{
		DatabaseServiceId: fact.GetServiceId(), DatabaseName: database, RoleName: role,
		ManagedReleaseIndex: postgres.GetManagedReleaseIndex(), ManagedPrimary: primary,
	}}
	restore := &agentpb.BackupRestoreAuthority{
		Source: &agentpb.BackupRestoreAuthority_Postgres{Postgres: &agentpb.BackupPostgresRestoreAuthority{
			DatabaseServiceId: fact.GetServiceId(), DatabaseName: database, RoleName: role,
			ManagedReleaseIndex: postgres.GetManagedReleaseIndex(), ManagedPrimary: primary,
		}},
	}
	for _, trial := range []struct {
		name string
		step *agentpb.BackupStepAuthority
	}{
		{name: "backup", step: &agentpb.BackupStepAuthority{Operation: &agentpb.BackupStepAuthority_Capture{Capture: capture}}},
		{name: "restore", step: &agentpb.BackupStepAuthority{Operation: &agentpb.BackupStepAuthority_Restore{Restore: restore}}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			authority, err := postgresSourceAuthority(
				trial.step,
				[]*agentpb.BackupServiceFact{fact},
				[]*agentpb.ComposeArtifact{artifact},
			)
			if err != nil || authority.selection.Labels["com.groundplane.service-id"] != primary.GetServiceId() ||
				authority.serviceID != fact.GetServiceId() || authority.database != database || authority.role != role {
				t.Fatalf("select sealed scope and runtime: %v", err)
			}
			container := postgres16execution.Container{ID: primary.GetContainerId(), ImageID: primary.GetImageId(),
				StartedAt: primary.GetStartedAt().AsTime()}
			observation, err := postgresContainerCheckpoint(authority, container)
			if err != nil || observation.GetServiceId() != fact.GetServiceId() ||
				!proto.Equal(observation.GetDatabaseStartedAt(), primary.GetStartedAt()) {
				t.Fatalf("observe captured primary under the logical Backing Service: %v", err)
			}
			for _, changed := range []postgres16execution.Container{
				{ID: strings.Repeat("c", 64), ImageID: container.ImageID, StartedAt: container.StartedAt},
				{ID: container.ID, ImageID: strings.Repeat("c", 64), StartedAt: container.StartedAt},
				{ID: container.ID, ImageID: container.ImageID, StartedAt: container.StartedAt.Add(time.Nanosecond)},
			} {
				if observation, err := postgresContainerCheckpoint(authority, changed); err == nil ||
					observation != nil {
					t.Fatal("foreign or restarted container satisfied the captured primary")
				}
			}
		})
	}
}
