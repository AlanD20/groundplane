package executionplan

import (
	"bytes"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// BAK-18: a consumer stop before the candidate import grant or verification
// before all stop receipts would let a Restore skip a cutover prerequisite.
func TestPostgresRestoreGrantsImportBeforeStoppingConsumers(t *testing.T) {
	database := validBackupServiceFactFixture(ids.New(ids.KindBackingService))
	consumer := validBackupServiceFactFixture(ids.New(ids.KindService))
	digest := bytes.Repeat([]byte{0xaa}, 32)
	evidence := &agentpb.BackupArtifactEvidence{SourceSizeBytes: 4096, SourceSha256: digest}
	step := &agentpb.BackupStepAuthority{
		StepDigest: digest, ConsumerServiceIds: []string{consumer.ServiceId},
		Operation: &agentpb.BackupStepAuthority_Restore{Restore: &agentpb.BackupRestoreAuthority{
			PointId: testBackupPointID, ExpectedEvidence: evidence,
			Source: &agentpb.BackupRestoreAuthority_Postgres{Postgres: &agentpb.BackupPostgresRestoreAuthority{
				DatabaseServiceId: database.ServiceId, ManagedReleaseIndex: archiveTestRelease(t),
			}},
		}},
	}
	observed := &agentpb.BackupPostgresContainerObserved{
		ServiceId: database.ServiceId, ContainerId: strings.Repeat("a", 64), RepositoryDigest: digest,
		ObservedLabelCount: database.RequiredLabelCount, ObservedLabelsSha256: database.RequiredLabelsSha256,
		ObservationSha256: digest, DatabaseImageIdSha256: database.LocalImageIdSha256,
	}
	state := &agentpb.BackupRestoreResume{
		CheckpointSequence:  2,
		PrecedingCheckpoint: &agentpb.CheckpointFence{AuthorityDigest: digest, DedupeKeyModRevision: 2},
		Phase:               agentpb.BackupRestorePhase_BACKUP_RESTORE_PHASE_TARGET_PREPARATION,
		Cursor:              &agentpb.BackupRestoreCursor{ObjectAttempt: 1},
		DatabaseProgress:    &agentpb.BackupDatabaseRestoreProgress{PostgresObserved: observed},
		Checkpoint: &agentpb.BackupRestoreResume_PostgresContainerObserved{
			PostgresContainerObserved: observed,
		},
	}
	services := []*agentpb.BackupServiceFact{database, consumer}
	advance := func(report *agentpb.BackupWorkCheckpointRequest) {
		t.Helper()
		if err := advancePostgresRestore(state, step, services, report); err != nil {
			t.Fatal(err)
		}
		state.CheckpointSequence++
		state.PrecedingCheckpoint.DedupeKeyModRevision++
		if !validPostgresRestoreResume(state, step) {
			t.Fatalf("cannot resume after checkpoint %d", state.CheckpointSequence)
		}
		if err := validateDatabaseWorkProgress(state, step, services); err != nil {
			t.Fatal(err)
		}
	}
	serviceCheckpoint := func(phase agentpb.BackupServicePhase) *agentpb.BackupWorkCheckpointRequest {
		return &agentpb.BackupWorkCheckpointRequest{
			Checkpoint: &agentpb.BackupWorkCheckpointRequest_PostgresServiceProgress{
				PostgresServiceProgress: &agentpb.BackupPostgresServiceProgress{
					ServiceId: consumer.ServiceId, Phase: phase, ObservationSha256: digest,
				},
			},
		}
	}
	stop := serviceCheckpoint(agentpb.BackupServicePhase_BACKUP_SERVICE_PHASE_STOP_INTENT)
	if err := advancePostgresRestore(state, step, services, stop); err == nil {
		t.Fatal("stop granted before candidate import")
	}
	execID := strings.Repeat("b", 64)
	apply := &agentpb.BackupWorkCheckpointRequest{
		Checkpoint: &agentpb.BackupWorkCheckpointRequest_PostgresRestoreApplyStart{
			PostgresRestoreApplyStart: &agentpb.BackupPostgresRestoreApplyStartCheckpoint{
				PointId: testBackupPointID, ExecutionNonce: digest, ContainerId: observed.ContainerId, ExecId: execID,
				RepositoryDigest: digest, ExpectedLabelsSha256: observed.ObservedLabelsSha256,
				SourceSizeBytes: evidence.SourceSizeBytes, SourceSha256: evidence.SourceSha256,
			},
		},
	}
	advance(apply)
	advance(stop)
	if !repeatsDatabaseConsumerIntent(state, stop) {
		t.Fatal("recovery cannot reaffirm the interrupted stop")
	}
	changed := proto.CloneOf(stop)
	changed.GetPostgresServiceProgress().ObservationSha256 = bytes.Repeat([]byte{0xbb}, 32)
	if repeatsDatabaseConsumerIntent(state, changed) {
		t.Fatal("recovery reaffirmed a different stop intent")
	}
	verified := &agentpb.BackupWorkCheckpointRequest{
		Checkpoint: &agentpb.BackupWorkCheckpointRequest_PostgresRestoreVerified{
			PostgresRestoreVerified: &agentpb.BackupPostgresRestoreVerified{
				PointId:            testBackupPointID,
				ContainerId:        observed.ContainerId,
				Evidence:           evidence,
				VerificationSha256: digest,
			},
		},
	}
	if err := advancePostgresRestore(state, step, services, verified); err == nil {
		t.Fatal("verification accepted before the consumer stopped")
	}
	restart := serviceCheckpoint(agentpb.BackupServicePhase_BACKUP_SERVICE_PHASE_RESTART_INTENT)
	if err := advancePostgresRestore(state, step, services, restart); err == nil {
		t.Fatal("restart granted before verification")
	}
	advance(serviceCheckpoint(agentpb.BackupServicePhase_BACKUP_SERVICE_PHASE_STOPPED))
	if err := advancePostgresRestore(state, step, services, apply); err == nil {
		t.Fatal("candidate import granted twice")
	}
	advance(verified)
	advance(restart)
}
