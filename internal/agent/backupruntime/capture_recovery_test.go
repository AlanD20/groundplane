package backupruntime

import (
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestInstanceCaptureRecoveryUsesOnlyTheOriginalWritersStage(t *testing.T) {
	capture, fact, artifact, projectID := mysqlInstanceAuthorityFixture(t)
	pointID := ids.New(ids.KindRecoveryPoint)
	capture.PointId = pointID
	step := &agentpb.BackupStepAuthority{
		StepId: ids.New(ids.KindStep), ExecutionId: ids.NewULID(),
		Operation: &agentpb.BackupStepAuthority_Capture{Capture: capture},
	}
	forward := workexecution.Attempt{ID: ids.New(ids.KindAttempt), TaskID: ids.New(ids.KindTask)}
	assignment := &agentpb.BackupRecoveryAssignment{
		Input: &agentpb.BackupWorkInput{ProjectId: projectID, EnvironmentId: artifact.GetOwnerId(),
			Operation: agentpb.BackupWorkOperation_BACKUP_WORK_OPERATION_CAPTURE,
			Services:  []*agentpb.BackupServiceFact{fact}, Artifacts: []*agentpb.ComposeArtifact{artifact},
			Steps: []*agentpb.BackupStepAuthority{step}},
		Sources: []*agentpb.BackupStepResume{{StepId: step.StepId, ExecutionId: step.ExecutionId,
			Operation: &agentpb.BackupStepResume_Capture{Capture: &agentpb.BackupCaptureResume{}}}},
	}
	authority, spec, resume, err := instanceCaptureRecoverySource(assignment, 0, forward)
	if err != nil || spec.AttemptID != forward.ID || resume.GetInstanceStart() != nil {
		t.Fatalf("no-start cleanup selection: %v, %v, %v", spec, resume, err)
	}
	observed, err := authority.observe(strings.Repeat("a", 64), "sha256:"+hex.EncodeToString(fact.LocalImageIdSha256),
		time.Date(2026, 12, 4, 12, 0, 0, 123, time.UTC), "", "0ad3de39-f732-4264-8dbc-25a8e55a312b")
	if err != nil {
		t.Fatal(err)
	}
	resume.InstanceObserved = observed
	resume.InstanceStart = &agentpb.BackupInstanceCaptureStart{PointId: pointID,
		ToolContainerId: strings.Repeat("b", 64), DockerStagingVolumeName: spec.VolumeName()}
	if _, _, selected, err := instanceCaptureRecoverySource(assignment, 0, forward); err != nil ||
		!proto.Equal(selected.GetInstanceStart(), resume.InstanceStart) {
		t.Fatalf("retained launch unavailable: %v, %v", selected, err)
	}
	for _, test := range []struct {
		name   string
		mutate func(*agentpb.BackupCaptureResume)
	}{
		{name: "foreign stage", mutate: func(cursor *agentpb.BackupCaptureResume) {
			cursor.InstanceStart.DockerStagingVolumeName = "gp-mysql-instance-" + strings.ToLower(ids.New(ids.KindAttempt))
		}},
		{name: "foreign point", mutate: func(cursor *agentpb.BackupCaptureResume) {
			cursor.InstanceStart.PointId = ids.New(ids.KindRecoveryPoint)
		}},
		{name: "missing observation", mutate: func(cursor *agentpb.BackupCaptureResume) {
			cursor.InstanceObserved = nil
		}},
		{name: "foreign mounted volume", mutate: func(cursor *agentpb.BackupCaptureResume) {
			cursor.InstanceObserved.DockerDataVolumeName = "gp_vol_" + strings.ToLower(ids.New(ids.KindVolume))
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			changed := proto.CloneOf(assignment)
			test.mutate(changed.Sources[0].GetCapture())
			if _, _, _, err := instanceCaptureRecoverySource(changed, 0, forward); err == nil {
				t.Fatal("cleanup accepted a different launch")
			}
		})
	}
}
