package backupruntime

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupsecret"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/backupstage"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestInstanceRestoreSourceRefusesUnclassifiedOrInUseStage(t *testing.T) {
	selection, _ := instanceRestoreFixture(t)
	selection.Encryption.SecretSlotId = backupsecret.CurrentAgeIdentitySlotID
	selection.Encryption.SecretSlot = selection.Object.Connector.Connector
	artifact := &agentpb.BackupInstanceRestoreArtifact{
		BackingProjectId: ids.New(ids.KindProject), BackingServiceId: ids.New(ids.KindService),
		EnvironmentId: selection.EnvironmentID, SourceId: selection.SourceID, PointId: selection.PointID,
		PointModRevision: 7, Object: selection.Object, ExpectedEvidence: selection.ExpectedEvidence,
		Encryption: selection.Encryption, Archive: selection.Archive, Staging: selection.Staging,
	}
	encoded, artifactRef, err := executionplan.CaptureBackupInstanceRestoreArtifact(ids.New(ids.KindPlan), artifact)
	if err != nil {
		t.Fatal(err)
	}
	ref := func(fill string) workexecution.Input {
		return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat(fill, 64)}
	}
	absence := ref("a")
	plan := backingchange.Plan{ID: ids.New(ids.KindPlan), BackingProject: artifact.BackingProjectId,
		Environment: artifact.EnvironmentId, Service: artifact.BackingServiceId, Operation: backingchange.RestoreInstance,
		Mode: backingchange.Direct, Maintenance: true, RecoveryPoint: artifact.PointId, RestoreArtifact: &artifactRef,
		PriorAbsence: &absence, CandidateInput: ref("b"), CandidateVolume: ids.New(ids.KindVolume), Consumers: ref("c")}
	planRef, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	cutover, err := (backingchange.Cutover{Plan: planRef}).Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	startedAt := time.Now().UTC()
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Number:     1,
		Executor: workexecution.Identity{Executor: workexecution.Agent, HostID: ids.New(ids.KindHost),
			AgentID: ids.New(ids.KindAgent), Generation: 1},
		Direction:  workexecution.Forward,
		Input:      planRef,
		AssignedAt: startedAt,
		StartedAt:  &startedAt,
		Deadline:   startedAt.Add(time.Minute),
	}
	step, key, err := executionplan.BackingInstanceRestoreStagingIdentity(attempt.TaskID, attempt.ID, artifact.PointId)
	if err != nil {
		t.Fatal(err)
	}
	_, foreignKey, err := executionplan.BackingInstanceRestoreStagingIdentity(
		attempt.TaskID,
		ids.New(ids.KindAttempt),
		artifact.PointId,
	)
	if err != nil || bytes.Equal(key, foreignKey) {
		t.Fatal("another attempt borrowed this restore's download recovery key")
	}
	_, foreignKey, err = executionplan.BackingInstanceRestoreStagingIdentity(
		attempt.TaskID,
		attempt.ID,
		ids.New(ids.KindRecoveryPoint),
	)
	if err != nil || bytes.Equal(key, foreignKey) {
		t.Fatal("another Recovery Point borrowed this restore's download recovery key")
	}
	stageIDs := backupstage.IDs{Task: attempt.TaskID, Step: step, Point: artifact.PointId}
	stage := &backupstage.Stage{}
	for _, state := range []*Staging{
		{active: map[backupstage.IDs]*backupstage.Stage{stageIDs: stage}},
		{prepared: map[backupstage.IDs]*backupstage.PreparedStage{stageIDs: {Stage: stage}}},
		{held: map[backupstage.IDs]*backupstage.PreparedStage{stageIDs: {Stage: stage}}},
		{sourceRecovery: map[string]*agentpb.BackupStagingDisposition{string(key): {
			Disposition: &agentpb.BackupStagingDisposition_RecoveryRequired{RecoveryRequired: &agentpb.BackupRecoveryRequired{}},
		}}},
	} {
		actual, err := state.PrepareInstanceRestoreSource(t.Context(), attempt, plan, *cutover.Pending, 12, encoded)
		if err == nil || actual.Stage != nil || !strings.Contains(err.Error(), "requires startup classification") {
			t.Fatalf("download staging tried to replace retained ownership: %v", err)
		}
		if err := state.RequireInstanceRestoreSourceReleased(attempt, artifact.PointId); err == nil {
			t.Fatal("candidate advanced while the download source was still held")
		}
	}
	state := &Staging{}
	if err := state.RequireInstanceRestoreSourceReleased(attempt, artifact.PointId); err != nil {
		t.Fatalf("released download source prevented verification: %v", err)
	}
	changed := bytes.Clone(encoded)
	changed[len(changed)-1] ^= 1
	if actual, err := state.PrepareInstanceRestoreSource(t.Context(), attempt, plan, *cutover.Pending, 12, changed); err == nil ||
		actual.Stage != nil {
		t.Fatal("changed approved artifact opened a download stage")
	}
}
