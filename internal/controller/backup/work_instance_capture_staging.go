package backup

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backupformat"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupwork"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *AgentWork) instanceCaptureStaging(ctx context.Context, identity workexecution.Identity,
	entry *agentpb.BackupRecoveredStage, source backupwork.StagingSource,
) (*agentpb.BackupStagingDisposition, []keyvalue.Condition, error) {
	run, guard, err := owner.inputs.LoadStagingCapture(ctx, source)
	if err != nil {
		return nil, nil, err
	}
	if entry.DatabaseExecution {
		return nil, nil, invalidCaptureStaging()
	}
	capture := source.Input.Steps[source.Ordinal].GetCapture()
	guards := append(append([]keyvalue.Condition(nil), source.Conditions...), guard)
	item := source.View.Item.Item
	settled := item.Phase == workexecution.Settled &&
		(item.Cleanup == workexecution.CleanupNone || item.Cleanup == workexecution.CleanupComplete)
	terminal := run.State == backupruntime.BackupRunCompleted || run.State == backupruntime.BackupRunFailed ||
		run.State == backupruntime.BackupRunAborted || run.State == backupruntime.BackupRunTimedOut
	if terminal {
		if !settled {
			return nil, nil, invalidCaptureStaging()
		}
		return discardCapturedFiles(entry), guards, nil
	}
	retained := source.Sources[source.Ordinal].GetCapture()
	if retained == nil {
		return nil, nil, invalidCaptureStaging()
	}
	if prepared := retained.GetPreparedArtifact(); prepared != nil {
		if !executionplan.BackupInstancePreparedMatchesCapture(prepared, capture) {
			return nil, nil, invalidCaptureStaging()
		}
		for _, file := range entry.Files {
			if file.Partial == nil || file.GetPartial() {
				return nil, nil, invalidCaptureStaging()
			}
		}
		decision, liveGuards, err := owner.resumePreparedCapture(ctx, identity, entry, source)
		return decision, append(guards, liveGuards...), err
	}
	assignment, liveGuards, err := owner.stagingAssignment(ctx, identity, source)
	if err != nil {
		return nil, nil, err
	}
	digest, err := executionplan.BackupWorkStagingResumeSHA256(assignment, identity)
	if err != nil {
		return nil, nil, err
	}
	decision, err := instanceCapturePrefix(entry, capture, retained, digest)
	return decision, append(guards, liveGuards...), err
}

// The engine stage belongs to the started writer, outside the recovered
// TAR/stored namespace. Before Prepared only a finalized source can resume.
// The Agent must reconstruct its evidence from the original stopped writer
// and compare the bytes before it may publish or encrypt the archive.
func instanceCapturePrefix(entry *agentpb.BackupRecoveredStage, capture *agentpb.BackupCaptureAuthority,
	retained *agentpb.BackupCaptureResume, resumeSHA []byte,
) (*agentpb.BackupStagingDisposition, error) {
	if entry == nil || entry.DatabaseExecution || capture.GetInstance() == nil ||
		capture.GetEncryption().GetKind() != agentpb.BackupEncryption_BACKUP_ENCRYPTION_AGE ||
		retained.GetPhase() != agentpb.BackupCapturePhase_BACKUP_CAPTURE_PHASE_CAPTURING ||
		retained.GetPreparedArtifact() != nil || len(entry.Files) == 0 || len(entry.Files) > 2 {
		return nil, invalidCaptureStaging()
	}
	plain := entry.Files[0]
	if plain.GetRole() != agentpb.BackupRecoveredFileRole_BACKUP_RECOVERED_FILE_ROLE_SOURCE_PLAINTEXT ||
		plain.Partial == nil ||
		plain.GetSizeBytes() > capture.GetInstance().GetStaging().GetMaxPlaintextBytes() {
		return nil, invalidCaptureStaging()
	}
	if plain.GetPartial() {
		if len(entry.Files) != 1 {
			return nil, invalidCaptureStaging()
		}
		return discardCapturedFiles(entry), nil
	}
	if plain.GetSizeBytes() == 0 || retained.GetCheckpointSequence() != 2 ||
		retained.GetInstanceStart().GetPointId() != capture.GetPointId() ||
		!proto.Equal(retained.GetInstanceStart(), retained.GetInstanceCaptureStartCheckpoint()) {
		return nil, invalidCaptureStaging()
	}
	storedBound, err := backupformat.AgeStoredSize(plain.GetSizeBytes())
	if err != nil {
		return nil, err
	}
	resume := &agentpb.BackupResumePrepared{AssignmentResumeSha256: append([]byte(nil), resumeSHA...),
		RemainingGrowth: agentpb.BackupRemainingGrowth_BACKUP_REMAINING_GROWTH_BOUNDED, RequiredGrowthBytes: storedBound,
		ExpectedFiles: []*agentpb.BackupRecoveredFile{proto.CloneOf(plain)},
	}
	if len(entry.Files) == 2 {
		stored := entry.Files[1]
		if stored.GetRole() != agentpb.BackupRecoveredFileRole_BACKUP_RECOVERED_FILE_ROLE_STORED_OBJECT ||
			stored.Partial == nil || stored.GetSizeBytes() > storedBound {
			return nil, invalidCaptureStaging()
		}
		resume.ExpectedFiles = append(resume.ExpectedFiles, proto.CloneOf(stored))
		resume.RestartDatabaseEncryption = &agentpb.BackupRestartDatabaseEncryption{}
	}
	return &agentpb.BackupStagingDisposition{RecoveryKeySha256: append([]byte(nil), entry.RecoveryKeySha256...),
		Disposition: &agentpb.BackupStagingDisposition_ResumePrepared{ResumePrepared: resume}}, nil
}
