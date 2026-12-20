package backupsecrettransfer

import (
	"bytes"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupformat"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/backupsecret"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestInstanceRestoreSecretInboxRequiresExactCandidateAndConsumesOnce(t *testing.T) {
	inbox := NewWorkInbox()
	assignment, plan, effect, artifact := instanceRestoreSecretFixture(t)
	changed := effect
	changed.Step = backingchange.EnableCandidate
	identity := backupSecretTestIdentity()
	if err := inbox.RegisterInstanceRestore(assignment.Attempt, identity, plan, changed, artifact); err == nil {
		t.Fatal("post-candidate effect opened restore credential slots")
	}
	substituted := bytes.Clone(artifact)
	substituted[len(substituted)-1] ^= 1
	if err := inbox.RegisterInstanceRestore(assignment.Attempt, identity, plan, effect, substituted); err == nil {
		t.Fatal("artifact outside the approved plan opened restore credential slots")
	}
	if err := inbox.RegisterInstanceRestore(assignment.Attempt, identity, plan, effect, artifact); err != nil {
		t.Fatal(err)
	}
	frames := agentBackupSecretFrames(assignment, []byte("fixture identity"))
	purpose := agentpb.BackupSecretSlotPurpose_BACKUP_SECRET_SLOT_PURPOSE_CURRENT_AGE_IDENTITY
	for _, frame := range frames {
		frame.Purpose = purpose
	}
	wrong := proto.CloneOf(frames[0])
	wrong.SourceOrdinal = 1
	if err := inbox.Accept(t.Context(), wrong); err == nil {
		t.Fatal("unapproved restore source accepted")
	}
	wrong = proto.CloneOf(frames[0])
	wrong.Purpose = agentpb.BackupSecretSlotPurpose_BACKUP_SECRET_SLOT_PURPOSE_MYSQL_INSTANCE_BACKUP_PASSWORD
	if err := inbox.Accept(t.Context(), wrong); err == nil {
		t.Fatal("Backup source password accepted for Restore candidate")
	}
	for _, frame := range frames {
		if err := inbox.Accept(t.Context(), frame); err != nil {
			t.Fatal(err)
		}
	}
	alias := inbox.attempts[assignment.Attempt.AttemptId].slots[0][purpose].content
	if err := inbox.Consume(t.Context(), assignment.Attempt, 0, purpose, func(content []byte) error {
		if !bytes.Equal(content, []byte("fixture identity")) {
			t.Fatal("wrong restore slot consumed")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !agentAllZero(alias) {
		t.Fatal("consumed restore identity was retained")
	}
	if err := inbox.Consume(t.Context(), assignment.Attempt, 0, purpose, func([]byte) error {
		t.Fatal("restore identity was delivered twice")
		return nil
	}); err == nil {
		t.Fatal("consumed restore slot remained usable")
	}
}

func instanceRestoreSecretFixture(
	t *testing.T,
) (*agentpb.BackupWorkAssignment, backingchange.Plan, backingchange.Effect, []byte) {
	t.Helper()
	assignment := agentBackupSecretAssignment(t)
	prune := assignment.Input.Steps[0].GetPrune().Objects[0]
	digest := backupSecretRevision(7, 7)
	evidence := proto.CloneOf(prune.Evidence)
	var err error
	evidence.StoredSizeBytes, err = backupformat.AgeStoredSize(evidence.SourceSizeBytes)
	if err != nil {
		t.Fatal(err)
	}
	evidence.StoredSha256 = digest.Sha256
	artifact := &agentpb.BackupInstanceRestoreArtifact{
		BackingProjectId: assignment.Input.ProjectId, BackingServiceId: ids.New(ids.KindService),
		EnvironmentId: assignment.Input.EnvironmentId, SourceId: "spt_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		PointId: prune.PointId, PointModRevision: 7, Object: prune.Object, ExpectedEvidence: evidence,
		Encryption: &agentpb.BackupEncryptionAuthority{Kind: agentpb.BackupEncryption_BACKUP_ENCRYPTION_AGE,
			SecretSlotId: backupsecret.CurrentAgeIdentitySlotID, KeyEra: proto.Uint64(1),
			SecretSlot: digest, RecipientSha256: digest.Sha256},
		Archive: &agentpb.BackupInstanceArchiveEvidence{
			Format:                 agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1,
			AdapterContractVersion: backupobject.InstanceAdapterContractVersion, SourceServerVersion: "16.13", BackupToolVersion: "16.13",
			CatalogInventorySha256: digest.Sha256, ContentManifestSha256: digest.Sha256, FullTreeSha256: digest.Sha256,
			EntryCount: 2, TreeSizeBytes: 120,
		},
		Staging: &agentpb.BackupInstanceStagingAuthority{
			MaxTreeBytes:      120,
			MaxPlaintextBytes: evidence.SourceSizeBytes,
			MaxEntries:        2,
		},
	}
	encoded, artifactReference, err := executionplan.CaptureBackupInstanceRestoreArtifact(
		ids.New(ids.KindPlan),
		artifact,
	)
	if err != nil {
		t.Fatal(err)
	}
	input := func(character string) workexecution.Input {
		return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat(character, 64)}
	}
	absence := input("a")
	plan := backingchange.Plan{ID: ids.New(ids.KindPlan), BackingProject: artifact.BackingProjectId,
		Environment: artifact.EnvironmentId, Service: artifact.BackingServiceId, Operation: backingchange.RestoreInstance,
		Mode: backingchange.Direct, Maintenance: true, RecoveryPoint: artifact.PointId, RestoreArtifact: &artifactReference,
		PriorAbsence: &absence, CandidateInput: input("b"), CandidateVolume: ids.New(ids.KindVolume), Consumers: input("c")}
	reference, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	cutover, err := (backingchange.Cutover{Plan: reference}).Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	attempt, err := workexecution.DecodeAgentAttempt(assignment.Attempt, backupSecretTestIdentity())
	if err != nil {
		t.Fatal(err)
	}
	attempt.Input = reference
	assignment.Attempt, err = workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	return assignment, plan, *cutover.Pending, encoded
}
