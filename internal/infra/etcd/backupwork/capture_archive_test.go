package backupwork

import (
	"bytes"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backupformat"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// TASK-102: native resource projection persists the observed dump versions and
// keeps them through artifact preparation. The native transition owner rejects
// changed versions before this projection; its behavior is checked separately.
func TestCaptureProgressPreservesPinnedDatabaseArchive(t *testing.T) {
	for _, family := range []string{"postgres", "mysql"} {
		t.Run(family, func(t *testing.T) {
			source := backupruntime.BackupRunSourceAttemptRecord{
				Kind:  backupruntime.BackupRuntimeSourceAttach,
				State: backupruntime.BackupSourceAttemptCapturing, Phase: backupruntime.BackupSourcePhaseCapture}
			dump := &agentpb.BackupCaptureResume{}
			if family == "postgres" {
				source.Format = backupruntime.BackupRuntimeFormatPostgres
				dump.Checkpoint = &agentpb.BackupCaptureResume_PostgresDumpStart{
					PostgresDumpStart: &agentpb.BackupPostgresDumpStart{Archive: &agentpb.BackupPostgresArchiveEvidence{
						PgDumpMajor: 16, AdapterContractVersion: 1, SourceServerVersion: "16.9", BackupToolVersion: "16.9"}}}
			} else {
				source.Format = backupruntime.BackupRuntimeFormatMySQL
				dump.Checkpoint = &agentpb.BackupCaptureResume_MysqlDumpStartCheckpoint{
					MysqlDumpStartCheckpoint: &agentpb.BackupMySQLDumpStart{Archive: &agentpb.BackupMySQLArchiveEvidence{
						AdapterContractVersion: 1, SourceServerVersion: "8.4.5",
						BackupToolVersion: "mysqldump  Ver 8.4.5 for Linux on x86_64", ArtifactFormat: "mysql-logical-v1"}}}
			}
			if err := projectCaptureProgress(&source, dump, backupruntime.BackupRunRecord{}, CheckpointEvidence{}); err != nil {
				t.Fatal(err)
			}
			if source.State != backupruntime.BackupSourceAttemptReady ||
				source.Phase != backupruntime.BackupSourcePhaseStaging ||
				family == "postgres" && source.PostgresArchive.SourceServerVersion != "16.9" ||
				family == "mysql" && source.MySQLArchive.SourceServerVersion != "8.4.5" {
				t.Fatal("dump boundary failed to persist observed versions")
			}
			postgres, mysql := source.PostgresArchive, source.MySQLArchive
			prepared := &agentpb.BackupArtifactPrepared{
				Evidence: &agentpb.BackupArtifactEvidence{SourceSizeBytes: 4096},
			}
			cursor := &agentpb.BackupCaptureResume{PreparedArtifact: prepared,
				Checkpoint: &agentpb.BackupCaptureResume_ArtifactPrepared{ArtifactPrepared: prepared}}
			if err := projectCaptureProgress(&source, cursor, backupruntime.BackupRunRecord{}, CheckpointEvidence{}); err != nil {
				t.Fatal(err)
			}
			if source.PostgresArchive != postgres || source.MySQLArchive != mysql ||
				source.Evidence.SourceSizeBytes != 4096 {
				t.Fatal("artifact preparation replaced dump metadata or lost its byte evidence")
			}
		})
	}
}

func TestInstanceCaptureProgressBindsArchiveToObjectMetadata(t *testing.T) {
	point, env, sourceID := ids.New(ids.KindRecoveryPoint), ids.New(ids.KindEnvironment), ids.New(ids.KindBackupSource)
	source := backupruntime.BackupRunSourceAttemptRecord{Kind: backupruntime.BackupRuntimeSourceInstance,
		Format: backupruntime.BackupRuntimeFormatMySQLInstance, RecoveryPointID: point,
		SourceID: sourceID, ObjectKey: env + "/" + sourceID + "/" + point + "/artifact.bin",
		State: backupruntime.BackupSourceAttemptReady, Phase: backupruntime.BackupSourcePhaseStaging}
	run := backupruntime.BackupRunRecord{
		EnvironmentID: env,
		Encryption:    backupruntime.BackupRuntimeEncryptionAge,
		KeyEra:        1,
	}
	stored, err := backupformat.AgeStoredSize(4096)
	if err != nil {
		t.Fatal(err)
	}
	archive := &agentpb.BackupInstanceArchiveEvidence{
		Format:                 agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1,
		AdapterContractVersion: 1,
		SourceServerVersion:    "8.4.5",
		BackupToolVersion:      "8.4.5",
		CatalogInventorySha256: bytes.Repeat([]byte{1}, 32),
		ContentManifestSha256:  bytes.Repeat([]byte{2}, 32),
		FullTreeSha256:         bytes.Repeat([]byte{3}, 32),
		EntryCount:             2,
		TreeSizeBytes:          100,
	}
	prepared := &agentpb.BackupArtifactPrepared{
		PointId: point,
		Evidence: &agentpb.BackupArtifactEvidence{SourceSizeBytes: 4096,
			StoredSizeBytes: stored, SourceSha256: bytes.Repeat([]byte{4}, 32), StoredSha256: bytes.Repeat([]byte{5}, 32)},
		Archive: &agentpb.BackupArtifactPrepared_Instance{Instance: archive},
	}
	cursor := &agentpb.BackupCaptureResume{PreparedArtifact: prepared,
		Checkpoint: &agentpb.BackupCaptureResume_ArtifactPrepared{ArtifactPrepared: prepared}}
	if err := projectCaptureProgress(&source, cursor, run, CheckpointEvidence{}); err != nil {
		t.Fatal(err)
	}
	if err := projectCaptureProgress(&source, cursor, run, CheckpointEvidence{}); err == nil {
		t.Fatal("artifact evidence was replaced after preparation")
	}
	artifact, err := backupruntime.BackupRunSourceObjectArtifact(run, source)
	if err != nil {
		t.Fatal(err)
	}
	count, digest := artifact.MetadataEvidence()
	completed := &agentpb.BackupUploadCompleted{MetadataCount: count, MetadataSha256: digest[:],
		Target:  &agentpb.BackupObjectTarget{Connector: &agentpb.BackupConnectorAuthority{}},
		Outcome: &agentpb.BackupUploadCompleted_Unknown{Unknown: &agentpb.BackupPutOutcomeUnknown{}}}
	cursor.Checkpoint = &agentpb.BackupCaptureResume_UploadCompleted{UploadCompleted: completed}
	completed.MetadataSha256 = bytes.Repeat([]byte{6}, 32)
	if err := projectCaptureProgress(&source, cursor, run, CheckpointEvidence{}); err == nil {
		t.Fatal("upload accepted a metadata digest for different prepared evidence")
	}
	completed.MetadataSha256 = digest[:]
	if err := projectCaptureProgress(&source, cursor, run, CheckpointEvidence{}); err != nil {
		t.Fatalf("upload rejected declared archive metadata: %v", err)
	}
	if source.Phase != backupruntime.BackupSourcePhaseHeadVerification ||
		source.InstanceArchive.EntryCount != archive.EntryCount {
		t.Fatal("upload lost instance evidence or changed progress incorrectly")
	}
}
