package backupconfigmaterialization

import (
	"crypto/sha256"
	"path/filepath"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backupconfig"
	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestRestoreDoesNotMaterializeBackupConnectorEntries(t *testing.T) {
	const (
		envID = "env_00000000000000000000000000"
		root  = "/var/lib/groundplane/vol"
	)
	value := []byte("fixture credential")
	entryID := "ev_00000000000000000000000001"
	fileID := "ev_00000000000000000000000002"
	entries := []backupconfig.Entry{
		{
			ID: entryID,
			Metadata: backupconfig.Metadata{
				Kind:        backupconfig.MetadataEnvironment,
				Environment: backupconfig.EnvironmentMetadata{Key: "BACKUP_R2_ACCESS_KEY_ID"},
			},
			Exposure: backupconfig.Exposure{Kind: backupconfig.ExposureBackupConnector},
			Source:   backupconfig.Source{Kind: backupconfig.SourceLiteral},
			Secret:   true,
			Value: backupconfig.ValueEvidence{
				Path:      "values/" + entryID,
				SizeBytes: uint64(len(value)),
				SHA256:    sha256.Sum256(value),
			},
		},
		{
			ID: fileID,
			Metadata: backupconfig.Metadata{
				Kind: backupconfig.MetadataFile,
				File: backupconfig.FileMetadata{Path: "etc/backup/r2-key", Mode: 0600},
			},
			Exposure: backupconfig.Exposure{Kind: backupconfig.ExposureBackupConnector},
			Source:   backupconfig.Source{Kind: backupconfig.SourceLiteral},
			Secret:   true,
			Value: backupconfig.ValueEvidence{
				Path:      "values/" + fileID,
				SizeBytes: uint64(len(value)),
				SHA256:    sha256.Sum256(value),
			},
		},
	}
	content, err := backupconfig.BuildContentAuthority(t.Context(), entries)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := NewPlan(t.Context(), &agentpb.BackupConfigRestoreAuthority{
		DestinationEnvironmentId: envID, RenderGeneration: 1,
		ExpectedArchive: &agentpb.BackupConfigArchiveEvidence{Content: &agentpb.BackupConfigContentAuthority{
			ManifestSha256: content.ManifestSHA256[:], EntryCount: content.EntryCount,
			TotalSelectedValueBytes: content.TotalSelectedValueBytes, ManifestSizeBytes: content.ManifestSizeBytes,
			SourceSizeBytes: content.SourceSizeBytes,
		}},
		Files: &agentpb.BackupConfigFileContext{
			VolumeRoot: root,
			VolumeDir:  filepath.Join(root, "tnt_00000000000000000000000000", "prj_00000000000000000000000000", envID),
		},
	}, entries)
	if err != nil {
		t.Fatal(err)
	}
	if plan.OutputCount() != 1 || plan.outputs[0].metadata.OutputKind != entrymaterialization.OutputGeneratedEnv ||
		len(plan.outputs[0].values) != 0 {
		t.Fatal("restore materializes Backup Connector entries into workload files")
	}
}
