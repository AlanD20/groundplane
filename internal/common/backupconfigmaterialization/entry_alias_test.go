package backupconfigmaterialization_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"path/filepath"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backupconfig"
	"github.com/AlanD20/groundplane/internal/common/backupconfigmaterialization"
	"github.com/AlanD20/groundplane/internal/common/backupconfigtransfer"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestRestoreAliasUsesOnlyItsCapturedLiteral(t *testing.T) {
	const (
		envID     = "env_00000000000000000000000000"
		serviceID = "svc_00000000000000000000000000"
		sourceID  = "ev_00000000000000000000000001"
		aliasID   = "ev_00000000000000000000000000"
		root      = "/var/lib/groundplane/vol"
	)
	value := []byte("captured fixture")
	alias := backupconfig.Entry{
		ID: aliasID,
		Metadata: backupconfig.Metadata{Kind: backupconfig.MetadataEnvironment,
			Environment: backupconfig.EnvironmentMetadata{Key: "APP_TOKEN"}},
		Exposure: backupconfig.Exposure{Kind: backupconfig.ExposureServices, ServiceIDs: []string{serviceID}},
		Source:   backupconfig.Source{Kind: backupconfig.SourceEntryReference, EntryRef: "SHARED_TOKEN"},
		Secret:   true, Encryption: "age",
		Value: backupconfig.ValueEvidence{Path: "values/" + aliasID, SHA256: sha256.Sum256(nil)},
	}
	source := backupconfig.Entry{
		ID: sourceID,
		Metadata: backupconfig.Metadata{Kind: backupconfig.MetadataEnvironment,
			Environment: backupconfig.EnvironmentMetadata{Key: "SHARED_TOKEN"}},
		Exposure: backupconfig.Exposure{Kind: backupconfig.ExposureReferences},
		Source:   backupconfig.Source{Kind: backupconfig.SourceLiteral},
		Secret:   true, Encryption: "age",
		Value: backupconfig.ValueEvidence{
			Path: "values/" + sourceID, SizeBytes: uint64(len(value)), SHA256: sha256.Sum256(value),
		},
	}
	entries := []backupconfig.Entry{alias, source}
	_, content, frames, err := backupconfig.BuildManifest(t.Context(), backupconfig.TransferRestore,
		entries, backupconfigtransfer.EncodeRestoreMetadata)
	if err != nil {
		t.Fatal(err)
	}
	if content.TotalSelectedValueBytes != uint64(len(value)) {
		t.Fatal("artifact counts more than the literal value")
	}
	for index, frame := range frames {
		var metadata agentpb.BackupConfigRestoreEntry
		if err := proto.Unmarshal(frame.CanonicalEntry, &metadata); err != nil {
			t.Fatal(err)
		}
		entries[index], err = backupconfigtransfer.RestoreEntry(&metadata)
		if err != nil {
			t.Fatal(err)
		}
	}
	plan, err := backupconfigmaterialization.NewPlan(t.Context(), &agentpb.BackupConfigRestoreAuthority{
		DestinationEnvironmentId: envID, RenderGeneration: 1,
		ExpectedArchive: &agentpb.BackupConfigArchiveEvidence{Content: &agentpb.BackupConfigContentAuthority{
			ManifestSha256: content.ManifestSHA256[:], EntryCount: content.EntryCount,
			TotalSelectedValueBytes: content.TotalSelectedValueBytes, ManifestSizeBytes: content.ManifestSizeBytes,
			SourceSizeBytes: content.SourceSizeBytes,
		}},
		Files: &agentpb.BackupConfigFileContext{
			VolumeRoot: root,
			VolumeDir:  filepath.Join(root, "tnt_00000000000000000000000000", "prj_00000000000000000000000000", envID),
			Services:   []*agentpb.BackupConfigFileService{{ServiceId: serviceID, Name: "worker"}},
		},
	}, entries)
	if err != nil {
		t.Fatal(err)
	}
	if plan.OutputCount() != 2 {
		t.Fatalf("restore produced %d outputs, expected global and worker files", plan.OutputCount())
	}
	var selectedReads int
	for index := range plan.OutputCount() {
		rendered, err := plan.Render(
			t.Context(),
			index,
			func(_ context.Context, ordinal int) (backupconfig.Entry, []byte, error) {
				selectedReads++
				if ordinal != 1 {
					t.Fatalf("restore tried reading alias bytes at ordinal %d", ordinal)
				}
				return entries[ordinal], bytes.Clone(value), nil
			},
		)
		if err != nil {
			t.Fatal(err)
		}
		wanted := ""
		header, err := plan.Header(
			"task_00000000000000000000000000",
			"step_00000000000000000000000000",
			index,
			rendered,
		)
		if err != nil {
			t.Fatal(err)
		}
		if header.ServiceID() == serviceID {
			wanted = "APP_TOKEN=\"captured fixture\"\n"
		}
		if string(rendered) != wanted {
			t.Fatalf("unexpected generated content for destination %s", header.Destination())
		}
	}
	if selectedReads != 1 {
		t.Fatalf("restored literal was read %d times, expected 1", selectedReads)
	}

	source.Exposure = backupconfig.Exposure{Kind: backupconfig.ExposureServices,
		ServiceIDs: []string{"svc_00000000000000000000000001"}}
	if _, err := backupconfig.BuildContentAuthority(t.Context(), []backupconfig.Entry{alias, source}); err == nil {
		t.Fatal("archive accepted an alias outside its source grant")
	}
}
