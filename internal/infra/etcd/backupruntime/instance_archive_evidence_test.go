package backupruntime

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Whole-instance evidence must survive point publication and pruning without
// selecting different object metadata or assigning the point to an Attach.
func TestBackupInstanceCaptureRetainsExactAuthority(t *testing.T) {
	for _, engine := range []struct {
		format  BackupRuntimeFormat
		version string
		managed bool
	}{
		{BackupRuntimeFormatPostgresInstance, "16.9", false},
		{BackupRuntimeFormatPostgresInstance, "16.9", true},
		{BackupRuntimeFormatMySQLInstance, "8.4.10", false},
	} {
		name := string(engine.format)
		if engine.managed {
			name += "-managed"
		}
		t.Run(name, func(t *testing.T) {
			now := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
			run := testBackupRun(now, now.Add(time.Second), newTestBackupRecipient(t))
			run.State = BackupRunRunning
			source := &run.Sources[0]
			artifactEvidence, object := source.Evidence, source.Object
			source.Kind, source.TargetID, source.Format = BackupRuntimeSourceInstance, testBackupServiceID, engine.format
			source.Snapshot = BackupRunSourceSnapshot{Instance: &BackupInstanceSourceSnapshot{
				BackingProjectID: testBackupProjectID, BackingEnvironmentID: run.EnvironmentID,
				BackingServiceID: source.TargetID, BackingServiceRevision: source.TargetRevision,
				RuntimeRevision: 20, RuntimeSHA256: testBackupDigest,
				IntentRevision: 21, IntentSHA256: testBackupDigest,
				DockerDataVolumeName: "gp_vol_" + strings.ToLower(testBackupVolumeID), Format: engine.format,
				AdapterContractVersion: backupobject.InstanceAdapterContractVersion,
				MaxTreeBytes:           1024, MaxPlaintextBytes: artifactEvidence.SourceSizeBytes, MaxEntries: 16,
			}}
			source.State, source.Phase = BackupSourceAttemptCapturing, BackupSourcePhaseCapture
			source.Evidence, source.PostgresArchive = BackupArtifactEvidence{}, BackupPostgresArchiveEvidence{}
			source.Upload, source.Object = BackupUploadOutcome{}, BackupObjectIdentity{}
			if engine.managed {
				captured := source.Snapshot.Instance
				captured.ManagedPrimaryRevision = 19
				primary := &agentpb.ManagedPostgresCommandPrimary{
					HostId:           ids.New(ids.KindHost),
					ProjectId:        captured.BackingProjectID,
					EnvironmentId:    captured.BackingEnvironmentID,
					ServiceId:        ids.New(ids.KindService),
					ImageId:          "sha256:" + testBackupDigest,
					ContainerId:      strings.Repeat("a", 64),
					PlanId:           ids.New(ids.KindPlan),
					RenderGeneration: 3,
					StartedAt:        timestamppb.New(now),
				}
				if err := captured.BindManagedPostgresPrimary(primary); err != nil {
					t.Fatal(err)
				}
				raw, err := EncodeBackupRunRecord(run)
				if err != nil {
					t.Fatal(err)
				}
				reopened, err := DecodeBackupRunRecord(raw)
				if err != nil || !reopened.Sources[0].Snapshot.Instance.MatchesManagedPostgresPrimary(primary) {
					t.Fatalf("durable capture lost the exact physical primary: %v", err)
				}
				changed := proto.CloneOf(primary)
				changed.StartedAt = timestamppb.New(now.Add(time.Second))
				if reopened.Sources[0].Snapshot.Instance.MatchesManagedPostgresPrimary(changed) ||
					reopened.Sources[0].Snapshot.Instance.MatchesManagedPostgresPrimary(nil) {
					t.Fatal("Managed capture accepted a restarted primary or loss of the physical authority")
				}
			}
			assertBackupCodecRoundTrip(t, run, EncodeBackupRunRecord, DecodeBackupRunRecord)

			ready := CloneBackupRunPublicationRecord(run)
			ready.UpdatedAt = run.UpdatedAt.Add(time.Second)
			readySource := &ready.Sources[0]
			readySource.State, readySource.Phase = BackupSourceAttemptReady, BackupSourcePhaseStaging
			if err := ValidateBackupRunTransition(run, ready, BackupRunTransitionOrdinary); err != nil {
				t.Fatalf("record instance capture start: %v", err)
			}
			staged := CloneBackupRunPublicationRecord(ready)
			staged.UpdatedAt = ready.UpdatedAt.Add(time.Second)
			stagedSource := &staged.Sources[0]
			stagedSource.State, stagedSource.Phase = BackupSourceAttemptStaged, BackupSourcePhaseUpload
			stagedSource.Evidence = artifactEvidence
			stagedSource.Upload = BackupUploadOutcome{Kind: BackupUploadPrepared, Target: object.Target}
			stagedSource.InstanceArchive = BackupInstanceArchiveEvidence{
				AdapterContractVersion: backupobject.InstanceAdapterContractVersion,
				SourceServerVersion:    engine.version, BackupToolVersion: engine.version,
				CatalogInventorySHA256: testBackupDigest, ContentManifestSHA256: testBackupDigest,
				FullTreeSHA256: testBackupDigest, EntryCount: 12, TreeSizeBytes: 1024,
			}
			if err := ValidateBackupRunTransition(ready, staged, BackupRunTransitionOrdinary); err != nil {
				t.Fatalf("settle instance archive: %v", err)
			}
			oversized := CloneBackupRunPublicationRecord(staged)
			oversized.Sources[0].InstanceArchive.TreeSizeBytes++
			if err := ValidateBackupRunRecord(oversized); err == nil {
				t.Fatal("accepted an instance tree beyond its captured byte limit")
			}
			assertBackupCodecRoundTrip(t, staged, EncodeBackupRunRecord, DecodeBackupRunRecord)
			orphaned := CloneBackupRunPublicationRecord(staged)
			orphaned.UpdatedAt = staged.UpdatedAt.Add(time.Second)
			orphaned.Sources[0].State = BackupSourceAttemptOrphaned
			orphan := BackupOrphanRecordFromRun(orphaned, 0)
			assertBackupCodecRoundTrip(t, orphan, EncodeBackupOrphanRecord, DecodeBackupOrphanRecord)
			if !BackupOrphanMatchesRunSource(orphan, orphaned, 0) {
				t.Fatal("orphan lost the original instance archive authority")
			}
			orphan.InstanceArchive.FullTreeSHA256 = strings.Repeat("d", 64)
			if BackupOrphanMatchesRunSource(orphan, orphaned, 0) {
				t.Fatal("changed instance tree matched the original orphaned upload")
			}

			committed := CloneBackupRunPublicationRecord(staged)
			committed.UpdatedAt = staged.UpdatedAt.Add(time.Second)
			committedSource := &committed.Sources[0]
			committedSource.State, committedSource.Phase = BackupSourceAttemptPointCommitted, BackupSourcePhaseRetention
			committedSource.Object = object
			committedSource.Upload = BackupUploadOutcome{
				Kind:           BackupUploadReturned,
				Target:         object.Target,
				ReturnedObject: object,
			}
			point, _, err := PrepareBackupPointPublication(committed, 0, committed.UpdatedAt)
			if err != nil {
				t.Fatalf("publish instance recovery point: %v", err)
			}
			assertBackupCodecRoundTrip(t, point, EncodeBackupRecoveryPointRecord, DecodeBackupRecoveryPointRecord)
			if !BackupPointMatchesRunSource(point.BackupRecoveryPointSnapshot, committed, 0) {
				t.Fatal("instance point differs from the original capture source")
			}
			artifact, err := BackupObjectArtifact(point.BackupRecoveryPointSnapshot)
			if err != nil {
				t.Fatalf("derive instance provider object: %v", err)
			}
			count, digest := artifact.MetadataEvidence()
			if count != 19 || !backupobject.ValidMetadataCount(count) {
				t.Fatalf("instance metadata count %d cannot be used for exact pruning", count)
			}
			changed := point
			changed.InstanceArchive.CatalogInventorySHA256 = strings.Repeat("a", 64)
			if BackupPointMatchesRunSource(changed.BackupRecoveryPointSnapshot, committed, 0) {
				t.Fatal("changed instance catalog inventory matched the original point")
			}
			otherArtifact, err := BackupObjectArtifact(changed.BackupRecoveryPointSnapshot)
			if err != nil {
				t.Fatalf("derive changed instance provider metadata: %v", err)
			}
			if _, otherDigest := otherArtifact.MetadataEvidence(); digest == otherDigest {
				t.Fatal("changed instance catalog inventory was not authenticated by provider metadata")
			}
			mismatched := point
			mismatched.InstanceArchive.BackupToolVersion = "8.0.10"
			if err := ValidateBackupRecoveryPointSnapshot(mismatched.BackupRecoveryPointSnapshot); err == nil {
				t.Fatal("accepted a tool version outside the captured engine family")
			}
			unencrypted := point
			unencrypted.Encryption, unencrypted.KeyEra, unencrypted.Recipient = BackupRuntimeEncryptionNone, 0, ""
			if err := ValidateBackupRecoveryPointTargetSnapshot(unencrypted.BackupRecoveryPointTargetSnapshot); err == nil {
				t.Fatal("accepted an unencrypted instance recovery target")
			}
		})
	}
}
