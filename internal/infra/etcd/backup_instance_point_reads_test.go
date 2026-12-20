package etcd

import (
	"context"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backuppolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupsources"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestVerifiedBackingHistoryPinsSourceAndRejectsCrossScopePoints(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := newMemoryHierarchyStore()
	backing := seedReadyBackingBackupOwner(t, store, 1120, "instance-history")
	repository, err := newBackupRuntimeRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	request := backupruntime.BackupRecoveryPointPageRequest{Limit: 1}
	empty, err := repository.ListVerifiedBackingRecoveryPoints(ctx, backing.ProjectID, request)
	if err != nil || empty.Revision <= 0 || len(empty.Items) != 0 {
		t.Fatalf("unconfigured Backing history: %#v, %v", empty, err)
	}
	identity, err := store.Get(
		ctx,
		backuppolicy.BackupSourceIdentityKey(backing.EnvironmentID, core.BackupSourceInstance, backing.ServiceID),
	)
	if err != nil || identity == nil || identity.Entry != nil {
		t.Fatalf("history read allocated an instance source: %#v, %v", identity, err)
	}
	at := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	prepared, err := backupsources.PrepareInstanceSource(ctx, store, backing.ProjectID, 0, at)
	if err != nil {
		t.Fatal(err)
	}
	result, err := store.Transact(ctx, prepared.Conditions, prepared.Mutations)
	if err != nil || !result.Succeeded {
		t.Fatalf("seed Backing instance source: %#v, %v", result, err)
	}
	recipient := newTestBackupRecipient(t)
	older := testBackingInstanceHistoryPoint(backing, prepared.Source.ID, recipient, at, 1121)
	newer := testBackingInstanceHistoryPoint(backing, prepared.Source.ID, recipient, at.Add(time.Minute), 1122)
	seedBackupRuntimePointAuthority(t, store, older)
	seedBackupRuntimePointAuthority(t, store, newer)
	first, err := repository.ListVerifiedBackingRecoveryPoints(ctx, backing.ProjectID, request)
	if err != nil || len(first.Items) != 1 || first.Items[0].Record.ID != newer.ID || first.NextID != newer.ID {
		t.Fatalf("latest Backing point: %#v, %v", first, err)
	}
	if _, err := repository.ListVerifiedRecoveryPointsByEnvironment(ctx, backing.EnvironmentID, request); !isKind(
		err,
		errs.KindInternal,
	) {
		t.Fatalf("consumer history accepted an instance point: %v", err)
	}
	// An indexed point with valid object evidence but another Backing Project
	// must not be hidden or allowed to shift the current page boundaries.
	foreign := testBackingInstanceHistoryPoint(backing, prepared.Source.ID, recipient, at.Add(2*time.Minute), 1123)
	foreign.Instance.BackingProjectID = hierarchyTestID(ids.KindProject, 1124)
	seedBackupRuntimePointAuthority(t, store, foreign)
	if _, err := repository.ListVerifiedBackingRecoveryPoints(ctx, backing.ProjectID, request); !isKind(
		err,
		errs.KindInternal,
	) {
		t.Fatalf("Backing history accepted a point from another project: %v", err)
	}
	foreignSource := hierarchyTestID(ids.KindBackupSource, 1125)
	newest := testBackingInstanceHistoryPoint(backing, foreignSource, recipient, at.Add(3*time.Minute), 1126)
	seedBackupRuntimePointAuthority(t, store, newest)
	if _, err := repository.ListVerifiedBackingRecoveryPoints(ctx, backing.ProjectID, request); !isKind(
		err,
		errs.KindInternal,
	) {
		t.Fatalf("Backing history accepted a point outside the resolved source catalog: %v", err)
	}
	// The prior fixed continuation still sees only its validated snapshot.
	request.Revision, request.AfterID = first.Revision, first.NextID
	next, err := repository.ListVerifiedBackingRecoveryPoints(ctx, backing.ProjectID, request)
	if err != nil || next.Revision != first.Revision || len(next.Items) != 1 || next.Items[0].Record.ID != older.ID ||
		next.NextID != "" {
		t.Fatalf("fixed Backing continuation: %#v, %v", next, err)
	}
}

func testBackingInstanceHistoryPoint(
	backing backingservices.Record,
	sourceID, recipient string,
	at time.Time,
	seed int64,
) backupruntime.BackupRecoveryPointRecord {
	pointID := ids.NewAt(ids.KindRecoveryPoint, at, seed)
	object := testBackupObject("production/" + backing.EnvironmentID + "/" + sourceID + "/" + pointID + "/artifact.bin")
	return backupruntime.BackupRecoveryPointRecord{
		BackupRecoveryPointSnapshot: backupruntime.BackupRecoveryPointSnapshot{
			BackupRecoveryPointTargetSnapshot: backupruntime.BackupRecoveryPointTargetSnapshot{
				ID: pointID, EnvironmentID: backing.EnvironmentID, TargetID: backing.ServiceID,
				SourceID: sourceID, SourceKind: backupruntime.BackupRuntimeSourceInstance,
				ConnectorID: object.Target.ConnectorID, ConnectorPrefix: object.Target.ConnectorPrefix,
				ConnectorEndpoint: object.Target.ConnectorEndpoint, ConnectorBucket: object.Target.ConnectorBucket,
				ConnectorRegion: object.Target.ConnectorRegion, ConnectorPathStyle: object.Target.ConnectorPathStyle,
				ObjectKey: object.Target.ObjectKey, SourceFormat: backupruntime.BackupRuntimeFormatPostgresInstance,
				Encryption: backupruntime.BackupRuntimeEncryptionAge, KeyEra: 1, Recipient: recipient, CreatedAt: at,
			},
			Evidence: testBackupArtifact(), Object: object,
			Instance: backupruntime.BackupInstancePointIdentity{
				BackingProjectID: backing.ProjectID,
				RuntimeSHA256:    testBackupDigest,
			},
			InstanceArchive: backupruntime.BackupInstanceArchiveEvidence{
				AdapterContractVersion: backupobject.InstanceAdapterContractVersion,
				SourceServerVersion:    "16.9", BackupToolVersion: "16.9", EntryCount: 1, TreeSizeBytes: 512,
				CatalogInventorySHA256: testBackupDigest, ContentManifestSHA256: testBackupDigest, FullTreeSHA256: testBackupDigest,
			},
		},
		VerifiedAt: at.Add(time.Second),
	}
}
