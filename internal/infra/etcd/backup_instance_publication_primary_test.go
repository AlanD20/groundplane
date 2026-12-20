package etcd

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backuppolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/servicefactauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
)

func TestDirectInstanceBackupPublicationRejectsConcurrentManagedInstallation(t *testing.T) {
	ctx := t.Context()
	store := newMemoryHierarchyStore()
	backing := seedReadyBackingBackupOwner(t, store, 1350, "backup-source")
	sourceID := ids.New(ids.KindBackupSource)
	format := backupruntime.BackupRuntimeFormatPostgresInstance
	headKey := blueprints.EnvironmentBlueprintHeadKey(backing.EnvironmentID)
	runtimeKey := servicefactauthority.Key(
		backupplanning.InstanceRuntimeKind(format),
		backing.EnvironmentID,
		backing.ServiceID,
	)
	intentKey := services.ServiceRuntimeKey(backing.ServiceID)
	installationKey := backingservices.ManagedPostgresInstallationKey(backing.ProjectID)
	runtime := []byte("captured PostgreSQL runtime metadata")
	seeded, err := store.Transact(ctx, nil, []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: runtimeKey, Value: runtime},
		{
			Type:  keyvalue.MutationPut,
			Key:   backuppolicy.BackupSourceEnvironmentKey(backing.EnvironmentID, sourceID),
			Value: []byte(sourceID),
		},
		{
			Type: keyvalue.MutationPut,
			Key: backuppolicy.BackupSourceIdentityKey(
				backing.EnvironmentID,
				core.BackupSourceInstance,
				backing.ServiceID,
			),
			Value: []byte(sourceID),
		},
	})
	if err != nil || !seeded.Succeeded {
		t.Fatal("seed Direct instance authority", err)
	}
	head, err := store.Get(ctx, headKey)
	if err != nil || head.Entry == nil {
		t.Fatal("read Direct backing desired head", err)
	}
	intent, err := store.Get(ctx, intentKey)
	if err != nil || intent.Entry == nil {
		t.Fatal("read Direct backing runtime intent", err)
	}
	runtimeHash, intentHash := sha256.Sum256(runtime), sha256.Sum256(intent.Entry.Value)
	source := backupruntime.BackupRunSourceAttemptRecord{
		SourceID: sourceID, TargetID: backing.ServiceID, TargetRevision: head.Entry.ModRevision, Format: format,
		Snapshot: backupruntime.BackupRunSourceSnapshot{Instance: &backupruntime.BackupInstanceSourceSnapshot{
			BackingProjectID: backing.ProjectID, BackingEnvironmentID: backing.EnvironmentID, BackingServiceID: backing.ServiceID,
			BackingServiceRevision: head.Entry.ModRevision, RuntimeRevision: seeded.Revision, RuntimeSHA256: hex.EncodeToString(runtimeHash[:]),
			IntentRevision: intent.Entry.ModRevision, IntentSHA256: hex.EncodeToString(intentHash[:]), Format: format,
		}},
	}
	guards, err := backupplanning.InstancePublicationConditions(ctx, store, source, seeded.Revision)
	if err != nil {
		t.Fatal("read Direct backup publication", err)
	}
	guards = backupRunExternalConditions(
		backupruntime.BackupRunRecord{Sources: []backupruntime.BackupRunSourceAttemptRecord{source}},
		guards,
	)
	if !slices.Contains(guards, keyvalue.Condition{Key: installationKey}) {
		t.Fatal("publication dropped the Direct installation absence comparison")
	}
	advanced, err := store.Transact(ctx, nil, []keyvalue.Mutation{{Type: keyvalue.MutationPut,
		Key: installationKey, Value: []byte("new installation authority")}})
	if err != nil || !advanced.Succeeded {
		t.Fatal("simulate concurrent replacement of installation absence", err)
	}
	result, err := store.Transact(ctx, guards, []keyvalue.Mutation{{Type: keyvalue.MutationPut,
		Key: "/fixture/backup-publication", Value: []byte(strings.Repeat("a", 16))}})
	if err != nil || result.Succeeded {
		t.Fatalf("Direct capture committed across a changed installation: %+v %v", result, err)
	}
	if _, err := backupplanning.InstancePublicationConditions(ctx, store, source, advanced.Revision); err == nil {
		t.Fatal("reopened Direct launch with a non-absent installation")
	}
}
