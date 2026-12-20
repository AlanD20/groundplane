package etcd

import (
	"context"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backuppolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupsources"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchydeletion"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// BAK-01, BAK-17: a lost primary leaves the Backing Service's backup authority
// intact. A new deletion admission must prevent publication from a prior read.
func TestBackingBackupOwnerFencesDeletionWithMissingRuntime(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := newMemoryHierarchyStore()
	backing := seedReadyBackingBackupOwner(t, store, 980, "backup-owner")
	result, err := store.Transact(ctx, nil, []keyvalue.Mutation{{
		Type: keyvalue.MutationDelete, Key: services.ServiceRuntimeKey(backing.ServiceID),
	}})
	if err != nil || !result.Succeeded {
		t.Fatalf("configure missing primary fixture: %#v, %v", result, err)
	}
	repository, err := backingservices.NewRepository(store)
	if err != nil {
		t.Fatalf("create Backing Service repository: %v", err)
	}
	owner, err := repository.ReadBackupOwner(ctx, backing.ProjectID, 0)
	if err != nil || owner.ServiceID != backing.ServiceID || owner.EnvironmentID != backing.EnvironmentID ||
		owner.Project.TenantID != "" || owner.Adapter != "postgres" || owner.AdapterVersion != "16" {
		t.Fatalf("read backup owner without runtime: %#v, %v", owner, err)
	}
	project, err := store.Get(ctx, hierarchy.ProjectKey(backing.ProjectID))
	if err != nil || project == nil || project.Entry == nil {
		t.Fatalf("read fixture Project: %#v, %v", project, err)
	}
	now := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	tombstone, err := hierarchydeletion.EncodeHierarchyDeletionRecord(hierarchydeletion.HierarchyDeletionTombstone{
		Schema: 1, TargetKind: hierarchydeletion.HierarchyDeletionTargetBacking, TargetID: backing.ProjectID,
		TargetRevision: project.Entry.ModRevision, OperationKind: hierarchydeletion.HierarchyDeletionOperationBacking,
		OperationID: "del_00000000000000000000000000000001", DeletionEpoch: 1,
		CurrentTaskID: hierarchyTestID(
			ids.KindTask,
			992,
		), Workspace: hierarchydeletion.HierarchyDeletionWorkspace{Type: "platform"},
		SnapshotRevision: owner.ReadRevision, Phase: hierarchydeletion.HierarchyDeletionPlanning,
		CreatedAt: now, AttemptDeadline: now.Add(time.Hour),
	}, hierarchydeletion.HierarchyDeletionSmallRecordBytes)
	if err != nil {
		t.Fatalf("encode Backing Service deletion admission: %v", err)
	}
	result, err = store.Transact(ctx, nil, []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Value: tombstone,
		Key: hierarchydeletion.HierarchyDeletionTombstoneKey(
			string(hierarchydeletion.HierarchyDeletionTargetBacking),
			backing.ProjectID,
		),
	}})
	if err != nil || !result.Succeeded {
		t.Fatalf("publish Backing Service deletion admission: %#v, %v", result, err)
	}
	if _, err := repository.ReadBackupOwner(ctx, backing.ProjectID, 0); !isKind(err, errs.KindResourceInUse) {
		t.Fatalf("read live backup owner after deletion admission: %v", err)
	}
	prior, err := repository.ReadBackupOwner(ctx, backing.ProjectID, owner.ReadRevision)
	if err != nil || prior.ReadRevision != owner.ReadRevision || prior.ServiceID != owner.ServiceID {
		t.Fatalf("read fixed backup owner after deletion admission: %#v, %v", prior, err)
	}
	policy, err := backuppolicy.EncodeBackupPolicyRecord(backuppolicy.BackupPolicyRecord{
		EnvironmentID: owner.EnvironmentID, UpdatedAt: now,
	})
	if err != nil {
		t.Fatalf("encode fixture policy: %v", err)
	}
	policyKey := backuppolicy.BackupPolicyKey(backing.EnvironmentID)
	result, err = store.Transact(ctx, prior.Conditions, []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: policyKey, Value: policy,
	}})
	if err != nil || result.Succeeded {
		t.Fatalf("publish stale backup policy after deletion admission: %#v, %v", result, err)
	}
	stored, err := store.Get(ctx, policyKey)
	if err != nil || stored == nil || stored.Entry != nil {
		t.Fatalf("stale publication changed the policy: %#v, %v", stored, err)
	}
}

// BAK-02, BAK-05: a stale candidate may not publish its source after the
// desired backing revision changes. A settled source remains the same after a
// subsequent revision change, so recovery history keeps its source identity.
func TestBackingInstanceSourceKeepsLineageAcrossDesiredRevisions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := newMemoryHierarchyStore()
	backing := seedReadyBackingBackupOwner(t, store, 1010, "instance-source")
	now := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	stale, err := backupsources.PrepareInstanceSource(ctx, store, backing.ProjectID, 0, now)
	if err != nil {
		t.Fatalf("prepare initial instance source: %v", err)
	}
	desired := core.Service{
		ID: backing.ServiceID, Name: "postgres", Image: "postgres:16.1-alpine", Strategy: core.StrategyRecreate,
		Adapter: "postgres", AdapterVersion: "16", FactsPrefix: "pg_",
	}
	seedDesiredServiceFixture(t, ctx, store, backing.EnvironmentID, desired, backing.BackingNetworkID, 1040, true, true)
	result, err := store.Transact(ctx, stale.Conditions, stale.Mutations)
	if err != nil || result.Succeeded {
		t.Fatalf("publish stale instance source: %#v, %v", result, err)
	}
	staleSource, err := store.Get(ctx, backuppolicy.BackupSourceKey(stale.Source.ID))
	if err != nil || staleSource == nil || staleSource.Entry != nil {
		t.Fatalf("stale source persisted: %#v, %v", staleSource, err)
	}
	current, err := backupsources.PrepareInstanceSource(ctx, store, backing.ProjectID, 0, now)
	if err != nil || current.Source.TargetID != backing.ServiceID ||
		current.Source.EnvironmentID != backing.EnvironmentID || current.Source.Kind != core.BackupSourceInstance {
		t.Fatalf("prepare current instance source: %#v, %v", current, err)
	}
	result, err = store.Transact(ctx, current.Conditions, current.Mutations)
	if err != nil || !result.Succeeded {
		t.Fatalf("publish current instance source: %#v, %v", result, err)
	}
	desired.Image = "postgres:16.2-alpine"
	seedDesiredServiceFixture(t, ctx, store, backing.EnvironmentID, desired, backing.BackingNetworkID, 1041, true, true)
	retained, err := backupsources.PrepareInstanceSource(ctx, store, backing.ProjectID, 0, now.Add(time.Hour))
	if err != nil || retained.Source != current.Source || len(retained.Mutations) != 0 {
		t.Fatalf("reuse source after desired revision change: %#v, %v", retained, err)
	}
}

func seedReadyBackingBackupOwner(
	t *testing.T,
	store *memoryHierarchyStore,
	offset int64,
	slug string,
) backingservices.Record {
	t.Helper()
	ctx := context.Background()
	backing := seedBackingService(t, store, offset, slug)
	environmentKey := hierarchy.EnvironmentKey(backing.EnvironmentID)
	value, err := store.Get(ctx, environmentKey)
	if err != nil || value == nil || value.Entry == nil {
		t.Fatalf("read fixture Environment: %#v, %v", value, err)
	}
	environment, err := hierarchy.DecodeEnvironment(value.Entry.Value)
	if err != nil {
		t.Fatalf("decode fixture Environment: %v", err)
	}
	environment, err = hierarchy.CompleteEnvironmentProvisioning(environment, environment.CreateTaskID, true)
	if err != nil {
		t.Fatalf("complete fixture Environment provisioning: %v", err)
	}
	encodedEnvironment, err := hierarchy.EncodeEnvironment(environment)
	if err != nil {
		t.Fatalf("encode fixture Environment: %v", err)
	}
	result, err := store.Transact(ctx, nil, []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: environmentKey, Value: encodedEnvironment,
	}})
	if err != nil || !result.Succeeded {
		t.Fatalf("persist ready fixture Environment: %#v, %v", result, err)
	}
	return backing
}
