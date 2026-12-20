package backingchange

import (
	"context"
	"crypto/sha256"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backupformat"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestInstanceRestoreSourceRecoveryRequiresExactCoCommittedGrant(t *testing.T) {
	store, repository, ref, now := nativeCutoverFixture(t)
	ctx := t.Context()
	state, err := repository.Read(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	_, digest, err := executionplan.BackingInstanceRestoreStagingIdentity(
		ref.TaskID,
		ref.AttemptID,
		state.Plan.RecoveryPoint,
	)
	if err != nil {
		t.Fatal(err)
	}
	grant, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := backupformat.AgeStoredSize(256)
	if err != nil {
		t.Fatal(err)
	}
	index := instanceRestoreSourceIndex{Attempt: ref, Plan: grant.Effect.Plan, Artifact: *state.Plan.RestoreArtifact,
		PointID: state.Plan.RecoveryPoint, Evidence: backupobject.Evidence{
			SourceSizeBytes: 256, SourceSHA256: sha256.Sum256([]byte("fixture plaintext")),
			StoredSizeBytes: stored, StoredSHA256: sha256.Sum256([]byte("fixture ciphertext")),
		}}
	indexKey := instanceRestoreSourceIndexKey(digest)
	encoded, err := encode(instanceRestoreSourceIndexKind, index)
	if err != nil {
		t.Fatal(err)
	}
	indexMutation := keyvalue.Mutation{Type: keyvalue.MutationPut, Key: indexKey, Value: encoded}
	grant.Change.Conditions = append(grant.Change.Conditions, keyvalue.Condition{Key: indexKey})
	grant.Change.Mutations = append(grant.Change.Mutations, indexMutation)
	grantRevision := store.commit(t, grant.Change)
	repository, err = NewRepository(sourceStageRevisionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	entry := &agentpb.BackupRecoveredStage{RecoveryKeySha256: digest, Files: []*agentpb.BackupRecoveredFile{
		{Role: agentpb.BackupRecoveredFileRole_BACKUP_RECOVERED_FILE_ROLE_SOURCE_PLAINTEXT,
			SizeBytes: 12, Sha256: index.Evidence.SourceSHA256[:], Partial: proto.Bool(true)},
		{Role: agentpb.BackupRecoveredFileRole_BACKUP_RECOVERED_FILE_ROLE_STORED_OBJECT,
			SizeBytes: stored, Sha256: index.Evidence.StoredSHA256[:], Partial: proto.Bool(false)},
	}}
	decision, guards, found, err := repository.ResolveInstanceRestoreSourceRecovery(ctx, ref.Executor, entry)
	if err != nil || !found || decision.GetDiscardRecovered() == nil || len(guards) != 6 {
		t.Fatalf("exact source-only stage was not released for cleanup: %v", err)
	}
	for _, edit := range []func(*agentpb.BackupRecoveredStage){
		func(entry *agentpb.BackupRecoveredStage) { entry.DatabaseExecution = true },
		func(entry *agentpb.BackupRecoveredStage) { entry.Files[0].SizeBytes = 257 },
		func(entry *agentpb.BackupRecoveredStage) { entry.Files[1].Sha256 = index.Evidence.SourceSHA256[:] },
	} {
		changed := proto.CloneOf(entry)
		edit(changed)
		if decision, _, found, err := repository.ResolveInstanceRestoreSourceRecovery(ctx, ref.Executor, changed); err == nil ||
			!found ||
			decision != nil {
			t.Fatal("an unsafe indexed source received a discard disposition")
		}
	}
	otherHost := ref.Executor
	otherHost.HostID = ids.New(ids.KindHost)
	if decision, _, found, err := repository.ResolveInstanceRestoreSourceRecovery(ctx, otherHost, entry); err == nil ||
		!found ||
		decision != nil {
		t.Fatal("a foreign host received an indexed source discard disposition")
	}
	store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: indexKey}}})
	if _, _, found, err := repository.ResolveInstanceRestoreSourceRecovery(ctx, ref.Executor, entry); err != nil ||
		found {
		t.Fatal("missing index should leave the entry to the ordinary Backup classifier")
	}
	if store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{indexMutation}}) == grantRevision {
		t.Fatal("test must separate the source index and grant revisions")
	}
	if decision, _, found, err := repository.ResolveInstanceRestoreSourceRecovery(ctx, ref.Executor, entry); err == nil ||
		!found ||
		decision != nil {
		t.Fatal("a reconstructed source index admitted cleanup without its original grant revision")
	}
}

// The shared MVCC fixture records prior versions but does not normally expose
// etcd's per-key version counter. A source index must be immutable.
type sourceStageRevisionStore struct{ *mvccStore }

func (store sourceStageRevisionStore) GetMany(
	ctx context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	read, err := store.mvccStore.GetMany(ctx, request)
	if err != nil {
		return nil, err
	}
	for _, found := range read.Values {
		if found == nil {
			continue
		}
		for _, version := range store.records[found.Key] {
			if version.ModRevision > read.ReadRevision {
				break
			}
			if version.Value == nil {
				found.Version = 0
			} else {
				found.Version++
			}
		}
	}
	return read, nil
}
