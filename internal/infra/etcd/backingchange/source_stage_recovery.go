package backingchange

import (
	"bytes"
	"context"
	"crypto/sha256"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupformat"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// ResolveInstanceRestoreSourceRecovery classifies download-only bytes. Call
// only for the authenticated pre-Ready staging inventory: its local recovery
// session owns both the Agent staging root and the inventoried point locks,
// excluding the previous reader. No database helper uses this source stage.
// Only absence of the Backing index lets the ordinary Backup classifier handle
// the same inventory entry. A corrupt or foreign index fails closed.
func (repository *Repository) ResolveInstanceRestoreSourceRecovery(ctx context.Context, identity workexecution.Identity,
	entry *agentpb.BackupRecoveredStage,
) (*agentpb.BackupStagingDisposition, []keyvalue.Condition, bool, error) {
	if identity.Validate() != nil || identity.Executor != workexecution.Agent ||
		executionplan.ValidateBackupStagingInventory(
			&agentpb.BackupStagingInventory{Entries: []*agentpb.BackupRecoveredStage{entry}}) != nil {
		return nil, nil, false, conflict("instance restore source recovery identity is invalid")
	}
	key := instanceRestoreSourceIndexKey(entry.GetRecoveryKeySha256())
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}})
	if err != nil {
		return nil, nil, false, err
	}
	if read == nil {
		return nil, nil, false, conflict("instance restore source recovery index snapshot is unavailable")
	}
	defer keyvalue.ClearValues(read.Values)
	if read.ReadRevision <= 0 || len(read.Values) != 1 {
		return nil, nil, false, conflict("instance restore source recovery index snapshot is invalid")
	}
	indexed := read.Values[0]
	if indexed == nil {
		return nil, nil, false, nil
	}
	index, err := decodeInstanceRestoreSourceIndex(indexed, key, read.ReadRevision, entry.GetRecoveryKeySha256())
	if err != nil || index.Attempt.Executor.HostID != identity.HostID ||
		!matchesInstanceRestoreSourceFiles(index, entry) {
		return nil, nil, true, conflict(
			"instance restore source recovery differs from the exact host or download evidence",
		)
	}
	guards, err := repository.readInstanceRestoreSourceOwner(ctx, index, indexed.ModRevision, read.ReadRevision)
	if err != nil {
		return nil, nil, true, err
	}
	guards = append(guards, keyvalue.Condition{Key: key, ModRevision: indexed.ModRevision})
	return &agentpb.BackupStagingDisposition{RecoveryKeySha256: bytes.Clone(entry.GetRecoveryKeySha256()),
			Disposition: &agentpb.BackupStagingDisposition_DiscardRecovered{
				DiscardRecovered: &agentpb.BackupDiscardRecovered{},
			}},
		guards, true, nil
}

func (repository *Repository) readInstanceRestoreSourceOwner(ctx context.Context, index instanceRestoreSourceIndex,
	grantRevision, revision int64,
) ([]keyvalue.Condition, error) {
	ref := index.Attempt
	grantKey, stateKey := GrantKey(ref.WorkID, 1), StateKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, grantKey, stateKey)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(values)
	grant, err := decode[storedGrant](grantKind, values[0], grantKey, revision)
	if err != nil || values[0].Version != 1 || values[0].ModRevision != grantRevision ||
		grant.Attempt != ref || grant.Effect.Plan != index.Plan {
		return nil, conflict("instance restore source index and candidate grant were not committed together")
	}
	state, err := decode[storedState](stateKind, values[1], stateKey, revision)
	if err != nil || values[1].ModRevision < grantRevision || state.TaskID != ref.TaskID ||
		state.WorkID != ref.WorkID ||
		state.Plan.Operation != change.RestoreInstance ||
		state.Plan.RecoveryPoint != index.PointID ||
		state.Plan.RestoreArtifact == nil ||
		*state.Plan.RestoreArtifact != index.Artifact {
		return nil, conflict("instance restore source is no longer bound to its retained Backing change")
	}
	first, err := (change.Cutover{Plan: index.Plan}).Begin(state.Plan)
	if err != nil || first.Pending == nil || *first.Pending != grant.Effect {
		return nil, conflict("instance restore source grant is not the exact initial candidate effect")
	}
	view, err := repository.work.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, revision)
	if err != nil {
		return nil, err
	}
	attempt, item := view.Attempt.Attempt, view.Work.Item.Item
	if attempt.StartedAt == nil || attempt.Direction != workexecution.Forward || attempt.Input != index.Plan ||
		item.Operation != workexecution.BackingChange || item.Input == nil || *item.Input != index.Plan ||
		item.Placement.HostID != ref.Executor.HostID {
		return nil, conflict("instance restore source has no matching retained started attempt")
	}
	return []keyvalue.Condition{
		{Key: grantKey, ModRevision: grantRevision}, {Key: stateKey, ModRevision: values[1].ModRevision},
		{Key: workqueue.TaskKey(ref.TaskID), ModRevision: view.Work.Task.Revision},
		{Key: workqueue.ItemKey(ref.WorkID), ModRevision: view.Work.Item.Revision},
		{Key: workqueue.AttemptKey(ref.AttemptID), ModRevision: view.Attempt.Revision},
	}, nil
}

func matchesInstanceRestoreSourceFiles(index instanceRestoreSourceIndex, entry *agentpb.BackupRecoveredStage) bool {
	evidence := index.Evidence
	stored, err := backupformat.AgeStoredSize(evidence.SourceSizeBytes)
	if err != nil || stored != evidence.StoredSizeBytes || entry.GetDatabaseExecution() || len(entry.GetFiles()) == 0 ||
		evidence.SourceSHA256 == ([sha256.Size]byte{}) || evidence.StoredSHA256 == ([sha256.Size]byte{}) ||
		evidence.SourceSHA256 == evidence.StoredSHA256 {
		return false
	}
	for _, file := range entry.GetFiles() {
		size, digest := evidence.SourceSizeBytes, evidence.SourceSHA256
		switch file.GetRole() {
		case agentpb.BackupRecoveredFileRole_BACKUP_RECOVERED_FILE_ROLE_STORED_OBJECT:
			size, digest = evidence.StoredSizeBytes, evidence.StoredSHA256
		case agentpb.BackupRecoveredFileRole_BACKUP_RECOVERED_FILE_ROLE_SOURCE_PLAINTEXT:
		default:
			return false
		}
		if file.GetPartial() {
			if file.GetSizeBytes() > size {
				return false
			}
		} else if file.GetSizeBytes() != size || !bytes.Equal(file.GetSha256(), digest[:]) {
			return false
		}
	}
	return true
}
