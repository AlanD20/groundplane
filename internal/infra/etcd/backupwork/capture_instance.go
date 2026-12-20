package backupwork

import (
	"bytes"
	"context"
	"crypto/sha256"

	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// Recheck the approved backing scope, serving generation and runtime intent
// before granting the exact helper launch. Later settlement uses the retained
// receipt and must remain possible if current desired state has changed.
func (repository *InputRepository) captureInstanceGuards(ctx context.Context,
	source backupruntime.BackupRunSourceAttemptRecord, scope *agentpb.BackupPlanScope,
	capture *agentpb.BackupCaptureAuthority, revision int64,
) ([]keyvalue.Condition, error) {
	instance := capture.GetInstance()
	if source.Kind != backupruntime.BackupRuntimeSourceInstance || instance == nil || len(scope.GetServices()) != 1 ||
		!source.Snapshot.Instance.MatchesManagedPostgresPrimary(instance.GetPostgres().GetManagedPrimary()) {
		return nil, conflict("instance backup launch lacks its approved scope")
	}
	environmentID, projectID, serviceID := scope.EnvironmentId, scope.ProjectId, source.TargetID
	fact := scope.Services[0]
	if fact.GetServiceId() != serviceID || fact.GetPriorRuntimeIntent().GetKind() !=
		agentpb.BackupServiceRuntimeIntent_BACKUP_SERVICE_RUNTIME_INTENT_RUNNING {
		return nil, conflict("instance backup source is no longer an approved running runtime")
	}
	conditions, err := backupplanning.InstancePublicationConditions(ctx, repository.store, source, revision)
	if err != nil {
		return nil, err
	}
	keys := []string{
		hierarchy.ProjectKey(projectID), hierarchy.EnvironmentKey(environmentID),
		deletions.TombstoneKey(deletions.BackingServiceTombstoneKind, projectID),
		deletions.TombstoneKey(string(deletions.DeletionTargetEnvironment), environmentID),
	}
	expected := []*agentpb.RevisionDigest{scope.Project, scope.Environment}
	read, err := repository.readSettlementKeys(ctx, keys, revision)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(read.Values)
	for index, sealed := range expected {
		live := read.Values[index]
		if live == nil || sealed == nil || live.ModRevision != sealed.ModRevision {
			return nil, conflict("instance backup runtime authority changed before helper launch")
		}
		digest := sha256.Sum256(live.Value)
		if !bytes.Equal(digest[:], sealed.Sha256) {
			return nil, conflict("instance backup runtime digest changed before helper launch")
		}
		conditions = append(conditions, keyvalue.Condition{Key: keys[index], ModRevision: live.ModRevision})
	}
	for index := len(expected); index < len(keys); index++ {
		if read.Values[index] != nil {
			return nil, conflict("instance backup owner is being deleted")
		}
		conditions = append(conditions, keyvalue.Condition{Key: keys[index]})
	}
	return conditions, nil
}

func validateInstanceUploadMetadata(
	run backupruntime.BackupRunRecord,
	source backupruntime.BackupRunSourceAttemptRecord,
	cursor *agentpb.BackupCaptureResume,
) error {
	var count uint32
	var observed []byte
	switch {
	case cursor.GetUploadCompleted() != nil:
		count, observed = cursor.GetUploadCompleted().MetadataCount, cursor.GetUploadCompleted().MetadataSha256
	case cursor.GetUploadVerified() != nil:
		count, observed = cursor.GetUploadVerified().MetadataCount, cursor.GetUploadVerified().MetadataSha256
	default:
		return conflict("instance backup report lacks object metadata evidence")
	}
	artifact, err := backupruntime.BackupRunSourceObjectArtifact(run, source)
	if err != nil {
		return err
	}
	wantCount, wantDigest := artifact.MetadataEvidence()
	if count != wantCount || !bytes.Equal(observed, wantDigest[:]) {
		return conflict("instance backup object metadata differs from the prepared archive")
	}
	return nil
}
