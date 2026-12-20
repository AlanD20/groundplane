package backupwork

import (
	"bytes"
	"context"
	"crypto/sha256"

	"github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/servicefactauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// captureDatabaseGuards checks the captured Attach and backing ownership at the
// dump-start grant. Later result/cleanup reports must remain admissible after
// desired state changes; these guards therefore do not apply to settlement.
func (repository *InputRepository) captureDatabaseGuards(ctx context.Context,
	source backupruntime.BackupRunSourceAttemptRecord, scope *agentpb.BackupPlanScope, revision int64,
) ([]keyvalue.Condition, error) {
	snapshot, err := backupplanning.SelectBackupDatabasePublicationSnapshot(source)
	if err != nil {
		return nil, err
	}
	keys := []string{attachments.AttachKey(source.TargetID), attachments.AttachFactsKey(source.TargetID),
		hierarchy.ProjectKey(snapshot.BackingProjectID), hierarchy.EnvironmentKey(snapshot.BackingEnvironmentID),
		blueprints.EnvironmentBlueprintHeadKey(snapshot.BackingEnvironmentID)}
	postgres := source.Snapshot.Postgres
	if postgres != nil {
		keys = append(keys, backingrecords.ManagedPostgresInstallationKey(snapshot.BackingProjectID))
		if postgres.ManagedPrimaryRevision > 0 {
			keys = append(
				keys,
				servicefactauthority.Key(
					servicefactauthority.BackingRuntime,
					snapshot.BackingEnvironmentID,
					snapshot.BackingServiceID,
				),
				services.ServiceRuntimeKey(snapshot.BackingServiceID),
			)
		}
	}
	read, err := repository.readSettlementKeys(ctx, keys, revision)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(read.Values)
	if err := backupplanning.ValidateBackupDatabasePublicationEvidence(read.Values[:5], source, snapshot); err != nil {
		return nil, err
	}
	if postgres != nil && keyvalue.RevisionOf(read.Values[5]) != postgres.ManagedPrimaryRevision {
		return nil, conflict("PostgreSQL backup installation changed before the dump")
	}
	if postgres != nil && postgres.ManagedPrimaryRevision > 0 {
		var database *agentpb.BackupServiceFact
		for _, fact := range scope.GetServices() {
			if fact.GetServiceId() == snapshot.BackingServiceID {
				database = fact
				break
			}
		}
		if !captureDatabaseRecordMatches(read.Values[6], database.GetCompose()) ||
			!captureDatabaseRecordMatches(read.Values[7], database.GetPriorRuntimeIntent().GetIntent()) {
			return nil, conflict("Managed PostgreSQL applied runtime or intent changed before the dump")
		}
	}
	guards := make([]keyvalue.Condition, len(keys))
	for index, key := range keys {
		guards[index] = keyvalue.Condition{Key: key, ModRevision: keyvalue.RevisionOf(read.Values[index])}
	}
	return guards, nil
}

func captureDatabaseRecordMatches(value *keyvalue.KeyValue, reference *agentpb.RevisionDigest) bool {
	if value == nil || reference == nil || value.ModRevision != reference.ModRevision {
		return false
	}
	digest := sha256.Sum256(value.Value)
	return bytes.Equal(digest[:], reference.Sha256)
}
