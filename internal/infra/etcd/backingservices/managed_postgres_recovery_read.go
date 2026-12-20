package backingservices

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

func (repository *Repository) readManagedPostgresRecovery(ctx context.Context, owner BackupOwner,
	snapshot ManagedPostgresInstallationSnapshot,
) (ManagedPostgresInstallationSnapshot, error) {
	var zero ManagedPostgresInstallationSnapshot
	source := snapshot.Installation
	if snapshot.Version < 2 || ids.Validate(ids.KindTask, source.RecoveryTaskID) != nil {
		return zero, invalidManagedPostgresInstallation()
	}
	key := ManagedPostgresRecoveryKey(owner.ProjectID, source.RecoveryTaskID)
	read, err := repository.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Revision: owner.ReadRevision, Keys: []string{key}},
	)
	if err != nil {
		return zero, err
	}
	if read == nil || read.ReadRevision != owner.ReadRevision || len(read.Values) != 1 {
		return zero, invalidManagedPostgresInstallation()
	}
	defer keyvalue.ClearValues(read.Values)
	row := read.Values[0]
	if row == nil || row.Key != key || row.Version != 1 || row.ModRevision != snapshot.Revision {
		return zero, invalidManagedPostgresInstallation()
	}
	record, err := recordcodec.Decode[managedPostgresRecovery](row.Value, managedPostgresRecoveryKind)
	if err != nil || !validManagedPostgresRecovery(record) || record.Forward.TaskID != source.RecoveryTaskID ||
		record.PromotionTaskID != source.PromotionTaskID || record.RollbackTaskID != source.RollbackTaskID || record.After != source.Topology ||
		record.Before.Version != snapshot.Version-1 || record.PolicyRevision >= row.ModRevision {
		return zero, invalidManagedPostgresInstallation()
	}
	// A restart advances the installed row without moving the logical head.
	// Reopen the initial or promotion authority from its immutable provenance
	// using the current fixed MVCC view, even after the earlier row is compacted.
	base := ManagedPostgresInstallationSnapshot{Installation: source, ReadRevision: snapshot.ReadRevision,
		Revision: record.Base.Revision, Version: record.Base.Version, Conditions: snapshot.Conditions}
	base.Installation.Topology, base.Installation.RecoveryTaskID = record.Base.Topology, ""
	if source.RollbackTaskID != "" {
		base, err = repository.readManagedPostgresRollbackInstallation(ctx, owner, base)
		if err != nil || base.Reference != record.Base.Reference {
			return zero, invalidManagedPostgresInstallation()
		}
		snapshot.Previous = base.Previous
	} else if source.PromotionTaskID != "" {
		base, err = repository.readManagedPostgresPromotion(ctx, owner, base)
		if err != nil || base.Reference != record.Base.Reference {
			return zero, invalidManagedPostgresInstallation()
		}
		snapshot.Previous = base.Previous
		snapshot.PromotionRevision = base.Revision
	} else if source.AdoptionTaskID != "" {
		base, err = repository.readManagedPostgresAdoptionInstallation(ctx, owner, base)
		if err != nil || base.Reference != record.Base.Reference {
			return zero, invalidManagedPostgresInstallation()
		}
		// Recovery restarts the same Managed primary with the same storage and
		// networks. The historical Direct fence still applies to that storage.
		if base.AdoptionHolder == nil || !base.AdoptionHolder.MatchesPrimary(source.Topology) {
			return zero, invalidManagedPostgresInstallation()
		}
		snapshot.AdoptionHolder = base.AdoptionHolder
	} else {
		if base.Version != 1 || validateManagedPostgresInstallation(owner, base.Installation) != nil ||
			*source.InstalledBy.Result != record.Base.Reference {
			return zero, invalidManagedPostgresInstallation()
		}
	}
	reference, err := source.Topology.Reference(source.Topology.Primary.AppliedPlanID)
	if err != nil {
		return zero, err
	}
	snapshot.Reference = reference
	snapshot.recoveryBase = &record.Base
	snapshot.Conditions = append(base.Conditions, keyvalue.Condition{Key: key, ModRevision: row.ModRevision})
	return snapshot, nil
}
