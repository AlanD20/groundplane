package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type managedStoppedPlacementAuthority struct {
	plan     change.Plan
	endpoint change.ManagedEndpointAuthority
	effect   change.Effect
}

func (repository *Repository) readManagedPostgresStoppedPlacement(ctx context.Context, revision int64,
	grant storedPostgresInterruptedStoppedCleanupGrant, authority managedStoppedPlacementAuthority,
	storage change.PostgresStorageIdentity, stoppedAt, transferAt time.Time,
) (keyvalue.Condition, time.Time, error) {
	key := managedPostgresDormantCandidateAdmissionKey(grant.Attempt.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return keyvalue.Condition{}, time.Time{}, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil {
		return keyvalue.Condition{Key: key}, time.Time{}, nil
	}
	saved, err := decode[storedManagedPostgresDormantCandidate](
		managedPostgresDormantCandidateAdmissionKind,
		row,
		key,
		revision,
	)
	preflight := saved.Preflight
	if err != nil || row.Version != 1 || grant.TransferRevision <= grant.ShutdownRevision ||
		row.ModRevision <= grant.TransferRevision ||
		saved.Attempt != grant.Attempt ||
		saved.Effect != authority.effect ||
		saved.GrantRevision != grant.CandidateGrantRevision ||
		saved.RecoveryRevision != grant.RecoveryRevision ||
		saved.ShutdownRevision != grant.ShutdownRevision ||
		saved.TransferRevision != grant.TransferRevision ||
		preflight.Plan != grant.Plan ||
		preflight.Authority != grant.ManagedEndpointInput ||
		!storage.Valid() ||
		preflight.Storage != storage ||
		change.ValidateManagedPostgresCandidateAddress(authority.plan, authority.endpoint, preflight.Address) != nil ||
		!backupruntime.ValidBackupRuntimeInstant(saved.AdmittedAt) ||
		transferAt.IsZero() ||
		saved.AdmittedAt.Before(transferAt) ||
		!saved.AdmittedAt.Before(grant.TransferDeadline) ||
		saved.AdmittedAt.After(grant.RecordedAt) ||
		preflight.Address.ObservedAt.Before(stoppedAt) ||
		preflight.Address.ObservedAt.After(saved.AdmittedAt) ||
		saved.AdmittedAt.Sub(preflight.Address.ObservedAt) > managedPostgresCandidateAddressMaximumAge {
		return keyvalue.Condition{}, time.Time{}, conflict(
			"Managed PostgreSQL stopped cleanup requires the exact admitted dormant placement",
		)
	}
	return keyvalue.Condition{Key: key, ModRevision: row.ModRevision}, saved.AdmittedAt, nil
}
