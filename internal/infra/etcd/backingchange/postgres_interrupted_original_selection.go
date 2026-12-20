package backingchange

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// HasInterruptedPostgresOriginalRecovery selects the PostgreSQL consumed-start
// path at the same view as its subsequent proof checks. A corrupt present row
// still selects this path and is rejected by the full authority read.
func (repository *Repository) HasInterruptedPostgresOriginalRecovery(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
) (bool, error) {
	if ref.validate() != nil || revision <= 0 {
		return false, conflict("PostgreSQL original recovery requires an exact attempt and revision")
	}
	rows, err := repository.readExact(ctx, revision, postgresCandidateStartKey(ref.WorkID))
	if err != nil {
		return false, err
	}
	defer keyvalue.ClearValues(rows)
	return rows[0] != nil, nil
}

// InterruptedPostgresOriginalRetirementStatus distinguishes reinspection of a
// committed grant from original restart recovery. Presence is revalidated by
// the corresponding typed reader before either path can report success.
func (repository *Repository) InterruptedPostgresOriginalRetirementStatus(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
) (
	granted, retired bool, err error,
) {
	if ref.validate() != nil || revision <= 0 {
		return false, false, conflict("PostgreSQL candidate retirement requires an exact attempt and revision")
	}
	rows, err := repository.readExact(
		ctx,
		revision,
		postgresOriginalRecoveryRetirementGrantKey(ref),
		postgresOriginalRecoveryRetiredKey(ref),
	)
	if err != nil {
		return false, false, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[1] != nil && rows[0] == nil {
		return false, false, conflict("PostgreSQL retired candidate has no durable grant")
	}
	return rows[0] != nil, rows[1] != nil, nil
}

func (repository *Repository) HasInterruptedPostgresOriginalRunning(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
) (bool, error) {
	if ref.validate() != nil || revision <= 0 {
		return false, conflict("PostgreSQL original serving requires an exact attempt and revision")
	}
	rows, err := repository.readExact(ctx, revision, postgresOriginalRecoveryRunningKey(ref))
	if err != nil {
		return false, err
	}
	defer keyvalue.ClearValues(rows)
	return rows[0] != nil, nil
}
