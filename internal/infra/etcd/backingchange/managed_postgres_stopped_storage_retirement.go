package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedPostgresStoppedStorageRetirementKind = "backing-change-managed-postgres-stopped-storage-retirement"

type PreparedManagedPostgresStorageRetirement struct {
	Change                 workqueue.Change
	ReplayRevision         int64
	AdmittedAt             time.Time
	Storage                change.PostgresStorageIdentity
	CleanupRevision        int64
	CandidateGrantRevision int64
	ShutdownRevision       int64
	TransferRevision       int64
	PlacementRevision      int64
	Absent                 bool
}

type managedStoppedStorageRetirementBasis struct {
	Attempt                AttemptRef                     `json:"attempt"`
	Plan                   workexecution.Input            `json:"plan"`
	Endpoint               workexecution.Input            `json:"endpoint"`
	CandidateGrantRevision int64                          `json:"candidate_grant_revision"`
	ShutdownRevision       int64                          `json:"shutdown_revision"`
	TransferRevision       int64                          `json:"transfer_revision"`
	PlacementRevision      int64                          `json:"placement_revision,omitempty"`
	Storage                change.PostgresStorageIdentity `json:"storage"`
}

type storedManagedStoppedStorageRetirement struct {
	Basis                managedStoppedStorageRetirementBasis `json:"basis"`
	FirstReplacement     workexecution.Identity               `json:"first_replacement"`
	FirstCleanupRevision int64                                `json:"first_cleanup_revision"`
	ObservedAt           time.Time                            `json:"observed_at"`
	AdmittedAt           time.Time                            `json:"admitted_at"`
}

type managedStoppedStorageRetirement struct {
	Basis      managedStoppedStorageRetirementBasis
	Record     storedManagedStoppedStorageRetirement
	Revision   int64
	Conditions []keyvalue.Condition
}

func managedPostgresStoppedStorageRetirementKey(ref AttemptRef) string {
	return StateKey(ref.WorkID) + "/interrupted-postgres-cleanup/" + ref.AttemptID + "/managed-storage-retirement"
}

// PrepareInterruptedManagedPostgresStorageRetirement joins the replacement's
// committed stopped inspection with permanent custody of its exact adopted
// inode. A newer replacement may only resume that same custody.
func (repository *Repository) PrepareInterruptedManagedPostgresStorageRetirement(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	cleanupRevision, transferRevision int64,
	storage change.PostgresStorageIdentity,
	observedAt, at time.Time,
) (PreparedManagedPostgresStorageRetirement, error) {
	stopped, err := repository.PrepareInterruptedPostgresStoppedCleanup(ctx, ref, revision, replacement, at)
	if err != nil {
		return PreparedManagedPostgresStorageRetirement{}, err
	}
	clear(stopped.RestoreArtifact)
	clear(stopped.RuntimeInput)
	clear(stopped.PriorRuntime)
	clear(stopped.PriorAbsence)
	defer keyvalue.ClearMutationValues(stopped.Change.Mutations)
	return prepareManagedStoppedStorageRetirement(stopped, cleanupRevision, transferRevision, storage, observedAt, at)
}

func prepareManagedStoppedStorageRetirement(
	stopped PreparedPostgresStoppedCleanup,
	cleanupRevision, transferRevision int64,
	storage change.PostgresStorageIdentity,
	observedAt, at time.Time,
) (PreparedManagedPostgresStorageRetirement, error) {
	var zero PreparedManagedPostgresStorageRetirement
	custody := stopped.retirement
	if stopped.Plan.Mode != change.Managed || stopped.ReplayRevision != cleanupRevision ||
		cleanupRevision <= max(transferRevision, stopped.PlacementRevision) ||
		transferRevision <= 0 ||
		stopped.TransferRevision != transferRevision ||
		len(stopped.Change.Mutations) != 0 ||
		!recordcodec.IsCanonicalUTC(at) {
		return zero, invalidManagedStoppedStorageRetirement()
	}
	prepared := PreparedManagedPostgresStorageRetirement{Change: stopped.Change, ReplayRevision: custody.Revision,
		Storage: custody.Basis.Storage, CleanupRevision: cleanupRevision, CandidateGrantRevision: stopped.CandidateGrantRevision,
		ShutdownRevision: stopped.ShutdownRevision, TransferRevision: transferRevision, PlacementRevision: stopped.PlacementRevision}
	lookup := storage == (change.PostgresStorageIdentity{}) && observedAt.IsZero()
	if !lookup && (!storage.Valid() || storage != custody.Basis.Storage || !recordcodec.IsCanonicalUTC(observedAt) ||
		observedAt.Before(stopped.RecordedAt) || observedAt.After(at) || at.Sub(observedAt) > 30*time.Second) {
		return zero, invalidManagedStoppedStorageRetirement()
	}
	if custody.Revision != 0 {
		prepared.AdmittedAt = custody.Record.AdmittedAt
		return prepared, nil
	}
	if lookup {
		prepared.Absent = true
		return prepared, nil
	}
	record := storedManagedStoppedStorageRetirement{Basis: custody.Basis, FirstReplacement: stopped.Replacement,
		FirstCleanupRevision: cleanupRevision, ObservedAt: observedAt, AdmittedAt: at}
	raw, err := encode(managedPostgresStoppedStorageRetirementKind, record)
	if err != nil {
		return zero, err
	}
	prepared.AdmittedAt = at
	prepared.Change.Mutations = []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: managedPostgresStoppedStorageRetirementKey(custody.Basis.Attempt), Value: raw,
	}}
	return prepared, nil
}

func (repository *Repository) readManagedStoppedStorageRetirement(
	ctx context.Context,
	revision int64,
	current storedPostgresInterruptedStoppedCleanupGrant,
	cleanupRevision int64,
	storage change.PostgresStorageIdentity,
	at time.Time,
) (managedStoppedStorageRetirement, error) {
	var zero managedStoppedStorageRetirement
	key := managedPostgresStoppedStorageRetirementKey(current.Attempt)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	basis := managedStoppedStorageRetirementBasis{
		Attempt:                current.Attempt,
		Plan:                   current.Plan,
		Endpoint:               current.ManagedEndpointInput,
		CandidateGrantRevision: current.CandidateGrantRevision,
		ShutdownRevision:       current.ShutdownRevision,
		TransferRevision:       current.TransferRevision,
		PlacementRevision:      current.PlacementRevision,
		Storage:                storage,
	}
	opened := managedStoppedStorageRetirement{Basis: basis, Conditions: []keyvalue.Condition{{Key: key}}}
	if rows[0] == nil {
		return opened, nil
	}
	row := rows[0]
	record, err := decode[storedManagedStoppedStorageRetirement](
		managedPostgresStoppedStorageRetirementKind,
		row,
		key,
		revision,
	)
	first, replacement := record.FirstReplacement, current.Replacement
	if err != nil || row.Version != 1 || record.Basis != basis || basis.TransferRevision <= basis.ShutdownRevision ||
		!basis.Storage.Valid() ||
		first.Validate() != nil ||
		first.Executor != workexecution.Agent ||
		first.HostID != current.Attempt.Executor.HostID ||
		first.Generation <= current.Attempt.Executor.Generation ||
		first.Generation > replacement.Generation ||
		first.Generation == replacement.Generation &&
			(first != replacement || record.FirstCleanupRevision != cleanupRevision) ||
		first.Generation < replacement.Generation && cleanupRevision != 0 && cleanupRevision <= row.ModRevision ||
		record.FirstCleanupRevision <= max(basis.TransferRevision, basis.PlacementRevision) ||
		record.FirstCleanupRevision >= row.ModRevision ||
		!recordcodec.IsCanonicalUTC(record.ObservedAt) ||
		!recordcodec.IsCanonicalUTC(record.AdmittedAt) ||
		record.ObservedAt.After(record.AdmittedAt) ||
		record.AdmittedAt.Sub(record.ObservedAt) > 30*time.Second ||
		record.AdmittedAt.After(at) {
		return zero, invalidManagedStoppedStorageRetirement()
	}
	firstKey := postgresInterruptedStoppedCleanupGrantKey(current.Attempt, first)
	firstRows, err := repository.readExact(ctx, revision, firstKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(firstRows)
	firstGrant, err := decode[storedPostgresInterruptedStoppedCleanupGrant](
		postgresInterruptedStoppedCleanupGrantKind,
		firstRows[0],
		firstKey,
		revision,
	)
	expected := current
	expected.Replacement, expected.ReplacementProcess, expected.RecordedAt = first, firstGrant.ReplacementProcess, firstGrant.RecordedAt
	if err != nil || firstRows[0].Version != 1 || firstRows[0].ModRevision != record.FirstCleanupRevision ||
		firstGrant != expected || firstGrant.ReplacementProcess == ([16]byte{}) || !recordcodec.IsCanonicalUTC(firstGrant.RecordedAt) ||
		record.ObservedAt.Before(firstGrant.RecordedAt) {
		return zero, invalidManagedStoppedStorageRetirement()
	}
	opened.Record, opened.Revision = record, row.ModRevision
	opened.Conditions[0].ModRevision = row.ModRevision
	opened.Conditions = append(
		opened.Conditions,
		keyvalue.Condition{Key: firstKey, ModRevision: record.FirstCleanupRevision},
	)
	return opened, nil
}

func invalidManagedStoppedStorageRetirement() error {
	return conflict("Managed PostgreSQL storage retirement requires exact adopted inode custody before placement")
}
