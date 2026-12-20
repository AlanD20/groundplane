package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedPostgresCandidateTransferKind = "backing-change-managed-postgres-candidate-transfer"

type PreparedManagedPostgresCandidateTransfer struct {
	Change           workqueue.Change
	Effect           change.Effect
	AuthorityInput   workexecution.Input
	GrantRevision    int64
	RecoveryRevision int64
	ShutdownRevision int64
	AdmittedAt       time.Time
	ReplayRevision   int64
}

type storedManagedPostgresCandidateTransfer struct {
	Attempt          AttemptRef                     `json:"attempt"`
	Effect           change.Effect                  `json:"effect"`
	AuthorityInput   workexecution.Input            `json:"authority_input"`
	GrantRevision    int64                          `json:"grant_revision"`
	RecoveryRevision int64                          `json:"recovery_revision"`
	ShutdownRevision int64                          `json:"shutdown_revision"`
	Storage          change.PostgresStorageIdentity `json:"storage"`
	PayloadInode     uint64                         `json:"payload_inode"`
	AdmittedAt       time.Time                      `json:"admitted_at"`
}

func managedPostgresCandidateTransferKey(workID string) string {
	return StateKey(workID) + "/managed-postgres-candidate-transfer"
}

// PrepareManagedPostgresCandidateTransfer admits adoption of the exact stopped
// private data before placement. A replay carries the first transfer revision,
// and the caller must join current session comparisons before allowing any I/O.
func (repository *Repository) PrepareManagedPostgresCandidateTransfer(ctx context.Context, ref AttemptRef, revision,
	grantRevision int64, at time.Time,
) (PreparedManagedPostgresCandidateTransfer, error) {
	dormant, err := repository.PrepareManagedPostgresDormantCandidateDispatch(
		ctx,
		ref,
		revision,
		grantRevision,
		nil,
		at,
	)
	if err != nil {
		return PreparedManagedPostgresCandidateTransfer{}, err
	}
	return prepareManagedPostgresCandidateTransfer(dormant)
}

func prepareManagedPostgresCandidateTransfer(
	dormant PreparedManagedPostgresDormantCandidate,
) (PreparedManagedPostgresCandidateTransfer, error) {
	var zero PreparedManagedPostgresCandidateTransfer
	record := dormant.transfer
	if !dormant.Absent || len(dormant.Change.Mutations) != 0 || !record.Storage.Valid() || record.PayloadInode == 0 {
		return zero, invalidManagedPostgresCandidateTransfer()
	}
	prepared := PreparedManagedPostgresCandidateTransfer{
		Change: dormant.Change, Effect: record.Effect, AuthorityInput: record.AuthorityInput,
		GrantRevision: record.GrantRevision, RecoveryRevision: record.RecoveryRevision, ShutdownRevision: record.ShutdownRevision,
		AdmittedAt: record.AdmittedAt, ReplayRevision: dormant.transferRevision,
	}
	if prepared.ReplayRevision != 0 {
		return prepared, nil
	}
	raw, err := encode(managedPostgresCandidateTransferKind, record)
	if err != nil {
		return zero, err
	}
	prepared.Change.Mutations = []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: managedPostgresCandidateTransferKey(record.Attempt.WorkID), Value: raw,
	}}
	return prepared, nil
}

func openManagedPostgresCandidateTransfer(row *keyvalue.KeyValue, key string, revision int64,
	expected storedManagedPostgresCandidateTransfer, finishedAt, deadline time.Time,
) (storedManagedPostgresCandidateTransfer, error) {
	at := expected.AdmittedAt
	if row == nil {
		return expected, nil
	}
	saved, err := decode[storedManagedPostgresCandidateTransfer](
		managedPostgresCandidateTransferKind,
		row,
		key,
		revision,
	)
	expected.AdmittedAt = saved.AdmittedAt
	if err != nil || row.Version != 1 || row.ModRevision <= expected.ShutdownRevision || saved != expected ||
		!backupruntime.ValidBackupRuntimeInstant(saved.AdmittedAt) || saved.AdmittedAt.Before(finishedAt) ||
		saved.AdmittedAt.After(at) || !saved.AdmittedAt.Before(deadline) {
		return storedManagedPostgresCandidateTransfer{}, invalidManagedPostgresCandidateTransfer()
	}
	return saved, nil
}

// Transfers are required for new placement. Already committed placement from
// before this boundary may still reopen its original read-only history.
func validManagedPostgresVerifiedTransfer(row *keyvalue.KeyValue, key string, revision, placementRevision int64,
	placement storedManagedPostgresDormantCandidate,
) bool {
	if placement.TransferRevision == 0 {
		return row == nil
	}
	if !exactManagedVerifiedCandidateRow(row) || row.ModRevision != placement.TransferRevision ||
		row.ModRevision <= placement.ShutdownRevision || row.ModRevision >= placementRevision {
		return false
	}
	record, err := decode[storedManagedPostgresCandidateTransfer](
		managedPostgresCandidateTransferKind,
		row,
		key,
		revision,
	)
	return err == nil && record.Attempt == placement.Attempt && record.Effect == placement.Effect &&
		record.AuthorityInput == placement.Preflight.Authority && record.GrantRevision == placement.GrantRevision &&
		record.RecoveryRevision == placement.RecoveryRevision && record.ShutdownRevision == placement.ShutdownRevision &&
		record.GrantRevision < record.RecoveryRevision && record.RecoveryRevision < record.ShutdownRevision &&
		record.PayloadInode != 0 && record.Storage.Valid() && record.Storage == placement.Preflight.Storage &&
		backupruntime.ValidBackupRuntimeInstant(record.AdmittedAt) && !record.AdmittedAt.After(placement.AdmittedAt)
}

func invalidManagedPostgresCandidateTransfer() error {
	return conflict("Managed PostgreSQL data transfer requires its exact stopped private inode before placement")
}
