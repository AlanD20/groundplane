package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const mysqlStartReadbackLeaseKind = "mysql-interrupted-start-readback"

type PreparedInterruptedMySQLStartReadback struct {
	Inspection     InterruptedMySQLStart
	Change         workqueue.Change
	AdmittedAt     time.Time
	ExpiresAt      time.Time
	ReplayRevision int64
}

// PrepareInterruptedMySQLStartReadback seals one read-only inspection of the
// already admitted dispatch. Commit with the authenticated replacement guards.
func (repository *Repository) PrepareInterruptedMySQLStartReadback(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, at time.Time,
) (PreparedInterruptedMySQLStartReadback, error) {
	inspection, err := repository.ReadInterruptedMySQLStart(ctx, ref, revision, replacement, at)
	if err != nil || inspection.DispatchRevision == 0 {
		return PreparedInterruptedMySQLStartReadback{}, err
	}
	prepared, err := repository.prepareInterruptedMySQLStartReadback(ctx, ref, revision, inspection, at.UTC())
	if err != nil {
		inspection.Clear()
	}
	return prepared, err
}

// ReadInterruptedMySQLStartReadback reopens a committed lease without renewing
// it. Both dispatch revision and the full original admission must still match.
func (repository *Repository) ReadInterruptedMySQLStartReadback(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, leaseRevision int64, at time.Time,
) (PreparedInterruptedMySQLStartReadback, error) {
	prepared, err := repository.PrepareInterruptedMySQLStartReadback(ctx, ref, revision, replacement, at)
	if err != nil {
		return PreparedInterruptedMySQLStartReadback{}, err
	}
	if leaseRevision <= prepared.Inspection.DispatchRevision || prepared.ReplayRevision != leaseRevision {
		prepared.Inspection.Clear()
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return PreparedInterruptedMySQLStartReadback{}, invalidMySQLReadbackLease()
	}
	return prepared, nil
}

func (repository *Repository) prepareInterruptedMySQLStartReadback(ctx context.Context, ref AttemptRef, revision int64,
	inspection InterruptedMySQLStart, at time.Time,
) (PreparedInterruptedMySQLStartReadback, error) {
	raw, err := encode(mysqlCandidateStartKind, inspection.Start)
	if err != nil {
		return PreparedInterruptedMySQLStartReadback{}, err
	}
	defer clear(raw)
	basis := mysqlReadbackBasis{
		Forward:        ref,
		Replacement:    inspection.Replacement,
		AnchorRevision: inspection.DispatchRevision,
		Proof:          evidence(raw, inspection.Forward.Input),
	}
	lease, replay, change, err := repository.prepareMySQLReadbackLease(ctx, revision, inspection.Conditions, basis,
		mysqlStartReadbackLeaseKind, StateKey(ref.WorkID)+"/mysql-start-readback", at)
	if err != nil {
		return PreparedInterruptedMySQLStartReadback{}, err
	}
	return PreparedInterruptedMySQLStartReadback{Inspection: inspection, AdmittedAt: lease.AdmittedAt,
		ExpiresAt: lease.ExpiresAt, ReplayRevision: replay, Change: change}, nil
}
