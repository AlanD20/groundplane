package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"google.golang.org/protobuf/proto"
)

const mysqlFenceReadbackLeaseKind = "mysql-interrupted-fence-readback"

type PreparedInterruptedMySQLFenceReadback struct {
	Inspection            InterruptedMySQLFence
	Change                workqueue.Change
	AdmittedAt, ExpiresAt time.Time
	ReplayRevision        int64
}

func (repository *Repository) PrepareInterruptedMySQLFenceReadback(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, at time.Time,
) (PreparedInterruptedMySQLFenceReadback, error) {
	var zero PreparedInterruptedMySQLFenceReadback
	inspection, err := repository.ReadInterruptedMySQLFence(ctx, ref, revision, replacement, at)
	if err != nil || inspection.GrantRevision == 0 {
		return zero, err
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(inspection.Candidate)
	if err != nil {
		inspection.Clear()
		return zero, err
	}
	anchor := inspection.GrantRevision
	if inspection.Shutdown != nil {
		anchor = inspection.Shutdown.Revision
	}
	basis := mysqlReadbackBasis{Forward: ref, Replacement: replacement, AnchorRevision: anchor,
		Proof: evidence(raw, inspection.Forward.Input)}
	lease, replay, change, err := repository.prepareMySQLReadbackLease(ctx, revision, inspection.Conditions, basis,
		mysqlFenceReadbackLeaseKind, StateKey(ref.WorkID)+"/mysql-fence-readback", at.UTC())
	if err != nil {
		inspection.Clear()
		return zero, err
	}
	return PreparedInterruptedMySQLFenceReadback{Inspection: inspection, AdmittedAt: lease.AdmittedAt,
		ExpiresAt: lease.ExpiresAt, ReplayRevision: replay, Change: change}, nil
}

func (repository *Repository) ReadInterruptedMySQLFenceReadback(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, leaseRevision int64, at time.Time,
) (PreparedInterruptedMySQLFenceReadback, error) {
	prepared, err := repository.PrepareInterruptedMySQLFenceReadback(ctx, ref, revision, replacement, at)
	if err != nil {
		return PreparedInterruptedMySQLFenceReadback{}, err
	}
	if leaseRevision <= prepared.Inspection.GrantRevision || prepared.ReplayRevision != leaseRevision {
		prepared.Inspection.Clear()
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return PreparedInterruptedMySQLFenceReadback{}, invalidMySQLReadbackLease()
	}
	return prepared, nil
}
