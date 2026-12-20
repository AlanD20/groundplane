package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"google.golang.org/protobuf/proto"
)

const mysqlFinalDataReadbackLeaseKind = "mysql-interrupted-final-data-readback"

type PreparedInterruptedMySQLFinalDataReadback struct {
	Inspection            InterruptedMySQLFinalData
	Change                workqueue.Change
	AdmittedAt, ExpiresAt time.Time
	ReplayRevision        int64
}

func (repository *Repository) PrepareInterruptedMySQLFinalDataReadback(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
) (PreparedInterruptedMySQLFinalDataReadback, error) {
	var zero PreparedInterruptedMySQLFinalDataReadback
	inspection, err := repository.ReadInterruptedMySQLFinalData(ctx, ref, revision, replacement, at)
	if err != nil || inspection.GrantRevision == 0 {
		return zero, err
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(inspection.FinalData)
	if err != nil {
		inspection.Clear()
		return zero, err
	}
	basis := mysqlReadbackBasis{Forward: ref, Replacement: replacement, AnchorRevision: inspection.GrantRevision,
		Proof: evidence(raw, inspection.Forward.Input)}
	lease, replay, change, err := repository.prepareMySQLReadbackLease(ctx, revision, inspection.Conditions, basis,
		mysqlFinalDataReadbackLeaseKind, StateKey(ref.WorkID)+"/mysql-final-data-readback", at.UTC())
	if err != nil {
		inspection.Clear()
		return zero, err
	}
	return PreparedInterruptedMySQLFinalDataReadback{Inspection: inspection, AdmittedAt: lease.AdmittedAt,
		ExpiresAt: lease.ExpiresAt, ReplayRevision: replay, Change: change}, nil
}

func (repository *Repository) ReadInterruptedMySQLFinalDataReadback(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, leaseRevision int64, at time.Time,
) (PreparedInterruptedMySQLFinalDataReadback, error) {
	prepared, err := repository.PrepareInterruptedMySQLFinalDataReadback(ctx, ref, revision, replacement, at)
	if err != nil {
		return PreparedInterruptedMySQLFinalDataReadback{}, err
	}
	if leaseRevision <= prepared.Inspection.GrantRevision || prepared.ReplayRevision != leaseRevision {
		prepared.Inspection.Clear()
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return PreparedInterruptedMySQLFinalDataReadback{}, invalidMySQLReadbackLease()
	}
	return prepared, nil
}
