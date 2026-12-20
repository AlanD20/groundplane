package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const mysqlVerifyServingReadbackLeaseKind = "mysql-interrupted-verify-serving-readback"

type PreparedInterruptedMySQLVerifyServingReadback struct {
	Inspection            InterruptedMySQLVerifyServing
	Change                workqueue.Change
	AdmittedAt, ExpiresAt time.Time
	ReplayRevision        int64
}

func (repository *Repository) PrepareInterruptedMySQLVerifyServingReadback(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
) (PreparedInterruptedMySQLVerifyServingReadback, error) {
	var zero PreparedInterruptedMySQLVerifyServingReadback
	inspection, err := repository.ReadInterruptedMySQLVerifyServing(ctx, ref, revision, replacement, at)
	if err != nil || inspection.GrantRevision == 0 {
		return zero, err
	}
	endpoint := inspection.Assignment.GetVerifiedMysqlEndpoint()
	receipt, err := executionplan.DecodeMySQLDirectEndpointAck(endpoint.GetAck(), endpoint.GetReport())
	if err != nil || at.Before(inspection.GrantAt) || at.Before(endpoint.GetReport().GetObservedAt().AsTime()) {
		inspection.Clear()
		return zero, invalidMySQLVerifyServing()
	}
	basis := mysqlReadbackBasis{
		Forward:        ref,
		Replacement:    replacement,
		AnchorRevision: inspection.GrantRevision,
		Proof:          receipt.Proof,
	}
	lease, replay, change, err := repository.prepareMySQLReadbackLease(ctx, revision, inspection.Conditions, basis,
		mysqlVerifyServingReadbackLeaseKind, StateKey(ref.WorkID)+"/mysql-verify-serving-readback", at.UTC())
	if err != nil {
		inspection.Clear()
		return zero, err
	}
	return PreparedInterruptedMySQLVerifyServingReadback{Inspection: inspection, AdmittedAt: lease.AdmittedAt,
		ExpiresAt: lease.ExpiresAt, ReplayRevision: replay, Change: change}, nil
}

func (repository *Repository) ReadInterruptedMySQLVerifyServingReadback(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	leaseRevision int64,
	at time.Time,
) (PreparedInterruptedMySQLVerifyServingReadback, error) {
	prepared, err := repository.PrepareInterruptedMySQLVerifyServingReadback(ctx, ref, revision, replacement, at)
	if err != nil {
		return PreparedInterruptedMySQLVerifyServingReadback{}, err
	}
	if leaseRevision <= prepared.Inspection.GrantRevision || prepared.ReplayRevision != leaseRevision {
		prepared.Inspection.Clear()
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return PreparedInterruptedMySQLVerifyServingReadback{}, invalidMySQLReadbackLease()
	}
	return prepared, nil
}
