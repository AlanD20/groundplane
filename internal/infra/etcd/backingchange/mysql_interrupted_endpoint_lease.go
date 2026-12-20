package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const mysqlEndpointReadbackLeaseKind = "mysql-interrupted-endpoint-readback"

type PreparedInterruptedMySQLEndpointReadback struct {
	Inspection            InterruptedMySQLEndpoint
	Change                workqueue.Change
	AdmittedAt, ExpiresAt time.Time
	ReplayRevision        int64
}

func (repository *Repository) PrepareInterruptedMySQLEndpointReadback(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
) (PreparedInterruptedMySQLEndpointReadback, error) {
	var zero PreparedInterruptedMySQLEndpointReadback
	inspection, err := repository.ReadInterruptedMySQLEndpoint(ctx, ref, revision, replacement, at)
	if err != nil || inspection.GrantRevision == 0 {
		return zero, err
	}
	start := inspection.Assignment.GetVerifiedMysqlStarted()
	receipt, err := executionplan.DecodeMySQLCandidateStartedAck(start.GetAck(), start.GetReport())
	if err != nil || at.Before(inspection.GrantAt) || at.Before(start.GetReport().GetObservedAt().AsTime()) {
		inspection.Clear()
		return zero, invalidMySQLDirectEndpoint()
	}
	basis := mysqlReadbackBasis{
		Forward:        ref,
		Replacement:    replacement,
		AnchorRevision: inspection.GrantRevision,
		Proof:          receipt.Proof,
	}
	lease, replay, change, err := repository.prepareMySQLReadbackLease(ctx, revision, inspection.Conditions, basis,
		mysqlEndpointReadbackLeaseKind, StateKey(ref.WorkID)+"/mysql-endpoint-readback", at.UTC())
	if err != nil {
		inspection.Clear()
		return zero, err
	}
	return PreparedInterruptedMySQLEndpointReadback{Inspection: inspection, AdmittedAt: lease.AdmittedAt,
		ExpiresAt: lease.ExpiresAt, ReplayRevision: replay, Change: change}, nil
}

func (repository *Repository) ReadInterruptedMySQLEndpointReadback(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, leaseRevision int64, at time.Time,
) (PreparedInterruptedMySQLEndpointReadback, error) {
	prepared, err := repository.PrepareInterruptedMySQLEndpointReadback(ctx, ref, revision, replacement, at)
	if err != nil {
		return PreparedInterruptedMySQLEndpointReadback{}, err
	}
	if leaseRevision <= prepared.Inspection.GrantRevision || prepared.ReplayRevision != leaseRevision {
		prepared.Inspection.Clear()
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return PreparedInterruptedMySQLEndpointReadback{}, invalidMySQLReadbackLease()
	}
	return prepared, nil
}
