package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ManagedPostgresAdoptionFenceLedger is the Controller-side acknowledgement
// boundary for authenticated adoption effects. A dedicated dispatch route
// must have already started the Work before this owner can commit anything.
type ManagedPostgresAdoptionFenceLedger struct {
	queue      *workqueue.Repository
	backings   *backingrecords.Repository
	volumeRoot string
}

func NewManagedPostgresAdoptionFenceLedger(
	queue *workqueue.Repository,
	backings *backingrecords.Repository,
	volumeRoot string,
) (*ManagedPostgresAdoptionFenceLedger, error) {
	if queue == nil || backings == nil || environmentpath.ValidateRoot(volumeRoot) != nil {
		return nil, errs.New(errs.KindInternal, "Managed PostgreSQL adoption fence dependencies are incomplete")
	}
	return &ManagedPostgresAdoptionFenceLedger{queue: queue, backings: backings, volumeRoot: volumeRoot}, nil
}

func (ledger *ManagedPostgresAdoptionFenceLedger) Admit(ctx context.Context, auth agentregistration.WorkAuthorization,
	ref backingrecords.ManagedPostgresAdoptionAttempt, request executionplan.ManagedPostgresAdoptionFenceAction,
) (executionplan.ManagedPostgresAdoptionFenceGrant, error) {
	var zero executionplan.ManagedPostgresAdoptionFenceGrant
	if ledger == nil {
		return zero, invalidManagedPostgresAdoptionAdmission()
	}
	prepared, err := ledger.backings.PrepareManagedPostgresAdoptionFenceAction(ctx, ledger.queue, auth, ref, request,
		ledger.volumeRoot, time.Now().UTC())
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	grant := prepared.Grant
	if grant.Revision > 0 {
		return grant, nil
	}
	result, err := ledger.queue.Commit(ctx, prepared.Change)
	if err != nil {
		return zero, err
	}
	if !result.Succeeded || result.Revision <= request.PreviousRevision {
		return zero, invalidManagedPostgresAdoptionAdmission()
	}
	grant.Revision = result.Revision
	// A delayed response still consumes the admission. The recipient may
	// inspect its effects but must never receive late permission to mutate.
	grant.Fresh = time.Now().UTC().Before(grant.ExpiresAt)
	return grant, nil
}

func (ledger *ManagedPostgresAdoptionFenceLedger) Record(ctx context.Context, auth agentregistration.WorkAuthorization,
	ref backingrecords.ManagedPostgresAdoptionAttempt, report executionplan.ManagedPostgresAdoptionFenceReport,
) (workexecution.Input, int64, error) {
	var zero workexecution.Input
	if ledger == nil {
		return zero, 0, invalidManagedPostgresAdoptionAdmission()
	}
	prepared, err := ledger.backings.PrepareManagedPostgresAdoptionFenceReceipt(ctx, ledger.queue, auth, ref, report,
		ledger.volumeRoot, time.Now().UTC())
	if err != nil {
		return zero, 0, err
	}
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	if prepared.Revision > 0 {
		return prepared.Proof, prepared.Revision, nil
	}
	result, err := ledger.queue.Commit(ctx, prepared.Change)
	if err != nil {
		return zero, 0, err
	}
	if !result.Succeeded || result.Revision <= report.ShutdownRevision {
		return zero, 0, invalidManagedPostgresAdoptionAdmission()
	}
	return prepared.Proof, result.Revision, nil
}
