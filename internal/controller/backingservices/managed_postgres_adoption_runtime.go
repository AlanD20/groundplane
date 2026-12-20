package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) ManagedPostgresAdoptionRuntime(ctx context.Context,
	auth agentregistration.WorkAuthorization, request *agentpb.ManagedPostgresAdoptionRuntimeRequest,
) (*agentpb.ManagedPostgresAdoptionRuntimeReply, error) {
	if owner == nil || owner.managedAdoptionFence == nil {
		return nil, invalidManagedPostgresAdoptionAdmission()
	}
	if request.GetAttempt().GetDirection() == agentpb.WorkDirection_WORK_DIRECTION_RECOVERY {
		return owner.managedPostgresAdoptionCompensation(ctx, auth, request)
	}
	if len(request.GetCompletion()) > 0 {
		return owner.completeManagedPostgresAdoptionRuntime(ctx, auth, request)
	}
	ledger := owner.managedAdoptionFence
	attempt, action, report, err := executionplan.OpenManagedPostgresAdoptionRuntimeRequest(request, auth.Identity())
	if err != nil {
		return nil, err
	}
	ref := backingrecords.ManagedPostgresAdoptionAttempt{
		TaskID:    attempt.TaskID,
		WorkID:    attempt.WorkItemID,
		AttemptID: attempt.ID,
	}
	if action != nil {
		change, grant, err := ledger.backings.PrepareManagedPostgresAdoptionRuntimeAction(
			ctx,
			ledger.queue,
			auth,
			ref,
			*action,
			ledger.volumeRoot,
			time.Now().UTC(),
		)
		if err != nil {
			return nil, err
		}
		defer keyvalue.ClearMutationValues(change.Mutations)
		if grant.Revision == 0 {
			result, err := ledger.queue.Commit(ctx, change)
			if err != nil {
				return nil, err
			}
			if !result.Succeeded || result.Revision <= action.PreviousRevision {
				return nil, errs.New(
					errs.KindExecutionWriteContention,
					"Managed PostgreSQL adoption admission changed before commit",
				)
			}
			grant.Revision = result.Revision
			grant.Fresh = time.Now().UTC().Before(grant.ExpiresAt)
		}
		return executionplan.EncodeManagedPostgresAdoptionRuntimeGrant(request, grant)
	}
	prepared, err := ledger.backings.PrepareManagedPostgresAdoptionRuntimeReport(ctx, ledger.queue, auth, ref, *report,
		ledger.volumeRoot, time.Now().UTC())
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	if prepared.Revision == 0 {
		result, err := ledger.queue.Commit(ctx, prepared.Change)
		if err != nil {
			return nil, err
		}
		if !result.Succeeded || result.Revision <= report.GrantRevision {
			return nil, errs.New(
				errs.KindExecutionWriteContention,
				"Managed PostgreSQL adoption receipt changed before commit",
			)
		}
		prepared.Revision = result.Revision
	}
	return executionplan.EncodeManagedPostgresAdoptionRuntimeReceipt(request, prepared.Proof, prepared.Revision), nil
}
