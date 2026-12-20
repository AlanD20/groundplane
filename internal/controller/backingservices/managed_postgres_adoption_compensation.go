package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) managedPostgresAdoptionCompensation(ctx context.Context,
	auth agentregistration.WorkAuthorization, request *agentpb.ManagedPostgresAdoptionRuntimeRequest,
) (*agentpb.ManagedPostgresAdoptionRuntimeReply, error) {
	input, err := executionplan.OpenManagedPostgresAdoptionCompensationRequest(request, auth.Identity())
	if err != nil {
		return nil, err
	}
	ledger := owner.managedAdoptionFence
	attempt, at := input.Attempt, time.Now().UTC()
	ref := backingrecords.ManagedPostgresAdoptionAttempt{
		TaskID:    attempt.TaskID,
		WorkID:    attempt.WorkItemID,
		AttemptID: attempt.ID,
	}
	if input.Action != nil {
		prepared, err := ledger.backings.PrepareManagedPostgresAdoptionCompensationAction(ctx, ledger.queue, auth, ref,
			*input.Action, ledger.volumeRoot, at)
		if err != nil {
			return nil, err
		}
		grant := prepared.Grant
		revision, err := ledger.commitAdoptionCompensation(
			ctx,
			prepared.Change,
			input.Action.PreviousRevision,
			grant.Revision,
		)
		if err != nil {
			return nil, err
		}
		grant.Fresh = grant.Revision == 0 && time.Now().UTC().Before(grant.ExpiresAt)
		grant.Revision = revision
		return executionplan.EncodeManagedPostgresAdoptionCompensationGrant(request, grant)
	}
	var result workexecution.Input
	var revision int64
	if input.Report != nil {
		prepared, err := ledger.backings.PrepareManagedPostgresAdoptionCompensationReport(ctx, ledger.queue, auth, ref,
			*input.Report, ledger.volumeRoot, at)
		if err != nil {
			return nil, err
		}
		result = prepared.Evidence
		revision, err = ledger.commitAdoptionCompensation(
			ctx,
			prepared.Change,
			input.Report.GrantRevision,
			prepared.ReplayRevision,
		)
		if err != nil {
			return nil, err
		}
	} else {
		change, evidence, err := ledger.backings.PrepareManagedPostgresAdoptionCompensated(ctx, ledger.queue, auth, ref,
			*input.Completed, ledger.volumeRoot, at)
		if err != nil {
			return nil, err
		}
		result = evidence
		revision, err = ledger.commitAdoptionCompensation(ctx, change, input.Completed.Revision, 0)
		if err != nil {
			return nil, err
		}
	}
	return executionplan.EncodeManagedPostgresAdoptionRuntimeReceipt(request, result, revision), nil
}

func (ledger *ManagedPostgresAdoptionFenceLedger) commitAdoptionCompensation(
	ctx context.Context,
	change workqueue.Change,
	previous, replay int64,
) (int64, error) {
	defer keyvalue.ClearMutationValues(change.Mutations)
	if replay > 0 && replay <= previous {
		return 0, invalidManagedPostgresAdoptionAdmission()
	}
	if replay > 0 && len(change.Conditions) == 0 && len(change.Mutations) == 0 {
		return replay, nil
	}
	result, err := ledger.queue.Commit(ctx, change)
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return 0, err
	}
	if !result.Succeeded || result.Revision <= previous {
		return 0, errs.New(
			errs.KindExecutionWriteContention,
			"Managed PostgreSQL adoption recovery changed before commit",
		)
	}
	if replay > 0 {
		return replay, nil
	}
	return result.Revision, nil
}
