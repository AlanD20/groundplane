package acceptedaction

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// SubmitDirectPostgresRestore binds the widened publication to this typed
// operator request and its exact confirmed whole-instance review.
func SubmitDirectPostgresRestore(ctx context.Context, submitter *Submitter, submission Submission,
	input backingchange.RestoreInstanceApplyRequest, plan backingchange.Plan, format backupobject.SourceFormat,
) (idempotency.IdempotencyResponse, error) {
	if submitter == nil || submission.Kind != workqueue.BackingInstanceRestorePreparationKind ||
		submission.ReplayTarget != nil || len(submission.SecretIDs) != 0 || submission.PublicationForTask != nil ||
		len(submission.Publication.Conditions) != 0 || len(submission.Publication.Mutations) != 0 {
		return idempotency.IdempotencyResponse{}, errs.New(
			errs.KindInternal,
			"Direct PostgreSQL restore acceptance requires pure operator intent",
		)
	}
	proof, err := etcd.PrepareDirectPostgresRestoreAcceptance(submission.Task, input, plan, format)
	if err != nil {
		return idempotency.IdempotencyResponse{}, err
	}
	return submit(ctx, submitter, submission, input, func(ctx context.Context, marker idempotency.IdempotencyMarker,
		changes ...workqueue.Change,
	) (etcd.IdempotencyTransactionResult, error) {
		return submitter.replay.PublishAcceptedDirectPostgresRestore(ctx, marker, proof, changes...)
	})
}
