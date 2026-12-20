package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (exchange *nativeExchange) fenceManagedPostgresOriginal(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	verified verifiedPostgresCandidate,
	volumeRoot string,
	commands runner.Runner,
) (backingchange.Receipt, error) {
	var zero backingchange.Receipt
	bound, err := exchange.openManagedPostgresFenceAssignment(ctx, assignment, started, verified)
	if err != nil {
		return zero, err
	}
	cutover, err := incorporatePostgresReceipts(bound.Plan, bound.Cutover, verified.Receipt)
	if err != nil {
		return zero, err
	}
	if len(cutover.Receipts) >= 2 {
		return cutover.Receipts[1], nil
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	if err := composehelper.VerifyManagedPostgresFenceCandidate(ctx, commands, bound, assignment.GetRuntimeInput(), volumeRoot,
		verified.Dormant, *started.StartedAt); err != nil {
		return zero, err
	}
	cutover, revision, err := exchange.grantBackingChangeStep(ctx, bound, cutover, started, backingchange.FenceOriginal)
	if err != nil {
		return zero, err
	}
	effect := *cutover.Pending
	binding := backupruntime.PostgresInstanceFenceBinding{
		Attempt:       started,
		Effect:        effect,
		GrantRevision: revision,
		Candidate:     verified.Receipt,
	}
	observed, err := backupruntime.FenceManagedPostgresPredecessor(
		ctx,
		commands,
		assignment,
		binding,
		verified.Dormant,
		volumeRoot,
		func(ctx context.Context, mutation backupruntime.PostgresInstanceFenceMutation) error {
			replay, err := exchange.AdmitBackingChangePostgresFenceAction(ctx, mutation)
			if err == nil && replay {
				return errs.New(
					errs.KindStateConflict,
					"PostgreSQL predecessor action already has a durable dispatch admission",
				)
			}
			return err
		},
	)
	if err != nil {
		return zero, err
	}
	proof, _, err := exchange.ReportBackingChangePostgresFence(ctx, observed)
	if err != nil {
		return zero, err
	}
	return backingchange.Receipt{Effect: effect, Observed: effect.Target, Proof: proof}, nil
}

func (exchange *nativeExchange) verifyManagedPostgresFinalData(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	verified verifiedPostgresCandidate,
	fence backingchange.Receipt,
	volumeRoot string,
	commands runner.Runner,
) (backingchange.Receipt, error) {
	var zero backingchange.Receipt
	bound, err := exchange.openManagedPostgresFenceAssignment(ctx, assignment, started, verified)
	if err != nil {
		return zero, err
	}
	cutover, err := incorporatePostgresReceipts(bound.Plan, bound.Cutover, verified.Receipt, fence)
	if err != nil {
		return zero, err
	}
	if len(cutover.Receipts) >= 3 {
		return cutover.Receipts[2], nil
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	cutover, revision, err := exchange.grantBackingChangeStep(
		ctx,
		bound,
		cutover,
		started,
		backingchange.VerifyFinalData,
	)
	if err != nil {
		return zero, err
	}
	if err := composehelper.VerifyManagedPostgresFenceCandidate(ctx, commands, bound, assignment.GetRuntimeInput(), volumeRoot,
		verified.Dormant, *started.StartedAt); err != nil {
		return zero, err
	}
	if bound.ManagedPredecessorAbsence != nil {
		err = backupruntime.VerifyManagedPostgresDormantPredecessorAbsence(
			ctx,
			commands,
			bound,
			assignment.GetRuntimeInput(),
			volumeRoot,
			verified.Dormant,
			*started.StartedAt,
		)
	} else {
		err = backupruntime.VerifyManagedPostgresPredecessorFence(ctx, volumeRoot, *bound.ManagedPredecessor)
	}
	if err != nil {
		return zero, err
	}
	effect := *cutover.Pending
	proof, _, err := exchange.ReportBackingChangePostgresFinalData(
		ctx,
		started,
		effect,
		revision,
		bound.Plan,
		fence,
		verified.Dormant,
		time.Now().UTC(),
	)
	if err != nil {
		return zero, err
	}
	return backingchange.Receipt{Effect: effect, Observed: effect.Target, Proof: proof}, nil
}

func (exchange *nativeExchange) openManagedPostgresFenceAssignment(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	candidate verifiedPostgresCandidate,
) (executionplan.BoundBackingChange, error) {
	var zero executionplan.BoundBackingChange
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, exchange.identity)
	if err != nil {
		return zero, err
	}
	if ctx == nil || started.StartedAt == nil || started.FinishedAt != nil ||
		!workexecution.SameAssignment(bound.Attempt, started) || bound.Plan.Mode != backingchange.Managed ||
		bound.ManagedPostgresPriorTopology() == nil {
		return zero, invalidNativePostgresFence()
	}
	if _, err := validateVerifiedPostgresCandidate(candidate.Receipt, candidate.Dormant); err != nil {
		return zero, err
	}
	return bound, nil
}
