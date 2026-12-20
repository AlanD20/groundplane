package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func validateManagedPostgresCandidateAssignment(bound executionplan.BoundBackingChange) error {
	progress := bound.Cutover
	if bound.Plan.Mode != backingchange.Managed || bound.ManagedEndpoint == nil ||
		bound.ManagedPostgresPriorTopology() == nil ||
		progress.Validate(bound.Plan) != nil {
		return invalidManagedPostgresRecovery()
	}
	if len(progress.Receipts) == 0 {
		if bound.VerifiedPostgresCandidate != nil {
			return invalidManagedPostgresRecovery()
		}
		return nil
	}
	if bound.VerifiedPostgresCandidate == nil {
		return invalidManagedPostgresRecovery()
	}
	_, err := validateVerifiedPostgresCandidate(progress.Receipts[0], *bound.VerifiedPostgresCandidate)
	return err
}

func (session *backingChangeSession) runManagedPostgres(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	bound executionplan.BoundBackingChange,
	staging *backupruntime.Staging,
) (workexecution.Attempt, error) {
	var zero workexecution.Attempt
	if err := validateManagedPostgresCandidateAssignment(bound); err != nil {
		return zero, err
	}
	attempt, err := session.startBackingChange(ctx, bound)
	if err != nil {
		return zero, err
	}
	if len(bound.Cutover.Receipts) == 6 {
		return session.completeManagedPostgresRestore(ctx, attempt, bound.Cutover.Receipts[5])
	}
	effectContext, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	verified, err := session.runManagedPostgresCandidate(effectContext, assignment, bound, attempt, staging)
	if err != nil {
		return zero, err
	}
	fence, err := session.native.fenceManagedPostgresOriginal(
		effectContext,
		assignment,
		attempt,
		verified,
		session.volumeRoot,
		session.rollback,
	)
	if err != nil {
		return zero, err
	}
	final, err := session.native.verifyManagedPostgresFinalData(
		effectContext,
		assignment,
		attempt,
		verified,
		fence,
		session.volumeRoot,
		session.rollback,
	)
	if err != nil {
		return zero, err
	}
	enabled, err := session.native.startManagedPostgresCandidate(
		effectContext,
		assignment,
		attempt,
		verified,
		fence,
		final,
		session.volumeRoot,
		session.rollback,
	)
	if err != nil {
		return zero, err
	}
	endpoint, err := session.native.switchManagedPostgresEndpoint(
		effectContext,
		assignment,
		attempt,
		verified,
		fence,
		final,
		enabled,
		session.volumeRoot,
		session.rollback,
	)
	if err != nil {
		return zero, err
	}
	serving, err := session.native.verifyManagedPostgresServing(
		effectContext,
		assignment,
		attempt,
		verified,
		fence,
		final,
		enabled,
		endpoint,
		session.volumeRoot,
		session.rollback,
	)
	if err != nil {
		return zero, err
	}
	return session.completeManagedPostgresRestore(ctx, attempt, serving)
}

// runManagedPostgresCandidate joins the isolated recovery, protected candidate
// configuration and dormant placement at the durable verification receipt.
func (session *backingChangeSession) runManagedPostgresCandidate(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	bound executionplan.BoundBackingChange,
	attempt workexecution.Attempt,
	staging *backupruntime.Staging,
) (verifiedPostgresCandidate, error) {
	var zero verifiedPostgresCandidate
	if len(bound.Cutover.Receipts) > 0 {
		if bound.VerifiedPostgresCandidate == nil {
			return zero, invalidManagedPostgresRecovery()
		}
		return validateVerifiedPostgresCandidate(bound.Cutover.Receipts[0], *bound.VerifiedPostgresCandidate)
	}
	recovered, err := session.native.RecoverManagedPostgresCandidate(
		ctx,
		assignment,
		attempt,
		session.volumeRoot,
		staging,
	)
	if err != nil {
		return zero, err
	}
	dormant, placement, err := session.native.PlaceManagedPostgresDormantCandidate(ctx, assignment, attempt, recovered,
		session.volumeRoot, staging, session.rollback, session.compose, session.materializer)
	if err != nil {
		return zero, err
	}
	generation, err := dormant.Generation()
	if err != nil {
		return zero, err
	}
	if placement.Absent || placement.Revision <= recovered.GrantRevision || placement.Effect != recovered.Effect {
		return zero, invalidManagedPostgresRecovery()
	}
	if _, err := session.native.verifyBackingChangePostgresCandidate(ctx, attempt, recovered.Effect, recovered.GrantRevision,
		placement.Revision, executionplan.EncodeDormantBackingCandidate(dormant)); err != nil {
		return zero, err
	}
	return validateVerifiedPostgresCandidate(
		backingchange.Receipt{Effect: recovered.Effect, Observed: generation, Proof: generation.Runtime},
		dormant,
	)
}
