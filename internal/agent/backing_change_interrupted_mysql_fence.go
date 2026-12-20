package agent

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// observeInterruptedMySQLFence opens the retained candidate, original grant,
// and action records without using the original executor's native exchange.
// The caller owns the replacement stream and the original local Work claim.
func observeInterruptedMySQLFence(ctx context.Context, wire *agentpb.BackingChangeMySQLFenceReadbackDelivery,
	authenticated workexecution.Identity, volumeRoot string,
) (_ *agentpb.BackingChangeMySQLFenceReadbackReport, resultErr error) {
	if ctx == nil || volumeRoot == "" {
		return nil, invalidDirectMySQLCandidate()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	scope, bound, candidate, err := executionplan.OpenMySQLFenceReadbackDelivery(wire, authenticated)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	if now.Before(scope.AdmittedAt) || !now.Before(scope.ExpiresAt) {
		return nil, invalidDirectMySQLCandidate()
	}
	ctx, cancel := context.WithDeadline(ctx, scope.ExpiresAt)
	defer cancel()
	adoption, err := openMySQLFenceAdoption(bound, scope.Forward, volumeRoot, candidate)
	if err != nil {
		return nil, err
	}
	assignment := wire.GetAssignment()
	priorInput := assignment.GetPriorAbsenceInput()
	if bound.Prior != nil {
		priorInput = assignment.GetPriorRuntimeInput()
	}
	input := backingfence.MySQLDirectFenceInput{
		Attempt: scope.Forward, Plan: bound.Plan, Grant: *bound.Cutover.Pending, GrantRevision: scope.GrantRevision,
		RuntimeInput: assignment.GetRuntimeInput(), PriorInput: priorInput, ArtifactInput: assignment.GetRestoreArtifact(),
		Verified: candidate.Verified, Dormant: candidate.Dormant, Origin: adoption.Request, Adopted: adoption.Evidence,
		ReviewedConsumers: candidate.ReviewedConsumers,
	}
	executor, err := backingfence.New(volumeRoot)
	if err != nil {
		return nil, err
	}
	defer func() { resultErr = errors.Join(resultErr, executor.Close()) }()
	proof, err := executor.ObserveInterruptedMySQLFence(ctx, input, backingfence.MySQLInterruptedFenceRecovery{
		Replacement: authenticated, Revision: scope.LeaseRevision,
		AdmittedAt: scope.AdmittedAt, ExpiresAt: scope.ExpiresAt, GrantedAt: scope.GrantedAt,
		DisableRestart: retainedMySQLFenceAction(scope.Disabled), Shutdown: retainedMySQLFenceAction(scope.Shutdown),
		CertificateSHA256: candidate.CertificateSHA256,
	}, func(ctx context.Context) error {
		return verifyDirectMySQLGeneratedFile(ctx, bound.Runtime, volumeRoot)
	})
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeMySQLFenceReadbackReport(wire.GetScope(), proof)
}

func retainedMySQLFenceAction(
	action executionplan.MySQLFenceActionAcknowledgement,
) *backingfence.RecordedMySQLFenceAction {
	if action.Recorded == nil {
		return nil
	}
	return &backingfence.RecordedMySQLFenceAction{Request: *action.Recorded, Revision: action.Revision}
}
