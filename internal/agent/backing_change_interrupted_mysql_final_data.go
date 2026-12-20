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

func observeInterruptedMySQLFinalData(ctx context.Context, wire *agentpb.BackingChangeMySQLFinalDataReadbackDelivery,
	authenticated workexecution.Identity, volumeRoot string,
) (_ *agentpb.BackingChangeMySQLFinalDataReadbackReport, resultErr error) {
	if ctx == nil || volumeRoot == "" {
		return nil, invalidDirectMySQLCandidate()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	scope, bound, candidate, err := executionplan.OpenMySQLFinalDataReadbackDelivery(wire, authenticated)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	if now.Before(scope.AdmittedAt) || !now.Before(scope.ExpiresAt) || bound.Plan.RestoreArtifact == nil {
		return nil, invalidDirectMySQLCandidate()
	}
	ctx, cancel := context.WithDeadline(ctx, scope.ExpiresAt)
	defer cancel()
	input, fence, err := buildMySQLFinalDataHostInput(
		wire.GetAssignment(),
		bound,
		scope.Forward,
		*bound.Cutover.Pending,
		scope.GrantRevision,
		wire.GetDelivery(),
		volumeRoot,
		candidate,
	)
	if err != nil {
		return nil, err
	}
	executor, err := backingfence.New(volumeRoot)
	if err != nil {
		return nil, err
	}
	defer func() { resultErr = errors.Join(resultErr, executor.Close()) }()
	proof, err := executor.ObserveInterruptedMySQLFinalData(ctx, input, backingfence.MySQLInterruptedEndpointRecovery{
		Replacement: authenticated, Revision: scope.LeaseRevision,
		AdmittedAt: scope.AdmittedAt, ExpiresAt: scope.ExpiresAt, CertificateSHA256: candidate.CertificateSHA256,
	}, func(ctx context.Context) error {
		return verifyDirectMySQLGeneratedFile(ctx, bound.Runtime, volumeRoot)
	})
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeMySQLFinalDataReadbackReport(wire.GetScope(), executionplan.MySQLFinalDataReport{
		ObservedAt: proof.ObservedAt, Artifact: *bound.Plan.RestoreArtifact, FenceProof: fence.Proof, Observation: proof.FinalData,
	})
}
