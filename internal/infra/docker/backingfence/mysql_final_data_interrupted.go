package backingfence

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type MySQLInterruptedFinalDataObservation struct {
	FinalData  executionplan.MySQLFinalDataObservation
	ObservedAt time.Time
}

// ObserveInterruptedMySQLFinalData repeats the native read-only data check
// under a new lease. The original grant time still binds physical custody and
// any previously executed stop. The candidate must remain dormant.
func (executor *Executor) ObserveInterruptedMySQLFinalData(ctx context.Context, input MySQLFinalDataInput,
	recovery MySQLInterruptedEndpointRecovery, verifyConfiguration func(context.Context) error,
) (MySQLInterruptedFinalDataObservation, error) {
	var zero MySQLInterruptedFinalDataObservation
	if executor == nil || executor.docker == nil || ctx == nil || verifyConfiguration == nil {
		return zero, invalidMySQLFinalData()
	}
	proof, err := openInterruptedMySQLFinalDataFence(input, recovery, time.Now())
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithDeadline(ctx, recovery.ExpiresAt)
	defer cancel()
	observed, err := executor.verifyMySQLFinalDataAt(
		ctx,
		input,
		proof,
		input.FenceGrantedAt,
		func(ctx context.Context) error {
			if err := verifyConfiguration(ctx); err != nil {
				return err
			}
			if recovery.CertificateSHA256 != ([sha256.Size]byte{}) {
				pin, err := mysqlrestorecandidate.ReadServingCertificatePin(
					ctx,
					input.Fence.Origin,
					input.Fence.Adopted,
				)
				if err != nil {
					return err
				}
				if pin != recovery.CertificateSHA256 {
					return invalidMySQLFinalData()
				}
			}
			return ctx.Err()
		},
	)
	if err != nil {
		return zero, err
	}
	at := time.Now().UTC()
	if at.Before(recovery.AdmittedAt) || !at.Before(recovery.ExpiresAt) || ctx.Err() != nil {
		return zero, invalidMySQLFinalData()
	}
	return MySQLInterruptedFinalDataObservation{FinalData: observed, ObservedAt: at}, nil
}

func openInterruptedMySQLFinalDataFence(input MySQLFinalDataInput, recovery MySQLInterruptedEndpointRecovery,
	now time.Time,
) (executionplan.MySQLFenceObservation, error) {
	var zero executionplan.MySQLFenceObservation
	old := input.Fence.Attempt
	if recovery.Revision <= input.FinalDataRevision ||
		(recovery.CertificateSHA256 != ([sha256.Size]byte{})) != (len(input.Fence.ReviewedConsumers) != 0) ||
		!validMySQLReadbackLease(
			old,
			recovery.Replacement,
			recovery.AdmittedAt,
			recovery.ExpiresAt,
			input.FenceGrantedAt,
			now,
		) {
		return zero, invalidMySQLFinalData()
	}
	proof, err := openMySQLFinalDataFenceAt(input, recovery.AdmittedAt)
	if err != nil {
		return zero, err
	}
	if proof.Present != nil &&
		(proof.Present.FinishedAt.Before(input.FenceGrantedAt) || !proof.Present.FinishedAt.Before(old.Deadline)) {
		return zero, invalidMySQLFinalData()
	}
	wire := input.FenceReport.GetRecovered()
	if wire == nil {
		if !proof.ObservedAt.Before(old.Deadline) {
			return zero, invalidMySQLFinalData()
		}
		return proof, nil
	}
	actor := workexecution.Identity{Executor: workexecution.Agent, HostID: wire.GetReplacementHostId(),
		AgentID: wire.GetReplacementAgentId(), Generation: wire.GetReplacementGeneration()}
	scope, _, err := executionplan.OpenMySQLFenceReadbackReport(
		&agentpb.BackingChangeMySQLFenceReadbackReport{Observed: input.FenceReport},
		actor,
	)
	if err != nil || !workexecution.SameAssignment(scope.Forward, old) ||
		!scope.Forward.StartedAt.Equal(*old.StartedAt) ||
		!scope.GrantedAt.Equal(input.FenceGrantedAt) ||
		input.FenceAck.GetReceiptRevision() <= scope.LeaseRevision ||
		recovery.Replacement.Generation < actor.Generation ||
		recovery.Replacement.Generation == actor.Generation && recovery.Replacement != actor {
		return zero, invalidMySQLFinalData()
	}
	return proof, nil
}
