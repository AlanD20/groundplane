package backingfence

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysql84execution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const maximumMySQLCommittedServingRecoveryLease = executionplan.MySQLReplacementReadbackTTL

// MySQLCommittedServingRecovery authorizes readback of an already committed
// VerifyServing receipt by a newer authenticated process on the same host.
type MySQLCommittedServingRecovery struct {
	Replacement           workexecution.Identity
	Revision              int64
	AdmittedAt, ExpiresAt time.Time
	ServingReport         *agentpb.BackingChangeMySQLServingReport
	ServingAck            *agentpb.BackingChangeMySQLServingAck
	CertificateSHA256     [sha256.Size]byte
}

type MySQLCommittedServingReadback struct {
	Endpoint          MySQLDirectEndpointObservation
	Serving           MySQLServingObservation
	CertificateSHA256 [sha256.Size]byte
	ObservedAt        time.Time
}

// ObserveCommittedMySQLServing independently reopens the original fence or
// absence, the stable Direct endpoint and the exact running MySQL generation.
// The original timestamps still bound every executed effect. A separate
// replacement lease bounds this read-only census and local SQL observation.
func (executor *Executor) ObserveCommittedMySQLServing(
	ctx context.Context,
	input MySQLVerifyServingInput,
	recovery MySQLCommittedServingRecovery,
	sql *mysql84execution.Executor,
	verifyConfiguration func(context.Context) error,
) (MySQLCommittedServingReadback, error) {
	var zero MySQLCommittedServingReadback
	if ctx == nil || verifyConfiguration == nil {
		return zero, invalidMySQLServing()
	}
	old := input.Endpoint.Start.FinalData.Fence.Attempt
	reported, err := executionplan.DecodeMySQLServingReport(recovery.ServingReport)
	if err != nil || !recovery.validReceiptLease(input, reported.ObservedAt, time.Now()) {
		return zero, invalidMySQLServing()
	}
	candidate := input.Endpoint.Start.FinalData.Fence
	hasConsumers := len(candidate.ReviewedConsumers) != 0
	receipt, err := executionplan.DecodeMySQLServingAck(recovery.ServingAck, recovery.ServingReport)
	attempt, attemptErr := workexecution.EncodeAgentAttempt(old)
	if err != nil || attemptErr != nil || !proto.Equal(recovery.ServingReport.GetGrant().GetAttempt(), attempt) ||
		receipt.Effect != input.Grant || reported.GrantRevision != input.GrantRevision ||
		receipt.Observed != input.Grant.Target || recovery.Revision <= recovery.ServingAck.GetReceiptRevision() ||
		(reported.AccessProofRevision != 0) != hasConsumers || (recovery.CertificateSHA256 != ([sha256.Size]byte{})) != hasConsumers {
		return zero, invalidMySQLServing()
	}
	ctx, cancel := context.WithDeadline(ctx, recovery.ExpiresAt)
	defer cancel()
	verify := verifyMySQLServingConfiguration(input, recovery.CertificateSHA256, verifyConfiguration)
	serving, endpoint, err := verifyMySQLServingReadback(ctx, input, sql, reported.ObservedAt,
		func(ctx context.Context) (MySQLDirectEndpointObservation, error) {
			return executor.observeMySQLDirectEndpointAt(ctx, input.Endpoint, reported.ObservedAt, verify)
		})
	if err != nil {
		return zero, err
	}
	at := time.Now().UTC()
	if serving != (MySQLServingObservation{ServerVersion: reported.ServerVersion, ServerUUID: reported.ServerUUID,
		Source: reported.Source, Consumers: reported.Consumers}) ||
		!recovery.validReceiptLease(input, reported.ObservedAt, at) || ctx.Err() != nil {
		return zero, invalidMySQLServing()
	}
	return MySQLCommittedServingReadback{
		Endpoint:          endpoint,
		Serving:           serving,
		CertificateSHA256: recovery.CertificateSHA256,
		ObservedAt:        at,
	}, nil
}

func (recovery MySQLCommittedServingRecovery) validReceiptLease(
	input MySQLVerifyServingInput,
	reportedAt, now time.Time,
) bool {
	old := input.Endpoint.Start.FinalData.Fence.Attempt
	wire := recovery.ServingReport.GetRecovered()
	if wire == nil {
		return recovery.validLease(old, reportedAt, now)
	}
	previous := workexecution.Identity{Executor: workexecution.Agent, HostID: wire.GetReplacementHostId(),
		AgentID: wire.GetReplacementAgentId(), Generation: wire.GetReplacementGeneration()}
	scope, _, err := executionplan.OpenMySQLVerifyServingReadbackReport(
		&agentpb.BackingChangeMySQLVerifyServingReadbackReport{Observed: recovery.ServingReport}, previous)
	if err != nil || !workexecution.SameAssignment(scope.Forward, old) || old.StartedAt == nil ||
		!scope.Forward.StartedAt.Equal(
			*old.StartedAt,
		) || !proto.Equal(wire.GetEndpoint().GetReport(), input.EndpointReport) ||
		!proto.Equal(
			wire.GetEndpoint().GetAck(),
			input.EndpointAck,
		) || scope.Grant != input.Grant || scope.GrantRevision != input.GrantRevision ||
		recovery.ServingAck.GetReceiptRevision() <= scope.LeaseRevision || !reportedAt.Equal(recovery.ServingReport.GetObservedAt().AsTime()) ||
		recovery.AdmittedAt.Before(reportedAt) || recovery.Replacement.Generation < previous.Generation ||
		recovery.Replacement.Generation == previous.Generation && recovery.Replacement != previous {
		return false
	}
	started, err := executionplan.DecodeMySQLCandidateStartedReport(input.Endpoint.StartedReport)
	return err == nil &&
		validMySQLReadbackLease(
			old,
			recovery.Replacement,
			recovery.AdmittedAt,
			recovery.ExpiresAt,
			started.StartedAt,
			now,
		)
}

func (recovery MySQLCommittedServingRecovery) validLease(old workexecution.Attempt, reportedAt, now time.Time) bool {
	return validMySQLReadbackLease(old, recovery.Replacement, recovery.AdmittedAt, recovery.ExpiresAt, reportedAt, now)
}

func validMySQLReadbackLease(
	old workexecution.Attempt,
	replacement workexecution.Identity,
	admittedAt, expiresAt, historicalAt, now time.Time,
) bool {
	return old.Validate() == nil && old.Direction == workexecution.Forward &&
		old.Executor.Executor == workexecution.Agent &&
		old.StartedAt != nil &&
		old.FinishedAt == nil &&
		replacement.Validate() == nil &&
		replacement.Executor == workexecution.Agent &&
		replacement.HostID == old.Executor.HostID &&
		replacement.Generation > old.Executor.Generation &&
		!historicalAt.Before(*old.StartedAt) &&
		historicalAt.Before(old.Deadline) &&
		admittedAt.Location() == time.UTC &&
		expiresAt.Location() == time.UTC &&
		!admittedAt.Before(historicalAt) &&
		!now.Before(admittedAt) &&
		now.Before(expiresAt) &&
		expiresAt.Sub(admittedAt) <= maximumMySQLCommittedServingRecoveryLease
}
