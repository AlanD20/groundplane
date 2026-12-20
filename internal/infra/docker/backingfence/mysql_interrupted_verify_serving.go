package backingfence

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysql84execution"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"google.golang.org/protobuf/proto"
)

// ObserveInterruptedMySQLVerifyServing validates a pending VerifyServing grant
// using the retained Direct endpoint and a separate replacement lease. It only
// observes the existing primary and cannot start a runtime or change routing.
func (executor *Executor) ObserveInterruptedMySQLVerifyServing(
	ctx context.Context,
	input MySQLVerifyServingInput,
	recovery MySQLInterruptedEndpointRecovery,
	sql *mysql84execution.Executor,
	verifyConfiguration func(context.Context) error,
) (MySQLCommittedServingReadback, error) {
	var zero MySQLCommittedServingReadback
	if ctx == nil || verifyConfiguration == nil {
		return zero, invalidMySQLServing()
	}
	evidence, err := executionplan.DecodeMySQLDirectEndpointReport(input.EndpointReport)
	if err != nil || !recovery.validServingLease(input, evidence, time.Now()) {
		return zero, invalidMySQLServing()
	}
	ctx, cancel := context.WithDeadline(ctx, recovery.ExpiresAt)
	defer cancel()
	verify := verifyMySQLServingConfiguration(input, recovery.CertificateSHA256, verifyConfiguration)
	serving, endpoint, err := verifyMySQLServingReadback(ctx, input, sql, recovery.AdmittedAt,
		func(ctx context.Context) (MySQLDirectEndpointObservation, error) {
			return executor.observeMySQLDirectEndpointAt(ctx, input.Endpoint, recovery.AdmittedAt, verify)
		})
	if err != nil {
		return zero, err
	}
	at := time.Now().UTC()
	if !recovery.validServingLease(input, evidence, at) || ctx.Err() != nil {
		return zero, invalidMySQLServing()
	}
	return MySQLCommittedServingReadback{Endpoint: endpoint, Serving: serving,
		CertificateSHA256: recovery.CertificateSHA256, ObservedAt: at}, nil
}

func (recovery MySQLInterruptedEndpointRecovery) validServingLease(input MySQLVerifyServingInput,
	endpoint executionplan.MySQLDirectEndpointWireObservation, now time.Time,
) bool {
	if recovery.Revision <= input.GrantRevision || input.GrantRevision <= input.EndpointAck.GetReceiptRevision() ||
		recovery.AdmittedAt.Before(endpoint.ObservedAt) || !recovery.validLease(input.Endpoint, endpoint.Started, now) {
		return false
	}
	scope := input.EndpointReport.GetRecovered().GetScope()
	return scope == nil ||
		scope.GetForwardStartedAtUnixNano() == input.Endpoint.Start.FinalData.Fence.Attempt.StartedAt.UnixNano() &&
			proto.Equal(scope.GetStarted().GetAck(), input.Endpoint.StartedAck)
}

func verifyMySQLServingConfiguration(input MySQLVerifyServingInput, certificate [sha256.Size]byte,
	verifyConfiguration func(context.Context) error,
) func(context.Context) error {
	return func(ctx context.Context) error {
		if err := verifyConfiguration(ctx); err != nil {
			return err
		}
		if certificate != ([sha256.Size]byte{}) {
			candidate := input.Endpoint.Start.FinalData.Fence
			pin, err := mysqlrestorecandidate.ReadServingCertificatePin(ctx, candidate.Origin, candidate.Adopted)
			if err != nil {
				return err
			}
			if pin != certificate {
				return invalidMySQLServing()
			}
		}
		return ctx.Err()
	}
}
