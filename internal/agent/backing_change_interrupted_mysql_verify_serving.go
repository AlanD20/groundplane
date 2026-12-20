package agent

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// prepareInterruptedMySQLVerifyServingReport uses the replacement lease for
// fresh host observations and protected consumer checks. Its caller owns the
// original local Work claim and publishes the resulting report.
func prepareInterruptedMySQLVerifyServingReport(
	ctx context.Context,
	wire *agentpb.BackingChangeMySQLVerifyServingReadbackDelivery,
	authenticated workexecution.Identity,
	volumeRoot string,
	exchange *nativeExchange,
) (_ *agentpb.BackingChangeMySQLVerifyServingReadbackReport, resultErr error) {
	if ctx == nil || volumeRoot == "" {
		return nil, invalidDirectMySQLCandidate()
	}
	scope, assignment, err := executionplan.OpenMySQLVerifyServingReadbackDelivery(wire, authenticated)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	if now.Before(scope.AdmittedAt) || !now.Before(scope.ExpiresAt) {
		return nil, invalidDirectMySQLCandidate()
	}
	ctx, cancel := context.WithDeadline(ctx, scope.ExpiresAt)
	defer cancel()
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, scope.Forward.Executor)
	if err != nil {
		return nil, err
	}
	input, pin, err := reopenInterruptedMySQLServingInput(
		ctx,
		assignment,
		bound,
		scope.Forward,
		executionplan.MySQLServingWireObservation{
			Grant:         scope.Grant,
			GrantRevision: scope.GrantRevision,
			ObservedAt:    scope.AdmittedAt,
		},
		volumeRoot,
	)
	if err != nil {
		return nil, err
	}
	connected := len(input.Endpoint.Start.FinalData.Fence.ReviewedConsumers) != 0
	if input.EndpointAck.GetReceiptRevision() != scope.EndpointRevision ||
		connected && (exchange == nil || exchange.identity != authenticated) {
		return nil, invalidDirectMySQLCandidate()
	}
	engine, err := backingfence.New(volumeRoot)
	if err != nil {
		return nil, err
	}
	sql, err := newDirectMySQLServingSQL(bound)
	if err != nil {
		return nil, errors.Join(err, engine.Close())
	}
	defer func() { resultErr = errors.Join(resultErr, sql.Close(), engine.Close()) }()
	verifyConfiguration := func(ctx context.Context) error {
		return verifyDirectMySQLGeneratedFile(ctx, bound.Runtime, volumeRoot)
	}
	recovery := backingfence.MySQLInterruptedEndpointRecovery{Replacement: authenticated, Revision: scope.LeaseRevision,
		AdmittedAt: scope.AdmittedAt, ExpiresAt: scope.ExpiresAt, CertificateSHA256: pin}
	proof, err := engine.ObserveInterruptedMySQLVerifyServing(ctx, input, recovery, sql, verifyConfiguration)
	if err != nil {
		return nil, err
	}
	observed := executionplan.MySQLServingWireObservation{
		Grant: scope.Grant, GrantRevision: scope.GrantRevision, ObservedAt: proof.ObservedAt,
		ServerVersion: proof.Serving.ServerVersion, ServerUUID: proof.Serving.ServerUUID,
		Source: proof.Serving.Source, Consumers: proof.Serving.Consumers,
	}
	report, err := executionplan.EncodeMySQLVerifyServingReadbackReport(wire.GetScope(), observed)
	if err != nil || !connected {
		return report, err
	}
	access, err := exchange.verifyMySQLServingAccess(ctx, mysqlDirectEndpointReadback{
		Input: input.Endpoint, Report: input.EndpointReport, Ack: input.EndpointAck, Receipt: bound.Cutover.Receipts[4],
	}, report.GetObserved(), func(ctx context.Context) (backingfence.MySQLDirectEndpointObservation, error) {
		endpoint, err := engine.ObserveInterruptedMySQLEndpoint(ctx, input.Endpoint, recovery, verifyConfiguration)
		if err != nil {
			return backingfence.MySQLDirectEndpointObservation{}, err
		}
		if endpoint.Endpoint != proof.Endpoint {
			return backingfence.MySQLDirectEndpointObservation{}, invalidDirectMySQLCandidate()
		}
		return endpoint.Endpoint, nil
	})
	if err != nil {
		return nil, err
	}
	if access <= scope.LeaseRevision || ctx.Err() != nil {
		return nil, invalidDirectMySQLCandidate()
	}
	observed.AccessProofRevision = access
	observed.ObservedAt = time.Now().UTC()
	return executionplan.EncodeMySQLVerifyServingReadbackReport(wire.GetScope(), observed)
}

func authorizeInterruptedMySQLServingAccess(request *agentpb.BackingChangeMySQLServingAccessRequest,
	attempt *agentpb.WorkAttemptIdentity, authenticated workexecution.Identity, now time.Time,
) error {
	report := request.GetScope()
	scope, _, err := executionplan.OpenMySQLVerifyServingReadbackReport(
		&agentpb.BackingChangeMySQLVerifyServingReadbackReport{Observed: report}, authenticated)
	if err != nil || !proto.Equal(report.GetGrant().GetAttempt(), attempt) ||
		request.GetEndpointRevision() != scope.EndpointRevision ||
		now.Before(scope.AdmittedAt) ||
		!now.Before(scope.ExpiresAt) {
		return invalidDirectMySQLCandidate()
	}
	return nil
}
