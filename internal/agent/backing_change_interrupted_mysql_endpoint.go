package agent

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// observeInterruptedMySQLEndpoint reads the stable endpoint under the
// replacement lease. The caller holds the original local Work claim.
func observeInterruptedMySQLEndpoint(ctx context.Context, wire *agentpb.BackingChangeMySQLEndpointReadbackDelivery,
	authenticated workexecution.Identity, volumeRoot string,
) (_ *agentpb.BackingChangeMySQLEndpointReadbackReport, resultErr error) {
	if ctx == nil || volumeRoot == "" {
		return nil, invalidInterruptedMySQLEndpoint()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	scope, assignment, err := executionplan.OpenMySQLEndpointReadbackDelivery(wire, authenticated)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	if now.Before(scope.AdmittedAt) || !now.Before(scope.ExpiresAt) {
		return nil, invalidInterruptedMySQLEndpoint()
	}
	ctx, cancel := context.WithDeadline(ctx, scope.ExpiresAt)
	defer cancel()
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, scope.Forward.Executor)
	if err != nil {
		return nil, err
	}
	final, err := reopenMySQLFinalDataFromAssignment(assignment, bound.Cutover.Receipts[2])
	if err != nil {
		return nil, err
	}
	started, err := reopenMySQLCandidateStartReadback(ctx, assignment, bound, scope.Forward)
	if err != nil {
		return nil, err
	}
	// Historical inputs predate the physical Start even when its committed
	// readback arrived after the original attempt expired.
	input, err := openMySQLNativeEndpoint(
		assignment,
		bound,
		scope.Forward,
		final,
		started,
		volumeRoot,
		started.Observation.StartedAt,
	)
	if err != nil {
		return nil, err
	}
	if input.Grant != scope.Grant || input.StartedAck.GetReceiptRevision() != scope.StartedRevision {
		return nil, invalidInterruptedMySQLEndpoint()
	}
	input.GrantRevision = scope.GrantRevision
	var certificate [sha256.Size]byte
	// Opening the historical FinalData delivery validated this candidate
	// certificate and its exact reviewed consumer cohort.
	copy(certificate[:], final.Delivery.GetCandidate().GetCertificateSha256())
	engine, err := backingfence.New(volumeRoot)
	if err != nil {
		return nil, err
	}
	defer func() { resultErr = errors.Join(resultErr, engine.Close()) }()
	observed, err := engine.ObserveInterruptedMySQLEndpoint(ctx, input, backingfence.MySQLInterruptedEndpointRecovery{
		Replacement: authenticated, Revision: scope.LeaseRevision, AdmittedAt: scope.AdmittedAt,
		ExpiresAt: scope.ExpiresAt, CertificateSHA256: certificate,
	}, func(ctx context.Context) error {
		return verifyDirectMySQLGeneratedFile(ctx, bound.Runtime, volumeRoot)
	})
	if err != nil {
		return nil, err
	}
	report, err := encodeInterruptedMySQLEndpointObservation(
		wire.GetScope(),
		bound.VerifiedMySQLStarted.Observation,
		observed,
	)
	if err != nil {
		return nil, err
	}
	if err := executionplan.ValidateMySQLEndpointReadbackObservation(report, authenticated, assignment); err != nil {
		return nil, err
	}
	return report, nil
}

func encodeInterruptedMySQLEndpointObservation(
	wire *agentpb.BackingChangeMySQLEndpointReadbackScope,
	started executionplan.MySQLCandidateStartedWireObservation,
	observed backingfence.MySQLInterruptedEndpointObservation,
) (*agentpb.BackingChangeMySQLEndpointReadbackReport, error) {
	runtime := observed.Endpoint.Started
	started.Intent.Candidate = runtime.Prepared
	started.StartedAt, started.Network, started.EndpointID, started.Address = runtime.StartedAt, runtime.Network, runtime.EndpointID, runtime.Address
	return executionplan.EncodeMySQLEndpointReadbackReport(
		wire,
		started,
		observed.Endpoint.StableAlias,
		observed.ObservedAt,
	)
}
