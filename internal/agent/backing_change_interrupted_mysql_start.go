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

// observeInterruptedMySQLStart reads an already dispatched Start under the
// replacement lease. The caller holds the original local Work claim.
func observeInterruptedMySQLStart(ctx context.Context, wire *agentpb.BackingChangeMySQLStartReadbackDelivery,
	authenticated workexecution.Identity, volumeRoot string,
) (_ *agentpb.BackingChangeMySQLStartReadbackReport, resultErr error) {
	if ctx == nil || volumeRoot == "" {
		return nil, invalidDirectMySQLCandidate()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	scope, assignment, err := executionplan.OpenMySQLStartReadbackDelivery(wire, authenticated)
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
	final, err := reopenMySQLFinalDataFromAssignment(assignment, bound.Cutover.Receipts[2])
	if err != nil {
		return nil, err
	}
	input, prepared, err := openMySQLNativeCandidateStart(
		assignment,
		bound,
		scope.Forward,
		final,
		volumeRoot,
		scope.DispatchAdmittedAt,
	)
	if err != nil {
		return nil, err
	}
	if input.Enable != scope.Intent.Grant || prepared != scope.Intent.Candidate ||
		final.Receipt.Proof != scope.Intent.FinalDataProof {
		return nil, invalidDirectMySQLCandidate()
	}
	input.EnableRevision = scope.Intent.GrantRevision
	var certificate [sha256.Size]byte
	// Opening the historical FinalData delivery validated this candidate
	// certificate and its exact reviewed consumer cohort.
	copy(certificate[:], final.Delivery.GetCandidate().GetCertificateSha256())
	engine, err := backingfence.New(volumeRoot)
	if err != nil {
		return nil, err
	}
	defer func() { resultErr = errors.Join(resultErr, engine.Close()) }()
	observed, err := engine.ObserveInterruptedMySQLStart(ctx, input, backingfence.MySQLCandidateStartAdmission{
		Intent: backingfence.MySQLCandidateStartIntent{
			Attempt:        scope.Forward,
			Grant:          input.Enable,
			GrantRevision:  input.EnableRevision,
			FinalDataProof: final.Receipt.Proof,
			Candidate:      prepared,
		},
		Revision: scope.DispatchRevision, AdmittedAt: scope.DispatchAdmittedAt,
	}, backingfence.MySQLInterruptedStartRecovery{
		Replacement: authenticated, Revision: scope.LeaseRevision, AdmittedAt: scope.AdmittedAt, ExpiresAt: scope.ExpiresAt,
		CertificateSHA256: certificate,
	}, func(ctx context.Context) error {
		return verifyDirectMySQLGeneratedFile(ctx, bound.Runtime, volumeRoot)
	})
	if err != nil {
		return nil, err
	}
	return encodeInterruptedMySQLStartObservation(wire.GetScope(), scope, observed)
}

func encodeInterruptedMySQLStartObservation(wire *agentpb.BackingChangeMySQLStartReadbackScope,
	scope executionplan.MySQLStartReadbackScope, observed backingfence.MySQLInterruptedStartObservation,
) (*agentpb.BackingChangeMySQLStartReadbackReport, error) {
	intent := scope.Intent
	intent.Candidate = observed.Runtime.Prepared
	return executionplan.EncodeMySQLStartReadbackReport(wire, executionplan.MySQLCandidateStartedWireObservation{
		Intent: intent, DispatchRevision: scope.DispatchRevision, StartedAt: observed.Runtime.StartedAt,
		Network: observed.Runtime.Network, EndpointID: observed.Runtime.EndpointID, Address: observed.Runtime.Address, ObservedAt: observed.ObservedAt,
	})
}
