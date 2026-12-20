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

type interruptedMySQLServingAuthority struct {
	Forward                workexecution.Attempt
	Replacement            workexecution.Identity
	LeaseRevision          int64
	AdmittedAt, ExpiresAt  time.Time
	ServingReceiptRevision int64
}

// observeInterruptedMySQLServing accepts only the captured six-receipt
// assignment. Its caller owns the replacement stream and the original local
// Work claim through reporting the resulting readback.
func observeInterruptedMySQLServing(ctx context.Context, authority interruptedMySQLServingAuthority,
	assignment *agentpb.BackingChangeAssignment, volumeRoot string,
) (_ backingfence.MySQLCommittedServingReadback, resultErr error) {
	var zero backingfence.MySQLCommittedServingReadback
	if ctx == nil || authority.Forward.StartedAt == nil || authority.Forward.FinishedAt != nil ||
		authority.ServingReceiptRevision <= 0 || authority.LeaseRevision <= authority.ServingReceiptRevision {
		return zero, invalidDirectMySQLCandidate()
	}
	forward := authority.Forward
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, forward.Executor)
	if err != nil {
		return zero, err
	}
	if !workexecution.SameAssignment(bound.Attempt, forward) || len(bound.Cutover.Receipts) != 6 ||
		bound.Cutover.Pending != nil {
		return zero, invalidDirectMySQLCandidate()
	}
	retained := assignment.GetVerifiedMysqlServing()
	report := retained.GetReport()
	serving, err := executionplan.DecodeMySQLServingReport(report)
	if err != nil {
		return zero, err
	}
	ack := retained.GetAck()
	served, err := executionplan.DecodeMySQLServingAck(ack, report)
	if err != nil || served != bound.Cutover.Receipts[5] ||
		ack.GetReceiptRevision() != authority.ServingReceiptRevision {
		return zero, invalidDirectMySQLCandidate()
	}
	input, cert, err := reopenInterruptedMySQLServingInput(ctx, assignment, bound, forward, serving, volumeRoot)
	if err != nil {
		return zero, err
	}
	engine, err := backingfence.New(volumeRoot)
	if err != nil {
		return zero, err
	}
	sql, err := newDirectMySQLServingSQL(bound)
	if err != nil {
		return zero, errors.Join(err, engine.Close())
	}
	defer func() { resultErr = errors.Join(resultErr, sql.Close(), engine.Close()) }()
	return engine.ObserveCommittedMySQLServing(ctx, input, backingfence.MySQLCommittedServingRecovery{
		Replacement: authority.Replacement, Revision: authority.LeaseRevision, AdmittedAt: authority.AdmittedAt,
		ExpiresAt: authority.ExpiresAt, ServingReport: report, ServingAck: ack, CertificateSHA256: cert,
	}, sql, func(ctx context.Context) error {
		return verifyDirectMySQLGeneratedFile(ctx, bound.Runtime, volumeRoot)
	})
}

func reopenInterruptedMySQLServingInput(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	bound executionplan.BoundBackingChange,
	forward workexecution.Attempt,
	served executionplan.MySQLServingWireObservation,
	volumeRoot string,
) (backingfence.MySQLVerifyServingInput, [32]byte, error) {
	var zero backingfence.MySQLVerifyServingInput
	var noPin [32]byte
	final, err := reopenMySQLFinalDataFromAssignment(assignment, bound.Cutover.Receipts[2])
	if err != nil {
		return zero, noPin, err
	}
	started, err := reopenMySQLCandidateStartReadback(ctx, assignment, bound, forward)
	if err != nil {
		return zero, noPin, err
	}
	input, err := openMySQLNativeEndpoint(
		assignment,
		bound,
		forward,
		final,
		started,
		volumeRoot,
		started.Observation.StartedAt,
	)
	if err != nil {
		return zero, noPin, err
	}
	retained := assignment.GetVerifiedMysqlEndpoint()
	report, ack := retained.GetReport(), retained.GetAck()
	observed, err := executionplan.DecodeMySQLDirectEndpointReport(report)
	if err != nil || observed.Grant != input.Grant || observed.ObservedAt.After(served.ObservedAt) {
		return zero, noPin, invalidDirectMySQLCandidate()
	}
	endpoint, err := executionplan.DecodeMySQLDirectEndpointAck(ack, report)
	if err != nil || endpoint != bound.Cutover.Receipts[4] {
		return zero, noPin, invalidDirectMySQLCandidate()
	}
	// openMySQLNativeEndpoint above reopens FinalData's whole sealed candidate,
	// including the certificate and reviewed consumer cohort.
	pin := final.Delivery.GetCandidate().GetCertificateSha256()
	if (len(input.Start.FinalData.Fence.ReviewedConsumers) == 0 && len(pin) != 0) ||
		(len(input.Start.FinalData.Fence.ReviewedConsumers) != 0 && len(pin) != len(noPin)) {
		return zero, noPin, invalidDirectMySQLCandidate()
	}
	copy(noPin[:], pin)
	input.GrantRevision = observed.GrantRevision
	return backingfence.MySQLVerifyServingInput{Endpoint: input, EndpointReport: report, EndpointAck: ack,
		Grant: served.Grant, GrantRevision: served.GrantRevision}, noPin, nil
}
