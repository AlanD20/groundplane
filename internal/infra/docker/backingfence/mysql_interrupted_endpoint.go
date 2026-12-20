package backingfence

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
)

// MySQLInterruptedEndpointRecovery authorizes readback of a pending Direct
// endpoint grant by a newer authenticated process on the same host.
type MySQLInterruptedEndpointRecovery struct {
	Replacement           workexecution.Identity
	Revision              int64
	AdmittedAt, ExpiresAt time.Time
	CertificateSHA256     [sha256.Size]byte
}

type MySQLInterruptedEndpointObservation struct {
	Endpoint   MySQLDirectEndpointObservation
	ObservedAt time.Time
}

// ObserveInterruptedMySQLEndpoint reopens the exact committed Start and reads
// its stable alias, running identity, and original fence under a separate
// replacement lease. It cannot change a route or start a runtime.
func (executor *Executor) ObserveInterruptedMySQLEndpoint(ctx context.Context, input MySQLDirectEndpointInput,
	recovery MySQLInterruptedEndpointRecovery, verifyConfiguration func(context.Context) error,
) (MySQLInterruptedEndpointObservation, error) {
	var zero MySQLInterruptedEndpointObservation
	if ctx == nil || verifyConfiguration == nil {
		return zero, invalidMySQLDirectEndpoint()
	}
	started, err := executionplan.DecodeMySQLCandidateStartedReport(input.StartedReport)
	if err != nil || !recovery.validLease(input, started, time.Now()) {
		return zero, invalidMySQLDirectEndpoint()
	}
	ctx, cancel := context.WithDeadline(ctx, recovery.ExpiresAt)
	defer cancel()
	candidate := input.Start.FinalData.Fence
	verify := func(ctx context.Context) error {
		if err := verifyConfiguration(ctx); err != nil {
			return err
		}
		if recovery.CertificateSHA256 != ([sha256.Size]byte{}) {
			pin, err := mysqlrestorecandidate.ReadServingCertificatePin(ctx, candidate.Origin, candidate.Adopted)
			if err != nil {
				return err
			}
			if pin != recovery.CertificateSHA256 {
				return invalidMySQLDirectEndpoint()
			}
		}
		return ctx.Err()
	}
	endpoint, err := executor.observeMySQLDirectEndpointAt(ctx, input, recovery.AdmittedAt, verify)
	if err != nil {
		return zero, err
	}
	at := time.Now().UTC()
	if !recovery.validLease(input, started, at) || ctx.Err() != nil {
		return zero, invalidMySQLDirectEndpoint()
	}
	return MySQLInterruptedEndpointObservation{Endpoint: endpoint, ObservedAt: at}, nil
}

func (recovery MySQLInterruptedEndpointRecovery) validLease(input MySQLDirectEndpointInput,
	started executionplan.MySQLCandidateStartedWireObservation, now time.Time,
) bool {
	fence := input.Start.FinalData.Fence
	return recovery.Revision > input.GrantRevision && input.GrantRevision > input.StartedAck.GetReceiptRevision() &&
		!recovery.AdmittedAt.Before(started.ObservedAt) &&
		(len(fence.ReviewedConsumers) != 0) == (recovery.CertificateSHA256 != ([sha256.Size]byte{})) &&
		validMySQLReadbackLease(
			fence.Attempt,
			recovery.Replacement,
			recovery.AdmittedAt,
			recovery.ExpiresAt,
			started.StartedAt,
			now,
		)
}
