package backingfence

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// MySQLInterruptedStartRecovery authorizes readback of an already admitted
// Start by a newer authenticated process on the same host.
type MySQLInterruptedStartRecovery struct {
	Replacement           workexecution.Identity
	Revision              int64
	AdmittedAt, ExpiresAt time.Time
	CertificateSHA256     [sha256.Size]byte
}

type MySQLInterruptedStartObservation struct {
	Runtime    MySQLStartedCandidate
	ObservedAt time.Time
}

// ObserveInterruptedMySQLStart reopens the exact original Start admission.
// The old attempt bounds the physical Start and the new lease bounds only
// readback. A dormant or ambiguous candidate requires reconciliation.
func (executor *Executor) ObserveInterruptedMySQLStart(
	ctx context.Context,
	input MySQLCandidateStartInput,
	dispatch MySQLCandidateStartAdmission,
	recovery MySQLInterruptedStartRecovery,
	verifyConfiguration func(context.Context) error,
) (_ MySQLInterruptedStartObservation, resultErr error) {
	var zero MySQLInterruptedStartObservation
	if executor == nil || executor.docker == nil || ctx == nil || ctx.Err() != nil || verifyConfiguration == nil {
		return zero, invalidMySQLCandidateStart()
	}
	scope, err := openInterruptedMySQLStart(input, dispatch, recovery, time.Now())
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithDeadline(ctx, recovery.ExpiresAt)
	defer cancel()
	final := input.FinalData
	census, prior, err := executor.openMySQLFinalDataCensusAt(ctx, final.Fence, scope.fence, dispatch.AdmittedAt)
	if err != nil {
		return zero, err
	}
	if census.target.ConsumerNetwork.DockerID != scope.intent.Candidate.ConsumerDockerID {
		return zero, invalidMySQLCandidateStart()
	}
	storage, err := mysqlrestorecandidate.New()
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := storage.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	verify := func(ctx context.Context) error {
		if err := verifyConfiguration(ctx); err != nil {
			return err
		}
		if err := storage.VerifyServingTransferIdentity(ctx, final.Fence.Origin, final.Fence.Adopted); err != nil {
			return err
		}
		if recovery.CertificateSHA256 != ([sha256.Size]byte{}) {
			pin, err := mysqlrestorecandidate.ReadServingCertificatePin(ctx, final.Fence.Origin, final.Fence.Adopted)
			if err != nil {
				return err
			}
			if pin != recovery.CertificateSHA256 {
				return invalidMySQLCandidateStart()
			}
		}
		return ctx.Err()
	}
	runtime, err := executor.readMySQLStartedCandidate(
		ctx,
		final,
		scope.fence,
		census,
		prior,
		mysqlRunningCandidateExpectation{
			prepared: scope.intent.Candidate, notBefore: dispatch.AdmittedAt, deadline: scope.intent.Attempt.Deadline,
		},
		verify,
	)
	if err != nil {
		return zero, err
	}
	at := time.Now().UTC()
	if !recovery.validLease(scope.intent.Attempt, dispatch, at) || ctx.Err() != nil {
		return zero, invalidMySQLCandidateStart()
	}
	return MySQLInterruptedStartObservation{Runtime: runtime, ObservedAt: at}, nil
}

func openInterruptedMySQLStart(input MySQLCandidateStartInput, dispatch MySQLCandidateStartAdmission,
	recovery MySQLInterruptedStartRecovery, now time.Time,
) (mySQLCandidateStartScope, error) {
	var zero mySQLCandidateStartScope
	scope, err := openMySQLCandidateStart(input, dispatch.AdmittedAt)
	if err != nil {
		return zero, err
	}
	connected := len(input.FinalData.Fence.ReviewedConsumers) != 0
	if !scope.validAdmission(dispatch, now) || !recovery.validLease(scope.intent.Attempt, dispatch, now) ||
		dispatch.AdmittedAt.Location() != time.UTC || connected != (recovery.CertificateSHA256 != ([sha256.Size]byte{})) {
		return zero, invalidMySQLCandidateStart()
	}
	return scope, nil
}

func (recovery MySQLInterruptedStartRecovery) validLease(
	old workexecution.Attempt,
	dispatch MySQLCandidateStartAdmission,
	now time.Time,
) bool {
	return recovery.Revision > dispatch.Revision &&
		validMySQLReadbackLease(
			old,
			recovery.Replacement,
			recovery.AdmittedAt,
			recovery.ExpiresAt,
			dispatch.AdmittedAt,
			now,
		)
}
