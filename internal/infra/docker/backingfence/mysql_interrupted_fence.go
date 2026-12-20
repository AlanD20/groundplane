package backingfence

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type MySQLInterruptedFenceRecovery struct {
	Replacement              workexecution.Identity
	Revision                 int64
	AdmittedAt, ExpiresAt    time.Time
	GrantedAt                time.Time
	DisableRestart, Shutdown *RecordedMySQLFenceAction
	CertificateSHA256        [sha256.Size]byte
}

// ObserveInterruptedMySQLFence checks a pending FenceOriginal grant without
// admitting or dispatching a host effect. A reviewed present original needs
// its consumed shutdown and exact MySQL log proof. A reviewed absent original
// needs the complete owned-network and dormant replacement census.
func (executor *Executor) ObserveInterruptedMySQLFence(ctx context.Context, input MySQLDirectFenceInput,
	recovery MySQLInterruptedFenceRecovery, verifyConfiguration func(context.Context) error,
) (_ executionplan.MySQLFenceObservation, resultErr error) {
	var zero executionplan.MySQLFenceObservation
	if executor == nil || executor.docker == nil || ctx == nil || verifyConfiguration == nil ||
		!recovery.validLease(input, time.Now()) {
		return zero, invalidMySQLFenceCandidate()
	}
	ctx, cancel := context.WithDeadline(ctx, recovery.ExpiresAt)
	defer cancel()
	storage, err := mysqlrestorecandidate.New()
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := storage.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	verifyDormant := func(ctx context.Context, census mySQLFenceCensus) error {
		if err := verifyConfiguration(ctx); err != nil {
			return err
		}
		if err := storage.VerifyCensusDormantStorage(ctx, input.Origin, input.Adopted, census.binding); err != nil {
			return err
		}
		if recovery.CertificateSHA256 != ([sha256.Size]byte{}) {
			pin, err := mysqlrestorecandidate.ReadServingCertificatePin(ctx, input.Origin, input.Adopted)
			if err != nil {
				return err
			}
			if pin != recovery.CertificateSHA256 {
				return invalidMySQLFenceCandidate()
			}
		}
		return ctx.Err()
	}
	observation, err := executor.observeInterruptedMySQLFence(ctx, input, recovery, verifyDormant)
	if err != nil {
		return zero, err
	}
	observation.ObservedAt = time.Now().UTC()
	if !recovery.validLease(input, observation.ObservedAt) || ctx.Err() != nil {
		return zero, invalidMySQLFenceCandidate()
	}
	return observation, nil
}

func (executor *Executor) observeInterruptedMySQLFence(ctx context.Context, input MySQLDirectFenceInput,
	recovery MySQLInterruptedFenceRecovery, verifyDormant func(context.Context, mySQLFenceCensus) error,
) (executionplan.MySQLFenceObservation, error) {
	var zero executionplan.MySQLFenceObservation
	if input.Plan.PriorRuntime == nil {
		if recovery.DisableRestart != nil || recovery.Shutdown != nil {
			return zero, invalidMySQLAbsenceCensus()
		}
		census, err := openMySQLAbsenceCensus(executor.volumeRoot, input, recovery.GrantedAt)
		if err != nil {
			return zero, err
		}
		proof, err := executor.proveBoundMySQLAbsence(
			ctx,
			census,
			func(ctx context.Context) error { return verifyDormant(ctx, census) },
		)
		if err != nil {
			return zero, err
		}
		return executionplan.MySQLFenceObservation{Absence: &proof}, nil
	}
	if recovery.Shutdown == nil {
		return zero, invalidMySQLOriginalFence()
	}
	captured := recovery.Shutdown.Request.Storage
	if captured.Device == input.Dormant.DataDevice && captured.Inode == input.Dormant.DataInode {
		return zero, invalidMySQLOriginalFence()
	}
	prior, err := executionplan.OpenBackingInstancePredecessor(
		input.PriorInput,
		input.Plan,
		input.Attempt.Executor.HostID,
		executor.volumeRoot,
	)
	if err != nil {
		return zero, err
	}
	target, err := executor.resolveMySQLPresentTarget(ctx, prior)
	if err != nil {
		return zero, err
	}
	census, err := openMySQLFenceCensus(
		executor.volumeRoot,
		input,
		target,
		prior.AuthorizedVolumeDirectory,
		recovery.GrantedAt,
	)
	if err != nil {
		return zero, err
	}
	original := MySQLOriginalFence{Prior: prior, GrantRevision: input.GrantRevision, GrantedAt: recovery.GrantedAt}
	runtime := mySQLOriginalFenceRuntime{
		inspect: func(ctx context.Context) (Observation, backingchange.MySQLFenceStorage, error) {
			return executor.InspectMySQLOriginal(ctx, prior)
		},
		readLog: func(ctx context.Context) ([]byte, error) { return executor.readMySQLOriginalLog(ctx, prior.Target) },
	}
	proof, err := observeMySQLStoppedOriginal(ctx, original, recovery, input.Attempt.Deadline, runtime,
		func(ctx context.Context) error {
			return executor.verifyMySQLPresentOwnership(ctx, census, prior, captured,
				func(ctx context.Context) error { return verifyDormant(ctx, census) })
		})
	if err != nil {
		return zero, err
	}
	return executionplan.MySQLFenceObservation{Present: &proof}, nil
}

func (recovery MySQLInterruptedFenceRecovery) validLease(input MySQLDirectFenceInput, now time.Time) bool {
	return recovery.Revision > input.GrantRevision && input.GrantRevision > 0 &&
		(recovery.CertificateSHA256 != ([sha256.Size]byte{})) == (len(input.ReviewedConsumers) != 0) &&
		validMySQLReadbackLease(
			input.Attempt,
			recovery.Replacement,
			recovery.AdmittedAt,
			recovery.ExpiresAt,
			recovery.GrantedAt,
			now,
		)
}

func observeMySQLStoppedOriginal(ctx context.Context, input MySQLOriginalFence, recovery MySQLInterruptedFenceRecovery,
	deadline time.Time, runtime mySQLOriginalFenceRuntime, verify func(context.Context) error,
) (backingchange.MySQLFencePresent, error) {
	var zero backingchange.MySQLFencePresent
	target := input.Prior.Target
	if ctx == nil || verify == nil || target.Engine != MySQL || target.Validate() != nil ||
		input.GrantRevision <= input.Prior.ServingRevision ||
		input.GrantedAt.Before(target.StartedAt) ||
		!input.GrantedAt.Before(deadline) {
		return zero, invalidMySQLOriginalFence()
	}
	shutdown := recovery.Shutdown
	if shutdown == nil || shutdown.Revision <= input.GrantRevision || shutdown.Revision >= recovery.Revision ||
		!shutdown.Request.Valid() {
		return zero, invalidMySQLOriginalFence()
	}
	op := mySQLOriginalOperation{input: input, runtime: runtime, verify: verify, storage: shutdown.Request.Storage}
	prefix := shutdown.Request.EngineLogPrefix
	if shutdown.Request != op.request(backingchange.MySQLFenceRequestShutdown, prefix) {
		return zero, invalidMySQLOriginalFence()
	}
	if disabled := recovery.DisableRestart; target.RestartPolicy.Name == "" || target.RestartPolicy.Name == "no" {
		if disabled != nil {
			return zero, invalidMySQLOriginalFence()
		}
	} else if disabled == nil || disabled.Revision <= input.GrantRevision || disabled.Revision >= shutdown.Revision ||
		disabled.Request != op.request(backingchange.MySQLFenceDisableRestart, backingchange.MySQLFenceLogPrefix{}) {
		return zero, invalidMySQLOriginalFence()
	}
	if err := verify(ctx); err != nil {
		return zero, err
	}
	proof, err := op.finish(ctx, prefix, nil)
	if err != nil {
		return zero, err
	}
	if !proof.FinishedAt.Before(deadline) || ctx.Err() != nil {
		return zero, invalidMySQLOriginalFence()
	}
	return proof, nil
}
