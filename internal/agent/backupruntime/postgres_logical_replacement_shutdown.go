package backupruntime

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
)

// VerifyAndStopPostgresLogicalCandidate applies only the retained access to the
// private import. The acknowledged access proof protects the clean stop and is
// reopened before the engine may change state.
func VerifyAndStopPostgresLogicalCandidate(ctx context.Context,
	request pginstancebackup.LogicalRestoreCandidateRequest, imported pginstancebackup.LogicalRestoreCandidateResult,
	dependencies PostgresInstanceCandidateDependencies,
) error {
	if ctx == nil || dependencies.Postgres == nil || dependencies.LookupAccess == nil ||
		dependencies.ReconcileLogicalAccess == nil || dependencies.RecordAccess == nil ||
		dependencies.LookupShutdown == nil || dependencies.RecordShutdown == nil {
		return invalidPostgresInstanceCandidate()
	}
	ctx, cancel := context.WithDeadline(ctx, request.Attempt.Deadline)
	defer cancel()
	recovered, err := logicalPostgresRecoveryObservation(imported)
	if err != nil {
		return err
	}
	approved, err := dependencies.LookupAccess(ctx, recovered)
	if err != nil {
		return err
	}
	if approved == nil {
		proof, err := dependencies.ReconcileLogicalAccess(ctx, request, imported, recovered)
		if err != nil {
			return err
		}
		if err := dependencies.RecordAccess(ctx, recovered, proof); err != nil {
			return err
		}
		approved = &proof
	}
	stored, err := dependencies.LookupShutdown(ctx)
	if err != nil {
		return err
	}
	if stored != nil {
		shutdown, err := executionplan.DecodePostgresShutdownObservation(stored)
		if err != nil {
			return err
		}
		return executionplan.ValidatePostgresShutdownObservation(
			shutdown,
			recovered,
			request.Attempt.Deadline,
			time.Now().UTC(),
		)
	}
	stopped, err := dependencies.Postgres.ShutdownLogicalRestoreCandidate(ctx, request, imported,
		func(ctx context.Context, current pginstancebackup.LogicalRestoreCandidateResult) error {
			if current != imported {
				return invalidPostgresInstanceCandidate()
			}
			proof, err := dependencies.LookupAccess(ctx, recovered)
			if err != nil {
				return err
			}
			if proof == nil || *proof != *approved {
				return invalidPostgresInstanceCandidate()
			}
			return nil
		})
	if err != nil {
		return err
	}
	shutdown := executionplan.PostgresShutdownObservation{
		ContainerID: recovered.ContainerID, StartedAt: recovered.StartedAt,
		FinishedAt: stopped.FinishedAt, ControlSHA256: stopped.ControlSHA256,
	}
	if err := executionplan.ValidatePostgresShutdownObservation(shutdown, recovered, request.Attempt.Deadline, time.Now().UTC()); err != nil {
		return err
	}
	return dependencies.RecordShutdown(ctx, executionplan.EncodePostgresShutdownObservation(shutdown))
}
