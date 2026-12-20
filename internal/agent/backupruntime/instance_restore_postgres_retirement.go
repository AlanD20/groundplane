package backupruntime

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type postgresCandidateRetirement struct {
	retireVerifier   func(context.Context, pginstancebackup.RestoreCandidateRequest) error
	retireUnrecorded func(context.Context, pginstancebackup.RestoreCandidateRequest) error
	retireRecorded   func(context.Context, pginstancebackup.RestoreCandidateRequest, postgresInstanceCandidateLaunch) error
	requireAbsent    func(context.Context, pginstancebackup.RestoreCandidateRequest, string) error
	removeStage      func(context.Context, instancestage.Spec) error
	stageAbsent      func(context.Context, instancestage.Spec) (bool, error)
}

func retireInterruptedPostgresCandidate(ctx context.Context, request pginstancebackup.RestoreCandidateRequest,
	launch *postgresInstanceCandidateLaunch, verifySource func() error, cleanup postgresCandidateRetirement,
) error {
	if err := verifySource(); err != nil {
		return err
	}
	if err := cleanup.retireVerifier(ctx, request); err != nil {
		return err
	}
	var retainedID string
	if launch == nil {
		if err := cleanup.retireUnrecorded(ctx, request); err != nil {
			return err
		}
	} else {
		retainedID = launch.Engine.ContainerID
		if err := cleanup.retireRecorded(ctx, request, *launch); err != nil {
			return err
		}
	}
	if err := cleanup.requireAbsent(ctx, request, retainedID); err != nil {
		return err
	}
	if err := cleanup.removeStage(ctx, request.Stage); err != nil {
		return err
	}
	absent, err := cleanup.stageAbsent(ctx, request.Stage)
	if err != nil {
		return err
	}
	if !absent {
		return invalidInterruptedPostgresCandidate()
	}
	if err := cleanup.requireAbsent(ctx, request, retainedID); err != nil {
		return err
	}
	if err := verifySource(); err != nil {
		return err
	}
	return ctx.Err()
}

func retireRecordedInterruptedPostgresCandidate(ctx context.Context, request pginstancebackup.RestoreCandidateRequest,
	launch postgresInstanceCandidateLaunch, stages *instancestage.Manager, postgres *pginstancebackup.RestoreExecutor,
) (resultErr error) {
	present, err := stages.VolumePresent(ctx, request.Stage)
	if err != nil {
		return err
	}
	if present {
		stage, err := stages.Open(ctx, request.Stage)
		if err != nil {
			return err
		}
		defer func() {
			if err := stage.Close(); err != nil {
				resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
			}
		}()
		storage, err := observePostgresInstanceCandidateInodes(ctx, stage)
		if err != nil {
			return err
		}
		if storage != launch.Storage {
			return invalidInterruptedPostgresCandidate()
		}
	}
	// If prior cleanup removed the volume, the Docker helper must already be
	// absent. The native retirement read rejects an extant holder whose
	// expected local volume can no longer be proved.
	return postgres.RetireRestoreCandidate(ctx, request, launch.Engine)
}
