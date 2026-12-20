package backupruntime

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// retirePostgresVerifiedRestoreStage runs after the exact dormant candidate
// has been persisted and before the VerifyCandidate receipt opens fencing.
// A replay only retires the already-stopped private helper and owned stage.
func retirePostgresVerifiedRestoreStage(ctx context.Context, grant postgresInstanceCandidateGrant,
	artifact *agentpb.BackupInstanceRestoreArtifact, dormant executionplan.DormantBackingCandidate,
	dependencies PostgresInstanceCandidateDependencies, requireDormant func(context.Context) error,
) (resultErr error) {
	if dependencies.Stages == nil || dependencies.Postgres == nil || requireDormant == nil {
		return invalidPostgresInstanceCandidate()
	}
	binding, request, err := openPostgresInstanceCandidateRuntime(
		grant,
		artifact.GetPointId(),
		artifact.GetArchive().GetCatalogInventorySha256(),
	)
	if err != nil {
		return err
	}
	launch, shutdown, err := readPostgresRestoreStageShutdown(
		ctx,
		request,
		binding,
		grant.Attempt.Deadline,
		dormant,
		dependencies,
	)
	if err != nil {
		return err
	}
	if err := requireDormant(ctx); err != nil {
		return err
	}
	stageAuthority := request.Stage
	stage, err := dependencies.Stages.OpenPostgresRestoreRecovery(
		ctx,
		stageAuthority,
		launch.Storage.Device,
		launch.Storage.PayloadInode,
	)
	if err != nil {
		return err
	}
	if stage.Stage != nil {
		defer func() { resultErr = errors.Join(resultErr, stage.Stage.Close()) }()
	}
	request.Stage = stage.Spec
	request.Timeout = postgresInstanceCandidateTimeout(ctx)
	if err := retireObservedPostgresPrivateStage(ctx, request, launch.Engine, shutdown, stage, dependencies.Stages,
		dependencies.Postgres, requireDormant); err != nil {
		return err
	}
	remaining, err := dependencies.Stages.OpenPostgresRestoreRecovery(
		ctx,
		stageAuthority,
		launch.Storage.Device,
		launch.Storage.PayloadInode,
	)
	if err != nil {
		return err
	}
	if remaining.Stage != nil {
		return errors.Join(invalidPostgresInstanceCandidate(), remaining.Stage.Close())
	}
	if err := validateObservedPostgresRetirementStage(ctx, request, launch.Engine, shutdown, remaining, dependencies.Postgres); err != nil {
		return err
	}
	return requireDormant(ctx)
}

func readPostgresRestoreStageShutdown(ctx context.Context, request pginstancebackup.RestoreCandidateRequest,
	binding postgresInstanceCandidateBinding, deadline time.Time, dormant executionplan.DormantBackingCandidate,
	dependencies PostgresInstanceCandidateDependencies,
) (postgresInstanceCandidateLaunch, executionplan.PostgresShutdownObservation, error) {
	var noLaunch postgresInstanceCandidateLaunch
	var noShutdown executionplan.PostgresShutdownObservation
	if dependencies.Lookup == nil || dependencies.LookupRecovery == nil || dependencies.LookupShutdown == nil {
		return noLaunch, noShutdown, invalidPostgresInstanceCandidate()
	}
	wire, err := dependencies.Lookup(ctx)
	if err != nil {
		return noLaunch, noShutdown, err
	}
	launch, err := openPostgresInstanceCandidateLaunch(wire, binding, request)
	if err != nil {
		return noLaunch, noShutdown, err
	}
	if launch.Storage.Device != dormant.DataDevice || launch.Storage.DataInode != dormant.DataInode ||
		launch.Engine.ContainerID == dormant.ContainerID {
		return noLaunch, noShutdown, invalidPostgresInstanceCandidate()
	}
	recoveryWire, err := dependencies.LookupRecovery(ctx)
	if err != nil {
		return noLaunch, noShutdown, err
	}
	if _, err := restoreRecordedPostgresRecovery(request, launch, recoveryWire); err != nil {
		return noLaunch, noShutdown, err
	}
	recovered, err := executionplan.DecodePostgresRecoveryObservation(recoveryWire)
	if err != nil {
		return noLaunch, noShutdown, err
	}
	shutdownWire, err := dependencies.LookupShutdown(ctx)
	if err != nil {
		return noLaunch, noShutdown, err
	}
	shutdown, err := executionplan.DecodePostgresShutdownObservation(shutdownWire)
	if err != nil {
		return noLaunch, noShutdown, err
	}
	if err := executionplan.ValidatePostgresShutdownObservation(shutdown, recovered, deadline, time.Now()); err != nil {
		return noLaunch, noShutdown, err
	}
	return launch, shutdown, nil
}
