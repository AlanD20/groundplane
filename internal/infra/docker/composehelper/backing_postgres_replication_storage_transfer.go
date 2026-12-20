package composehelper

import (
	"context"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// TransferPostgresPrivateStandbyStorage hands off the stopped data directory.
// The private container and the isolated original remain in their exact places.
func TransferPostgresPrivateStandbyStorage(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationPrivatePromotion,
	storage PostgresReplicationStandbyStorage,
	grant backingchange.PostgresReplicationStorageTransferGrant,
) (report backingchange.PostgresReplicationStorageTransferObservation, resultErr error) {
	var zero backingchange.PostgresReplicationStorageTransferObservation
	pair, err := input.open()
	if ctx == nil || commands == nil || storage.SeedExecutor == nil || input.Fence.ConfirmClaim == nil || err != nil ||
		grant.Validate() != nil || grant.ShutdownGrant.Promotion.Intent != input.Intent {
		return zero, invalidReplicationProbe()
	}
	standby := input.Fence.Probe.Standby
	target, err := postgresReplicationServingVolume(standby.Scope.VolumeRoot, pair)
	if err != nil {
		return zero, err
	}
	ctx, cancel := input.bounded(ctx)
	defer cancel()
	stopped, err := inspectPrivatePostgresStandby(ctx, commands, standby)
	if err != nil || !stopped.cleanlyExited() || !stopped.StartedAt.Equal(grant.Shutdown.StartedAt) ||
		!stopped.FinishedAt.Equal(grant.Shutdown.FinishedAt) {
		return zero, invalidReplicationProbe()
	}
	executor, err := backingfence.New(target.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			report, resultErr = zero, errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	return storage.SeedExecutor.TransferPromotedReplicationSeed(
		ctx,
		storage.SeedRequest,
		storage.SeedStage,
		standby.Seed,
		target,
		grant,
		func(ctx context.Context, state pginstancebackup.RestoreCandidateTransferState) error {
			if state == pginstancebackup.RestoreCandidateTransferPrivate {
				if err := storage.SeedExecutor.ConfirmPromotedReplicationSeed(ctx, storage.SeedRequest, storage.SeedStage, standby.Seed); err != nil {
					return err
				}
				checkpoint, control, err := readPrivatePostgresShutdownControl(ctx, commands, standby)
				if err != nil || checkpoint != grant.Shutdown.Checkpoint || control != grant.Shutdown.ControlSHA256 {
					return invalidReplicationProbe()
				}
			}
			return confirmStoppedPrivatePostgres(ctx, commands, input.Fence, pair, executor, storage, stopped)
		},
	)
}

func postgresReplicationServingVolume(
	root string,
	pair postgresReplicationPair,
) (pginstancebackup.RestoreCandidateVolumeTarget, error) {
	volumeDir, err := environmentpath.Derive(
		root,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: pair.Plan.BackingProject, EnvironmentID: pair.Plan.Environment},
	)
	if err != nil {
		return pginstancebackup.RestoreCandidateVolumeTarget{}, err
	}
	source := pair.Source.Target
	return pginstancebackup.RestoreCandidateVolumeTarget{VolumeRoot: root, BackingServiceID: pair.Plan.BackingProject,
		EnvironmentID: pair.Plan.Environment, AuthorizedVolumeDir: volumeDir,
		CandidateVolumeID: pair.Plan.CandidateVolume, CandidateComposeKey: "db-" + strings.ToLower(pair.Plan.CandidateVolume),
		PriorVolumeID: source.DataVolumeID, PriorComposeKey: source.DataVolumeKey}, nil
}
