package backupruntime

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
)

// ManagedPostgresStorageCustody looks up the exact retirement with zero
// evidence, or obtains it after observing the adopted storage and stopped
// helper. The Controller seals the same candidate and transfer revisions.
type ManagedPostgresStorageCustody func(context.Context, backingchange.PostgresStorageIdentity, time.Time) (int64, backingchange.PostgresStorageIdentity, error)

func retireManagedPostgresPreverificationCandidate(
	ctx context.Context,
	commands runner.Runner,
	input composehelper.ManagedPostgresPreverificationInput,
	authority InterruptedStoppedPostgresAuthority,
	request pginstancebackup.RestoreCandidateRequest,
	launch postgresInstanceCandidateLaunch,
	originalBoundary func(context.Context) error,
	openStage func(context.Context) (instancestage.PostgresRestoreRecovery, error),
	stages *instancestage.Manager,
	postgres *pginstancebackup.RestoreExecutor,
	custody ManagedPostgresStorageCustody,
) (_ int64, resultErr error) {
	if custody == nil {
		return 0, invalidInterruptedPostgresCandidate()
	}
	storage := backingchange.PostgresStorageIdentity{Device: launch.Storage.Device, Inode: launch.Storage.DataInode}
	revision, authorized, err := custody(ctx, backingchange.PostgresStorageIdentity{}, time.Time{})
	if err != nil {
		return 0, err
	}
	if revision == 0 && authorized != (backingchange.PostgresStorageIdentity{}) ||
		revision != 0 && !exactManagedPostgresStorageCustody(
			revision,
			max(
				authority.TransferRevision,
				authority.PlacementRevision,
				authority.DormantRevision,
			),
			storage,
			authorized,
		) {
		return 0, invalidInterruptedPostgresCandidate()
	}
	present, err := composehelper.CheckManagedPostgresPreverificationStorage(ctx, commands, input)
	if err != nil {
		return 0, err
	}
	if !present && revision == 0 {
		if authority.PlacementRevision != 0 {
			return 0, invalidInterruptedPostgresCandidate()
		}
		// The separate stopped-private path must prove the original stage
		// inode and terminal absence itself. No custody was inferred here.
		return 0, nil
	}
	opened, err := openStage(ctx)
	if err != nil {
		return 0, err
	}
	defer func() {
		if opened.Stage != nil {
			resultErr = errors.Join(resultErr, opened.Stage.Close())
		}
	}()
	verifyStage := func(ctx context.Context) error {
		if present && authority.Dormant == nil &&
			(!opened.VolumePresent || !opened.PayloadPresent || opened.Stage == nil) {
			return invalidInterruptedPostgresCandidate()
		}
		return verifyInterruptedManagedPostgresPrivateStage(ctx, request, opened)
	}
	shutdown := authority.Shutdown
	verifyHelpers := func(ctx context.Context) error {
		if err := postgres.RequireRestoreVerifierAbsent(ctx, request); err != nil {
			return err
		}
		if !opened.VolumePresent {
			return postgres.RequireRestoreCandidateAbsent(ctx, request, launch.Engine.ContainerID)
		}
		return postgres.RequireStoppedOrRetiredRestorePrivateCandidate(
			ctx,
			request,
			launch.Engine,
			shutdown.StartedAt,
			shutdown.FinishedAt,
		)
	}
	verify := func(ctx context.Context) error {
		if err := originalBoundary(ctx); err != nil {
			return err
		}
		if err := verifyStage(ctx); err != nil {
			return err
		}
		return verifyHelpers(ctx)
	}
	if err := verify(ctx); err != nil {
		return 0, err
	}
	if revision == 0 {
		if authority.Dormant == nil {
			if err := postgres.RequireStoppedRestorePrivateCandidate(ctx, request, launch.Engine, shutdown.StartedAt, shutdown.FinishedAt); err != nil {
				return 0, err
			}
		}
		stillPresent, err := composehelper.CheckManagedPostgresPreverificationStorage(ctx, commands, input)
		if err != nil {
			return 0, err
		}
		if !stillPresent || ctx.Err() != nil {
			return 0, invalidInterruptedPostgresCandidate()
		}
		revision, authorized, err = custody(ctx, storage, time.Now().UTC())
		if err != nil {
			return 0, err
		}
		if !exactManagedPostgresStorageCustody(revision, authority.CleanupGrantRevision, storage, authorized) {
			return 0, invalidInterruptedPostgresCandidate()
		}
	}
	if err := composehelper.RetireManagedPostgresPreverificationStorage(ctx, commands, input, verify); err != nil {
		return 0, err
	}
	present = false
	requireAbsent := func(ctx context.Context) error {
		if err := originalBoundary(ctx); err != nil {
			return err
		}
		present, err := composehelper.CheckManagedPostgresPreverificationStorage(ctx, commands, input)
		if err != nil {
			return err
		}
		if present {
			return invalidInterruptedPostgresCandidate()
		}
		return ctx.Err()
	}
	if err := requireAbsent(ctx); err != nil {
		return 0, err
	}
	if opened.VolumePresent {
		if err := postgres.RetireAdoptedRestorePrivateCandidate(ctx, request, launch.Engine, shutdown.StartedAt, shutdown.FinishedAt); err != nil {
			return 0, err
		}
	}
	verifyPrivateAbsent := func(ctx context.Context) error {
		if err := postgres.RequireRestoreVerifierAbsent(ctx, request); err != nil {
			return err
		}
		return postgres.RequireRestoreCandidateAbsent(ctx, request, launch.Engine.ContainerID)
	}
	if err := verifyPrivateAbsent(ctx); err != nil {
		return 0, err
	}
	if opened.Stage != nil {
		if err := errors.Join(requireAbsent(ctx), verifyStage(ctx)); err != nil {
			return 0, err
		}
		if err := stages.RemovePostgresRestoreRecovery(ctx, opened); err != nil {
			return 0, err
		}
		closeErr := opened.Stage.Close()
		opened.Stage = nil
		if closeErr != nil {
			return 0, closeErr
		}
	}
	remaining, err := openStage(ctx)
	if err != nil {
		return 0, err
	}
	if remaining.Stage != nil {
		return 0, errors.Join(invalidInterruptedPostgresCandidate(), remaining.Stage.Close())
	}
	if remaining.VolumePresent {
		return 0, invalidInterruptedPostgresCandidate()
	}
	if err := errors.Join(requireAbsent(ctx), verifyPrivateAbsent(ctx)); err != nil {
		return 0, err
	}
	return revision, nil
}

func exactManagedPostgresStorageCustody(
	revision, afterRevision int64,
	storage, authorized backingchange.PostgresStorageIdentity,
) bool {
	return revision > afterRevision && storage.Valid() && authorized == storage
}
