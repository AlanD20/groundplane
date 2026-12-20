//go:build linux

package instancestage

import (
	"context"
	"errors"
	"io"
	"os"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
)

func (manager *Manager) observeUnlaunchedPostgresSeedStage(
	ctx context.Context,
	input PostgresReplicationSeedStageRetirementInput,
	held *Stage,
) (_ backingchange.PostgresReplicationSeedStagePreflight, resultErr error) {
	var zero backingchange.PostgresReplicationSeedStagePreflight
	if err := input.ConfirmClaim(ctx, input.Forward, input.Actor); err != nil {
		return zero, err
	}
	spec := input.Spec
	if err := manager.root.requireNoOtherPostgresSeedStage(ctx, spec); err != nil {
		return zero, err
	}
	stage, err := manager.root.open(ctx, spec, false, false, true)
	if err != nil && !errors.Is(err, errStageAbsent) {
		return zero, errs.Wrap(errs.KindStorageUnavailable, err)
	}
	if stage != nil {
		defer func() {
			if err := stage.Close(); err != nil {
				resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
			}
		}()
	}
	if (stage == nil) != (held == nil) {
		return zero, invalidPostgresSeedStageRetirement()
	}
	state, err := manager.emptyUnlaunchedPostgresSeedStage(ctx, spec, stage, held)
	if err != nil {
		return zero, err
	}
	if err := input.ConfirmClaim(ctx, input.Forward, input.Actor); err != nil {
		return zero, err
	}
	return input.preflight(state, time.Now().UTC()), ctx.Err()
}

func (manager *Manager) emptyUnlaunchedPostgresSeedStage(ctx context.Context, spec Spec, stage, held *Stage,
) (backingchange.PostgresReplicationSeedStageState, error) {
	var state backingchange.PostgresReplicationSeedStageState
	if stage != nil {
		operation, err := inspectPrivateDirectory(stage.operation, manager.root.owner)
		pinned, heldErr := inspectPrivateDirectory(held.operation, manager.root.owner)
		if err != nil || heldErr != nil || operation != pinned || stage.identity != held.identity ||
			(stage.payload == nil) != (held.payload == nil) {
			return state, invalidPostgresSeedStageRetirement()
		}
		state.Operation = backingchange.PostgresStorageIdentity(operation)
		if stage.payload != nil {
			files, err := stage.payload.ReadDir(1)
			if !errors.Is(err, io.EOF) || len(files) != 0 {
				return state, invalidPostgresSeedStageRetirement()
			}
			state.Payload = backingchange.PostgresStorageIdentity(stage.identity)
		}
	}
	volume, present, err := manager.inspect(ctx, spec)
	if err != nil {
		return state, err
	}
	if present {
		if stage == nil || stage.payload == nil {
			return state, invalidPostgresSeedStageRetirement()
		}
		if err := compareVolume(volume, expectedVolume(manager.root.path, spec, stage.identity)); err != nil {
			return state, err
		}
		state.VolumePresent = true
	}
	return state, nil
}

func (root stageRoot) requireNoOtherPostgresSeedStage(ctx context.Context, spec Spec) error {
	legacy := spec
	legacy.PostgresRestore = PostgresRestoreTarget{}
	stage, err := root.open(ctx, legacy, false, false, true)
	if stage != nil {
		return errors.Join(invalidPostgresSeedStageRetirement(), stage.Close())
	}
	if !errors.Is(err, errStageAbsent) {
		return errs.Wrap(errs.KindStorageUnavailable, err)
	}
	return root.requireAbsentPostgresSeedStageTombstone(ctx, spec)
}

func (root stageRoot) requireAbsentPostgresSeedStageTombstone(ctx context.Context, spec Spec) (resultErr error) {
	base, err := root.openBase(ctx, spec, false)
	if errors.Is(err, errStageAbsent) {
		return nil
	}
	if err != nil {
		return errs.Wrap(errs.KindStorageUnavailable, err)
	}
	defer func() { resultErr = errors.Join(resultErr, base.Close()) }()
	var found unix.Stat_t
	if err := unix.Fstatat(int(base.Fd()), postgresSeedStageRetiredName(spec), &found, unix.AT_SYMLINK_NOFOLLOW); !errors.Is(
		err,
		unix.ENOENT,
	) {
		return errors.Join(invalidPostgresSeedStageRetirement(), err)
	}
	return nil
}

func postgresSeedStageRetiredName(spec Spec) string {
	return ".retired-seed-" + spec.AttemptID
}

func (stage *Stage) removeUnlaunchedPostgresSeedStage(ctx context.Context, spec Spec) error {
	if err := confirmBoundSeedDirectory(ctx, stage.root, spec.AttemptID, stage.operation); err != nil {
		return err
	}
	opFD, rootFD := int(stage.operation.Fd()), int(stage.root.Fd())
	if stage.payload != nil {
		if err := confirmBoundSeedDirectory(ctx, stage.operation, payloadDirectory, stage.payload); err != nil {
			return err
		}
		// Directory removal is atomic and refuses any payload content that
		// appeared after inspection. Never recurse into an unlaunched stage.
		if err := unix.Unlinkat(opFD, payloadDirectory, unix.AT_REMOVEDIR); err != nil {
			return err
		}
	}
	if err := stage.operation.Sync(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// A partial retirement remains detectable on replay under its exact
	// attempt name. Only a fresh dispatch may remove the owner receipt.
	retired := postgresSeedStageRetiredName(spec)
	if err := unix.Renameat2(rootFD, spec.AttemptID, rootFD, retired, unix.RENAME_NOREPLACE); err != nil {
		return err
	}
	if err := stage.root.Sync(); err != nil {
		return err
	}
	if err := confirmBoundSeedDirectory(ctx, stage.root, retired, stage.operation); err != nil {
		return err
	}
	if err := unix.Unlinkat(opFD, ownershipFile, 0); err != nil {
		return err
	}
	if err := stage.operation.Sync(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := unix.Unlinkat(rootFD, retired, unix.AT_REMOVEDIR); err != nil {
		return err
	}
	return stage.root.Sync()
}

func confirmBoundSeedDirectory(ctx context.Context, parent *os.File, name string, held *os.File) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	pinned, err := inspectDirectory(held)
	var current unix.Stat_t
	if err != nil || unix.Fstatat(int(parent.Fd()), name, &current, unix.AT_SYMLINK_NOFOLLOW) != nil ||
		current.Mode&unix.S_IFMT != unix.S_IFDIR || current.Dev != pinned.Dev || current.Ino != pinned.Ino {
		return invalidPostgresSeedStageRetirement()
	}
	return nil
}
