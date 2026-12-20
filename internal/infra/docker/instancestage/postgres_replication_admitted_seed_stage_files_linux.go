//go:build linux

package instancestage

import (
	"context"
	"errors"
	"io"
	"os"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"golang.org/x/sys/unix"
)

func admittedSeedStageTombstone(spec Spec) string {
	return ".retired-admitted-seed-" + spec.AttemptID
}

func admittedSeedStageName(base *os.File, spec Spec) (string, error) {
	if base == nil {
		return "", nil
	}
	active, err := admittedSeedEntryPresent(base, spec.AttemptID)
	if err != nil {
		return "", err
	}
	tombstone := admittedSeedStageTombstone(spec)
	parked, err := admittedSeedEntryPresent(base, tombstone)
	if err != nil {
		return "", err
	}
	if active && parked {
		return "", invalidAdmittedPostgresSeedStage()
	}
	if parked {
		return tombstone, nil
	}
	if active {
		return spec.AttemptID, nil
	}
	return "", nil
}

func admittedSeedEntryPresent(parent *os.File, name string) (bool, error) {
	var stat unix.Stat_t
	err := unix.Fstatat(int(parent.Fd()), name, &stat, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return false, nil
	}
	return err == nil, err
}

func (root stageRoot) openAdmittedSeedStage(base *os.File, spec Spec, name string,
	observed backingchange.PostgresReplicationAdmittedSeedStageObservation, parked bool,
) (_ *Stage, resultErr error) {
	operation, err := openDirectory(int(base.Fd()), name)
	if err != nil {
		return nil, err
	}
	stage := &Stage{root: base, operation: operation}
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, closeFiles(stage.payload, stage.operation))
		}
	}()
	actual, err := inspectPrivateDirectory(operation, root.owner)
	if err != nil || actual != identity(observed.OperationStorage) {
		return nil, errors.Join(invalidAdmittedPostgresSeedStage(), err)
	}
	if err := unix.Flock(int(operation.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return nil, errors.Join(invalidAdmittedPostgresSeedStage(), err)
	}
	ownerPresent, err := admittedSeedEntryPresent(operation, ownershipFile)
	if err != nil {
		return nil, err
	}
	if !ownerPresent && parked {
		// A crash can land after removing the owner record, when the exact
		// tombstone is only safe to accept if no entries remain at all.
		entries, err := operation.ReadDir(1)
		if !errors.Is(err, io.EOF) || len(entries) != 0 {
			return nil, errors.Join(invalidAdmittedPostgresSeedStage(), err)
		}
		return stage, nil
	}
	if err := root.openPayload(stage, spec, false, parked); err != nil {
		return nil, err
	}
	if stage.identity != identity(observed.StageStorage) {
		return nil, invalidAdmittedPostgresSeedStage()
	}
	return stage, nil
}

func reclaimAdmittedSeedStageFiles(ctx context.Context, stage *Stage, name string) error {
	if stage.payload != nil {
		if err := confirmBoundSeedDirectory(ctx, stage.operation, payloadDirectory, stage.payload); err != nil {
			return err
		}
		if err := pruneAdmittedSeedPayload(ctx, stage.payload, 128); err != nil {
			return err
		}
		if err := confirmBoundSeedDirectory(ctx, stage.operation, payloadDirectory, stage.payload); err != nil {
			return err
		}
		if err := unix.Unlinkat(int(stage.operation.Fd()), payloadDirectory, unix.AT_REMOVEDIR); err != nil {
			return err
		}
	}
	// Keep the owner record durable until the absence of the payload is
	// durable, so restarting never sees a payload without its ownership.
	if err := stage.operation.Sync(); err != nil {
		return err
	}
	if err := confirmBoundSeedDirectory(ctx, stage.root, name, stage.operation); err != nil {
		return err
	}
	if err := unix.Unlinkat(int(stage.operation.Fd()), ownershipFile, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		return err
	}
	if err := stage.operation.Sync(); err != nil {
		return err
	}
	if err := confirmBoundSeedDirectory(ctx, stage.root, name, stage.operation); err != nil {
		return err
	}
	if err := unix.Unlinkat(int(stage.root.Fd()), name, unix.AT_REMOVEDIR); err != nil {
		return err
	}
	return stage.root.Sync()
}

// pruneAdmittedSeedPayload is confined to the open private tree. Links are
// unlinked in place and directory opens refuse both links and mount crossing.
func pruneAdmittedSeedPayload(ctx context.Context, directory *os.File, depth int) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		entries, err := directory.ReadDir(128)
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := pruneAdmittedSeedEntry(ctx, directory, entry.Name(), depth); err != nil {
				return err
			}
		}
		if errors.Is(err, io.EOF) {
			return directory.Sync()
		}
		if err != nil {
			return err
		}
	}
}

func pruneAdmittedSeedEntry(ctx context.Context, parent *os.File, name string, depth int) error {
	fd := int(parent.Fd())
	if err := unix.Unlinkat(fd, name, 0); err == nil || errors.Is(err, unix.ENOENT) {
		return nil
	} else if !errors.Is(err, unix.EISDIR) {
		return err
	}
	if depth <= 0 {
		return invalidAdmittedPostgresSeedStage()
	}
	child, err := openDirectory(fd, name)
	if err != nil {
		return err
	}
	err = pruneAdmittedSeedPayload(ctx, child, depth-1)
	if err == nil {
		err = confirmBoundSeedDirectory(ctx, parent, name, child)
	}
	if err := errors.Join(err, child.Close()); err != nil {
		return err
	}
	return unix.Unlinkat(fd, name, unix.AT_REMOVEDIR)
}
