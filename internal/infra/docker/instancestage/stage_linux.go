//go:build linux

package instancestage

import (
	"context"
	"errors"
	"os"

	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/client"
	"golang.org/x/sys/unix"
)

// Prepare opens the exact attempt stage and allocates its local bind volume if
// missing. requiredFreeBytes must be a measured or conservative planned bound.
// A free-space admission is not a quota, and callers still bound archive I/O.
func (manager *Manager) Prepare(ctx context.Context, spec Spec, requiredFreeBytes uint64) (*Stage, error) {
	if err := checkContext(ctx, spec); err != nil {
		return nil, err
	}
	if requiredFreeBytes == 0 {
		return nil, errs.New(
			errs.KindValidationFailed,
			"database instance staging requires a positive capacity estimate",
		)
	}
	_, present, err := manager.inspect(ctx, spec)
	if err != nil {
		return nil, err
	}
	stage, err := manager.root.open(ctx, spec, !present, true, false)
	if err != nil {
		return nil, errs.Wrap(errs.KindStorageUnavailable, err)
	}
	if err := manager.prepareVolume(ctx, spec, stage, requiredFreeBytes); err != nil {
		return nil, errs.WrapJoined(errs.KindStorageUnavailable, err, stage.Close())
	}
	return stage, nil
}

func (manager *Manager) prepareVolume(ctx context.Context, spec Spec, stage *Stage, requiredFreeBytes uint64) error {
	actual, present, err := manager.inspect(ctx, spec)
	if err != nil {
		return err
	}
	expected := expectedVolume(manager.root.path, spec, stage.identity)
	if present {
		if err := compareVolume(actual, expected); err != nil {
			return err
		}
	}
	if err := requireFreeBytes(stage.payload, requiredFreeBytes); err != nil {
		return err
	}
	if !present {
		_, err := manager.volumes.VolumeCreate(ctx, client.VolumeCreateOptions{
			Name: expected.Name, Driver: expected.Driver, DriverOpts: expected.Options, Labels: expected.Labels,
		})
		if err != nil {
			return errs.Wrap(errs.KindStorageUnavailable, err)
		}
	}
	return manager.requireVolume(ctx, spec, stage.identity)
}

// Open reattaches to a retained stage without allocating a new volume or
// requiring the original capacity estimate for bytes already written.
func (manager *Manager) Open(ctx context.Context, spec Spec) (*Stage, error) {
	if err := checkContext(ctx, spec); err != nil {
		return nil, err
	}
	stage, err := manager.root.open(ctx, spec, false, true, false)
	if err != nil {
		return nil, errs.Wrap(errs.KindStorageUnavailable, err)
	}
	if err := manager.requireVolume(ctx, spec, stage.identity); err != nil {
		return nil, errs.WrapJoined(errs.KindStorageUnavailable, err, stage.Close())
	}
	return stage, nil
}

func (manager *Manager) requireVolume(ctx context.Context, spec Spec, owned identity) error {
	actual, found, err := manager.inspect(ctx, spec)
	if err != nil {
		return err
	}
	if !found {
		return errs.New(errs.KindStateConflict, "owned database instance stage volume is missing")
	}
	return manager.root.validateVolume(ctx, spec, actual, owned)
}

// Absent confirms that Docker and the protected Agent state directory contain
// no stage for this attempt. A present owned stage can be resumed or retired.
func (manager *Manager) Absent(ctx context.Context, spec Spec) (bool, error) {
	status, err := manager.inspectOwnedStage(ctx, spec)
	return err == nil && status == stageAbsent, err
}

// VolumePresent confirms whether the attempt still has its exact Docker stage.
// An owned directory can remain after a successful volume removal.
func (manager *Manager) VolumePresent(ctx context.Context, spec Spec) (bool, error) {
	status, err := manager.inspectOwnedStage(ctx, spec)
	return err == nil && status == stageVolumePresent, err
}

type stageStatus uint8

const (
	stageAbsent stageStatus = iota
	stageDirectoryOnly
	stageVolumePresent
)

func (manager *Manager) inspectOwnedStage(ctx context.Context, spec Spec) (_ stageStatus, resultErr error) {
	if err := checkContext(ctx, spec); err != nil {
		return stageAbsent, err
	}
	stage, err := manager.root.open(ctx, spec, false, true, true)
	if err != nil && !errors.Is(err, errStageAbsent) {
		return stageAbsent, errs.Wrap(errs.KindStorageUnavailable, err)
	}
	if stage != nil {
		defer func() {
			if err := stage.Close(); err != nil {
				resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
			}
		}()
	}
	actual, present, err := manager.inspect(ctx, spec)
	if err != nil {
		return stageAbsent, err
	}
	if !present {
		if stage == nil {
			return stageAbsent, nil
		}
		return stageDirectoryOnly, nil
	}
	if stage == nil || stage.payload == nil {
		return stageAbsent, errs.New(
			errs.KindStateConflict,
			"database instance stage volume has no verified owner directory",
		)
	}
	return stageVolumePresent, manager.root.validateVolume(ctx, spec, actual, stage.identity)
}

// ValidateVolume is the engine executors' pre-start check. It reopens the fixed
// owner and payload without obtaining an exclusive lease from its live caller.
func ValidateVolume(ctx context.Context, spec Spec, actual Volume) error {
	if err := checkContext(ctx, spec); err != nil {
		return err
	}
	root, err := agentStageRoot()
	if err != nil {
		return err
	}
	return root.validateVolume(ctx, spec, actual, identity{})
}

func (root stageRoot) validateVolume(ctx context.Context, spec Spec, actual Volume, sealed identity) error {
	stage, err := root.open(ctx, spec, false, false, false)
	if err != nil {
		return errs.Wrap(errs.KindStorageUnavailable, err)
	}
	if sealed != (identity{}) && stage.identity != sealed {
		return errs.WrapJoined(errs.KindStateConflict,
			errs.New(errs.KindStateConflict, "database instance stage path changed after opening"), stage.Close())
	}
	volumeErr := compareVolume(actual, expectedVolume(root.path, spec, stage.identity))
	if err := stage.Close(); err != nil {
		return errs.WrapJoined(errs.KindStorageUnavailable, volumeErr, err)
	}
	return volumeErr
}

// Remove retires the exact owned stage after the caller has retired its helper.
// Docker refuses the non-force removal when any container still uses the volume.
// An unexpected inspection or removal result retains the local directory.
func (manager *Manager) Remove(ctx context.Context, spec Spec) (resultErr error) {
	if err := checkContext(ctx, spec); err != nil {
		return err
	}
	stage, err := manager.root.open(ctx, spec, false, true, true)
	if errors.Is(err, errStageAbsent) {
		_, present, inspectErr := manager.inspect(ctx, spec)
		if inspectErr != nil {
			return inspectErr
		}
		if present {
			return errs.New(errs.KindStateConflict, "database instance stage volume has no verified owner directory")
		}
		return nil
	}
	if err != nil {
		return errs.Wrap(errs.KindStorageUnavailable, err)
	}
	defer func() {
		if err := stage.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	actual, found, err := manager.inspect(ctx, spec)
	if err != nil {
		return err
	}
	if found {
		if err := manager.root.validateVolume(ctx, spec, actual, stage.identity); err != nil {
			return err
		}
		if _, err := manager.volumes.VolumeRemove(ctx, actual.Name, client.VolumeRemoveOptions{}); err != nil {
			return errs.Wrap(errs.KindResourceInUse, err)
		}
		if _, exists, err := manager.inspect(ctx, spec); err != nil || exists {
			return errs.WrapJoined(errs.KindStateConflict,
				errs.New(errs.KindStateConflict, "database instance stage volume removal is unconfirmed"), err)
		}
	}
	if err := stage.removeFiles(ctx, spec); err != nil {
		return errs.Wrap(errs.KindStorageUnavailable, err)
	}
	return nil
}

func requireFreeBytes(payload *os.File, required uint64) error {
	var filesystem unix.Statfs_t
	if err := unix.Fstatfs(int(payload.Fd()), &filesystem); err != nil {
		return errs.Wrap(errs.KindStorageUnavailable, err)
	}
	if filesystem.Bsize <= 0 {
		return errs.New(errs.KindStorageUnavailable, "database instance staging filesystem block size is invalid")
	}
	blockSize := uint64(filesystem.Bsize)
	needed := (required-1)/blockSize + 1
	if needed > filesystem.Bavail {
		return errs.New(
			errs.KindStorageUnavailable,
			"database instance staging filesystem lacks the estimated free capacity",
		)
	}
	return nil
}
