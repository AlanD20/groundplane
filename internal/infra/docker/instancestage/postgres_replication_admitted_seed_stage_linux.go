//go:build linux

package instancestage

import (
	"context"
	"errors"
	"os"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/client"
	"golang.org/x/sys/unix"
)

// RetireAdmittedPostgresReplicationSeedStage resumes only the exact stage
// named by the grant. The deterministic retired name makes the volume detach,
// pending payload removal, and completed absence independently observable.
func (manager *Manager) RetireAdmittedPostgresReplicationSeedStage(
	ctx context.Context,
	input PostgresReplicationAdmittedSeedStageRetirementInput,
	grant backingchange.PostgresReplicationAdmittedSeedStageGrant,
) (_ backingchange.PostgresReplicationAdmittedSeedStageRetired, resultErr error) {
	var zero backingchange.PostgresReplicationAdmittedSeedStageRetired
	now := time.Now().UTC()
	if manager == nil || !input.validAdmittedStageGrant(ctx, grant, now) {
		return zero, invalidAdmittedPostgresSeedStage()
	}
	ctx, cancel := context.WithTimeout(ctx, backingchange.PostgresReplicationAdmittedSeedStageRetirementWindow)
	defer cancel()
	if err := input.ConfirmClaim(ctx, input.Forward, input.Actor); err != nil {
		return zero, err
	}
	if err := manager.root.requireNoOtherPostgresSeedStage(ctx, input.Spec); err != nil {
		return zero, err
	}
	base, err := manager.root.openBase(ctx, input.Spec, false)
	if err != nil && !errors.Is(err, errStageAbsent) {
		return zero, err
	}
	if base != nil {
		defer func() { resultErr = errors.Join(resultErr, base.Close()) }()
	}
	if err := manager.retireAdmittedSeedStage(ctx, input, grant, base); err != nil {
		return zero, err
	}
	if err := manager.confirmAdmittedSeedStageAbsent(ctx, input.Spec); err != nil {
		return zero, err
	}
	if err := input.ConfirmClaim(ctx, input.Forward, input.Actor); err != nil {
		return zero, err
	}
	retired := backingchange.PostgresReplicationAdmittedSeedStageRetired{
		GrantRevision: grant.Revision, Actor: input.Actor, ObservedAt: time.Now().UTC(),
	}
	if err := retired.Validate(grant, input.Actor); err != nil {
		return zero, err
	}
	return retired, ctx.Err()
}

func (input PostgresReplicationAdmittedSeedStageRetirementInput) validAdmittedStageGrant(ctx context.Context,
	grant backingchange.PostgresReplicationAdmittedSeedStageGrant, now time.Time,
) bool {
	spec, forward := input.Spec, input.Forward
	return checkContext(ctx, spec) == nil && input.ConfirmClaim != nil && spec.Engine == Postgres &&
		spec.PostgresRestore != (PostgresRestoreTarget{}) && spec.TaskID == forward.TaskID && spec.AttemptID == forward.ID &&
		spec.VolumeName() == input.Launch.StageVolume && forward.FinishedAt == nil && !grant.AdmittedAt.After(now) &&
		grant.Validate(
			forward,
			input.Launch,
			input.LaunchRevision,
			input.HelperRemovedRevision,
			input.SlotAbsenceRevision,
			input.Actor,
		) == nil
}

func (manager *Manager) retireAdmittedSeedStage(
	ctx context.Context,
	input PostgresReplicationAdmittedSeedStageRetirementInput,
	grant backingchange.PostgresReplicationAdmittedSeedStageGrant,
	base *os.File,
) (resultErr error) {
	spec := input.Spec
	name, err := admittedSeedStageName(base, spec)
	if err != nil {
		return err
	}
	volume, present, err := manager.inspectAdmittedSeedStageVolume(ctx, spec)
	if err != nil {
		return err
	}
	if name == "" {
		if present {
			return invalidAdmittedPostgresSeedStage()
		}
		return nil
	}
	parked := name != spec.AttemptID
	now := time.Now()
	if present && (parked || !grant.Observation.VolumePresent) ||
		!grant.Replay && (parked || present != grant.Observation.VolumePresent || !now.Before(grant.ExpiresAt)) ||
		grant.Replay && now.Before(grant.ExpiresAt) {
		return invalidAdmittedPostgresSeedStage()
	}
	if !grant.Replay {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, grant.ExpiresAt)
		defer cancel()
	}
	stage, err := manager.root.openAdmittedSeedStage(base, spec, name, grant.Observation, parked)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, closeFiles(stage.payload, stage.operation)) }()
	if err := manager.confirmAdmittedSeedStageLease(ctx, input, base, name, stage.operation); err != nil {
		return err
	}
	if present {
		if err := manager.removeAdmittedSeedStageVolume(ctx, spec, stage, volume); err != nil {
			return err
		}
	}
	if !parked {
		if err := manager.confirmAdmittedSeedStageLease(ctx, input, base, name, stage.operation); err != nil {
			return err
		}
		parkedName := admittedSeedStageTombstone(spec)
		fd := int(base.Fd())
		if err := unix.Renameat2(fd, name, fd, parkedName, unix.RENAME_NOREPLACE); err != nil {
			return errs.Wrap(errs.KindStorageUnavailable, err)
		}
		name = parkedName
	}
	// Make the rename durable before pruning, including when a previous
	// worker was interrupted between rename and fsync.
	if err := base.Sync(); err != nil {
		return err
	}
	if err := manager.confirmAdmittedSeedStageLease(ctx, input, base, name, stage.operation); err != nil {
		return err
	}
	if _, exists, err := manager.inspectAdmittedSeedStageVolume(ctx, spec); err != nil || exists {
		return errors.Join(invalidAdmittedPostgresSeedStage(), err)
	}
	return reclaimAdmittedSeedStageFiles(ctx, stage, name)
}

func (manager *Manager) removeAdmittedSeedStageVolume(
	ctx context.Context,
	spec Spec,
	stage *Stage,
	volume Volume,
) error {
	if err := confirmBoundSeedDirectory(ctx, stage.operation, payloadDirectory, stage.payload); err != nil {
		return err
	}
	expected := expectedVolume(manager.root.path, spec, stage.identity)
	if err := compareVolume(volume, expected); err != nil {
		return err
	}
	current, present, err := manager.inspectAdmittedSeedStageVolume(ctx, spec)
	if err != nil || !present {
		return errors.Join(invalidAdmittedPostgresSeedStage(), err)
	}
	if err := compareVolume(current, expected); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	remove, cancel := context.WithTimeout(ctx, 10*time.Second)
	_, removeErr := manager.volumes.VolumeRemove(remove, expected.Name, client.VolumeRemoveOptions{})
	cancel()
	if _, exists, err := manager.inspectAdmittedSeedStageVolume(ctx, spec); err != nil || exists {
		return errs.WrapJoined(errs.KindResourceInUse, invalidAdmittedPostgresSeedStage(), removeErr, err)
	}
	return nil
}

func (manager *Manager) inspectAdmittedSeedStageVolume(ctx context.Context, spec Spec) (Volume, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return manager.inspect(ctx, spec)
}

func (manager *Manager) confirmAdmittedSeedStageLease(
	ctx context.Context,
	input PostgresReplicationAdmittedSeedStageRetirementInput,
	base *os.File,
	name string,
	operation *os.File,
) (resultErr error) {
	if err := input.ConfirmClaim(ctx, input.Forward, input.Actor); err != nil {
		return err
	}
	current, err := manager.root.openBase(ctx, input.Spec, false)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, current.Close()) }()
	bound, err := inspectPrivateDirectory(current, manager.root.owner)
	pinned, pinnedErr := inspectPrivateDirectory(base, manager.root.owner)
	if err != nil || pinnedErr != nil || bound != pinned {
		return errors.Join(invalidAdmittedPostgresSeedStage(), err, pinnedErr)
	}
	if currentName, err := admittedSeedStageName(current, input.Spec); err != nil || currentName != name {
		return errors.Join(invalidAdmittedPostgresSeedStage(), err)
	}
	return confirmBoundSeedDirectory(ctx, current, name, operation)
}

func (manager *Manager) confirmAdmittedSeedStageAbsent(ctx context.Context, spec Spec) (resultErr error) {
	if err := manager.root.requireNoOtherPostgresSeedStage(ctx, spec); err != nil {
		return err
	}
	base, err := manager.root.openBase(ctx, spec, false)
	if err != nil && !errors.Is(err, errStageAbsent) {
		return err
	}
	if base != nil {
		defer func() { resultErr = errors.Join(resultErr, base.Close()) }()
	}
	if name, err := admittedSeedStageName(base, spec); err != nil || name != "" {
		return errors.Join(invalidAdmittedPostgresSeedStage(), err)
	}
	if _, exists, err := manager.inspectAdmittedSeedStageVolume(ctx, spec); err != nil || exists {
		return errors.Join(invalidAdmittedPostgresSeedStage(), err)
	}
	return nil
}

func invalidAdmittedPostgresSeedStage() error {
	return errs.New(errs.KindStateConflict, "PostgreSQL seed cleanup cannot prove the exact admitted Environment stage")
}
