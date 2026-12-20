//go:build linux

package composehelper

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"golang.org/x/sys/unix"
)

func retirePostgresStandbyAccessStage(ctx context.Context, stage PostgresReplicationAccessStaging,
	grant backingchange.PostgresReplicationStandbyAccessRetirementGrant, effects postgresStandbyAccessRetirementEffects,
) error {
	parent, err := openPostgresStandbyAccessRetirementParent(stage)
	if err != nil {
		return err
	}
	defer parent.Close()
	plan := postgresStandbyAccessRetirementPlan{active: filepath.Base(stage.Directory), storage: stage.Storage,
		grant: grant, uid: 70, gid: 70}
	return plan.retire(ctx, parent, effects)
}

func openPostgresStandbyAccessRetirementParent(stage PostgresReplicationAccessStaging) (*os.File, error) {
	fd, err := unix.Openat2(unix.AT_FDCWD, filepath.Dir(stage.Directory), &unix.OpenHow{
		Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return nil, invalidReplicationProbe()
	}
	return os.NewFile(uintptr(fd), filepath.Dir(stage.Directory)), nil
}

type postgresStandbyAccessRetirementPlan struct {
	active   string
	storage  backingchange.PostgresStorageIdentity
	grant    backingchange.PostgresReplicationStandbyAccessRetirementGrant
	uid, gid uint32
}

func (plan postgresStandbyAccessRetirementPlan) retire(ctx context.Context, parent *os.File,
	effects postgresStandbyAccessRetirementEffects,
) error {
	retired := plan.active + "-retired"
	name, err := selectPostgresReplicationWALJournal(parent, plan.active, retired)
	if err != nil {
		return err
	}
	if name == "" {
		// The initial Create authority always pins an allocated stage.
		// Only readback of an existing retirement can accept total absence.
		if !plan.grant.Replay {
			return invalidReplicationProbe()
		}
		return plan.confirmAbsent(ctx, parent, effects)
	}
	if name == retired && !plan.grant.Replay {
		return invalidReplicationProbe()
	}
	stage, err := openPostgresReplicationSourceJournal(parent, name)
	if err != nil {
		return err
	}
	defer stage.Close()
	if unix.Flock(int(stage.Fd()), unix.LOCK_EX|unix.LOCK_NB) != nil ||
		!matchesPostgresReplicationSourceJournalAt(parent, name, plan.storage) {
		return invalidReplicationProbe()
	}
	volume, err := effects.readDocker(ctx)
	if err != nil || volume && (plan.grant.Replay || !plan.grant.Removed.Observation.AccessVolumePresent) {
		return errors.Join(err, invalidReplicationProbe())
	}
	if name == plan.active {
		if err := plan.retireActive(ctx, parent, stage, retired, volume, effects); err != nil {
			return err
		}
	}
	if err := plan.reclaimStage(ctx, parent, stage, retired, effects.attest); err != nil {
		return err
	}
	return plan.confirmAbsent(ctx, parent, effects)
}

func (plan postgresStandbyAccessRetirementPlan) retireActive(ctx context.Context, parent, stage *os.File,
	retired string, volume bool, effects postgresStandbyAccessRetirementEffects,
) error {
	identity, err := postgresReplicationSourceJournalIdentity(stage, plan.uid, plan.gid)
	if err != nil || identity != plan.storage {
		return invalidReplicationProbe()
	}
	if !plan.grant.Replay {
		preserveSeal := plan.grant.Retry != nil && plan.grant.Retry.Seal.Valid()
		if !preserveSeal && volume != plan.grant.Removed.Observation.AccessVolumePresent {
			return invalidReplicationProbe()
		}
		if !preserveSeal {
			if err := plan.sealActive(ctx, parent, stage, effects.validateFiles); err != nil {
				return err
			}
		}
	}
	seal, sealID, err := plan.readStageSeal(stage)
	if err != nil || !sealID.Valid() {
		return invalidReplicationProbe()
	}
	if _, err := plan.matchStageFiles(stage, seal, false); err != nil {
		return err
	}
	currentVolume, err := effects.readDocker(ctx)
	if err != nil || currentVolume != volume {
		return errors.Join(err, invalidReplicationProbe())
	}
	if currentVolume {
		var removeErr error
		if !matchesPostgresReplicationSourceJournalAt(parent, plan.active, plan.storage) ||
			!time.Now().Before(plan.grant.ExpiresAt) {
			return invalidReplicationProbe()
		}
		dispatch, cancel := context.WithDeadline(ctx, plan.grant.ExpiresAt)
		if plan.grant.Retry != nil && plan.grant.Retry.Seal.Valid() {
			if err := plan.markVolumeDispatch(dispatch, stage, seal); err != nil {
				cancel()
				return err
			}
		}
		if dispatch.Err() == nil {
			removeErr = effects.removeVolume(dispatch)
		} else {
			removeErr = dispatch.Err()
		}
		cancel()
		present, err := effects.readDocker(ctx)
		if err != nil || present {
			return errors.Join(removeErr, err, invalidReplicationProbe())
		}
	}
	if err := effects.attest(ctx); err != nil {
		return err
	}
	_, currentSeal, err := plan.readStageSeal(stage)
	if err != nil || currentSeal != sealID || ctx.Err() != nil ||
		!matchesPostgresReplicationSourceJournalAt(parent, plan.active, plan.storage) {
		return invalidReplicationProbe()
	}
	if _, err := plan.matchStageFiles(stage, seal, false); err != nil {
		return err
	}
	if err := unix.Renameat2(int(parent.Fd()), plan.active, int(parent.Fd()), retired, unix.RENAME_NOREPLACE); err != nil {
		return invalidReplicationProbe()
	}
	return parent.Sync()
}

func (plan postgresStandbyAccessRetirementPlan) reclaimStage(
	ctx context.Context,
	parent, stage *os.File,
	retired string,
	attest func(context.Context) error,
) error {
	if err := attest(ctx); err != nil {
		return err
	}
	uid, gid := uint32(os.Geteuid()), uint32(os.Getegid())
	identity, err := postgresReplicationSourceJournalIdentity(stage, uid, gid)
	agentOwned := err == nil && identity == plan.storage
	if !agentOwned {
		identity, err = postgresReplicationSourceJournalIdentity(stage, plan.uid, plan.gid)
	}
	if err != nil || identity != plan.storage ||
		!matchesPostgresReplicationSourceJournalAt(parent, retired, plan.storage) {
		return invalidReplicationProbe()
	}
	seal, sealID, err := plan.readStageSeal(stage)
	if err != nil {
		return err
	}
	if !sealID.Valid() {
		names, err := postgresSourceRetirementNames(stage)
		if err != nil || !agentOwned || len(names) != 0 {
			return invalidReplicationProbe()
		}
	} else {
		if !agentOwned {
			if err := stage.Chown(int(uid), int(gid)); err != nil {
				return err
			}
			if err := stage.Sync(); err != nil {
				return err
			}
		}
		if err := plan.removeStageFiles(ctx, stage, seal, sealID); err != nil {
			return err
		}
	}
	if ctx.Err() != nil || !matchesPostgresReplicationSourceJournalAt(parent, retired, plan.storage) {
		return invalidReplicationProbe()
	}
	if err := unix.Unlinkat(int(parent.Fd()), retired, unix.AT_REMOVEDIR); err != nil {
		return err
	}
	return parent.Sync()
}

func (plan postgresStandbyAccessRetirementPlan) confirmAbsent(ctx context.Context, parent *os.File,
	effects postgresStandbyAccessRetirementEffects,
) error {
	volume, err := effects.readDocker(ctx)
	if err != nil || volume {
		return errors.Join(err, invalidReplicationProbe())
	}
	name, err := selectPostgresReplicationWALJournal(parent, plan.active, plan.active+"-retired")
	if err != nil || name != "" || ctx.Err() != nil {
		return invalidReplicationProbe()
	}
	return nil
}
