//go:build linux

package composehelper

import (
	"context"
	"os"
	"path/filepath"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"golang.org/x/sys/unix"
)

func observePostgresStandbyAccessRetirementStage(
	ctx context.Context,
	stage PostgresReplicationAccessStaging,
	previous backingchange.PostgresReplicationStandbyAccessRetirementGrant,
	effects postgresStandbyAccessRetirementEffects,
) (backingchange.PostgresReplicationStandbyAccessRetirementRetryObservation, error) {
	parent, err := openPostgresStandbyAccessRetirementParent(stage)
	if err != nil {
		return backingchange.PostgresReplicationStandbyAccessRetirementRetryObservation{}, err
	}
	defer parent.Close()
	plan := postgresStandbyAccessRetirementPlan{active: filepath.Base(stage.Directory), storage: stage.Storage,
		grant: previous, uid: 70, gid: 70}
	return plan.observeExpired(ctx, parent, effects)
}

func (plan postgresStandbyAccessRetirementPlan) observeExpired(ctx context.Context, parent *os.File,
	effects postgresStandbyAccessRetirementEffects,
) (backingchange.PostgresReplicationStandbyAccessRetirementRetryObservation, error) {
	var zero backingchange.PostgresReplicationStandbyAccessRetirementRetryObservation
	if ctx.Err() != nil || !plan.grant.Replay || time.Now().Before(plan.grant.ExpiresAt) {
		return zero, invalidReplicationProbe()
	}
	stage, err := openPostgresReplicationSourceJournal(parent, plan.active)
	if err != nil {
		return zero, err
	}
	defer stage.Close()
	identity, err := postgresReplicationSourceJournalIdentity(stage, plan.uid, plan.gid)
	if err != nil || identity != plan.storage || unix.Flock(int(stage.Fd()), unix.LOCK_SH|unix.LOCK_NB) != nil {
		return zero, invalidReplicationProbe()
	}
	inspect := func() (backingchange.PostgresReplicationStandbyAccessRetirementRetryObservation, error) {
		volume, err := effects.readDocker(ctx)
		if err != nil || volume != plan.grant.Removed.Observation.AccessVolumePresent {
			return zero, invalidReplicationProbe()
		}
		snapshot, err := plan.inspectActiveRetryCustody(ctx, parent, stage, effects.validateFiles)
		if err != nil || snapshot.Seal.Valid() && !volume {
			return zero, invalidReplicationProbe()
		}
		snapshot.VolumePresent = volume
		return snapshot, nil
	}
	before, err := inspect()
	if err != nil {
		return zero, err
	}
	after, err := inspect()
	if err != nil || before != after || ctx.Err() != nil {
		return zero, invalidReplicationProbe()
	}
	after.PreviousGrantRevision = plan.grant.Revision
	after.ObservedAt = time.Now().UTC()
	return after, nil
}

func (plan postgresStandbyAccessRetirementPlan) inspectActiveRetryCustody(ctx context.Context, parent, stage *os.File,
	validateFiles func(context.Context) error,
) (backingchange.PostgresReplicationStandbyAccessRetirementRetryObservation, error) {
	var zero backingchange.PostgresReplicationStandbyAccessRetirementRetryObservation
	selected, err := selectPostgresReplicationWALJournal(parent, plan.active, plan.active+"-retired")
	if err != nil || selected != plan.active ||
		!matchesPostgresReplicationSourceJournalAt(parent, plan.active, plan.storage) {
		return zero, invalidReplicationProbe()
	}
	seal, sealID, err := plan.readStageSeal(stage)
	if err != nil {
		return zero, err
	}
	observation := backingchange.PostgresReplicationStandbyAccessRetirementRetryObservation{
		AccessVolume: plan.active, AccessStorage: plan.storage, Seal: sealID,
	}
	var files []postgresReplicationRetirementFile
	if sealID.Valid() {
		files, err = plan.matchStageFiles(stage, seal, false)
		observation.SealRevision, observation.SealedAt = seal.GrantRevision, seal.RecordedAt
		observation.SealSHA256 = postgresStandbyAccessRetirementSealDigest(seal)
	} else {
		files, err = plan.inspectVerifiedUnsealedFiles(ctx, parent, stage, validateFiles)
	}
	if err != nil {
		return zero, err
	}
	observation.InventorySHA256, err = postgresSourceRetirementInventoryDigest(files)
	return observation, err
}
