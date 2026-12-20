package composehelper

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

// UndoInterruptedPostgresReplicationWAL restores the exact original inode.
// A replay verifies the loaded default and can finish reclaiming the sealed
// private journal. It never exchanges files or asks PostgreSQL to reload.
func UndoInterruptedPostgresReplicationWAL(
	ctx context.Context,
	commands runner.Runner,
	scope PostgresReplicationSlotInput,
	install backingchange.PostgresReplicationWALInstallGrant,
	undo backingchange.PostgresReplicationWALUndoGrant,
	actor workexecution.Identity,
	confirmClaim func(context.Context) error,
) (_ backingchange.PostgresReplicationWALRestored, resultErr error) {
	var zero backingchange.PostgresReplicationWALRestored
	intent, err := scope.intent()
	if err != nil || ctx == nil || commands == nil || confirmClaim == nil ||
		install.Validate(scope.Attempt, intent, install.VerifyCandidateRevision) != nil ||
		undo.Validate(scope.Attempt, install, actor) != nil || time.Now().Before(undo.AdmittedAt) ||
		undo.Actor != actor && time.Now().Before(undo.ExpiresAt) {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, backingchange.PostgresReplicationWALUndoWindow)
	defer cancel()
	fence, err := backingfence.New(scope.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() { resultErr = errors.Join(resultErr, fence.Close()) }()
	attest, err := postgresWALRetirementAttestor(ctx, commands, scope, fence, confirmClaim)
	if err != nil {
		return zero, err
	}
	id := scope.Source.Target.ContainerID
	effects := postgresReplicationWALUndoEffects{
		postgresReplicationWALRecoveryRead: postgresReplicationWALRecoveryRead{
			attest: attest,
			inspect: func(context.Context) (PostgresReplicationWALFileCustody, error) {
				return inspectPostgresReplicationWALFiles(scope, install)
			},
			state: func(ctx context.Context) (postgresReplicationWALPolicyState, error) {
				return readPostgresReplicationWALPolicyState(ctx, commands, id)
			},
			lineage: func(ctx context.Context) (postgres16protocol.ReplicationIdentity, error) {
				return replicationIdentity(
					ctx,
					func(ctx context.Context, id string, kind replicationQuery) ([]byte, error) {
						return runPostgresReplicationQuery(ctx, commands, id, kind)
					},
					id,
				)
			},
		},
		restore: func(ctx context.Context, confirm func(context.Context) error) error {
			return restorePostgresReplicationWALFiles(ctx, scope, install, undo, confirm)
		},
		original: func() (bool, error) { return inspectRestoredPostgresReplicationWALFiles(scope, install, undo) },
		reload:   func(ctx context.Context) error { return reloadPostgresReplicationSource(ctx, commands, id) },
		reclaim: func(ctx context.Context, confirm func(context.Context) error) error {
			return reclaimPostgresReplicationWALFiles(ctx, scope, install, undo, confirm)
		},
	}
	restored, err := undoInterruptedPostgresReplicationWAL(ctx, install, undo, actor, effects)
	if err != nil {
		return zero, err
	}
	if err := restored.Validate(undo, actor); err != nil {
		return zero, err
	}
	return restored, nil
}

type postgresReplicationWALUndoEffects struct {
	postgresReplicationWALRecoveryRead
	restore  func(context.Context, func(context.Context) error) error
	original func() (bool, error)
	reload   func(context.Context) error
	reclaim  func(context.Context, func(context.Context) error) error
}

func undoInterruptedPostgresReplicationWAL(
	ctx context.Context,
	install backingchange.PostgresReplicationWALInstallGrant,
	undo backingchange.PostgresReplicationWALUndoGrant,
	actor workexecution.Identity,
	effects postgresReplicationWALUndoEffects,
) (backingchange.PostgresReplicationWALRestored, error) {
	var zero backingchange.PostgresReplicationWALRestored
	var reloadErr error
	if !undo.Replay {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, undo.ExpiresAt)
		defer cancel()
		confirm := func(ctx context.Context) error {
			observed, err := observeInterruptedPostgresReplicationWAL(
				ctx,
				install,
				effects.postgresReplicationWALRecoveryRead,
			)
			before := undo.Observation
			if err != nil || observed.Custody != before.Custody || observed.ActiveLimit != before.ActiveLimit ||
				observed.ConfigLoadedAt != before.ConfigLoadedAt || !atLeastPostgresReplicationWALLineage(before.Source, observed.Source) {
				return errors.Join(err, invalidReplicationProbe())
			}
			return ctx.Err()
		}
		if err := confirm(ctx); err != nil {
			return zero, err
		}
		if undo.Observation.Custody.State == PostgresReplicationWALPublished {
			if err := effects.restore(ctx, confirm); err != nil {
				return zero, err
			}
			if undo.Observation.ActiveLimit > 0 {
				if err := effects.attest(ctx); err != nil {
					return zero, err
				}
				cleaned, err := effects.original()
				if err != nil || cleaned || ctx.Err() != nil {
					return zero, errors.Join(err, invalidReplicationProbe())
				}
				// Reload delivery may succeed even when its reply is lost.
				reloadErr = effects.reload(ctx)
			}
		}
	}
	for {
		restored, complete, err := observeRestoredPostgresReplicationWAL(ctx, undo, actor, effects)
		if err == nil {
			if complete {
				return restored, nil
			}
			if undo.Replay && time.Now().Before(undo.ExpiresAt) {
				return zero, invalidReplicationProbe()
			}
			if err := effects.reclaim(ctx, func(ctx context.Context) error {
				_, _, err := observeRestoredPostgresReplicationWAL(ctx, undo, actor, effects)
				return err
			}); err != nil {
				return zero, err
			}
			restored, complete, err = observeRestoredPostgresReplicationWAL(ctx, undo, actor, effects)
			if err != nil || !complete {
				return zero, errors.Join(err, invalidReplicationProbe())
			}
			return restored, nil
		}
		if undo.Replay || undo.Observation.ActiveLimit == -1 {
			return zero, err
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return zero, errors.Join(ctx.Err(), reloadErr, err)
		case <-timer.C:
		}
	}
}

func observeRestoredPostgresReplicationWAL(ctx context.Context, undo backingchange.PostgresReplicationWALUndoGrant,
	actor workexecution.Identity, effects postgresReplicationWALUndoEffects,
) (backingchange.PostgresReplicationWALRestored, bool, error) {
	var zero backingchange.PostgresReplicationWALRestored
	if err := effects.attest(ctx); err != nil {
		return zero, false, err
	}
	complete, err := effects.original()
	if err != nil {
		return zero, false, err
	}
	loaded, err := effects.state(ctx)
	if err != nil || loaded.Setting != "-1" || loaded.Source != "default" || loaded.SourceFile != "" ||
		loaded.PendingRestart || loaded.HasConfigErrors || loaded.HasFilePolicy || loaded.HasForeignFilePolicy || loaded.HasSlots ||
		loaded.ConfigLoadedAt.Before(undo.Observation.ConfigLoadedAt) ||
		undo.Observation.ActiveLimit > 0 && (!loaded.ConfigLoadedAt.After(undo.Observation.ConfigLoadedAt) ||
			loaded.ConfigLoadedAt.Before(undo.AdmittedAt)) {
		return zero, false, errors.Join(err, invalidReplicationProbe())
	}
	lineage, err := effects.lineage(ctx)
	if err != nil || !atLeastPostgresReplicationWALLineage(undo.Observation.Source, lineage) {
		return zero, false, errors.Join(err, invalidReplicationProbe())
	}
	if err := effects.attest(ctx); err != nil {
		return zero, false, err
	}
	last, err := effects.state(ctx)
	if err != nil || last != loaded {
		return zero, false, errors.Join(err, invalidReplicationProbe())
	}
	final, err := effects.original()
	if err != nil || final != complete || ctx.Err() != nil {
		return zero, false, errors.Join(err, invalidReplicationProbe())
	}
	return backingchange.PostgresReplicationWALRestored{
		UndoRevision: undo.Revision, Actor: actor, ActiveFile: undo.Observation.Custody.PriorFile,
		Source: lineage, ConfigLoadedAt: loaded.ConfigLoadedAt, ObservedAt: time.Now().UTC(),
	}, complete, nil
}
