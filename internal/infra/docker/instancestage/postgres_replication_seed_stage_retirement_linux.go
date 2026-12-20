//go:build linux

package instancestage

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/client"
)

// RetireUnlaunchedPostgresReplicationSeedStage retires only an empty stage in
// the approved Environment layout. A replay may only verify its absence.
func (manager *Manager) RetireUnlaunchedPostgresReplicationSeedStage(ctx context.Context,
	input PostgresReplicationSeedStageRetirementInput, admit AdmitPostgresReplicationSeedStageRetirement,
) (_ backingchange.PostgresReplicationSeedStageRetired, resultErr error) {
	var zero backingchange.PostgresReplicationSeedStageRetired
	if manager == nil || admit == nil || !input.valid(ctx, time.Now().UTC()) {
		return zero, invalidPostgresSeedStageRetirement()
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	if err := input.ConfirmClaim(ctx, input.Forward, input.Actor); err != nil {
		return zero, err
	}
	held, err := manager.root.open(ctx, input.Spec, false, true, true)
	if err != nil && !errors.Is(err, errStageAbsent) {
		return zero, errs.Wrap(errs.KindStorageUnavailable, err)
	}
	if held != nil {
		defer func() {
			if err := held.Close(); err != nil {
				resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
			}
		}()
	}
	grant, err := admit(ctx, nil)
	if err != nil {
		return zero, err
	}
	if grant == (backingchange.PostgresReplicationSeedStageGrant{}) {
		before, err := manager.observeUnlaunchedPostgresSeedStage(ctx, input, held)
		if err != nil {
			return zero, err
		}
		if err := before.Validate(input.Forward, input.SlotAbsenceRevision); err != nil {
			return zero, err
		}
		grant, err = admit(ctx, &before)
		if err != nil {
			return zero, err
		}
		if grant.Preflight != before || !input.validGrant(grant) {
			return zero, invalidPostgresSeedStageRetirement()
		}
		if !grant.Replay {
			if err := manager.dispatchUnlaunchedPostgresSeedStageRetirement(ctx, input, held, grant); err != nil {
				return zero, err
			}
		}
	} else if !grant.Replay || !input.validGrant(grant) {
		return zero, invalidPostgresSeedStageRetirement()
	}
	after, err := manager.observeUnlaunchedPostgresSeedStage(ctx, input, nil)
	if err != nil {
		return zero, err
	}
	retired := backingchange.PostgresReplicationSeedStageRetired{
		GrantRevision: grant.Revision,
		Actor:         input.Actor,
		Observed:      after,
	}
	if err := retired.Validate(grant, input.Actor); err != nil {
		return zero, err
	}
	return retired, ctx.Err()
}

func (input PostgresReplicationSeedStageRetirementInput) valid(ctx context.Context, now time.Time) bool {
	forward, actor, spec := input.Forward, input.Actor, input.Spec
	before := input.preflight(backingchange.PostgresReplicationSeedStageState{}, now)
	return checkContext(ctx, spec) == nil && input.ConfirmClaim != nil && spec.Engine == Postgres &&
		spec.PostgresRestore != (PostgresRestoreTarget{}) && forward.FinishedAt == nil &&
		before.Validate(
			forward,
			input.SlotAbsenceRevision,
		) == nil && actor.Validate() == nil && actor.Executor == workexecution.Agent &&
		actor.HostID == forward.Executor.HostID && actor.Generation > forward.Executor.Generation
}

func (input PostgresReplicationSeedStageRetirementInput) preflight(
	stage backingchange.PostgresReplicationSeedStageState,
	at time.Time,
) backingchange.PostgresReplicationSeedStagePreflight {
	return backingchange.PostgresReplicationSeedStagePreflight{
		TaskID:              input.Spec.TaskID,
		AttemptID:           input.Spec.AttemptID,
		SlotAbsenceRevision: input.SlotAbsenceRevision,
		Stage:               stage,
		ObservedAt:          at,
	}
}

func (input PostgresReplicationSeedStageRetirementInput) validGrant(
	grant backingchange.PostgresReplicationSeedStageGrant,
) bool {
	return grant.Validate(input.Forward, input.SlotAbsenceRevision, input.Actor) == nil &&
		!grant.AdmittedAt.After(time.Now())
}

func (manager *Manager) dispatchUnlaunchedPostgresSeedStageRetirement(
	ctx context.Context,
	input PostgresReplicationSeedStageRetirementInput,
	held *Stage,
	grant backingchange.PostgresReplicationSeedStageGrant,
) error {
	dispatch, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
	defer cancel()
	before, err := manager.observeUnlaunchedPostgresSeedStage(dispatch, input, held)
	if err != nil {
		return err
	}
	if before.Stage != grant.Preflight.Stage || before.ObservedAt.Before(grant.AdmittedAt) ||
		!before.ObservedAt.Before(grant.ExpiresAt) || dispatch.Err() != nil {
		return invalidPostgresSeedStageRetirement()
	}
	if held == nil {
		return nil
	}
	if before.Stage.VolumePresent {
		_, removeErr := manager.volumes.VolumeRemove(dispatch, input.Spec.VolumeName(), client.VolumeRemoveOptions{})
		current, err := manager.observeUnlaunchedPostgresSeedStage(dispatch, input, held)
		before.Stage.VolumePresent = false
		if err != nil || current.Stage != before.Stage {
			return errs.WrapJoined(errs.KindResourceInUse, invalidPostgresSeedStageRetirement(), removeErr, err)
		}
	}
	if err := held.removeUnlaunchedPostgresSeedStage(dispatch, input.Spec); err != nil {
		return errs.Wrap(errs.KindStorageUnavailable, err)
	}
	return nil
}

func invalidPostgresSeedStageRetirement() error {
	return errs.New(errs.KindStateConflict, "PostgreSQL seed cleanup cannot prove the exact unused Environment stage")
}
