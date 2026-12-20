package pginstancebackup

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresReplicationSeedHelperRetirementInput struct {
	Request      ReplicationSeedRequest
	Actor        workexecution.Identity
	ConfirmClaim func(context.Context, workexecution.Attempt, workexecution.Identity) error
}

type AdmitPostgresReplicationSeedHelperRetirement func(context.Context, *backingchange.PostgresReplicationSeedHelperPreflight) (
	backingchange.PostgresReplicationSeedHelperGrant, error,
)

type replicationSeedHelperRetirementEffects struct {
	inspect       func(context.Context) (backingchange.PostgresReplicationSeedLaunch, error)
	requireAbsent func(context.Context, string) error
	remove        func(context.Context, string) error
}

// RetireUnlaunchedPostgresReplicationSeedHelper removes a never-started helper
// after the Controller has durably excluded Seed launch. The stage remains
// in the original Work's custody for a separate cleanup.
func (executor *Executor) RetireUnlaunchedPostgresReplicationSeedHelper(ctx context.Context,
	input PostgresReplicationSeedHelperRetirementInput, admit AdmitPostgresReplicationSeedHelperRetirement,
) (result backingchange.PostgresReplicationSeedHelperRetired, resultErr error) {
	request := input.Request
	if ctx == nil || executor.validateReplicationSeedRequest(request) != nil || admit == nil ||
		input.ConfirmClaim == nil ||
		input.Actor.Validate() != nil ||
		input.Actor.HostID != request.Attempt.Executor.HostID ||
		input.Actor.Executor != workexecution.Agent ||
		input.Actor.Generation <= request.Attempt.Executor.Generation ||
		time.Now().Before(request.Attempt.Deadline) {
		return result, invalidReplicationSeed()
	}
	name := replicationSeedToolName(request)
	var stage *instancestage.Stage
	defer func() {
		if stage != nil {
			resultErr = errors.Join(resultErr, stage.Close())
		}
	}()
	effects := replicationSeedHelperRetirementEffects{
		inspect: func(ctx context.Context) (backingchange.PostgresReplicationSeedLaunch, error) {
			id, err := executor.findContainer(ctx, name)
			if err != nil || id == "" {
				return backingchange.PostgresReplicationSeedLaunch{}, err
			}
			if stage == nil {
				stage, err = openReplicationSeedHelperRetirementStage(ctx, request.Stage)
				if err != nil {
					return backingchange.PostgresReplicationSeedLaunch{}, err
				}
			}
			return executor.observeNeverStartedReplicationSeedHelper(ctx, request, stage, id)
		},
		requireAbsent: func(ctx context.Context, id string) error {
			if found, err := executor.findContainer(ctx, name); err != nil || found != "" {
				return errs.WrapJoined(errs.KindStateConflict, invalidReplicationSeed(), err)
			}
			if id == "" {
				return nil
			}
			absent, err := executor.writerAbsent(ctx, id)
			if err != nil || !absent {
				return errs.WrapJoined(errs.KindStateConflict, invalidReplicationSeed(), err)
			}
			return nil
		},
		remove: func(ctx context.Context, id string) error {
			_, err := executor.docker(ctx, cleanupTime, "remove", "container", "rm", id)
			return err
		},
	}
	return retireUnlaunchedReplicationSeedHelper(ctx, input, effects, admit)
}

func openReplicationSeedHelperRetirementStage(ctx context.Context, spec Stage) (*instancestage.Stage, error) {
	manager, err := instancestage.New()
	if err != nil {
		return nil, err
	}
	stage, err := manager.Open(ctx, spec)
	if closeErr := manager.Close(); err != nil || closeErr != nil {
		if stage != nil {
			return nil, errors.Join(err, closeErr, stage.Close())
		}
		return nil, errors.Join(err, closeErr)
	}
	return stage, nil
}

func (executor *Executor) observeNeverStartedReplicationSeedHelper(ctx context.Context, request ReplicationSeedRequest,
	stage *instancestage.Stage, id string,
) (backingchange.PostgresReplicationSeedLaunch, error) {
	var zero backingchange.PostgresReplicationSeedLaunch
	storage, err := executor.attestReplicationSeedStage(ctx, request, stage)
	if err != nil {
		return zero, err
	}
	helper, err := executor.inspectReplicationSeedWriter(ctx, request, storage, id)
	if err != nil {
		return zero, err
	}
	if helper.State != CaptureUnstarted || !helper.Launch.CreatedOnly ||
		helper.CreatedAt.Before(request.SlotReceipt.ObservedAt) || !helper.CreatedAt.Before(request.Attempt.Deadline) {
		return zero, invalidReplicationSeed()
	}
	return helper.Launch, nil
}

func retireUnlaunchedReplicationSeedHelper(ctx context.Context, input PostgresReplicationSeedHelperRetirementInput,
	effects replicationSeedHelperRetirementEffects, admit AdmitPostgresReplicationSeedHelperRetirement,
) (backingchange.PostgresReplicationSeedHelperRetired, error) {
	var zero backingchange.PostgresReplicationSeedHelperRetired
	request, actor := input.Request, input.Actor
	if err := input.ConfirmClaim(ctx, request.Attempt, actor); err != nil {
		return zero, err
	}
	grant, err := admit(ctx, nil)
	if err != nil {
		return zero, err
	}
	if grant == (backingchange.PostgresReplicationSeedHelperGrant{}) {
		helper, err := effects.inspect(ctx)
		if err != nil {
			return zero, err
		}
		before := backingchange.PostgresReplicationSeedHelperPreflight{
			SlotReceiptRevision: request.SlotReceiptRevision, Helper: helper, ObservedAt: time.Now().UTC(),
		}
		if before.Validate(
			request.Attempt,
			request.SlotReceipt,
			request.SlotReceiptRevision,
			request.SlotReceiptEvidence,
		) != nil {
			return zero, invalidReplicationSeed()
		}
		grant, err = admit(ctx, &before)
		if err != nil {
			return zero, err
		}
		if grant.Preflight != before {
			return zero, invalidReplicationSeed()
		}
	} else if !grant.Replay {
		return zero, invalidReplicationSeed()
	}
	if grant.Validate(
		request.Attempt,
		request.SlotReceipt,
		request.SlotReceiptRevision,
		request.SlotReceiptEvidence,
		actor,
	) != nil {
		return zero, invalidReplicationSeed()
	}
	helper := grant.Preflight.Helper
	var removeErr error
	if helper.HelperContainerID != "" {
		if helper.HelperContainerID == request.Source.Target.ContainerID ||
			helper.StageStorage == request.Source.Storage ||
			helper.ToolRepository != request.Tools.RepositoryDigest ||
			helper.ToolImageID != request.Tools.ImageID && helper.ToolImageID != request.Tools.ManifestDigest() {
			return zero, invalidReplicationSeed()
		}
		if !grant.Replay {
			dispatched, err := dispatchReplicationSeedHelperRemoval(ctx, input, effects, grant)
			if !dispatched {
				return zero, err
			}
			removeErr = err
		}
	}
	if err := effects.requireAbsent(ctx, helper.HelperContainerID); err != nil {
		return zero, errs.WrapJoined(errs.KindStateConflict, removeErr, err)
	}
	if err := input.ConfirmClaim(ctx, request.Attempt, actor); err != nil {
		return zero, err
	}
	retired := backingchange.PostgresReplicationSeedHelperRetired{
		GrantRevision: grant.Revision,
		Actor:         actor,
		ObservedAt:    time.Now().UTC(),
	}
	if retired.Validate(grant, actor) != nil {
		return zero, invalidReplicationSeed()
	}
	return retired, nil
}

func dispatchReplicationSeedHelperRemoval(ctx context.Context, input PostgresReplicationSeedHelperRetirementInput,
	effects replicationSeedHelperRetirementEffects, grant backingchange.PostgresReplicationSeedHelperGrant,
) (bool, error) {
	ctx, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
	defer cancel()
	current, err := effects.inspect(ctx)
	if err != nil {
		return false, err
	}
	helper := grant.Preflight.Helper
	if !current.CreatedOnly || !matchesReplicationSeedLaunch(current, helper) || time.Now().Before(grant.AdmittedAt) {
		return false, invalidReplicationSeed()
	}
	if err := input.ConfirmClaim(ctx, input.Request.Attempt, input.Actor); err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return true, effects.remove(ctx, helper.HelperContainerID)
}
