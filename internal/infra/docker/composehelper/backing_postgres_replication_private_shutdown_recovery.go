package composehelper

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ConfirmInterruptedPostgresPrivateShutdownReady verifies the accepted
// promoted runtime before an Agent requests its first shutdown grant.
func ConfirmInterruptedPostgresPrivateShutdownReady(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationPrivatePromotionRecoveryInput,
	promotion backingchange.PostgresReplicationPrivatePromotionObservation,
) error {
	if _, err := promotion.Reference(); err != nil || promotion.Intent != input.Intent {
		return invalidReplicationProbe()
	}
	_, err := withInterruptedPostgresPrivatePromotion(
		ctx,
		commands,
		input,
		func(ctx context.Context, effects postgresPrivatePromotionEffects) (
			backingchange.PostgresReplicationPrivatePromotionObservation, error,
		) {
			return promotion, confirmInterruptedPostgresPrivateShutdownReady(ctx, input, promotion, effects)
		},
	)
	return err
}

// ShutdownInterruptedPostgresPrivateStandby can signal once under a fresh
// shutdown grant. An expired grant permits inspection of the same exited boot.
func ShutdownInterruptedPostgresPrivateStandby(ctx context.Context, commands runner.Runner,
	input PostgresReplicationPrivatePromotionRecoveryInput, storage PostgresReplicationStandbyStorage,
	create backingchange.PostgresReplicationStandbyCreateGrant, tls backingchange.PostgresReplicationTLSProof,
	grant backingchange.PostgresReplicationPrivateShutdownGrant,
) (report backingchange.PostgresReplicationPrivateShutdownObservation, resultErr error) {
	var zero backingchange.PostgresReplicationPrivateShutdownObservation
	history, fence := input.Fence, input.Fence.Fence
	standby, verified := fence.Probe.Standby, fence.Probe.Verified
	attempt := standby.Scope.Attempt
	ordinary := PostgresReplicationPrivatePromotion{Fence: fence, Isolation: history.Isolation,
		Intent: input.Intent, Cutoff: input.Cutoff, ConfirmPromoted: input.ConfirmPromoted}
	pair, err := ordinary.open()
	if ctx == nil || commands == nil || err != nil || fence.ConfirmClaim == nil ||
		!validInterruptedPostgresPrivatePromotionHistory(input, attempt, history.Actor) ||
		!validInterruptedPostgresPrivateShutdownGrant(grant, input.Intent, attempt.Deadline, time.Now()) ||
		tls.Validate() != nil || !create.Replay || create.Revision != verified.Created.GrantRevision ||
		create.Preflight.Placement != verified.Created.Placement || !validPostgresReplicationCreateGrant(standby, create) {
		return zero, invalidReplicationProbe()
	}
	replay, err := interruptedPostgresPrivatePromotionReplayFloor(input, pair, attempt.Deadline)
	if err != nil || !postgresPromotionCoversReplay(grant.Promotion, replay) {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	executor, err := backingfence.New(standby.Scope.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			report, resultErr = zero, errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	promoted := interruptedPostgresPrivatePromotionEffects(commands, input, pair, replay, executor)
	effects := interruptedPostgresPrivateShutdownEffects{
		beforeSignal: func(ctx context.Context) error {
			return confirmInterruptedPostgresPrivateShutdownReady(ctx, input, grant.Promotion, promoted)
		},
		signal: func(ctx context.Context) {
			dispatchPrivatePostgresShutdownSignal(ctx, commands, pair.Candidate.Target.ContainerID)
		},
		wait: func(ctx context.Context) (privatePostgresStandbyInspection, error) {
			return waitForPrivatePostgresShutdown(ctx, commands, standby, verified, grant)
		},
		attest: interruptedPostgresPrivateShutdownAttestation(commands, input, storage, create, tls, pair, executor),
		control: func(ctx context.Context) (postgres16protocol.ReplicationIdentity, [sha256.Size]byte, error) {
			return readPrivatePostgresShutdownControl(ctx, commands, standby)
		},
	}
	return readInterruptedPostgresPrivateShutdown(ctx, grant, effects)
}

func confirmInterruptedPostgresPrivateShutdownReady(
	ctx context.Context,
	input PostgresReplicationPrivatePromotionRecoveryInput,
	promotion backingchange.PostgresReplicationPrivatePromotionObservation,
	effects postgresPrivatePromotionEffects,
) error {
	identity, parent, fork, err := effects.finish(ctx)
	if err != nil || !meetsPostgresReplicationFloor(identity, promotion.Promoted) ||
		parent != promotion.ParentTimeline ||
		fork != promotion.ForkLSN {
		return invalidReplicationProbe()
	}
	fence := input.Fence.Fence
	if err := fence.ConfirmClaim(ctx, fence.Probe.Standby.Scope.Attempt); err != nil {
		return err
	}
	return ctx.Err()
}

func validInterruptedPostgresPrivateShutdownGrant(grant backingchange.PostgresReplicationPrivateShutdownGrant,
	intent backingchange.PostgresReplicationPrivatePromotionIntent, originalDeadline, now time.Time,
) bool {
	if grant.Validate() != nil || grant.Promotion.Intent != intent || grant.AdmittedAt.After(now) {
		return false
	}
	if grant.Replay {
		return !now.Before(grant.ExpiresAt)
	}
	return !grant.AdmittedAt.Before(originalDeadline) && now.Before(grant.ExpiresAt)
}

func postgresPromotionCoversReplay(promotion backingchange.PostgresReplicationPrivatePromotionObservation,
	replay postgres16protocol.PhysicalReplay,
) bool {
	fork, forkErr := postgres16protocol.ParseWALLSN(promotion.ForkLSN)
	minimum, minimumErr := postgres16protocol.ParseWALLSN(replay.ReplayLSN)
	return forkErr == nil && minimumErr == nil && fork >= minimum
}

func interruptedPostgresPrivateShutdownAttestation(commands runner.Runner,
	input PostgresReplicationPrivatePromotionRecoveryInput, storage PostgresReplicationStandbyStorage,
	create backingchange.PostgresReplicationStandbyCreateGrant, tls backingchange.PostgresReplicationTLSProof,
	pair postgresReplicationPair, executor *backingfence.Executor,
) func(context.Context, privatePostgresStandbyInspection) error {
	fence := input.Fence.Fence
	standby, verified := fence.Probe.Standby, fence.Probe.Verified
	volumeStandby := standby
	volumeStandby.ProtectedAccess = create.Preflight.SourceReceiptEvidence
	volumeStandby.ProtectedAccessRevision = create.Preflight.SourceReceiptRevision
	custody := PostgresReplicationStandbyInterruptionInput{
		Bridge: PostgresReplicationPrivateBridge{Standby: volumeStandby}, Storage: storage, TLS: tls, Create: create,
	}
	query := func(ctx context.Context, id string, kind replicationQuery) ([]byte, error) {
		return runPostgresReplicationQuery(ctx, commands, id, kind)
	}
	floor := input.Intent.Source
	return func(ctx context.Context, stopped privatePostgresStandbyInspection) error {
		if err := fence.ConfirmClaim(ctx, standby.Scope.Attempt); err != nil {
			return err
		}
		latest, err := inspectPrivatePostgresStandby(ctx, commands, standby)
		if err != nil || latest != stopped || !latest.cleanlyExited() ||
			!latest.CreatedAt.Equal(verified.Created.CreatedAt) ||
			!latest.StartedAt.Equal(verified.Observation.StartedAt) {
			return invalidReplicationProbe()
		}
		access, err := checkInterruptedPostgresPrivateVolumeCustody(ctx, commands, custody, latest, true)
		if err != nil || !access {
			return invalidReplicationProbe()
		}
		if err := fence.inspectState(ctx, commands, pair, executor, postgresWriterPrivateRestartDisabled, &stopped); err != nil {
			return err
		}
		observed, err := inspectInterruptedPromotionOriginal(
			ctx,
			commands,
			input,
			pair.Source.Target.ContainerID,
			query,
			floor,
		)
		if err != nil {
			return err
		}
		floor = observed
		return fence.ConfirmClaim(ctx, standby.Scope.Attempt)
	}
}

type interruptedPostgresPrivateShutdownEffects struct {
	beforeSignal func(context.Context) error
	signal       func(context.Context)
	wait         func(context.Context) (privatePostgresStandbyInspection, error)
	attest       func(context.Context, privatePostgresStandbyInspection) error
	control      func(context.Context) (postgres16protocol.ReplicationIdentity, [sha256.Size]byte, error)
}

func readInterruptedPostgresPrivateShutdown(
	ctx context.Context,
	grant backingchange.PostgresReplicationPrivateShutdownGrant,
	effects interruptedPostgresPrivateShutdownEffects,
) (backingchange.PostgresReplicationPrivateShutdownObservation, error) {
	var zero backingchange.PostgresReplicationPrivateShutdownObservation
	if !grant.Replay {
		dispatch, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
		defer cancel()
		if err := effects.beforeSignal(dispatch); err != nil {
			return zero, err
		}
		if err := dispatch.Err(); err != nil {
			return zero, err
		}
		effects.signal(dispatch)
	}
	stopped, err := effects.wait(ctx)
	if err != nil {
		return zero, err
	}
	if err := effects.attest(ctx, stopped); err != nil {
		return zero, err
	}
	checkpoint, control, err := effects.control(ctx)
	if err != nil {
		return zero, err
	}
	if err := effects.attest(ctx, stopped); err != nil {
		return zero, err
	}
	promotion, err := grant.Promotion.Reference()
	if err != nil {
		return zero, err
	}
	observation := backingchange.PostgresReplicationPrivateShutdownObservation{
		GrantRevision: grant.Revision, PromotionEvidence: promotion, StartedAt: stopped.StartedAt.UTC(), FinishedAt: stopped.FinishedAt.UTC(),
		ObservedAt: time.Now().UTC(), ControlSHA256: control, Checkpoint: checkpoint,
	}
	if err := observation.Validate(grant); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return observation, nil
}
