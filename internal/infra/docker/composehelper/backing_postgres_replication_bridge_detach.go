package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresReplicationBridgeDetachInput struct {
	PostgresReplicationBridgeAttachRecoveryInput
	Observed            backingchange.PostgresReplicationBridgeAttachObservation
	ObservationRevision int64
}

// AdmitPostgresReplicationBridgeDetach looks up a saved grant on nil input.
// Only a positive exact fresh preflight can authorize a disconnect.
type AdmitPostgresReplicationBridgeDetach func(context.Context, *backingchange.PostgresReplicationBridgeDetachPreflight) (
	backingchange.PostgresReplicationBridgeDetachGrant, error,
)

// DetachInterruptedPostgresReplicationBridge disconnects only the original
// primary from the exact private bridge. The original consumer networks and
// database process remain unchanged.
func DetachInterruptedPostgresReplicationBridge(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationBridgeDetachInput,
	admit AdmitPostgresReplicationBridgeDetach,
) (_ backingchange.PostgresReplicationBridgeDetached, resultErr error) {
	var zero backingchange.PostgresReplicationBridgeDetached
	name, err := input.open(time.Now().UTC())
	if ctx == nil || commands == nil || admit == nil || err != nil {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	executor, err := backingfence.New(input.Spec.Scope.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	verify := func(ctx context.Context, endpoint string) (PostgresReplicationBridgeAttachObservation, error) {
		return observeInterruptedPostgresBridgeMembership(
			ctx,
			commands,
			input.PostgresReplicationBridgeAttachRecoveryInput,
			name,
			executor.Inspect,
			&endpoint,
		)
	}
	return detachInterruptedPostgresReplicationBridge(ctx, input, admit, verify, func(ctx context.Context) error {
		result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable, CaptureLimitBytes: 1024,
			Args: []string{
				"network",
				"disconnect",
				input.Created.NetworkID,
				input.Spec.Scope.Source.Target.ContainerID,
			}})
		clear(result.Stdout)
		return err
	})
}

func (input PostgresReplicationBridgeDetachInput) open(now time.Time) (string, error) {
	name, err := input.openAttachRecovery(now)
	recovery := backingchange.PostgresReplicationBridgeAttachRecovery{
		Attach: commonPostgresReplicationBridgeGrant(
			input.AttachGrant,
		), Attached: input.Attached, AttachedRevision: input.AttachedReceiptRevision,
	}
	if err != nil || input.ObservationRevision <= recovery.Attach.Revision ||
		input.ObservationRevision <= recovery.AttachedRevision || !validReplicationDockerID(input.Observed.SourceEndpointID) ||
		input.Observed.ObservedAt.After(now) ||
		input.Observed.Validate(
			recovery,
			backingchange.PostgresReplicationCreatedPrivateBridge(input.Created),
			input.CreatedReceiptRevision,
		) != nil {
		return "", invalidReplicationProbe()
	}
	return name, nil
}

func commonPostgresReplicationBridgeGrant(
	grant PostgresReplicationPrivateBridgeGrant,
) backingchange.PostgresReplicationPrivateBridgeGrant {
	before := grant.Preflight
	return backingchange.PostgresReplicationPrivateBridgeGrant{
		Revision: grant.Revision, AdmittedAt: grant.AdmittedAt, ExpiresAt: grant.ExpiresAt, Replay: grant.Replay,
		Preflight: backingchange.PostgresReplicationPrivateBridgePreflight{
			Action:                backingchange.PostgresReplicationBridgeAction(before.Action),
			Scope:                 before.Scope,
			Source:                before.Source,
			NetworkID:             before.NetworkID,
			CreateRevision:        before.CreateRevision,
			ServingNetworksSHA256: before.ServingNetworksSHA256,
			ObservedAt:            before.ObservedAt,
		},
	}
}

func detachInterruptedPostgresReplicationBridge(
	ctx context.Context,
	input PostgresReplicationBridgeDetachInput,
	admit AdmitPostgresReplicationBridgeDetach,
	verify func(context.Context, string) (PostgresReplicationBridgeAttachObservation, error),
	disconnect func(context.Context) error,
) (backingchange.PostgresReplicationBridgeDetached, error) {
	var zero backingchange.PostgresReplicationBridgeDetached
	anchor, revision := input.Observed, input.ObservationRevision
	source, forward := input.Spec.Scope.Source.Target.ContainerID, input.Spec.Scope.Attempt
	grant, err := admit(ctx, nil)
	if err != nil {
		return zero, err
	}
	var dispatchErr error
	if grant == (backingchange.PostgresReplicationBridgeDetachGrant{}) {
		observed, err := verify(ctx, anchor.SourceEndpointID)
		if err != nil {
			return zero, err
		}
		before := backingchange.PostgresReplicationBridgeDetachPreflight{
			Observed:            observed,
			ObservationRevision: revision,
			SourceContainerID:   source,
		}
		if err := before.Validate(anchor, revision, source); err != nil {
			return zero, err
		}
		grant, err = admit(ctx, &before)
		if err != nil {
			return zero, err
		}
		if grant.Preflight != before ||
			grant.Validate(anchor, revision, source, forward.Executor, input.Actor) != nil ||
			grant.AdmittedAt.After(time.Now()) {
			return zero, invalidReplicationProbe()
		}
		if !grant.Replay {
			dispatchErr, err = dispatchPostgresReplicationBridgeDetach(ctx, grant, verify, disconnect)
			if err != nil {
				return zero, err
			}
		}
	} else if !grant.Replay || grant.Validate(anchor, revision, source, forward.Executor, input.Actor) != nil ||
		grant.AdmittedAt.After(time.Now()) {
		return zero, invalidReplicationProbe()
	}
	// Historical Attached remains part of the authority chain. After a
	// detach grant, the current observation must prove the bridge empty.
	after, err := verify(ctx, "")
	if err != nil {
		return zero, errs.WrapJoined(errs.KindRequestFailed, dispatchErr, err)
	}
	if after.SourceEndpointID != "" || after.AttachRevision != anchor.AttachRevision ||
		after.AttachedReceiptRevision != anchor.AttachedReceiptRevision {
		return zero, invalidReplicationProbe()
	}
	result := backingchange.PostgresReplicationBridgeDetached{
		Empty:         after.PostgresReplicationPrivateBridgeRetirementPreflight,
		GrantRevision: grant.Revision,
		Actor:         input.Actor,
	}
	if err := result.Validate(grant, input.Actor); err != nil {
		return zero, err
	}
	return result, ctx.Err()
}

func dispatchPostgresReplicationBridgeDetach(
	ctx context.Context,
	grant backingchange.PostgresReplicationBridgeDetachGrant,
	verify func(context.Context, string) (PostgresReplicationBridgeAttachObservation, error),
	disconnect func(context.Context) error,
) (dispatchErr, preflightErr error) {
	dispatch, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
	defer cancel()
	before := grant.Preflight.Observed
	current, err := verify(dispatch, before.SourceEndpointID)
	if err != nil {
		return nil, err
	}
	observedAt := current.ObservedAt
	current.ObservedAt = before.ObservedAt
	if current != before || observedAt.Before(grant.AdmittedAt) || !observedAt.Before(grant.ExpiresAt) ||
		dispatch.Err() != nil {
		return nil, invalidReplicationProbe()
	}
	return disconnect(dispatch), nil
}
