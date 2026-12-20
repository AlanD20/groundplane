package composehelper

import (
	"context"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresReplicationPrivateBridgeRetirementPreflight = backingchange.PostgresReplicationPrivateBridgeRetirementPreflight
type PostgresReplicationPrivateBridgeRetirementGrant = backingchange.PostgresReplicationPrivateBridgeRetirementGrant

type PostgresReplicationPrivateBridgeRetirementObservation = backingchange.PostgresReplicationPrivateBridgeRetirementObservation

type PostgresReplicationPrivateBridgeRetirementInput struct {
	Spec                   PostgresReplicationPrivateBridgeSpec
	CreateGrant            PostgresReplicationPrivateBridgeGrant
	Created                PostgresReplicationCreatedPrivateBridge
	CreatedReceiptRevision int64
	Actor                  workexecution.Identity
	ConfirmClaim           func(context.Context, workexecution.Attempt, workexecution.Identity) error
}

// AdmitPostgresReplicationPrivateBridgeRetirement looks up a saved grant with
// a nil preflight, returning zero only for proved absence of a grant. A fresh
// grant must prove the original Attach was unused or yielded an empty bridge.
type AdmitPostgresReplicationPrivateBridgeRetirement func(context.Context, *PostgresReplicationPrivateBridgeRetirementPreflight) (
	PostgresReplicationPrivateBridgeRetirementGrant, error,
)

// RetirePostgresReplicationPrivateBridge removes only the exact empty private
// bridge and verifies the unchanged original PostgreSQL primary.
// Replacement observations have their own bounded context. A replay only reads.
func RetirePostgresReplicationPrivateBridge(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationPrivateBridgeRetirementInput,
	admit AdmitPostgresReplicationPrivateBridgeRetirement,
) (_ PostgresReplicationPrivateBridgeRetirementObservation, resultErr error) {
	var zero PostgresReplicationPrivateBridgeRetirementObservation
	name, created, err := input.open(time.Now().UTC())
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
	verify := func(ctx context.Context, absent bool) (PostgresReplicationPrivateBridgeRetirementPreflight, error) {
		return observePostgresReplicationBridgeRetirement(ctx, commands, input, name, executor.Inspect, absent)
	}
	return retirePostgresReplicationBridge(
		ctx,
		created,
		input.CreatedReceiptRevision,
		admit,
		verify,
		func(ctx context.Context) error {
			result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
				Args: []string{"network", "rm", input.Created.NetworkID}, CaptureLimitBytes: 1024})
			clear(result.Stdout)
			return err
		},
	)
}

func (input PostgresReplicationPrivateBridgeRetirementInput) open(now time.Time) (
	string, backingchange.PostgresReplicationCreatedPrivateBridge, error,
) {
	var zero backingchange.PostgresReplicationCreatedPrivateBridge
	spec, grant, created := input.Spec, input.CreateGrant, input.Created
	name, scope, err := openPostgresPrivateBridgeSpec(spec)
	forward, actor := spec.Scope.Attempt, input.Actor
	if err != nil || input.ConfirmClaim == nil || actor.Validate() != nil || actor.Executor != workexecution.Agent ||
		actor.HostID != forward.Executor.HostID || actor.Generation <= forward.Executor.Generation ||
		!validPostgresPrivateBridgeGrant(
			spec,
			scope,
			grant,
			PostgresReplicationBridgeCreate,
			created.ObservedAt,
			false,
		) ||
		created.Scope != scope || created.CreateRevision != grant.Revision || input.CreatedReceiptRevision <= grant.Revision ||
		!validReplicationDockerID(
			created.NetworkID,
		) || created.ServingNetworksSHA256 != grant.Preflight.ServingNetworksSHA256 ||
		!created.CreatedAt.After(grant.AdmittedAt) || !created.CreatedAt.Before(grant.ExpiresAt) ||
		created.CreatedAt.Location() != time.UTC || created.ObservedAt.Location() != time.UTC ||
		created.ObservedAt.Before(created.CreatedAt) || created.ObservedAt.After(now) {
		return "", zero, invalidReplicationProbe()
	}
	return name, backingchange.PostgresReplicationCreatedPrivateBridge(created), nil
}

func retirePostgresReplicationBridge(
	ctx context.Context,
	created backingchange.PostgresReplicationCreatedPrivateBridge,
	createdRevision int64,
	admit AdmitPostgresReplicationPrivateBridgeRetirement,
	verify func(context.Context, bool) (PostgresReplicationPrivateBridgeRetirementPreflight, error),
	remove func(context.Context) error,
) (PostgresReplicationPrivateBridgeRetirementObservation, error) {
	var zero PostgresReplicationPrivateBridgeRetirementObservation
	grant, err := admit(ctx, nil)
	if err != nil {
		return zero, err
	}
	var removeErr error
	if grant == (PostgresReplicationPrivateBridgeRetirementGrant{}) {
		before, err := verify(ctx, false)
		if err != nil {
			return zero, err
		}
		if err := before.Validate(created, createdRevision); err != nil {
			return zero, err
		}
		grant, err = admit(ctx, &before)
		if err != nil {
			return zero, err
		}
		if grant.Preflight != before ||
			!validPostgresReplicationBridgeRetirementGrant(grant, created, createdRevision) {
			return zero, invalidReplicationProbe()
		}
		if !grant.Replay {
			dispatch, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
			defer cancel()
			current, err := verify(dispatch, false)
			if err != nil {
				return zero, err
			}
			if current.ObservedAt.Before(grant.AdmittedAt) {
				return zero, invalidReplicationProbe()
			}
			current.ObservedAt = before.ObservedAt
			if current != before || dispatch.Err() != nil {
				return zero, invalidReplicationProbe()
			}
			removeErr = remove(dispatch)
		}
	} else if !grant.Replay || !validPostgresReplicationBridgeRetirementGrant(grant, created, createdRevision) {
		return zero, invalidReplicationProbe()
	}
	after, err := verify(ctx, true)
	if err != nil {
		return zero, errs.WrapJoined(errs.KindRequestFailed, removeErr, err)
	}
	result := PostgresReplicationPrivateBridgeRetirementObservation{Scope: after.Scope, NetworkID: after.NetworkID,
		CreatedReceiptRevision: after.CreatedReceiptRevision, ServingNetworksSHA256: after.ServingNetworksSHA256,
		RestartedAt: after.RestartedAt, ServingTopologySHA256: after.ServingTopologySHA256,
		ObservedAt: after.ObservedAt, Removed: true, GrantRevision: grant.Revision}
	if err := result.Validate(grant); err != nil {
		return zero, err
	}
	return result, ctx.Err()
}

func validPostgresReplicationBridgeRetirementGrant(grant PostgresReplicationPrivateBridgeRetirementGrant,
	created backingchange.PostgresReplicationCreatedPrivateBridge, revision int64,
) bool {
	return grant.Validate(created, revision) == nil && grant.Preflight.ObservedAt.Location() == time.UTC &&
		grant.AdmittedAt.Location() == time.UTC && grant.ExpiresAt.Location() == time.UTC && !grant.AdmittedAt.After(time.Now())
}

func observePostgresReplicationBridgeRetirement(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationPrivateBridgeRetirementInput,
	name string,
	inspect func(context.Context, backingchange.FenceTarget) (backingfence.Observation, error),
	absent bool,
) (PostgresReplicationPrivateBridgeRetirementPreflight, error) {
	var zero PostgresReplicationPrivateBridgeRetirementPreflight
	spec, created := input.Spec, input.Created
	attempt := spec.Scope.Attempt
	if err := input.ConfirmClaim(ctx, attempt, input.Actor); err != nil {
		return zero, err
	}
	spec, before, err := input.retirementView(ctx, commands, name, false)
	if err != nil {
		return zero, err
	}
	if err := attestReplicationBridgeRetirementPrimary(ctx, commands, spec, inspect); err != nil {
		return zero, err
	}
	var digest string
	if absent {
		var err error
		digest, err = observeAbsentPostgresReplicationBridge(ctx, commands, spec, name, created.NetworkID)
		if err != nil {
			return zero, err
		}
	} else {
		bridge, seen, err := inspectEmptyPostgresPrivateBridge(ctx, commands, spec, name, created.NetworkID)
		if err != nil || !bridge.Created.Equal(created.CreatedAt) {
			return zero, invalidReplicationProbe()
		}
		digest = seen
	}
	if digest != before.ServingNetworksSHA256 {
		return zero, invalidReplicationProbe()
	}
	if err := attestReplicationBridgeRetirementPrimary(ctx, commands, spec, inspect); err != nil {
		return zero, err
	}
	if err := input.ConfirmClaim(ctx, attempt, input.Actor); err != nil {
		return zero, err
	}
	before.ObservedAt = time.Now().UTC()
	return before, ctx.Err()
}

func attestReplicationBridgeRetirementPrimary(
	ctx context.Context,
	commands runner.Runner,
	spec PostgresReplicationPrivateBridgeSpec,
	inspect func(context.Context, backingchange.FenceTarget) (backingfence.Observation, error),
) error {
	requireRunning := func(ctx context.Context, target backingchange.FenceTarget) (backingfence.Observation, error) {
		observed, err := inspect(ctx, target)
		if err != nil ||
			observed.RestartDisabled != (target.RestartPolicy == (backingchange.RestartPolicy{Name: "no"})) {
			return backingfence.Observation{}, invalidReplicationProbe()
		}
		return observed, nil
	}
	if err := attestPostgresSlotSource(ctx, commands, spec.Scope, requireRunning); err != nil {
		return err
	}
	fields, err := replicationFields(ctx, func(ctx context.Context, id string, kind replicationQuery) ([]byte, error) {
		return runPostgresReplicationQuery(ctx, commands, id, kind)
	}, spec.Scope.Source.Target.ContainerID, replicationPrimary, 3)
	if err != nil || fields[1] != "f" {
		return invalidReplicationProbe()
	}
	_, err = postgres16protocol.ParseServerVersion(fields[0])
	return err
}

func observeAbsentPostgresReplicationBridge(
	ctx context.Context,
	commands runner.Runner,
	spec PostgresReplicationPrivateBridgeSpec,
	name, networkID string,
) (string, error) {
	if err := requireAbsentPostgresReplicationBridge(ctx, commands, name, networkID); err != nil {
		return "", err
	}
	digest, source, err := inspectPostgresPrivateBridgeSource(ctx, commands, spec, name, networkID, "")
	if err != nil {
		return "", err
	}
	standby := PostgresReplicationStandbyInput{Scope: spec.Scope, NetworkID: networkID}
	if err := inspectPrivateReplicationBridgeConsumers(ctx, commands, standby, name, strings.TrimPrefix(source, "/"), nil); err != nil {
		return "", err
	}
	if err := requireAbsentPostgresReplicationBridge(ctx, commands, name, networkID); err != nil {
		return "", err
	}
	after, afterSource, err := inspectPostgresPrivateBridgeSource(ctx, commands, spec, name, networkID, "")
	if err != nil || after != digest || afterSource != source {
		return "", invalidReplicationProbe()
	}
	return digest, nil
}

func requireAbsentPostgresReplicationBridge(ctx context.Context, commands runner.Runner, name, networkID string) error {
	if err := requireListedPostgresPrivateBridge(ctx, commands, name, ""); err != nil {
		return err
	}
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{
			"network",
			"ls",
			"--no-trunc",
			"--filter",
			"id=" + networkID,
			"--format",
			"{{.ID}}",
		}, CaptureLimitBytes: 4096})
	defer clear(result.Stdout)
	if err != nil || len(strings.Fields(string(result.Stdout))) != 0 {
		return invalidReplicationProbe()
	}
	return ctx.Err()
}
