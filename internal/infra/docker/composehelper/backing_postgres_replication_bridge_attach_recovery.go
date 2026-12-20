package composehelper

import (
	"context"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresReplicationBridgeAttachRecoveryInput struct {
	PostgresReplicationPrivateBridgeRetirementInput
	AttachGrant             PostgresReplicationPrivateBridgeGrant
	Attached                backingchange.PostgresReplicationAttachedPrivateBridge
	AttachedReceiptRevision int64
}

type PostgresReplicationBridgeAttachObservation = backingchange.PostgresReplicationBridgeAttachObservation

// ObserveInterruptedPostgresReplicationBridgeAttach observes an expired
// original Attach from a replacement Agent. An empty SourceEndpointID is a
// positive empty bridge observation; neither result grants a Docker write.
func ObserveInterruptedPostgresReplicationBridgeAttach(ctx context.Context, commands runner.Runner,
	input PostgresReplicationBridgeAttachRecoveryInput,
) (_ PostgresReplicationBridgeAttachObservation, resultErr error) {
	var zero PostgresReplicationBridgeAttachObservation
	name, err := input.openAttachRecovery(time.Now().UTC())
	if ctx == nil || commands == nil || err != nil {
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
	return observeInterruptedPostgresBridgeAttach(ctx, commands, input, name, executor.Inspect)
}

func (input PostgresReplicationBridgeAttachRecoveryInput) openAttachRecovery(now time.Time) (string, error) {
	name, created, err := input.PostgresReplicationPrivateBridgeRetirementInput.open(now)
	grant := input.AttachGrant
	if err != nil || !input.CreateGrant.Replay || !grant.Replay || grant.Revision <= input.CreatedReceiptRevision ||
		grant.AdmittedAt.Location() != time.UTC || grant.ExpiresAt.Location() != time.UTC ||
		grant.Preflight.ObservedAt.Location() != time.UTC || now.Before(grant.ExpiresAt) ||
		!validPostgresPrivateBridgeGrant(
			input.Spec,
			created.Scope,
			grant,
			PostgresReplicationBridgeAttach,
			grant.AdmittedAt,
			false,
		) ||
		!matchesPrivateBridgeAttachGrant(grant, input.Created) {
		return "", invalidReplicationProbe()
	}
	attached := input.Attached
	if input.AttachedReceiptRevision == 0 && attached == (backingchange.PostgresReplicationAttachedPrivateBridge{}) {
		return name, nil
	}
	if input.AttachedReceiptRevision <= grant.Revision || attached.Created != created ||
		attached.AttachRevision != grant.Revision ||
		!validReplicationDockerID(attached.SourceEndpointID) ||
		attached.ObservedAt.Before(grant.AdmittedAt) ||
		attached.ObservedAt.Location() != time.UTC ||
		!attached.ObservedAt.Before(input.Spec.Scope.Attempt.Deadline) ||
		attached.ObservedAt.After(now) {
		return "", invalidReplicationProbe()
	}
	return name, nil
}

func observeInterruptedPostgresBridgeAttach(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationBridgeAttachRecoveryInput,
	name string,
	inspect func(context.Context, backingchange.FenceTarget) (backingfence.Observation, error),
) (PostgresReplicationBridgeAttachObservation, error) {
	return observeInterruptedPostgresBridgeMembership(
		ctx,
		commands,
		input,
		name,
		inspect,
		retainedPostgresBridgeEndpoint(input),
	)
}

func observeInterruptedPostgresBridgeMembership(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationBridgeAttachRecoveryInput,
	name string,
	inspect func(context.Context, backingchange.FenceTarget) (backingfence.Observation, error),
	expectedEndpoint *string,
) (PostgresReplicationBridgeAttachObservation, error) {
	var zero PostgresReplicationBridgeAttachObservation
	attempt := input.Spec.Scope.Attempt
	if err := input.ConfirmClaim(ctx, attempt, input.Actor); err != nil {
		return zero, err
	}
	spec, before, err := input.retirementView(ctx, commands, name, true)
	if err != nil {
		return zero, err
	}
	if err := attestReplicationBridgeRetirementPrimary(ctx, commands, spec, inspect); err != nil {
		return zero, err
	}
	input.Spec = spec
	historical := retainedPostgresBridgeEndpoint(input)
	requireMember := !before.RestartedAt.IsZero() && historical != nil && expectedEndpoint != nil &&
		*expectedEndpoint == *historical
	if requireMember {
		expectedEndpoint = nil
	}
	endpoint, err := inspectPostgresBridgeMembershipDigest(
		ctx,
		commands,
		input,
		name,
		expectedEndpoint,
		before.ServingNetworksSHA256,
	)
	if requireMember && endpoint == "" {
		return zero, invalidReplicationProbe()
	}
	if err != nil {
		return zero, err
	}
	if err := attestReplicationBridgeRetirementPrimary(ctx, commands, spec, inspect); err != nil {
		return zero, err
	}
	if err := input.ConfirmClaim(ctx, attempt, input.Actor); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	before.ObservedAt = time.Now().UTC()
	return PostgresReplicationBridgeAttachObservation{
		PostgresReplicationPrivateBridgeRetirementPreflight: before,
		AttachRevision: input.AttachGrant.Revision, AttachedReceiptRevision: input.AttachedReceiptRevision, SourceEndpointID: endpoint,
	}, nil
}

func retainedPostgresBridgeEndpoint(input PostgresReplicationBridgeAttachRecoveryInput) *string {
	if input.AttachedReceiptRevision == 0 {
		return nil
	}
	return &input.Attached.SourceEndpointID
}

func inspectPostgresBridgeMembershipDigest(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationBridgeAttachRecoveryInput,
	name string,
	expectedEndpoint *string,
	expectedDigest string,
) (string, error) {
	spec, created := input.Spec, input.Created
	if err := requireListedPostgresPrivateBridge(ctx, commands, name, created.NetworkID); err != nil {
		return "", err
	}
	before, err := readInterruptedPostgresBridgeAttachMembership(ctx, commands, spec, name, created)
	if err != nil || expectedEndpoint != nil && before.ID != *expectedEndpoint {
		return "", invalidReplicationProbe()
	}
	digest, sourceName, err := inspectPostgresPrivateBridgeSource(
		ctx,
		commands,
		spec,
		name,
		created.NetworkID,
		before.ID,
	)
	if err != nil || digest != expectedDigest || before.ID != "" && strings.TrimPrefix(sourceName, "/") != before.Name {
		return "", invalidReplicationProbe()
	}
	standby := PostgresReplicationStandbyInput{Scope: spec.Scope, NetworkID: created.NetworkID,
		SourceEndpointID: before.ID, SourceAddress: spec.SourceAddress}
	if err := inspectPrivateReplicationBridgeConsumers(ctx, commands, standby, name, strings.TrimPrefix(sourceName, "/"), nil); err != nil {
		return "", err
	}
	after, err := readInterruptedPostgresBridgeAttachMembership(ctx, commands, spec, name, created)
	if err != nil || after != before {
		return "", invalidReplicationProbe()
	}
	finalDigest, finalSource, err := inspectPostgresPrivateBridgeSource(
		ctx,
		commands,
		spec,
		name,
		created.NetworkID,
		after.ID,
	)
	if err != nil || finalDigest != digest || finalSource != sourceName {
		return "", invalidReplicationProbe()
	}
	return after.ID, ctx.Err()
}

func readInterruptedPostgresBridgeAttachMembership(
	ctx context.Context,
	commands runner.Runner,
	spec PostgresReplicationPrivateBridgeSpec,
	name string,
	created PostgresReplicationCreatedPrivateBridge,
) (attachedPostgresPrivateBridgeSource, error) {
	var empty attachedPostgresPrivateBridgeSource
	network, err := readOwnedPostgresPrivateBridge(ctx, commands, spec, name, created.NetworkID)
	if err != nil || !network.Created.Equal(created.CreatedAt) {
		return empty, invalidReplicationProbe()
	}
	if len(network.Containers) == 0 {
		return empty, nil
	}
	return matchAttachedPostgresPrivateBridgeSource(spec, network)
}
