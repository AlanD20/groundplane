package composehelper

import (
	"context"
	"crypto/sha256"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresProvisionStartAction string

const (
	ManagedPostgresStartPrimary ManagedPostgresProvisionStartAction = "start_primary"
	ManagedPostgresStartProxy   ManagedPostgresProvisionStartAction = "start_proxy"
)

type ManagedPostgresProvisionStarted struct {
	Input       workexecution.Input
	AttemptID   string
	Action      ManagedPostgresProvisionStartAction
	ContainerID string
	Revision    int64
	StartedAt   time.Time
	ObservedAt  time.Time
}

// ManagedPostgresProvisionStartGrant is the durable one-use authorization
// for one exact container. Replayed grants may only observe the process.
type ManagedPostgresProvisionStartGrant struct {
	Input       workexecution.Input
	AttemptID   string
	Action      ManagedPostgresProvisionStartAction
	ContainerID string
	Revision    int64
	AdmittedAt  time.Time
	ReplayOnly  bool
	Recorded    *ManagedPostgresProvisionStarted
}

// StartManagedPostgresProvisionContainer starts exactly one captured
// container. The primary must initialize and report healthy before the
// Controller authorizes activating the stable consumer proxy.
func StartManagedPostgresProvisionContainer(
	ctx context.Context,
	commands runner.Runner,
	volumeRoot string,
	attempt workexecution.Attempt,
	identity workexecution.Identity,
	wire []byte,
	prepared ManagedPostgresDormantPreparation,
	primaryReceipt *ManagedPostgresProvisionStarted,
	grant ManagedPostgresProvisionStartGrant,
) (ManagedPostgresProvisionStarted, error) {
	var zero ManagedPostgresProvisionStarted
	if ctx == nil || commands == nil {
		return zero, invalidManagedPostgresDormant()
	}
	plan, err := backingprovision.OpenManagedPostgresProvision(attempt, identity, wire)
	if err != nil {
		return zero, err
	}
	spec, err := openManagedPostgresDormantSpec(plan)
	if err != nil {
		return zero, err
	}
	if plan.VolumeRoot != volumeRoot ||
		!validManagedProvisionStart(attempt, spec, prepared, primaryReceipt, grant, time.Now().UTC()) {
		return zero, invalidManagedPostgresDormant()
	}
	ctx, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	local := postgresRollbackAgentRunner{Runner: commands}
	inspect := func(ctx context.Context) (managedProvisionRuntime, error) {
		return inspectManagedProvisionRuntime(ctx, local, spec, prepared, *attempt.StartedAt)
	}
	return dispatchManagedProvisionStart(ctx, local, spec, grant, primaryReceipt, inspect)
}

func validManagedProvisionStart(
	attempt workexecution.Attempt,
	spec managedPostgresDormantSpec,
	prepared ManagedPostgresDormantPreparation,
	primary *ManagedPostgresProvisionStarted,
	grant ManagedPostgresProvisionStartGrant,
	now time.Time,
) bool {
	if attempt.StartedAt == nil || !now.Before(attempt.Deadline) || grant.AttemptID != attempt.ID ||
		grant.Input != attempt.Input ||
		grant.Revision <= 0 ||
		grant.AdmittedAt.Before(prepared.ObservedAt) ||
		grant.AdmittedAt.After(now) ||
		grant.AdmittedAt.IsZero() ||
		grant.AdmittedAt.Location() != time.UTC ||
		grant.Recorded != nil && !grant.ReplayOnly ||
		!validManagedProvisionPreparation(attempt, spec, prepared, grant.Revision) {
		return false
	}
	if grant.Recorded != nil {
		recorded := *grant.Recorded
		if !grant.matches(recorded) || !validManagedProvisionStartObservation(recorded, grant.AdmittedAt, now) {
			return false
		}
	}
	switch grant.Action {
	case ManagedPostgresStartPrimary:
		return primary == nil && grant.ContainerID == prepared.PrimaryContainer
	case ManagedPostgresStartProxy:
		return grant.ContainerID == prepared.ProxyContainer && primary != nil && primary.AttemptID == attempt.ID &&
			primary.Input == attempt.Input &&
			primary.Action == ManagedPostgresStartPrimary &&
			primary.ContainerID == prepared.PrimaryContainer &&
			primary.Revision > prepared.Effects[len(prepared.Effects)-1].Revision &&
			primary.Revision < grant.Revision &&
			validManagedProvisionStartObservation(*primary, prepared.ObservedAt, grant.AdmittedAt)
	default:
		return false
	}
}

func validManagedProvisionPreparation(
	attempt workexecution.Attempt,
	spec managedPostgresDormantSpec,
	prepared ManagedPostgresDormantPreparation,
	revision int64,
) bool {
	if prepared.Input != attempt.Input || prepared.ObservedAt.Before(*attempt.StartedAt) ||
		prepared.ObservedAt.Location() != time.UTC ||
		!prepared.PrimaryStorage.Valid() ||
		prepared.PrimaryConfigHash == ([sha256.Size]byte{}) ||
		prepared.ProxyConfigHash == ([sha256.Size]byte{}) ||
		!validComponentContainerID(prepared.PrimaryContainer) ||
		!validComponentContainerID(prepared.ProxyContainer) ||
		!validOwnedNetworkID(prepared.ConsumerNetwork) ||
		!validOwnedNetworkID(prepared.UpstreamNetwork) ||
		prepared.PrimaryContainer == prepared.ProxyContainer ||
		prepared.ConsumerNetwork == prepared.UpstreamNetwork {
		return false
	}
	expected := []struct {
		action ManagedPostgresDormantAction
		target string
		object string
	}{
		{ManagedPostgresConsumerBridge, spec.plan.ConsumerID, prepared.ConsumerNetwork},
		{ManagedPostgresUpstreamBridge, spec.plan.UpstreamID, prepared.UpstreamNetwork},
		{ManagedPostgresDataVolume, spec.plan.DataVolumeID, spec.data.DockerName},
		{ManagedPostgresSocketVolume, spec.plan.PrimaryID, spec.socket.DockerName()},
		{ManagedPostgresPrimaryCreate, spec.plan.PrimaryID, prepared.PrimaryContainer},
		{ManagedPostgresProxyCreate, spec.plan.ProxyID, prepared.ProxyContainer},
	}
	if len(prepared.Effects) != len(expected) {
		return false
	}
	previousRevision, previousTime := int64(0), *attempt.StartedAt
	for index, expected := range expected {
		evidence := prepared.Effects[index]
		if evidence.Effect != (ManagedPostgresDormantEffect{AttemptID: attempt.ID, Input: attempt.Input, Action: expected.action, TargetID: expected.target}) ||
			evidence.DockerID != expected.object ||
			evidence.Revision <= previousRevision ||
			evidence.Revision >= revision ||
			evidence.ObservedAt.Location() != time.UTC ||
			evidence.ObservedAt.Before(previousTime) ||
			evidence.ObservedAt.After(prepared.ObservedAt) {
			return false
		}
		previousRevision, previousTime = evidence.Revision, evidence.ObservedAt
	}
	return true
}

func validManagedProvisionStartObservation(started ManagedPostgresProvisionStarted, lower, upper time.Time) bool {
	return !started.StartedAt.IsZero() && started.StartedAt.Location() == time.UTC &&
		started.ObservedAt.Location() == time.UTC &&
		!started.StartedAt.Before(lower) &&
		!started.ObservedAt.Before(started.StartedAt) &&
		!started.ObservedAt.After(upper)
}

func (grant ManagedPostgresProvisionStartGrant) matches(started ManagedPostgresProvisionStarted) bool {
	return started.Input == grant.Input && started.AttemptID == grant.AttemptID && started.Action == grant.Action &&
		started.ContainerID == grant.ContainerID && started.Revision == grant.Revision
}

func dispatchManagedProvisionStart(ctx context.Context, commands runner.Runner, spec managedPostgresDormantSpec,
	grant ManagedPostgresProvisionStartGrant, primaryReceipt *ManagedPostgresProvisionStarted,
	inspect func(context.Context) (managedProvisionRuntime, error),
) (ManagedPostgresProvisionStarted, error) {
	var zero ManagedPostgresProvisionStarted
	observed, err := inspect(ctx)
	if err != nil {
		return zero, err
	}
	if !observed.matchesStartBoundary(spec, grant, primaryReceipt) {
		return zero, invalidManagedPostgresDormant()
	}
	var startErr error
	if !grant.ReplayOnly {
		if grant.Action == ManagedPostgresStartProxy {
			if err := confirmManagedPostgresProxyConfig(ctx, grant.ContainerID, spec.plan.Route, false); err != nil {
				return zero, err
			}
		}
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		result, err := runEntryCommand(
			ctx,
			commands,
			runner.RunCmdOpts{Name: DockerExecutable, Args: []string{"container", "start", grant.ContainerID}},
		)
		startErr = err
		if startErr == nil && strings.TrimSpace(string(result.Stdout)) != grant.ContainerID {
			startErr = invalidManagedPostgresDormant()
		}
		clear(result.Stdout)
	}
	started, err := observeManagedProvisionStart(ctx, spec, grant, primaryReceipt, inspect)
	if err != nil {
		return zero, errs.WrapJoined(errs.KindStateConflict, startErr, err)
	}
	return started, nil
}

func observeManagedProvisionStart(ctx context.Context, spec managedPostgresDormantSpec,
	grant ManagedPostgresProvisionStartGrant, primaryReceipt *ManagedPostgresProvisionStarted,
	inspect func(context.Context) (managedProvisionRuntime, error),
) (ManagedPostgresProvisionStarted, error) {
	var zero ManagedPostgresProvisionStarted
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		observed, err := inspect(ctx)
		if err != nil {
			return zero, err
		}
		grant.ReplayOnly = true
		if !observed.matchesStartBoundary(spec, grant, primaryReceipt) {
			return zero, invalidManagedPostgresDormant()
		}
		target := observed.proxy
		if grant.Action == ManagedPostgresStartPrimary {
			target = observed.primary
		}
		if grant.Action == ManagedPostgresStartProxy || managedProvisionPrimaryHealthy(observed.primary.State) {
			started := ManagedPostgresProvisionStarted{
				Input:       grant.Input,
				AttemptID:   grant.AttemptID,
				Action:      grant.Action,
				ContainerID: target.ID,
				Revision:    grant.Revision,
				StartedAt:   target.State.StartedAt.UTC(),
				ObservedAt:  time.Now().UTC(),
			}
			if grant.Recorded != nil {
				started.ObservedAt = grant.Recorded.ObservedAt
				if started != *grant.Recorded {
					return zero, invalidManagedPostgresDormant()
				}
			}
			return started, ctx.Err()
		}
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-ticker.C:
		}
	}
}

func managedProvisionPrimaryHealthy(state *dormantPostgresState) bool {
	return state != nil && state.Health != nil && state.Health.Status == "healthy"
}
