package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ManagedPostgresRollbackPreflight comes from the authenticated successful
// forward cutover and its retained-original fence or retirement receipt. The
// caller must hold the exclusive Backing Service lifecycle claim throughout
// the read.
type ManagedPostgresRollbackPreflight struct {
	HostID           string
	VolumeRoot       string
	ForwardOperation backingchange.Operation
	Retirement       backingchange.ManagedPostgresRollbackRetirement
	Current          backingchange.ManagedPostgresTopology
	Original         backingchange.ManagedPostgresTopology
	OriginalFence    backingfence.Observation
	OriginalStorage  backingchange.PostgresStorageIdentity
}

type ManagedPostgresRollbackPreflightObservation struct {
	Current         backingfence.Observation
	Original        backingfence.Observation
	CurrentStorage  backingchange.PostgresStorageIdentity
	OriginalStorage backingchange.PostgresStorageIdentity
	EnvoyReadback   []byte
	ObservedAt      time.Time
}

// InspectManagedPostgresRollback proves that the original remains cleanly
// stopped and restart-disabled while the known replacement owns the only
// upstream address used by the stable consumer listener.
func InspectManagedPostgresRollback(ctx context.Context, commands runner.Runner, input ManagedPostgresRollbackPreflight,
) (result ManagedPostgresRollbackPreflightObservation, resultErr error) {
	if ctx == nil || commands == nil || validateManagedPostgresRollbackPreflight(input) != nil {
		return result, invalidManagedPostgresRollbackPreflight()
	}
	engine, err := backingfence.New(input.VolumeRoot)
	if err != nil {
		return result, err
	}
	defer func() {
		if err := engine.Close(); err != nil {
			clear(result.EnvoyReadback)
			result = ManagedPostgresRollbackPreflightObservation{}
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	proxy, err := backingproxy.New(commands)
	if err != nil {
		return result, err
	}
	defer func() {
		if err := proxy.Close(); err != nil {
			clear(result.EnvoyReadback)
			result = ManagedPostgresRollbackPreflightObservation{}
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	return inspectManagedPostgresRollback(ctx, input, managedPostgresRollbackReadback{
		container: engine.Inspect,
		storage: func(ctx context.Context, target backingchange.FenceTarget) (PostgresDataIdentity, error) {
			return InspectPostgresRetainedData(ctx, input.VolumeRoot, target)
		},
		endpoint: func(ctx context.Context, current backingchange.ManagedPostgresTopology) ([]byte, error) {
			if input.ForwardOperation == backingchange.ChangeRuntime {
				return proxy.ObservePostgresReplicationRollbackTopology(
					ctx,
					current,
					input.Original,
					input.OriginalFence.FinishedAt,
					input.Retirement,
				)
			}
			return proxy.ObservePostgresRollbackTopology(ctx, current, input.Original, input.OriginalFence.FinishedAt)
		},
	})
}

func validateManagedPostgresRollbackPreflight(input ManagedPostgresRollbackPreflight) error {
	prior, current, fence := input.Original, input.Current, input.OriginalFence
	_, priorErr := prior.Reference(prior.Primary.AppliedPlanID)
	_, currentErr := current.Reference(current.Primary.AppliedPlanID)
	if priorErr != nil || currentErr != nil || environmentpath.ValidateRoot(input.VolumeRoot) != nil ||
		prior.HostID != input.HostID || current.HostID != input.HostID || prior.ServiceID != current.ServiceID ||
		prior.Primary.ProjectID != current.Primary.ProjectID || prior.Primary.EnvironmentID != current.Primary.EnvironmentID ||
		prior.Primary.ContainerID == current.Primary.ContainerID || prior.Primary.ServiceID == current.Primary.ServiceID ||
		prior.Primary.DataVolumeID == current.Primary.DataVolumeID || prior.Primary.DataVolumeKey == current.Primary.DataVolumeKey ||
		prior.PrimaryStorage == current.PrimaryStorage || prior.PrimaryStorage != input.OriginalStorage ||
		prior.PrimaryArtifactID == current.PrimaryArtifactID || prior.PrimaryEndpointID == current.PrimaryEndpointID ||
		!current.FollowsManagedHead(prior) ||
		prior.Proxy != current.Proxy || prior.ConsumerNetwork != current.ConsumerNetwork ||
		prior.ConsumerEndpointID != current.ConsumerEndpointID || prior.ConsumerIP != current.ConsumerIP ||
		prior.UpstreamNetwork != current.UpstreamNetwork || prior.UpstreamSubnet != current.UpstreamSubnet ||
		prior.ProxyUpstreamEndpointID != current.ProxyUpstreamEndpointID || prior.ProxyUpstreamIP != current.ProxyUpstreamIP ||
		prior.Route.Generation+1 != current.Route.Generation || prior.Route.ReleaseID == current.Route.ReleaseID ||
		prior.Route.Upstream != current.SpareIP || prior.SpareIP != current.Route.Upstream ||
		fence.ContainerID != prior.Primary.ContainerID || fence.Status != backingfence.Exited || !fence.Fenced() || fence.ExitCode != 0 ||
		!fence.StartedAt.Equal(prior.Primary.StartedAt) || fence.FinishedAt.Before(prior.ObservedAt) ||
		input.ForwardOperation != backingchange.ChangeRuntime &&
			(!input.ForwardOperation.ReplacesFromRecoveryPoint() || fence.FinishedAt.After(current.Primary.StartedAt)) {
		return invalidManagedPostgresRollbackPreflight()
	}
	return nil
}

type managedPostgresRollbackReadback struct {
	container func(context.Context, backingchange.FenceTarget) (backingfence.Observation, error)
	storage   func(context.Context, backingchange.FenceTarget) (PostgresDataIdentity, error)
	endpoint  func(context.Context, backingchange.ManagedPostgresTopology) ([]byte, error)
}

func inspectManagedPostgresRollback(ctx context.Context, input ManagedPostgresRollbackPreflight,
	read managedPostgresRollbackReadback,
) (ManagedPostgresRollbackPreflightObservation, error) {
	var zero ManagedPostgresRollbackPreflightObservation
	before, err := readManagedPostgresRollbackPair(ctx, input, read)
	if err != nil {
		return zero, err
	}
	current := input.Current
	// The installed observer independently verifies the current map and adds
	// its own observation, without using the earlier publication timestamp.
	current.ObservedAt = time.Time{}
	envoy, err := read.endpoint(ctx, current)
	if err != nil {
		return zero, err
	}
	after, err := readManagedPostgresRollbackPair(ctx, input, read)
	if err != nil || before != after {
		clear(envoy)
		if err != nil {
			return zero, err
		}
		return zero, invalidManagedPostgresRollbackPreflight()
	}
	if err := ctx.Err(); err != nil {
		clear(envoy)
		return zero, err
	}
	observedAt := time.Now().UTC()
	if after.original.FinishedAt.After(observedAt) {
		clear(envoy)
		return zero, invalidManagedPostgresRollbackPreflight()
	}
	return ManagedPostgresRollbackPreflightObservation{
		Current: after.current, Original: after.original, CurrentStorage: after.currentStorage,
		OriginalStorage: after.originalStorage, EnvoyReadback: envoy, ObservedAt: observedAt,
	}, nil
}

type managedPostgresRollbackPair struct {
	current, original               backingfence.Observation
	currentStorage, originalStorage backingchange.PostgresStorageIdentity
}

func readManagedPostgresRollbackPair(ctx context.Context, input ManagedPostgresRollbackPreflight,
	read managedPostgresRollbackReadback,
) (managedPostgresRollbackPair, error) {
	var zero managedPostgresRollbackPair
	original, err := read.container(ctx, input.Original.Primary)
	if err != nil {
		return zero, err
	}
	if !isRecordedPostgresRollbackOriginal(original, input.Original.Primary, PostgresRollbackOriginal{
		StoppedAt: input.OriginalFence.FinishedAt,
	}) {
		return zero, invalidManagedPostgresRollbackPreflight()
	}
	current, err := read.container(ctx, input.Current.Primary)
	if err != nil {
		return zero, err
	}
	target := input.Current.Primary
	if current.ContainerID != target.ContainerID || current.Status != backingfence.Running ||
		!current.StartedAt.Equal(target.StartedAt) || current.RestartDisabled != (target.RestartPolicy.Name == "no") {
		return zero, invalidManagedPostgresRollbackPreflight()
	}
	originalStorage, err := read.storage(ctx, input.Original.Primary)
	if err != nil {
		return zero, err
	}
	currentStorage, err := read.storage(ctx, target)
	if err != nil {
		return zero, err
	}
	if backingchange.PostgresStorageIdentity(originalStorage) != input.OriginalStorage ||
		backingchange.PostgresStorageIdentity(currentStorage) != input.Current.PrimaryStorage {
		return zero, invalidManagedPostgresRollbackPreflight()
	}
	return managedPostgresRollbackPair{
		current: current, original: original, currentStorage: backingchange.PostgresStorageIdentity(currentStorage),
		originalStorage: backingchange.PostgresStorageIdentity(originalStorage),
	}, nil
}

func invalidManagedPostgresRollbackPreflight() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL rollback requires its exact retained clean-stop and currently serving endpoint",
	)
}
