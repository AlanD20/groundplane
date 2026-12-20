package composehelper

import (
	"context"
	"encoding/json"
	"maps"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RetirePostgresReplicationOriginal stops the exact isolated source under a
// fresh admission. A replay only reads the retained runtime and its storage.
func RetirePostgresReplicationOriginal(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationServingCreateInput,
	start executionplan.PostgresReplicationServingStartGrant,
	running executionplan.PostgresReplicationServingStarted,
	enabled backingchange.Receipt,
	grant executionplan.PostgresReplicationOriginalRetirementGrant,
) (_ executionplan.PostgresReplicationOriginalRetired, resultErr error) {
	var zero executionplan.PostgresReplicationOriginalRetired
	fence := input.Private.Fence
	scope := fence.Probe.Standby.Scope
	pair, err := fence.Probe.open(backingchange.EnableCandidate)
	activated, startErr := running.Reference(start, input.TransferGrant.Shutdown)
	generation, generationErr := start.Created.Candidate.Generation()
	isolation, isolationErr := grant.Basis.Fence.Reference()
	serving := grant.Basis.Serving
	original := grant.Basis.Fence.Intent.Original
	if ctx == nil || commands == nil || err != nil || startErr != nil || generationErr != nil || isolationErr != nil ||
		pair.Plan.Operation != backingchange.ChangeRuntime || fence.ConfirmClaim == nil || grant.Validate() != nil ||
		grant.Basis.Fence != input.Private.Isolation || grant.Basis.Fence.Intent != fence.Intent ||
		len(
			pair.Cutover.Receipts,
		) != 3 || pair.Cutover.Receipts[1].Proof != isolation || *pair.Cutover.Pending != start.Effect ||
		original.Target != pair.Source.Target ||
		original.Storage != backingchange.PostgresStorageIdentity(pair.Source.Data) ||
		enabled.Effect != start.Effect || enabled.Observed != generation || enabled.Proof != activated ||
		serving.Candidate.Prepared != start.Created.Candidate || !serving.Candidate.StartedAt.Equal(running.StartedAt) ||
		serving.Candidate.Network != running.Network || serving.Candidate.NetworkID != running.NetworkID ||
		serving.Candidate.EndpointID != running.EndpointID || serving.Candidate.Address != running.Address.String() ||
		grant.AdmittedAt.After(time.Now()) {
		return zero, invalidReplicationProbe()
	}
	if pair.Plan.Mode == backingchange.Managed {
		if input.Managed == nil {
			return zero, invalidReplicationProbe()
		}
		reference, err := input.Managed.Reference(pair.Plan)
		if err != nil || reference != input.ManagedInput || input.Managed.HostID != scope.Attempt.Executor.HostID ||
			executionplan.ValidateManagedPostgresCandidateNetwork(serving.Candidate, *input.Managed) != nil {
			return zero, invalidReplicationProbe()
		}
	} else if pair.Plan.Mode != backingchange.Direct || input.Managed != nil || input.ManagedInput != (workexecution.Input{}) {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	executor, err := backingfence.New(scope.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	if !grant.Replay {
		deadline := grant.ExpiresAt
		if scope.Attempt.Deadline.Before(deadline) {
			deadline = scope.Attempt.Deadline
		}
		dispatchCtx, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		health, err := ObservePostgresReplicationServingHealth(dispatchCtx, commands, input, start, running, enabled)
		if err != nil {
			return zero, err
		}
		if health.Candidate != serving.Candidate || health.ServerVersion != serving.ServerVersion ||
			!health.PostmasterStartedAt.Equal(
				serving.PostmasterStartedAt,
			) || health.ObservedAt.Before(grant.AdmittedAt) {
			return zero, invalidReplicationProbe()
		}
		source, err := executor.Inspect(dispatchCtx, original.Target)
		if err != nil || source.Status != backingfence.Running || !source.RestartDisabled {
			return zero, invalidReplicationProbe()
		}
		if err := fence.ConfirmClaim(dispatchCtx, scope.Attempt); err != nil {
			return zero, err
		}
		if err := dispatchCtx.Err(); err != nil {
			return zero, err
		}
		// PostgreSQL handles SIGINT as fast, checkpointed shutdown. Readback
		// resolves an uncertain Docker reply without another signal.
		result, _ := runEntryCommand(dispatchCtx, commands, runner.RunCmdOpts{Name: DockerExecutable,
			Args: []string{
				"container",
				"kill",
				"--signal=SIGINT",
				original.Target.ContainerID,
			}, CaptureLimitBytes: 1024})
		clear(result.Stdout)
	}
	before, err := waitForPostgresReplicationOriginalExit(ctx, executor.Inspect, grant)
	if err != nil {
		return zero, err
	}
	if err := inspectRetiredPostgresReplicationTopology(ctx, commands, input, pair, grant); err != nil {
		return zero, err
	}
	after, err := executor.Inspect(ctx, original.Target)
	if err != nil || after != before {
		return zero, invalidReplicationProbe()
	}
	if err := fence.ConfirmClaim(ctx, scope.Attempt); err != nil {
		return zero, err
	}
	result := executionplan.PostgresReplicationOriginalRetired{
		GrantRevision: grant.Revision,
		ContainerID:   after.ContainerID,
		Storage:       original.Storage,
		StartedAt:     after.StartedAt.UTC(),
		FinishedAt:    after.FinishedAt.UTC(),
		ObservedAt:    time.Now().UTC(),
		RestartPolicy: backingchange.RestartPolicy{Name: "no"},
		ExitedCleanly: true,
	}
	if err := result.Validate(grant); err != nil {
		return zero, err
	}
	return result, ctx.Err()
}

func waitForPostgresReplicationOriginalExit(ctx context.Context,
	inspect func(context.Context, backingchange.FenceTarget) (backingfence.Observation, error),
	grant executionplan.PostgresReplicationOriginalRetirementGrant,
) (backingfence.Observation, error) {
	var zero backingfence.Observation
	target := grant.Basis.Fence.Intent.Original.Target
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-timer.C:
		}
		observed, err := inspect(ctx, target)
		if err != nil {
			return zero, err
		}
		if !observed.RestartDisabled {
			return zero, invalidReplicationProbe()
		}
		if observed.Status == backingfence.Exited && observed.ExitCode == 0 &&
			!observed.FinishedAt.Before(grant.AdmittedAt) && observed.FinishedAt.Before(grant.ExpiresAt) {
			return observed, nil
		}
		if observed.Status != backingfence.Running || !time.Now().Before(grant.ExpiresAt) {
			return zero, invalidReplicationProbe()
		}
		timer.Reset(150 * time.Millisecond)
	}
}

func inspectRetiredPostgresReplicationTopology(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationServingCreateInput,
	pair postgresReplicationPair,
	grant executionplan.PostgresReplicationOriginalRetirementGrant,
) error {
	fence := input.Private.Fence
	standby := fence.Probe.Standby
	original := grant.Basis.Fence.Intent.Original
	data, err := InspectPostgresRetainedData(ctx, standby.Scope.VolumeRoot, original.Target)
	if err != nil || backingchange.PostgresStorageIdentity(data) != original.Storage {
		return invalidReplicationProbe()
	}
	if err := confirmPostgresReplicationVolumeConsumers(ctx, commands, "gp_vol_"+strings.ToLower(original.Target.DataVolumeID),
		original.Target.ContainerID, "", ""); err != nil {
		return err
	}
	if err := readPostgresWriterFenceServingNetwork(ctx, commands, pair, fence.Intent.Binding, false); err != nil {
		return err
	}
	if input.Managed != nil {
		consumer := fence.Intent.Binding
		consumer.Mode = backingchange.Direct
		consumer.Serving.Network = input.Managed.ConsumerNetwork.ID
		consumer.Serving.NetworkID = input.Managed.ConsumerNetwork.DockerID
		if err := readPostgresWriterFenceServingNetwork(ctx, commands, pair, consumer, false); err != nil {
			return err
		}
	}
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"network", "inspect", "--format", "{{json .}}", pair.NetworkID}})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	var network postgresPrivateBridgeDockerView
	labels := postgresPrivateBridgeLabels(
		PostgresReplicationPrivateBridgeSpec{Scope: standby.Scope, Network: standby.Network},
	)
	if json.Unmarshal(result.Stdout, &network) != nil || network.ID != pair.NetworkID || network.Name != pair.Network ||
		network.Scope != "local" || network.Driver != "bridge" || !network.Internal || network.Ingress ||
		network.ConfigOnly || network.ConfigFrom.Network != "" || !isolatedPostgresPrivateBridge(network.Options) ||
		!maps.Equal(network.Labels, labels) || len(network.Containers) != 0 {
		return invalidReplicationProbe()
	}
	return ctx.Err()
}
