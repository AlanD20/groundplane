package composehelper

import (
	"context"
	"net/netip"
	"path/filepath"
	"time"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func checkInterruptedPostgresStandbyVolumeCustody(ctx context.Context, commands runner.Runner,
	input PostgresReplicationStandbyInterruptionInput, runtime privatePostgresStandbyInspection,
) (bool, error) {
	return checkInterruptedPostgresPrivateVolumeCustody(ctx, commands, input, runtime, false)
}

func checkInterruptedPostgresPrivateVolumeCustody(ctx context.Context, commands runner.Runner,
	input PostgresReplicationStandbyInterruptionInput, runtime privatePostgresStandbyInspection, promoted bool,
) (bool, error) {
	return checkInterruptedPostgresPrivateMountCustody(ctx, commands, input, runtime, promoted, false)
}

func checkInterruptedPostgresPrivateMountCustody(ctx context.Context, commands runner.Runner,
	input PostgresReplicationStandbyInterruptionInput, runtime privatePostgresStandbyInspection, promoted, adopted bool,
) (bool, error) {
	standby, storage, placement := input.Bridge.Standby, input.Storage, input.Create.Preflight.Placement
	parent, err := environmentpath.Derive(
		standby.Scope.VolumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: standby.Scope.Plan.BackingProject, EnvironmentID: standby.Scope.Plan.Environment},
	)
	if err != nil || storage.SeedExecutor == nil ||
		storage.AccessStage.Directory != filepath.Join(parent, placement.AccessVolume) ||
		storage.AccessStage.Storage != placement.AccessStorage ||
		!workexecution.SameAssignment(storage.SeedRequest.Attempt, standby.Scope.Attempt) ||
		storage.SeedRequest.SlotReceipt != standby.SlotReceipt {
		return false, invalidReplicationProbe()
	}
	if err := confirmInterruptedPostgresStandbyAccessFiles(ctx, input); err != nil {
		return false, err
	}
	if !adopted {
		confirmSeed := storage.SeedExecutor.ConfirmInterruptedReplicationSeedForStandby
		if promoted {
			confirmSeed = storage.SeedExecutor.ConfirmInterruptedPromotedReplicationSeed
		}
		if err := confirmSeed(ctx, storage.SeedRequest, storage.SeedStage, standby.Seed); err != nil {
			return false, err
		}
	}
	state := runtime.Status
	if runtime.ContainerID == "" {
		state = "created"
	}
	if err := confirmPostgresReplicationVolumeConsumers(ctx, commands, placement.StageVolume,
		standby.Seed.Launch.HelperContainerID, runtime.ContainerID, state); err != nil {
		return false, err
	}
	volume, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{
			"volume",
			"ls",
			"--quiet",
			"--filter",
			"name=" + placement.AccessVolume,
		}, CaptureLimitBytes: 4096})
	defer clear(volume.Stdout)
	if err != nil {
		return false, err
	}
	access := len(volume.Stdout) != 0
	if access {
		if string(volume.Stdout) != placement.AccessVolume+"\n" {
			return false, invalidReplicationProbe()
		}
		if err := confirmPostgresReplicationAccessVolume(ctx, commands, standby.Scope.Attempt.ID, storage.AccessStage, input.Create); err != nil {
			return false, err
		}
	} else if runtime.ContainerID != "" {
		return false, invalidReplicationProbe()
	}
	if err := confirmPostgresReplicationVolumeConsumers(ctx, commands, placement.AccessVolume, "", runtime.ContainerID, state); err != nil {
		return false, err
	}
	return access, nil
}

func attestInterruptedPostgresStandbyBridge(ctx context.Context, commands runner.Runner,
	input PostgresReplicationPrivateBridge, runtime privatePostgresStandbyInspection,
) error {
	standby := input.Standby
	standby.ContainerID = runtime.ContainerID
	read := func(ctx context.Context) (postgresPrivateBridgeCapture, error) {
		return readInterruptedPostgresStandbyBridge(ctx, commands, input, runtime)
	}
	before, err := read(ctx)
	if err != nil {
		return err
	}
	var expected *privatePostgresStandbyInspection
	if runtime.ContainerID != "" {
		expected = &runtime
	}
	if err := inspectPrivateReplicationBridgeConsumers(ctx, commands, standby, standby.Network, before.SourceName, expected); err != nil {
		return err
	}
	after, err := read(ctx)
	if err != nil || before != after || ctx.Err() != nil {
		return invalidReplicationProbe()
	}
	return nil
}

func readInterruptedPostgresStandbyBridge(ctx context.Context, commands runner.Runner,
	input PostgresReplicationPrivateBridge, runtime privatePostgresStandbyInspection,
) (postgresPrivateBridgeCapture, error) {
	var zero postgresPrivateBridgeCapture
	standby := input.Standby
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"network", "inspect", "--format", "{{json .}}", standby.NetworkID}})
	defer clear(result.Stdout)
	if err != nil {
		return zero, err
	}
	actual, err := matchOwnedPostgresPrivateBridge(
		result.Stdout,
		input.spec(),
		standby.NetworkID,
		standby.Network,
		time.Now(),
	)
	if err != nil {
		return zero, err
	}
	count := 1
	if runtime.running() {
		count++
		candidate := actual.Containers[runtime.ContainerID]
		if candidate.Name != privatePostgresStandbyName(standby) ||
			candidate.EndpointID != runtime.Endpoint.EndpointID ||
			candidate.IPv6Address != "" ||
			candidate.IPv4Address != netip.PrefixFrom(standby.StandbyAddress, input.Subnet.Bits()).String() {
			return zero, invalidReplicationProbe()
		}
	}
	source := actual.Containers[standby.Scope.Source.Target.ContainerID]
	if len(actual.Containers) != count || source.Name == "" || source.EndpointID != standby.SourceEndpointID ||
		source.IPv6Address != "" ||
		source.IPv4Address != netip.PrefixFrom(standby.SourceAddress, input.Subnet.Bits()).String() {
		return zero, invalidReplicationProbe()
	}
	return postgresPrivateBridgeCapture{SourceName: source.Name, CreatedAt: actual.Created.UTC()}, nil
}
