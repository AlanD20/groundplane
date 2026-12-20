package composehelper

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

type PostgresReplicationStandbyInterruptionInput struct {
	Bridge          PostgresReplicationPrivateBridge
	Storage         PostgresReplicationStandbyStorage
	TLS             backingchange.PostgresReplicationTLSProof
	Create          backingchange.PostgresReplicationStandbyCreateGrant
	Created         backingchange.PostgresReplicationStandbyCreatedObservation
	CreatedRevision int64
	Launch          PostgresReplicationStandbyAdmission
	LaunchExpiresAt time.Time
	Startup         backingchange.PostgresReplicationStandbyObservation
	StartupRevision int64
	Actor           workexecution.Identity
}

// ObserveInterruptedPostgresReplicationStandby reads a stable image of the
// exact private runtime under the replacement's claim. It does not need the
// candidate to be responsive, and confers no authority to operate it.
func ObserveInterruptedPostgresReplicationStandby(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationStandbyInterruptionInput,
	confirmClaim func(context.Context) error,
) (_ backingchange.PostgresReplicationStandbyRecoveryObservation, resultErr error) {
	var zero backingchange.PostgresReplicationStandbyRecoveryObservation
	standby := input.Bridge.Standby
	if ctx == nil || commands == nil || confirmClaim == nil || !input.valid(time.Now().UTC()) {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	fence, err := backingfence.New(standby.Scope.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() { resultErr = errors.Join(resultErr, fence.Close()) }()
	attest := func(ctx context.Context) error {
		if err := confirmClaim(ctx); err != nil {
			return err
		}
		return attestPostgresSlotSourceWithSeed(
			ctx,
			commands,
			standby.Scope,
			fence.Inspect,
			standby.Seed.Launch.HelperContainerID,
		)
	}
	observe := func(ctx context.Context) (privatePostgresStandbyInspection, bool, error) {
		runtime, err := readInterruptedPostgresStandbyContainer(ctx, commands, standby, input.Created.ContainerID)
		if err != nil {
			return privatePostgresStandbyInspection{}, false, err
		}
		access, err := checkInterruptedPostgresStandbyVolumeCustody(ctx, commands, input, runtime)
		return runtime, access, err
	}
	return observeInterruptedPostgresStandby(
		ctx,
		input,
		attest,
		observe,
		func(ctx context.Context, runtime privatePostgresStandbyInspection) error {
			return attestInterruptedPostgresStandbyBridge(ctx, commands, input.Bridge, runtime)
		},
	)
}

func observeInterruptedPostgresStandby(ctx context.Context, input PostgresReplicationStandbyInterruptionInput,
	attest func(context.Context) error,
	observe func(context.Context) (privatePostgresStandbyInspection, bool, error),
	bridge func(context.Context, privatePostgresStandbyInspection) error,
) (backingchange.PostgresReplicationStandbyRecoveryObservation, error) {
	var zero backingchange.PostgresReplicationStandbyRecoveryObservation
	if err := attest(ctx); err != nil {
		return zero, err
	}
	first, access, err := observe(ctx)
	if err != nil {
		return zero, err
	}
	if err := bridge(ctx, first); err != nil {
		return zero, err
	}
	if err := attest(ctx); err != nil {
		return zero, err
	}
	last, finalAccess, err := observe(ctx)
	if err != nil || last != first || finalAccess != access || ctx.Err() != nil {
		return zero, invalidReplicationProbe()
	}
	return classifyInterruptedPostgresStandby(input, last, finalAccess, time.Now().UTC())
}

func readInterruptedPostgresStandbyContainer(
	ctx context.Context,
	commands runner.Runner,
	standby PostgresReplicationStandbyInput,
	knownID string,
) (privatePostgresStandbyInspection, error) {
	var zero privatePostgresStandbyInspection
	byName, err := listExactInterruptedPostgresStandby(ctx, commands, "name=^/"+privatePostgresStandbyName(standby)+"$")
	if err != nil {
		return zero, err
	}
	if knownID != "" {
		byID, err := listExactInterruptedPostgresStandby(ctx, commands, "id="+knownID)
		if err != nil || byID != byName || byID != "" && byID != knownID {
			return zero, invalidReplicationProbe()
		}
	}
	if byName == "" {
		return zero, nil
	}
	standby.ContainerID = byName
	if !standby.valid() {
		return zero, invalidReplicationProbe()
	}
	return inspectPrivatePostgresStandbyLifecycle(ctx, commands, standby, byName, true)
}

func listExactInterruptedPostgresStandby(ctx context.Context, commands runner.Runner, filter string) (string, error) {
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{
			"container",
			"ls",
			"--all",
			"--no-trunc",
			"--quiet",
			"--filter",
			filter,
		}, CaptureLimitBytes: 1024})
	defer clear(result.Stdout)
	if err != nil || len(result.Stdout) == 0 {
		return "", err
	}
	id, ok := strings.CutSuffix(string(result.Stdout), "\n")
	if !ok || !validReplicationDockerID(id) {
		return "", invalidReplicationProbe()
	}
	return id, nil
}
