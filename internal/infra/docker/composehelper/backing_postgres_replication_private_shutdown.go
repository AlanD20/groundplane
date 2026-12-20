package composehelper

import (
	"context"
	"crypto/sha256"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ShutdownPostgresPrivateStandby leaves the private runtime and volume in
// place. Reconciliation can only observe an already admitted shutdown.
func ShutdownPostgresPrivateStandby(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationPrivatePromotion,
	storage PostgresReplicationStandbyStorage,
	grant backingchange.PostgresReplicationPrivateShutdownGrant,
) (report backingchange.PostgresReplicationPrivateShutdownObservation, resultErr error) {
	var zero backingchange.PostgresReplicationPrivateShutdownObservation
	pair, err := input.open()
	standby, verified := input.Fence.Probe.Standby, input.Intent.Standby
	if ctx == nil || commands == nil || err != nil || input.Fence.ConfirmClaim == nil || grant.Validate() != nil ||
		grant.Promotion.Intent != input.Intent || grant.AdmittedAt.After(time.Now()) || grant.ExpiresAt.After(standby.Scope.Attempt.Deadline) {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := input.bounded(ctx)
	defer cancel()
	if !grant.Replay {
		launch, expire := context.WithDeadline(ctx, grant.ExpiresAt)
		err := signalPromotedPostgresShutdown(launch, commands, input, pair, grant.Promotion)
		expire()
		if err != nil {
			return zero, err
		}
	}
	stopped, err := waitForPrivatePostgresShutdown(ctx, commands, standby, verified, grant)
	if err != nil {
		return zero, err
	}
	executor, err := backingfence.New(standby.Scope.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			report, resultErr = zero, errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	attest := func() error {
		if err := storage.SeedExecutor.ConfirmPromotedReplicationSeed(ctx, storage.SeedRequest, storage.SeedStage, standby.Seed); err != nil {
			return err
		}
		return confirmStoppedPrivatePostgres(ctx, commands, input.Fence, pair, executor, storage, stopped)
	}
	if err := attest(); err != nil {
		return zero, err
	}
	checkpoint, control, err := readPrivatePostgresShutdownControl(ctx, commands, standby)
	if err != nil {
		return zero, err
	}
	if err := attest(); err != nil {
		return zero, err
	}
	promotion, err := grant.Promotion.Reference()
	if err != nil {
		return zero, err
	}
	report = backingchange.PostgresReplicationPrivateShutdownObservation{
		GrantRevision:     grant.Revision,
		PromotionEvidence: promotion,
		StartedAt:         stopped.StartedAt.UTC(),
		FinishedAt:        stopped.FinishedAt.UTC(),
		ObservedAt:        time.Now().UTC(),
		ControlSHA256:     control,
		Checkpoint:        checkpoint,
	}
	if err := report.Validate(grant); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return report, nil
}

func confirmStoppedPrivatePostgres(
	ctx context.Context,
	commands runner.Runner,
	fence PostgresReplicationWriterFence,
	pair postgresReplicationPair,
	executor *backingfence.Executor,
	storage PostgresReplicationStandbyStorage,
	stopped privatePostgresStandbyInspection,
) error {
	standby, verified := fence.Probe.Standby, fence.Probe.Verified
	latest, err := inspectPrivatePostgresStandby(ctx, commands, standby)
	if err != nil || latest != stopped || !latest.cleanlyExited() ||
		!latest.CreatedAt.Equal(verified.Created.CreatedAt) ||
		!latest.StartedAt.Equal(verified.Observation.StartedAt) {
		return invalidReplicationProbe()
	}
	if err := storage.confirmVolumeConsumers(ctx, commands, standby, verified.Created.Placement, stopped.ContainerID, "exited"); err != nil {
		return err
	}
	if err := fence.inspect(ctx, commands, pair, executor, false, &stopped); err != nil {
		return err
	}
	return confirmPostgresReplicationWriterCensus(
		ctx,
		pair,
		func(ctx context.Context, id string, kind replicationQuery) ([]byte, error) {
			return runPostgresReplicationQuery(ctx, commands, id, kind)
		},
	)
}

func signalPromotedPostgresShutdown(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationPrivatePromotion,
	pair postgresReplicationPair,
	promotion backingchange.PostgresReplicationPrivatePromotionObservation,
) error {
	effects, err := input.effects(ctx, commands)
	if err != nil {
		return err
	}
	identity, parent, fork, err := effects.finish(ctx)
	if err != nil || !meetsPostgresReplicationFloor(identity, promotion.Promoted) ||
		parent != promotion.ParentTimeline ||
		fork != promotion.ForkLSN {
		return invalidReplicationProbe()
	}
	standby := input.Fence.Probe.Standby
	if err := input.Fence.ConfirmClaim(ctx, standby.Scope.Attempt); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	dispatchPrivatePostgresShutdownSignal(ctx, commands, pair.Candidate.Target.ContainerID)
	return nil
}

func dispatchPrivatePostgresShutdownSignal(ctx context.Context, commands runner.Runner, id string) {
	// SIGINT requests a fast checkpointed shutdown without a force-kill fallback.
	// Losing the Docker response does not authorize dispatching the signal again.
	result, _ := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "kill", "--signal=SIGINT", id}, CaptureLimitBytes: 1024})
	clear(result.Stdout)
	clear(result.Stderr)
}

func waitForPrivatePostgresShutdown(
	ctx context.Context,
	commands runner.Runner,
	standby PostgresReplicationStandbyInput,
	verified backingchange.PostgresReplicationVerifiedStandby,
	grant backingchange.PostgresReplicationPrivateShutdownGrant,
) (privatePostgresStandbyInspection, error) {
	var zero privatePostgresStandbyInspection
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-timer.C:
		}
		state, err := inspectPrivatePostgresStandby(ctx, commands, standby)
		if err != nil || !state.CreatedAt.Equal(verified.Created.CreatedAt) ||
			!state.StartedAt.Equal(verified.Observation.StartedAt) {
			return zero, invalidReplicationProbe()
		}
		if state.cleanlyExited() && !state.FinishedAt.Before(grant.AdmittedAt) && !state.FinishedAt.After(time.Now()) {
			return state, nil
		}
		if !state.running() {
			return zero, invalidReplicationProbe()
		}
		timer.Reset(150 * time.Millisecond)
	}
}

func readPrivatePostgresShutdownControl(
	ctx context.Context,
	commands runner.Runner,
	standby PostgresReplicationStandbyInput,
) (postgres16protocol.ReplicationIdentity, [sha256.Size]byte, error) {
	mount := "type=volume,source=" + standby.Seed.Launch.StageVolume + ",target=" + privateStandbyDataMount + ",readonly,volume-nocopy"
	return readPrivatePostgresControlDirectory(ctx, commands, standby.ImageID, mount, privateStandbyData)
}

func readPrivatePostgresControlDirectory(ctx context.Context, commands runner.Runner, image, mount, directory string,
) (postgres16protocol.ReplicationIdentity, [sha256.Size]byte, error) {
	var zero postgres16protocol.ReplicationIdentity
	const captureLimit = 16 * 1024
	result, err := commands.Run(ctx, runner.RunCmdOpts{Name: DockerExecutable, Dir: WorkDirectory,
		Env: append(
			slices.Clone(fixedEnvironment),
			"LC_ALL=C",
		), ReplaceEnv: true, CaptureLimitBytes: captureLimit, Timeout: 10 * time.Second,
		Args: []string{"container", "run", "--rm", "--pull=never", "--network=none", "--read-only", "--user=70:70",
			"--cap-drop=ALL", "--security-opt=no-new-privileges", "--pids-limit=64", "--log-driver=none", "--no-healthcheck", "--env=LC_ALL=C",
			"--mount=" + mount, "--entrypoint=/usr/local/bin/pg_controldata", image, directory}})
	defer clear(result.Stdout)
	defer clear(result.Stderr)
	if ctx.Err() != nil || err != nil || result.ExitCode != 0 || len(result.Stderr) > 0 ||
		len(result.Stdout) >= captureLimit {
		return zero, [sha256.Size]byte{}, invalidReplicationProbe()
	}
	checkpoint, err := parsePrivatePostgresShutdownControl(string(result.Stdout))
	if err != nil {
		return zero, [sha256.Size]byte{}, err
	}
	return checkpoint, sha256.Sum256(result.Stdout), nil
}

func parsePrivatePostgresShutdownControl(output string) (postgres16protocol.ReplicationIdentity, error) {
	const (
		stateKey    = "Database cluster state"
		systemKey   = "Database system identifier"
		timelineKey = "Latest checkpoint's TimeLineID"
		locationKey = "Latest checkpoint location"
	)
	values := make(map[string]string, 4)
	for line := range strings.SplitSeq(output, "\n") {
		key, value, found := strings.Cut(line, ":")
		if !found || key != stateKey && key != systemKey && key != timelineKey && key != locationKey {
			continue
		}
		if _, present := values[key]; present {
			return postgres16protocol.ReplicationIdentity{}, invalidReplicationProbe()
		}
		values[key] = strings.TrimSpace(value)
	}
	timeline, err := strconv.ParseUint(values[timelineKey], 10, 32)
	checkpoint := postgres16protocol.ReplicationIdentity{
		SystemID: values[systemKey],
		Timeline: uint32(timeline),
		FlushLSN: values[locationKey],
	}
	if err != nil || values[stateKey] != "shut down" || checkpoint.Validate() != nil {
		return postgres16protocol.ReplicationIdentity{}, invalidReplicationProbe()
	}
	return checkpoint, nil
}
