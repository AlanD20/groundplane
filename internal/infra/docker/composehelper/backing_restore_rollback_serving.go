package composehelper

import (
	"context"
	"encoding/json"
	"path"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type PostgresRollbackOriginalServing struct {
	Original            executionplan.PostgresRollbackStartedRuntime
	Candidate           executionplan.PostgresRollbackFencedRuntime
	StableAlias         string
	NetworkName         string
	ServerVersion       string
	PostmasterStartedAt time.Time
	Primary             bool
	CheckedAt           time.Time
	ObservedAt          time.Time
}

// VerifyDirectPostgresRollbackServing brackets local primary and TCP readiness
// checks with exact runtime, storage and closed topology readback. The exact
// runtime-change standby proof authorizes retirement before this readback.
func VerifyDirectPostgresRollbackServing(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresRollbackEnableInput,
	grant PostgresRollbackEnableGrant,
	expected executionplan.PostgresRollbackStartedReport,
	cleanup *backingchange.PostgresRollbackReplicationCleanup,
) (PostgresRollbackOriginalServing, error) {
	var zero PostgresRollbackOriginalServing
	if ctx == nil || taskRunner == nil || !grant.Replay || grant.Revision != expected.GrantRevision ||
		cleanup.ValidateForward(
			input.Inspection.Restore.Plan.Operation,
			input.Inspection.OriginalReplicationFence,
		) != nil {
		return zero, invalidPostgresRollbackEnable()
	}
	prior, err := validateDirectPostgresRollbackInspection(input.Inspection)
	if err != nil {
		return zero, err
	}
	artifact, _, err := reopenPostgresRollbackAppliedArtifact(input.Inspection, prior, input.OriginalApplied)
	if err != nil {
		return zero, err
	}
	socket, err := requirePostgresRollbackServingSocket(artifact)
	if err != nil {
		return zero, err
	}
	network, err := networkname.New(prior.ConsumerNetworkID)
	if err != nil {
		return zero, err
	}
	alias := backingendpoint.New(prior.Target.ServiceID)
	const readinessWindow = 20 * time.Second
	window := readinessWindow
	if cleanup != nil {
		window += postgresReplicationRollbackCleanupWindow
	}
	ctx, cancel := context.WithTimeout(ctx, window)
	defer cancel()
	probeRunner := postgresRollbackAgentRunner{Runner: taskRunner}
	observe := func(ctx context.Context) (PostgresRollbackOriginalStart, error) {
		observed, err := ReconcileDirectPostgresRollbackOriginal(ctx, taskRunner, input, grant)
		if err != nil {
			return observed, err
		}
		return observed, inspectPostgresRollbackServingSocket(ctx, probeRunner, observed.Original.ContainerID, socket)
	}
	proof, err := bracketPostgresRollbackServing(
		ctx,
		expected,
		observe,
		func(ctx context.Context) (string, time.Time, error) {
			probeContext, cancel := context.WithTimeout(ctx, readinessWindow)
			version, postmaster, err := probePostgresRollbackServing(probeContext, probeRunner, expected.Original)
			cancel()
			if err != nil || cleanup == nil {
				return version, postmaster, err
			}
			// The start grant remains observation-only; the verified assignment
			// authorizes idempotent retirement on this committed generation.
			confirm := func(ctx context.Context) error {
				observed, err := observe(ctx)
				if err != nil {
					return err
				}
				if !matchesPostgresRollbackServing(observed, expected) {
					return postgresRollbackServingChanged()
				}
				return ctx.Err()
			}
			err = RetirePostgresReplicationRollbackArtifacts(
				ctx,
				taskRunner,
				input.Inspection.Restore.VolumeRoot,
				expected.Original.ContainerID,
				*cleanup,
				confirm,
			)
			return version, postmaster, err
		},
	)
	if err != nil {
		return zero, err
	}
	proof.StableAlias = alias
	proof.NetworkName = network
	return proof, nil
}

func requirePostgresRollbackServingSocket(artifact *agentpb.ComposeArtifact) (*postgres16protocol.SocketVolume, error) {
	services := artifact.GetServices()
	if len(services) != 1 || services[0].GetPostgresToolsImage() == "" {
		return nil, errs.New(
			errs.KindStateConflict,
			"retained PostgreSQL runtime has no sealed managed socket for rollback serving verification",
		)
	}
	socket, err := postgres16protocol.SelectSocketVolume(artifact, services[0])
	if err != nil {
		return nil, err
	}
	if socket == nil {
		return nil, errs.New(
			errs.KindStateConflict,
			"retained PostgreSQL runtime has no sealed managed socket for rollback serving verification",
		)
	}
	return socket, nil
}

func bracketPostgresRollbackServing(ctx context.Context, expected executionplan.PostgresRollbackStartedReport,
	observe func(context.Context) (PostgresRollbackOriginalStart, error),
	probe func(context.Context) (string, time.Time, error),
) (PostgresRollbackOriginalServing, error) {
	var zero PostgresRollbackOriginalServing
	checkedAt := time.Now().UTC()
	first, err := observe(ctx)
	if err != nil {
		return zero, err
	}
	if !matchesPostgresRollbackServing(first, expected) {
		return zero, postgresRollbackServingChanged()
	}
	version, postmaster, err := probe(ctx)
	if err != nil {
		return zero, err
	}
	last, err := observe(ctx)
	if err != nil {
		return zero, err
	}
	if !matchesPostgresRollbackServing(last, expected) || first.Runtime != last.Runtime {
		return zero, postgresRollbackServingChanged()
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return PostgresRollbackOriginalServing{Original: expected.Original, Candidate: expected.Candidate,
		ServerVersion: version, PostmasterStartedAt: postmaster, Primary: true, CheckedAt: checkedAt, ObservedAt: time.Now().UTC()}, nil
}

func matchesPostgresRollbackServing(
	current PostgresRollbackOriginalStart,
	expected executionplan.PostgresRollbackStartedReport,
) bool {
	original, candidate := expected.Original, expected.Candidate
	return current.GrantRevision == expected.GrantRevision &&
		current.Original.ContainerID == original.ContainerID && current.Original.StartedAt.Equal(original.StartedAt) &&
		current.OriginalImageID == original.LocalImageID && current.OriginalArtifactSHA256 == original.ArtifactSHA256 &&
		current.OriginalData == original.Storage && current.Runtime.NetworkID == original.NetworkID &&
		current.Runtime.EndpointID == original.EndpointID && current.Runtime.Address.String() == original.Address &&
		current.Candidate.Status == backingfence.Exited && current.Candidate.Fenced() &&
		current.Candidate.ExitCode == 0 && current.Candidate.ContainerID == candidate.ContainerID &&
		current.Candidate.StartedAt.Equal(
			candidate.StartedAt,
		) && current.Candidate.FinishedAt.Equal(candidate.FinishedAt) &&
		current.CandidateData == candidate.Storage
}

func inspectPostgresRollbackServingSocket(ctx context.Context, taskRunner runner.Runner, containerID string,
	socket *postgres16protocol.SocketVolume,
) error {
	if err := ensurePostgresSocketVolume(ctx, taskRunner, socket, false); err != nil {
		return err
	}
	data, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "inspect", "--format", "{{json .Mounts}}", containerID}})
	defer clear(data.Stdout)
	if err != nil {
		return err
	}
	var mounts []dormantPostgresMount
	if json.Unmarshal(data.Stdout, &mounts) != nil || !hasExactPostgresRollbackSocket(mounts, socket.DockerName()) {
		return errs.New(errs.KindStateConflict, "retained PostgreSQL runtime has no exact managed socket mount")
	}
	return nil
}

func hasExactPostgresRollbackSocket(mounts []dormantPostgresMount, volume string) bool {
	var found bool
	socket := postgres16protocol.SocketDirectory
	for _, mount := range mounts {
		destination := path.Clean(mount.Destination)
		if destination == socket && mount.Destination == socket && mount.Name == volume && mount.Type == "volume" &&
			mount.Writable &&
			!found {
			found = true
			continue
		}
		if mount.Name == volume || destination == socket || destination == "/" ||
			strings.HasPrefix(socket, destination+"/") || strings.HasPrefix(destination, socket+"/") {
			return false
		}
	}
	return found
}

func probePostgresRollbackServing(ctx context.Context, taskRunner runner.Runner,
	original executionplan.PostgresRollbackStartedRuntime,
) (string, time.Time, error) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
			Args: []string{"container", "exec", "--user=70:70", original.ContainerID, "/usr/local/bin/pg_isready",
				"--host=" + original.Address, "--port=5432", "--username=postgres", "--dbname=postgres", "--timeout=2", "--quiet"}})
		clear(result.Stdout)
		if err == nil {
			break
		}
		select {
		case <-ctx.Done():
			return "", time.Time{}, ctx.Err()
		case <-ticker.C:
		}
	}
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "exec", "--user=70:70", "--env=PGCONNECT_TIMEOUT=3",
			"--env=PGOPTIONS=-c statement_timeout=4s -c local_preload_libraries= -c session_preload_libraries= -c dynamic_library_path=",
			original.ContainerID, "/usr/local/bin/psql", "--host=" + postgres16protocol.SocketDirectory,
			"--username=postgres", "--dbname=postgres", "--no-password", "--no-psqlrc", "--quiet", "--tuples-only",
			"--no-align", "--set=ON_ERROR_STOP=1", "--command", servingPostgresQuery}})
	defer clear(result.Stdout)
	if err != nil {
		if ctx.Err() != nil {
			return "", time.Time{}, ctx.Err()
		}
		return "", time.Time{}, errs.New(
			errs.KindStateConflict,
			"retained PostgreSQL runtime could not prove primary service through its managed socket",
		)
	}
	version, postmaster, err := parseServingPostgresProbe(result.Stdout, original.StartedAt)
	if err != nil || postmaster.Before(original.StartedAt.Truncate(time.Microsecond)) {
		return "", time.Time{}, errs.New(
			errs.KindStateConflict,
			"retained PostgreSQL postmaster does not match the restarted runtime",
		)
	}
	return version, postmaster, nil
}

func postgresRollbackServingChanged() error {
	return errs.New(
		errs.KindStateConflict,
		"retained PostgreSQL runtime or replacement fence changed during rollback serving verification",
	)
}
