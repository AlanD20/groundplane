package composehelper

import (
	"context"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

// PostgresAgentDockerRunner adapts the fixed Docker invocation to
// the Agent filesystem. The private Compose helper directory is not mounted
// in the Agent parent. The existing pinned executable and environment stay
// mandatory for both observations and effect dispatches.
func PostgresAgentDockerRunner(taskRunner runner.Runner) runner.Runner {
	return postgresRollbackAgentRunner{Runner: taskRunner}
}

// DispatchPostgresReplicationPrivateBridgeCreate executes only the exact
// authorized network Create command. The Agent supplies a one-use fresh grant
// obtained from its authenticated Controller and must never retry this call
// after losing the Docker reply.
func DispatchPostgresReplicationPrivateBridgeCreate(
	ctx context.Context,
	taskRunner runner.Runner,
	spec PostgresReplicationPrivateBridgeSpec,
	grant PostgresReplicationPrivateBridgeGrant,
) (string, error) {
	if ctx == nil || taskRunner == nil || grant.Replay || !time.Now().Before(grant.ExpiresAt) {
		return "", invalidReplicationProbe()
	}
	ctx, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
	defer cancel()
	command, err := PlanPostgresReplicationPrivateBridgeCreate(ctx, taskRunner, spec, grant)
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	result, err := runEntryCommand(ctx, taskRunner, command)
	if err != nil {
		return "", err
	}
	defer clear(result.Stdout)
	id := strings.TrimSpace(string(result.Stdout))
	if !validReplicationDockerID(id) {
		return "", invalidReplicationProbe()
	}
	return id, nil
}

// DispatchPostgresReplicationPrivateBridgeAttach connects the exact running
// source to the previously created bridge. A true dispatch flag means the
// Docker call may have reached the engine. Recovery then inspects that exact
// bridge and source instead of retrying Connect.
func DispatchPostgresReplicationPrivateBridgeAttach(
	ctx context.Context,
	taskRunner runner.Runner,
	spec PostgresReplicationPrivateBridgeSpec,
	created PostgresReplicationCreatedPrivateBridge,
	grant PostgresReplicationPrivateBridgeGrant,
) (dispatched bool, err error) {
	if ctx == nil || taskRunner == nil || grant.Replay || !time.Now().Before(grant.ExpiresAt) {
		return false, invalidReplicationProbe()
	}
	ctx, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
	defer cancel()
	command, err := PlanPostgresReplicationPrivateBridgeAttach(ctx, taskRunner, spec, created, grant)
	if err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	result, err := runEntryCommand(ctx, taskRunner, command)
	clear(result.Stdout)
	return true, err
}
