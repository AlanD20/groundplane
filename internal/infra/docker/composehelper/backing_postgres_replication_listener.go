package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// ProbeManagedPostgresReplicationListener checks connection readiness through
// the approved consumer alias using the exact candidate's local PostgreSQL image.
// The caller brackets this probe with read-only checks of alias ownership and Envoy.
func ProbeManagedPostgresReplicationListener(
	ctx context.Context,
	commands runner.Runner,
	plan backingchange.Plan,
	authority backingchange.ManagedEndpointAuthority,
	approved workexecution.Input,
	started executionplan.StartedBackingPostgresCandidate,
) error {
	reference, err := authority.Reference(plan)
	if ctx == nil || commands == nil || err != nil || reference != approved ||
		plan.Operation != backingchange.ChangeRuntime ||
		authority.Transition.Port != backingchange.ManagedPostgresPort ||
		executionplan.ValidateManagedPostgresCandidateNetwork(started, authority) != nil {
		return invalidReplicationProbe()
	}
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable, Timeout: 10 * time.Second,
		Args: []string{
			"container",
			"run",
			"--rm",
			"--pull=never",
			"--restart=no",
			"--network=" + authority.ConsumerNetwork.DockerID,
			"--read-only",
			"--cap-drop=ALL",
			"--security-opt=no-new-privileges=true",
			"--user=70:70",
			"--pids-limit=16",
			"--memory=64m",
			"--no-healthcheck",
			"--tmpfs=" + postgresRestoreDataTarget + ":ro,noexec,nodev,nosuid,size=1m",
			"--entrypoint=/usr/local/bin/pg_isready",
			started.Prepared.LocalImageID,
			"--host=" + backingendpoint.New(plan.Service),
			"--port=5432",
			"--username=postgres",
			"--dbname=postgres",
			"--timeout=2",
			"--quiet",
		},
	})
	clear(result.Stdout)
	clear(result.Stderr)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return invalidReplicationProbe()
	}
	return ctx.Err()
}
