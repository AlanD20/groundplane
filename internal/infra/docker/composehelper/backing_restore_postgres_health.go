package composehelper

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ServingPostgresRestore struct {
	Started             StartedPostgresRestore
	ServerVersion       string
	PostmasterStartedAt time.Time
	VerifiedAt          time.Time
}

// VerifyServingPostgresRestore proves the exact started generation reports a
// healthy PostgreSQL 16 primary and accepts connections on its selected Zone
// address. The SQL test reads only server metadata through the approved local
// socket. Application credential and route checks are separate observations.
func VerifyServingPostgresRestore(ctx context.Context, taskRunner runner.Runner, input DormantPostgresRestoreInput,
	started StartedPostgresRestore,
) (ServingPostgresRestore, error) {
	spec, err := openPreparedPostgres(ctx, taskRunner, input, started.Prepared)
	if err != nil {
		return ServingPostgresRestore{}, err
	}
	if started.StartedAt.IsZero() || !spec.service.HasHealthcheck {
		return ServingPostgresRestore{}, invalidPostgresRestoreEnable()
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		runtime, err := inspectPostgresRestoreRuntime(ctx, taskRunner, spec, started.Prepared)
		if err != nil {
			return ServingPostgresRestore{}, err
		}
		if current, err := runtime.started(spec, started.Prepared); err != nil || current != started {
			return ServingPostgresRestore{}, postgresRestoreStartUncertain()
		}
		switch runtime.healthStatus() {
		case "healthy":
			return queryServingPostgresRestore(ctx, taskRunner, spec, started)
		case "starting":
		default:
			return ServingPostgresRestore{}, postgresRestoreUnhealthy()
		}
		select {
		case <-ctx.Done():
			return ServingPostgresRestore{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

const servingPostgresQuery = `BEGIN READ ONLY;
SELECT pg_catalog.current_setting('server_version_num'),
  pg_catalog.to_char(pg_catalog.pg_postmaster_start_time() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')
WHERE NOT pg_catalog.pg_is_in_recovery() AND pg_catalog.current_setting('default_transaction_read_only') = 'off';
COMMIT;`

func queryServingPostgresRestore(ctx context.Context, taskRunner runner.Runner, spec dormantPostgresSpec,
	started StartedPostgresRestore,
) (ServingPostgresRestore, error) {
	proof, err := probeServingPostgresRestore(ctx, taskRunner, started)
	if err != nil {
		return ServingPostgresRestore{}, err
	}
	after, err := inspectPostgresRestoreRuntime(ctx, taskRunner, spec, started.Prepared)
	if err != nil {
		return ServingPostgresRestore{}, err
	}
	if current, err := after.started(spec, started.Prepared); err != nil || current != started ||
		after.healthStatus() != "healthy" {
		return ServingPostgresRestore{}, postgresRestoreStartUncertain()
	}
	proof.VerifiedAt = time.Now().UTC()
	return proof, nil
}

func probeServingPostgresRestore(ctx context.Context, taskRunner runner.Runner,
	started StartedPostgresRestore,
) (ServingPostgresRestore, error) {
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "exec", "--user=70:70", "--env=PGCONNECT_TIMEOUT=3",
			"--env=PGOPTIONS=-c statement_timeout=4s -c local_preload_libraries= -c session_preload_libraries= -c dynamic_library_path=",
			started.Prepared.ContainerID, "/usr/local/bin/psql", "--host=" + postgres16protocol.SocketDirectory,
			"--username=postgres", "--dbname=postgres", "--no-password", "--no-psqlrc", "--quiet", "--tuples-only",
			"--no-align", "--set=ON_ERROR_STOP=1", "--command", servingPostgresQuery}})
	if err != nil {
		if ctx.Err() != nil {
			return ServingPostgresRestore{}, ctx.Err()
		}
		return ServingPostgresRestore{}, postgresRestoreUnhealthy()
	}
	defer clear(result.Stdout)
	version, postmaster, err := parseServingPostgresProbe(result.Stdout, started.StartedAt)
	if err != nil {
		return ServingPostgresRestore{}, err
	}
	accepting, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "exec", "--user=70:70", started.Prepared.ContainerID, "/usr/local/bin/pg_isready",
			"--host=" + started.Address, "--port=5432", "--username=postgres", "--dbname=postgres", "--timeout=2", "--quiet"}})
	clear(accepting.Stdout)
	if err != nil {
		if ctx.Err() != nil {
			return ServingPostgresRestore{}, ctx.Err()
		}
		return ServingPostgresRestore{}, postgresRestoreUnhealthy()
	}
	return ServingPostgresRestore{Started: started, ServerVersion: version, PostmasterStartedAt: postmaster}, nil
}

func parseServingPostgresProbe(output []byte, dockerStarted time.Time) (string, time.Time, error) {
	version, timestamp, ok := strings.Cut(strings.TrimSuffix(string(output), "\n"), "|")
	number, versionErr := strconv.ParseUint(version, 10, 32)
	postmaster, timeErr := time.Parse(time.RFC3339Nano, timestamp)
	if !ok || versionErr != nil || number/10000 != 16 || version != strconv.FormatUint(number, 10) || timeErr != nil ||
		postmaster.Before(dockerStarted.Add(-2*time.Second)) || postmaster.After(time.Now()) {
		return "", time.Time{}, postgresRestoreUnhealthy()
	}
	return "16." + strconv.FormatUint(number%10000, 10), postmaster, nil
}

func postgresRestoreUnhealthy() error {
	return errs.New(
		errs.KindStateConflict,
		"postgres restore candidate has not proved healthy primary service on the selected network",
	)
}
