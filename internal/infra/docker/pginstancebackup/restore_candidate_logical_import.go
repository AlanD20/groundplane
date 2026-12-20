package pginstancebackup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

const logicalRestoreProgramName = "gp-postgres16-logical-replacement"
const logicalRestoreInputLabel = "com.groundplane.pg-logical-restore.source"
const logicalRestoreDump = restoreMountDirectory + "/" + logicalRestoreArchiveName

// Boot a fresh cluster. The generated peer map permits the postgres OS user
// to connect as the restricted database login only for the selected database.
// The contained restore never connects as the database superuser.
const logicalRestoreScript = `
umask 077
[ ! -e '` + restoreClusterPath + `' ]
[ ! -L '` + restoreClusterPath + `' ]
[ -f '` + logicalRestoreDump + `' ]
[ ! -L '` + logicalRestoreDump + `' ]
/usr/local/bin/initdb -D '` + restoreClusterPath + `' --username=postgres --auth-local=peer --auth-host=trust
# Future instance backups and upgrade seeds use pg_basebackup over the local socket.
printf 'local all postgres peer\nlocal replication postgres peer\nhost all all all scram-sha-256\n' > '` + restoreClusterPath + `/pg_hba.conf'
printf 'local all postgres peer\nlocal "%s" "%s" peer map=gp_restore\n' "$1" "$2" > '` + restoreSocketDirectory + `/pg_hba.conf'
printf 'gp_restore postgres "%s"\n' "$2" > '` + restoreSocketDirectory + `/pg_ident.conf'
: > '` + restoreSocketDirectory + `/postgresql.conf'
exec /usr/local/bin/postgres -D '` + restoreClusterPath + `' \
  -c config_file='` + restoreSocketDirectory + `/postgresql.conf' \
  -c hba_file='` + restoreSocketDirectory + `/pg_hba.conf' \
  -c ident_file='` + restoreSocketDirectory + `/pg_ident.conf' \
  -c listen_addresses= -c unix_socket_directories='` + restoreSocketDirectory + `' \
  -c ssl=off -c archive_mode=off -c shared_preload_libraries= \
  -c local_preload_libraries= -c session_preload_libraries= -c dynamic_library_path=
`

func logicalRestoreProgram(database, role string) []string {
	return []string{"-ec", logicalRestoreScript, logicalRestoreProgramName, database, role}
}

func logicalRestoreCandidateName(request RestoreCandidateRequest) string {
	return request.Stage.VolumeName() + "-logical-restore"
}

func logicalRestoreArchiveLabel(digest [sha256.Size]byte) string {
	return logicalRestoreInputLabel + "=" + hex.EncodeToString(digest[:])
}

func (executor *Executor) observeLogicalRestoreCandidate(ctx context.Context, request RestoreCandidateRequest,
	start LogicalRestoreCandidateStart, program []string,
) (restoreCandidateInspection, error) {
	observed, err := executor.inspectPrivateRestoreCandidate(ctx, request.Stage, start.Launch.ContainerID)
	if err != nil {
		return restoreCandidateInspection{}, err
	}
	if !matchesPrivateRestoreCandidateEnvelope(request, observed, logicalRestoreCandidateName(request), program) ||
		observed.Config.Labels[logicalRestoreInputLabel] != hex.EncodeToString(start.SourceSHA256[:]) ||
		observed.Config.Labels[restoreCatalogLabel] != "" {
		return restoreCandidateInspection{}, invalidLogicalRestoreCandidate()
	}
	return observed, nil
}

func (executor *Executor) requireLogicalRestoreUnstarted(ctx context.Context, request RestoreCandidateRequest,
	start LogicalRestoreCandidateStart, program []string,
) error {
	observed, err := executor.observeLogicalRestoreCandidate(ctx, request, start, program)
	if err != nil {
		return err
	}
	state := observed.State
	if state.Status != "created" || state.Running || state.OOMKilled || state.ExitCode != 0 ||
		!state.StartedAt.IsZero() ||
		!state.FinishedAt.IsZero() {
		return invalidLogicalRestoreCandidate()
	}
	return nil
}

func (executor *Executor) importLogicalRestoreCandidate(ctx context.Context, request RestoreCandidateRequest,
	start LogicalRestoreCandidateStart, program []string, database, role string,
) (LogicalRestoreCandidateResult, error) {
	var zero LogicalRestoreCandidateResult
	boot, err := executor.awaitLogicalRestoreBoot(ctx, request, start, program)
	if err != nil {
		return zero, err
	}
	container := start.Launch.ContainerID
	version, err := executor.docker(
		ctx,
		inspectionTime,
		"verify logical restore client",
		"container",
		"exec",
		"--user=70:70",
		container,
		"/usr/local/bin/pg_restore",
		"--version",
	)
	if err != nil {
		return zero, err
	}
	tool, err := postgres16protocol.ParseToolVersion("pg_restore", string(version))
	clear(version)
	if err != nil {
		return zero, err
	}
	settings, err := executor.readLogicalDatabaseSettings(ctx, request, container, database)
	if err != nil {
		return zero, err
	}
	if err := executor.initializeLogicalDatabase(ctx, container, database, role, settings); err != nil {
		return zero, err
	}
	if err := executor.verifyLogicalDatabase(ctx, container, database, role, settings); err != nil {
		return zero, err
	}
	result, err := executor.docker(
		ctx,
		request.Timeout,
		"import logical restore archive",
		"container",
		"exec",
		"--user=70:70",
		container,
		"/usr/local/bin/pg_restore",
		"--no-owner",
		"--no-acl",
		"--no-tablespaces",
		"--exit-on-error",
		"--single-transaction",
		"--host="+restoreSocketDirectory,
		"--username="+role,
		"--dbname="+database,
		"--no-password",
		logicalRestoreDump,
	)
	clear(result)
	if err != nil {
		return zero, err
	}
	if err := executor.verifyLogicalDatabase(ctx, container, database, role, settings); err != nil {
		return zero, err
	}
	output, err := executor.restoreCandidateCatalog(ctx, start.Launch)
	if err != nil {
		return zero, err
	}
	line := strings.TrimSuffix(string(output), "\n")
	clear(output)
	catalog, err := parseCaptureCatalog(line, tool)
	if err != nil {
		return zero, err
	}
	storage, err := executor.restoreCandidateStorage(ctx, request, start.Launch)
	if err != nil {
		return zero, err
	}
	observed, err := executor.observeLogicalRestoreCandidate(ctx, request, start, program)
	if err != nil {
		return zero, err
	}
	if !observed.State.Running || observed.State.Status != "running" || !observed.State.StartedAt.Equal(boot) ||
		storage.PayloadDevice != start.StageDevice || storage.PayloadInode != start.StageInode {
		return zero, invalidLogicalRestoreCandidate()
	}
	return LogicalRestoreCandidateResult{Start: start, ToolVersion: tool, Runtime: RestoreCandidateEvidence{
		ContainerID: container, ImageID: request.ImageID, StartedAt: boot, ServerVersion: catalog.evidence.SourceServerVersion,
		CatalogSHA256: catalog.evidence.CatalogInventorySHA256, Storage: storage,
	}}, nil
}

func (executor *Executor) awaitLogicalRestoreBoot(ctx context.Context, request RestoreCandidateRequest,
	start LogicalRestoreCandidateStart, program []string,
) (time.Time, error) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		observed, err := executor.observeLogicalRestoreCandidate(ctx, request, start, program)
		if err != nil {
			return time.Time{}, err
		}
		if observed.State.Status != "running" || !observed.State.Running || observed.State.StartedAt.IsZero() {
			return time.Time{}, invalidLogicalRestoreCandidate()
		}
		value, err := executor.restoreCandidateCatalog(ctx, start.Launch)
		ready := err == nil && len(strings.TrimSpace(string(value))) != 0
		clear(value)
		if ready {
			return observed.State.StartedAt, nil
		}
		select {
		case <-ctx.Done():
			return time.Time{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

// Values pass through psql's literal and identifier quoting on a fixed input
// stream. The dump runs later using the restricted peer-mapped login.
const initializeLogicalDatabaseRoleSQL = `
CREATE ROLE :"role" LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
`

const initializeLogicalDatabaseAccessSQL = `
REVOKE ALL ON DATABASE :"database" FROM PUBLIC;
`

const verifyLogicalDatabaseSQL = `
SELECT count(*) = 1 AND bool_and(datdba = r.oid AND datallowconn AND NOT r.rolsuper AND r.rolcanlogin AND
  NOT r.rolinherit AND NOT r.rolcreatedb AND NOT r.rolcreaterole AND NOT r.rolreplication AND NOT r.rolbypassrls AND
  pg_catalog.pg_encoding_to_char(encoding) = __encoding__ AND datlocprovider = __provider__ AND
  datcollate = __collate__ AND datctype = __ctype__ AND COALESCE(daticulocale, '') = __icu_locale__ AND
  COALESCE(daticurules, '') = __icu_rules__)
FROM pg_catalog.pg_database
JOIN pg_catalog.pg_roles r ON r.rolname = :'role'
WHERE datname = :'database'
  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_database WHERE datname NOT IN ('postgres','template0','template1', :'database'))
  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members WHERE member = r.oid OR roleid = r.oid);
`

func (executor *Executor) initializeLogicalDatabase(
	ctx context.Context,
	container, database, role string,
	settings logicalDatabaseSettings,
) error {
	result, err := executor.logicalRestoreAdmin(ctx, container, database, role,
		initializeLogicalDatabaseRoleSQL+settings.createSQL()+initializeLogicalDatabaseAccessSQL)
	clear(result)
	return err
}

func (executor *Executor) verifyLogicalDatabase(
	ctx context.Context,
	container, database, role string,
	settings logicalDatabaseSettings,
) error {
	result, err := executor.logicalRestoreAdmin(ctx, container, database, role, settings.verifySQL())
	defer clear(result)
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(result)) != "t" {
		return invalidLogicalRestoreCandidate()
	}
	return nil
}

func (executor *Executor) logicalRestoreAdmin(
	ctx context.Context,
	container, database, role, sql string,
) ([]byte, error) {
	result, err := executor.commands.Run(ctx, runner.RunCmdOpts{
		Name: "docker", Args: []string{"--host=" + localDockerSocket, "container", "exec", "--interactive", "--user=70:70",
			container, "/usr/local/bin/psql", "--host=" + restoreSocketDirectory, "--username=postgres", "--dbname=postgres",
			"--no-password", "--no-psqlrc", "--quiet", "--tuples-only", "--no-align", "--set=ON_ERROR_STOP=1", "--set=role=" + role, "--set=database=" + database},
		Env: []string{
			"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
			"LC_ALL=C",
		}, ReplaceEnv: true,
		Stdin: []byte(sql), Timeout: inspectionTime, CaptureLimitBytes: 1024,
	})
	clear(result.Stderr)
	if err != nil || result.ExitCode != 0 {
		clear(result.Stdout)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, invalidLogicalRestoreCandidate()
	}
	return result.Stdout, nil
}
