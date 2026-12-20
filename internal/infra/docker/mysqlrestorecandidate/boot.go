package mysqlrestorecandidate

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
)

func candidateOptions(request Request, launch Launch) client.ContainerCreateOptions {
	return client.ContainerCreateOptions{
		Name: candidateName(request),
		Config: &container.Config{
			Image: request.ImageID, User: "0:0", WorkingDir: "/",
			Entrypoint:  []string{"/bin/bash", "-euc"},
			Cmd:         []string{bootstrapLauncher, "groundplane-mysql-restore-bootstrap", bootstrapProgram},
			AttachStdin: true, OpenStdin: true, StdinOnce: true,
			Labels: candidatesLabels(
				request,
				launch.RequestSHA256,
				candidateType,
			), Healthcheck: &container.HealthConfig{Test: []string{"NONE"}},
		},
		HostConfig: &container.HostConfig{
			NetworkMode: container.NetworkMode(
				launch.NetworkID,
			), RestartPolicy: container.RestartPolicy{Name: container.RestartPolicyDisabled},
			ReadonlyRootfs: true, CapDrop: []string{"ALL"}, CapAdd: []string{"CHOWN", "DAC_OVERRIDE", "SETGID", "SETUID"},
			SecurityOpt: []string{"no-new-privileges"}, LogConfig: container.LogConfig{Type: "none"},
			Mounts: []mount.Mount{{Type: mount.TypeVolume, Source: launch.DataVolume, Target: dataPath,
				VolumeOptions: &mount.VolumeOptions{NoCopy: true}}},
			Tmpfs: map[string]string{
				runtimePath: "rw,noexec,nosuid,nodev,size=16m,mode=0750",
				"/tmp":      "rw,noexec,nosuid,nodev,size=64m,mode=1777",
			},
		},
	}
}

// The root phase opens the fresh data volume for the pinned image's mysql UID.
// The actual bootstrap runs as that user and receives its credential over stdin.
const bootstrapLauncher = `
exec >/dev/null 2>&1
test -d /var/lib/mysql && test ! -L /var/lib/mysql
existing=$(find /var/lib/mysql -mindepth 1 -maxdepth 1 -print -quit)
test -z "$existing"
chown mysql:mysql /var/lib/mysql /run/gp-mysql-candidate
exec gosu mysql /bin/bash -euc "$1" --
`

// These are closed calls into the digest-pinned official 8.4 image's own
// entrypoint routines. The temporary server is stopped and the credential
// leaves the process environment before the real server can accept connections.
const bootstrapProgram = `
set -- mysqld --datadir=/var/lib/mysql --socket=/run/gp-mysql-candidate/mysql.sock \
    --pid-file=/run/gp-mysql-candidate/mysql.pid --bind-address=127.0.0.1 \
    --event_scheduler=OFF --local_infile=ON --require_secure_transport=ON --mysqlx=OFF \
    --skip-name-resolve --persisted-globals-load=OFF --secure-file-priv=NULL \
    --general-log=OFF --slow-query-log=OFF --log-raw=OFF
. /usr/local/bin/docker-entrypoint.sh
set +u
unset MYSQL_ROOT_PASSWORD_FILE MYSQL_ROOT_HOST_FILE MYSQL_USER MYSQL_USER_FILE MYSQL_PASSWORD MYSQL_PASSWORD_FILE \
    MYSQL_DATABASE MYSQL_DATABASE_FILE MYSQL_ALLOW_EMPTY_PASSWORD MYSQL_RANDOM_ROOT_PASSWORD MYSQL_ONETIME_PASSWORD
IFS= read -r MYSQL_ROOT_PASSWORD
test -n "$MYSQL_ROOT_PASSWORD"
export MYSQL_ROOT_PASSWORD MYSQL_ROOT_HOST=127.0.0.1
mysql_check_config "$@"
docker_setup_env "$@"
test -z "$DATABASE_ALREADY_EXISTS"
docker_create_db_directories "$@"
docker_verify_minimum_env
docker_init_database_dir "$@"
docker_temp_server_start "$@"
docker_setup_db
docker_temp_server_stop
unset MYSQL_ROOT_PASSWORD
exec "$@" --log-error=/var/lib/mysql/.groundplane-bootstrap-runtime.log --log-error-verbosity=2 --log-timestamps=UTC
`

// This command has a fixed SQL selector and sends only bounded status values
// to the Agent. It takes the one-use bootstrap password over stdin.
const probeScript = `
IFS= read -r MYSQL_PWD
export MYSQL_PWD
exec mysql --no-defaults --protocol=socket --socket=/run/gp-mysql-candidate/mysql.sock --user=root \
    --connect-timeout=3 --batch --skip-column-names --raw --execute="$1" 2>/dev/null
`

const probeSQL = `SELECT VERSION(), @@server_uuid, @@global.skip_networking, @@global.bind_address,
@@global.event_scheduler, @@global.local_infile, @@global.require_secure_transport,
(SELECT COUNT(*) FROM information_schema.schemata WHERE SCHEMA_NAME NOT IN
('mysql','information_schema','performance_schema','sys','ndbinfo'));`

type probeResult struct {
	version, uuid string
	schemas       uint64
}

const dockerCLI = "/usr/local/bin/docker"

func (executor *Executor) probe(ctx context.Context, containerID string, password []byte) (probeResult, bool, error) {
	input := append(append([]byte(nil), password...), '\n')
	defer clear(input)
	result, err := executor.commands.Run(ctx, runner.RunCmdOpts{
		Name: dockerCLI, Args: []string{"--host=unix:///var/run/docker.sock", "container", "exec", "--interactive",
			containerID, "/bin/bash", "-euc", probeScript, "groundplane-mysql-restore-probe", probeSQL},
		Env: []string{
			"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
			"LC_ALL=C",
		}, ReplaceEnv: true,
		Stdin: input, Timeout: 5 * time.Second, CaptureLimitBytes: 1024,
	})
	defer clear(result.Stdout)
	defer clear(result.Stderr)
	if ctx.Err() != nil {
		return probeResult{}, false, ctx.Err()
	}
	if err != nil || result.ExitCode != 0 {
		return probeResult{}, false, nil
	}
	fields := strings.Split(strings.TrimSuffix(string(result.Stdout), "\n"), "\t")
	if len(fields) != 8 || mysql84protocol.ValidateObservedServerVersion(fields[0]) != nil ||
		!mysql84protocol.ValidInstanceUUID(fields[1]) || (fields[2] != "0" && fields[2] != "1") ||
		fields[3] != "127.0.0.1" || fields[4] != "OFF" || fields[5] != "1" || fields[6] != "1" {
		return probeResult{}, false, stateError(
			ctx,
			"MySQL restore candidate connection safety probe differs from its isolated policy",
		)
	}
	if fields[2] == "1" {
		return probeResult{}, false, nil
	}
	schemas, err := strconv.ParseUint(fields[7], 10, 64)
	if err != nil {
		return probeResult{}, false, stateError(ctx, "MySQL restore candidate schema inventory response is invalid")
	}
	return probeResult{version: fields[0], uuid: fields[1], schemas: schemas}, true, nil
}
