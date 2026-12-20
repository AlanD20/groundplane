package mysqlrestorecandidate

import (
	"bytes"
	"context"
	"crypto/sha256"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/moby/moby/client"
)

// HandoffStorage identifies the original retained Docker volume and its data
// directory. The transfer owner must check this identity before moving bytes.
type HandoffStorage struct {
	VolumeName, Mountpoint, VolumeCreatedAt string
	Device, Inode                           uint64
	UID, GID, Mode                          uint64
}

// HandoffIntent must be persisted before issuing the authenticated shutdown.
// The earlier restore and the precise pre-shutdown log prefix bind the proof
// to this candidate generation. Password material remains with the caller.
type HandoffIntent struct {
	Launch        Launch
	Restored      RestoredEvidence
	Storage       HandoffStorage
	LogPrefixSize int
	LogPrefixHash [sha256.Size]byte
}

type HandoffEvidence struct {
	Intent                        HandoffIntent
	FinishedAt                    time.Time
	ShutdownLogHash               [sha256.Size]byte
	RequiresManagedVolumeTransfer bool
}

type HandoffRecorder func(context.Context, HandoffIntent) error
type HandoffServingRoot func(context.Context, HandoffIntent, func([]byte) error) error

// PrepareHandoff records the retained data identity, changes the isolated
// root accounts to the approved serving authority, and shuts down the same
// runtime. The Task owner invokes it only before a handoff intent exists.
func (executor *Executor) PrepareHandoff(ctx context.Context, request Request, launch Launch, restored RestoredEvidence,
	bootstrap []byte, record HandoffRecorder, useRoot HandoffServingRoot,
) (HandoffEvidence, error) {
	if err := validateHandoffRestore(request, launch, restored); err != nil {
		return HandoffEvidence{}, err
	}
	if _, bounded := ctx.Deadline(); !bounded || record == nil || useRoot == nil || !bootstrapSecret.Match(bootstrap) {
		return HandoffEvidence{}, invalid("MySQL candidate handoff credential or recorder is invalid")
	}
	before, err := executor.observeHandoffGeneration(ctx, request, launch, restored)
	if err != nil {
		return HandoffEvidence{}, err
	}
	if !before.running {
		return HandoffEvidence{}, stateError(ctx, "MySQL candidate must be running to prepare its storage handoff")
	}
	storage, err := executor.handoffStorage(ctx, request, launch, before)
	if err != nil {
		return HandoffEvidence{}, err
	}
	log, err := executor.readHandoffLog(ctx, launch)
	if err != nil {
		return HandoffEvidence{}, err
	}
	if !bytes.HasSuffix(log, []byte("\n")) {
		clear(log)
		return HandoffEvidence{}, stateError(ctx, "MySQL candidate engine log prefix is incomplete")
	}
	intent := HandoffIntent{
		Launch:        launch,
		Restored:      restored,
		Storage:       storage,
		LogPrefixSize: len(log),
		LogPrefixHash: sha256.Sum256(log),
	}
	clear(log)
	if _, err := executor.confirmHandoffStorage(ctx, request, intent, true); err != nil {
		return HandoffEvidence{}, err
	}
	if err := record(ctx, intent); err != nil {
		return HandoffEvidence{}, err
	}
	var stopped HandoffEvidence
	var effectErr error
	calls := 0
	err = useRoot(ctx, intent, func(approvedRoot []byte) error {
		calls++
		if calls != 1 || !executionplan.ValidMySQLServingRootPassword(approvedRoot) ||
			bytes.Equal(bootstrap, approvedRoot) {
			effectErr = invalid("MySQL candidate handoff credential is invalid")
			return effectErr
		}
		stopped, effectErr = executor.shutdownForHandoff(ctx, request, intent, bootstrap, approvedRoot)
		return effectErr
	})
	if err != nil {
		return HandoffEvidence{}, err
	}
	if calls != 1 {
		return HandoffEvidence{}, invalid("MySQL candidate handoff requires exactly one scoped serving credential")
	}
	return stopped, effectErr
}

func (executor *Executor) shutdownForHandoff(ctx context.Context, request Request, intent HandoffIntent,
	bootstrap, approvedRoot []byte,
) (HandoffEvidence, error) {
	if _, err := executor.confirmHandoffStorage(ctx, request, intent, true); err != nil {
		return HandoffEvidence{}, err
	}
	launch, restored := intent.Launch, intent.Restored
	if err := executor.replaceBootstrap(ctx, launch, restored, bootstrap, approvedRoot); err != nil {
		return HandoffEvidence{}, err
	}
	if _, err := executor.confirmHandoffStorage(ctx, request, intent, true); err != nil {
		return HandoffEvidence{}, err
	}
	// Docker may interrupt its exec connection when mysqld exits. Accept the
	// resulting state only through independent, exact shutdown evidence.
	shutdownContext, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	_, _ = executor.handoffCommand(shutdownContext, launch, "shutdown", approvedRoot, nil)
	ticker := time.NewTicker(400 * time.Millisecond)
	defer ticker.Stop()
	for {
		state, err := executor.confirmHandoffStorage(shutdownContext, request, intent, false)
		if err != nil {
			return HandoffEvidence{}, err
		}
		if !state.running {
			return executor.ResumeHandoff(ctx, request, intent)
		}
		select {
		case <-shutdownContext.Done():
			return HandoffEvidence{}, stateError(ctx, "MySQL candidate shutdown completion is unconfirmed")
		case <-ticker.C:
		}
	}
}

// ResumeHandoff only reads Docker and the retained engine log. The owner
// reconciles a candidate still running after an ambiguous shutdown request.
func (executor *Executor) ResumeHandoff(
	ctx context.Context,
	request Request,
	intent HandoffIntent,
) (HandoffEvidence, error) {
	if err := validateHandoffRestore(request, intent.Launch, intent.Restored); err != nil {
		return HandoffEvidence{}, err
	}
	if !validHandoffStorage(intent.Storage, intent.Launch) || intent.LogPrefixSize < 1 ||
		intent.LogPrefixSize > maximumHandoffLog ||
		intent.LogPrefixHash == [sha256.Size]byte{} {
		return HandoffEvidence{}, invalid("MySQL candidate handoff intent is invalid")
	}
	before, err := executor.confirmHandoffStorage(ctx, request, intent, false)
	if err != nil {
		return HandoffEvidence{}, err
	}
	if before.running || before.finishedAt.IsZero() {
		return HandoffEvidence{}, stateError(ctx, "MySQL candidate has no confirmed stopped generation")
	}
	log, err := executor.readHandoffLog(ctx, intent.Launch)
	if err != nil {
		return HandoffEvidence{}, err
	}
	defer clear(log)
	if len(log) <= intent.LogPrefixSize || sha256.Sum256(log[:intent.LogPrefixSize]) != intent.LogPrefixHash ||
		!reportsEngineShutdown(log[intent.LogPrefixSize:], intent.Restored.Boot.ServerVersion,
			intent.Restored.Boot.Runtime.StartedAt, before.finishedAt) {
		return HandoffEvidence{}, stateError(
			ctx,
			"MySQL candidate did not record a clean shutdown after the durable handoff intent",
		)
	}
	after, err := executor.confirmHandoffStorage(ctx, request, intent, false)
	if err != nil {
		return HandoffEvidence{}, err
	}
	if after.running || !after.finishedAt.Equal(before.finishedAt) {
		return HandoffEvidence{}, stateError(ctx, "MySQL candidate generation changed while reading shutdown evidence")
	}
	return HandoffEvidence{Intent: intent, FinishedAt: after.finishedAt, ShutdownLogHash: sha256.Sum256(log),
		RequiresManagedVolumeTransfer: true}, nil
}

func validateHandoffRestore(request Request, launch Launch, restored RestoredEvidence) error {
	if err := validateLaunch(request, launch); err != nil {
		return err
	}
	boot := restored.Boot
	expected := evidenceFor(
		request,
		launch,
		boot.Runtime.StartedAt,
		probeResult{version: boot.ServerVersion, uuid: boot.Runtime.ServerUUID},
	)
	if boot.Runtime.StartedAt.IsZero() || !equalRuntime(boot.Runtime, expected.Runtime) ||
		!mysql84protocol.ValidInstanceUUID(
			boot.Runtime.ServerUUID,
		) || mysql84protocol.ValidateObservedServerVersion(boot.ServerVersion) != nil ||
		restored.CatalogInventorySHA256 != request.ExpectedCatalogInventorySHA256 ||
		!dockerID.MatchString(restored.LoaderContainerID) || restored.LoaderContainerID == launch.ContainerID {
		return invalid("MySQL handoff differs from the verified restore")
	}
	return nil
}

func (executor *Executor) observeHandoffGeneration(ctx context.Context, request Request, launch Launch,
	restored RestoredEvidence,
) (observedCandidate, error) {
	state, err := executor.observe(ctx, request, launch)
	if err != nil {
		return observedCandidate{}, err
	}
	if !state.startedAt.Equal(restored.Boot.Runtime.StartedAt) {
		return observedCandidate{}, stateError(ctx, "MySQL handoff candidate generation changed")
	}
	return state, nil
}

func (executor *Executor) handoffStorage(ctx context.Context, request Request, launch Launch,
	state observedCandidate,
) (HandoffStorage, error) {
	storage, err := executor.handoffVolume(ctx, request, launch, state)
	if err != nil {
		return HandoffStorage{}, err
	}
	value, err := executor.handoffCommand(ctx, launch, "stat", nil, nil)
	if err != nil {
		return HandoffStorage{}, err
	}
	fields := strings.Fields(value)
	if len(fields) != 5 {
		return HandoffStorage{}, stateError(ctx, "MySQL candidate data inode record is invalid")
	}
	for index, target := range []*uint64{&storage.Device, &storage.Inode, &storage.UID, &storage.GID, &storage.Mode} {
		base := 10
		if index == 4 {
			base = 8
		}
		*target, err = strconv.ParseUint(fields[index], base, 64)
		if err != nil {
			return HandoffStorage{}, stateError(ctx, "MySQL candidate data inode record is invalid")
		}
	}
	if !validHandoffStorage(storage, launch) {
		return HandoffStorage{}, stateError(ctx, "MySQL candidate data inode record is invalid")
	}
	return storage, nil
}

func (executor *Executor) handoffVolume(ctx context.Context, request Request, launch Launch,
	state observedCandidate,
) (HandoffStorage, error) {
	data, err := executor.docker.VolumeInspect(ctx, launch.DataVolume, client.VolumeInspectOptions{})
	volume := data.Volume
	if err != nil || !matchesVolume(request, launch, volume) || volume.Mountpoint != state.volumeMountpoint ||
		!filepath.IsAbs(volume.Mountpoint) || filepath.Clean(volume.Mountpoint) != volume.Mountpoint ||
		filepath.Base(volume.Mountpoint) != "_data" || volume.CreatedAt == "" {
		return HandoffStorage{}, stateError(ctx, "MySQL candidate retained Docker volume identity changed")
	}
	return HandoffStorage{
		VolumeName:      volume.Name,
		Mountpoint:      volume.Mountpoint,
		VolumeCreatedAt: volume.CreatedAt,
	}, nil
}

func validHandoffStorage(storage HandoffStorage, launch Launch) bool {
	return storage.VolumeName == launch.DataVolume && filepath.IsAbs(storage.Mountpoint) &&
		filepath.Clean(storage.Mountpoint) == storage.Mountpoint && filepath.Base(storage.Mountpoint) == "_data" &&
		storage.VolumeCreatedAt != "" && storage.Inode != 0 && storage.UID != 0 && storage.GID != 0 &&
		storage.Mode >= 0o700 && storage.Mode <= 0o777
}

func (executor *Executor) confirmHandoffStorage(ctx context.Context, request Request, intent HandoffIntent,
	requireRunning bool,
) (observedCandidate, error) {
	state, err := executor.observeHandoffGeneration(ctx, request, intent.Launch, intent.Restored)
	if err != nil {
		return observedCandidate{}, err
	}
	// The stopped Docker container keeps a reference to its canonical local
	// volume. Check this exact reference until the transfer owner takes over.
	volume, err := executor.handoffVolume(ctx, request, intent.Launch, state)
	if err != nil {
		return observedCandidate{}, err
	}
	storage := intent.Storage
	if volume.Mountpoint != storage.Mountpoint || volume.VolumeCreatedAt != storage.VolumeCreatedAt ||
		(requireRunning && !state.running) {
		return observedCandidate{}, stateError(ctx, "MySQL candidate retained storage identity changed during handoff")
	}
	if requireRunning {
		current, err := executor.handoffStorage(ctx, request, intent.Launch, state)
		if err != nil {
			return observedCandidate{}, err
		}
		if current != storage {
			return observedCandidate{}, stateError(ctx, "MySQL candidate data directory inode changed during handoff")
		}
	}
	return state, nil
}

func (executor *Executor) replaceBootstrap(
	ctx context.Context,
	launch Launch,
	restored RestoredEvidence,
	bootstrap, approved []byte,
) error {
	ready, err := executor.handoffRoot(ctx, launch, restored, approved)
	if err != nil {
		return err
	}
	if !ready {
		oldRoot, err := executor.handoffRoot(ctx, launch, restored, bootstrap)
		if err != nil {
			return err
		}
		if !oldRoot {
			return stateError(ctx, "MySQL candidate rejected both approved root authorities")
		}
		// The root account can be tested after a lost response. Replace both
		// credentials in one atomic statement and keep secrets out of argv.
		sql := rotationSQL(approved)
		_, _ = executor.handoffCommand(ctx, launch, "rotate", bootstrap, sql)
		clear(sql)
	}
	ready, err = executor.handoffRoot(ctx, launch, restored, approved)
	if err != nil {
		return err
	}
	if !ready {
		return stateError(ctx, "MySQL candidate rejected the approved root authority after replacement")
	}
	oldRoot, err := executor.handoffRoot(ctx, launch, restored, bootstrap)
	if err != nil {
		return err
	}
	if oldRoot {
		return stateError(ctx, "MySQL candidate bootstrap root authority remains usable")
	}
	_, err = executor.handoffCommand(ctx, launch, "seal", approved, nil)
	return err
}

func rotationSQL(password []byte) []byte {
	const prefix = "SET SESSION sql_log_bin=OFF; SET SESSION sql_mode='NO_BACKSLASH_ESCAPES'; ALTER USER 'root'@'localhost' IDENTIFIED BY '"
	const secondAccount = "', 'root'@'127.0.0.1' IDENTIFIED BY '"
	const suffix = "';\n"
	escaped := bytes.ReplaceAll(password, []byte("'"), []byte("''"))
	defer clear(escaped)
	sql := make([]byte, 0, len(prefix)+len(secondAccount)+len(suffix)+2*len(escaped))
	sql = append(sql, prefix...)
	sql = append(sql, escaped...)
	sql = append(sql, secondAccount...)
	sql = append(sql, escaped...)
	return append(sql, suffix...)
}

func (executor *Executor) handoffRoot(
	ctx context.Context,
	launch Launch,
	restored RestoredEvidence,
	password []byte,
) (bool, error) {
	observed, err := executor.handoffCommand(ctx, launch, "root", password, nil)
	if err != nil || observed == "denied\ndenied" {
		return false, err
	}
	boot := restored.Boot
	identity := boot.ServerVersion + "\t" + boot.Runtime.ServerUUID + "\t" + strconv.FormatUint(
		restored.UserDatabases,
		10,
	)
	if observed != identity+"\troot@localhost\n"+identity+"\troot@127.0.0.1" {
		return false, stateError(ctx, "MySQL candidate root readback does not match the verified restored runtime")
	}
	return true, nil
}

const handoffScript = `
command=$1
if [ "$command" = stat ]; then
    test -d /var/lib/mysql && test ! -L /var/lib/mysql
    exec stat -c '%d %i %u %g %a' /var/lib/mysql
fi
IFS= read -r MYSQL_PWD
export MYSQL_PWD
socket=(--protocol=socket --socket=/run/gp-mysql-candidate/mysql.sock)
tcp=(--protocol=tcp --host=127.0.0.1 --port=3306 --ssl-mode=REQUIRED)
mysql_client=(mysql --no-defaults --no-login-paths --user=root --connect-timeout=3 --batch --skip-column-names --raw --binary-mode --default-character-set=utf8mb4)
case "$command" in
    root)
        selector="SELECT VERSION(), @@server_uuid, (SELECT COUNT(*) FROM information_schema.schemata WHERE SCHEMA_NAME NOT IN ('mysql','information_schema','performance_schema','sys','ndbinfo')), CURRENT_USER()"
        check_root() {
            if output=$("${mysql_client[@]}" "$@" --execute="$selector" 2>&1); then
                printf '%s\n' "$output"
            elif [[ "$output" == "ERROR 1045 (28000): "* ]]; then
                printf '%s\n' denied
            else
                return 1
            fi
        }
        check_root "${socket[@]}"
        check_root "${tcp[@]}"
        ;;
    rotate) exec "${mysql_client[@]}" "${socket[@]}" >/dev/null 2>&1 ;;
    seal) exec "${mysql_client[@]}" "${socket[@]}" --execute='SET GLOBAL local_infile=OFF; SET GLOBAL innodb_fast_shutdown=1;' >/dev/null 2>&1 ;;
    shutdown) exec mysqladmin --no-defaults --no-login-paths "${socket[@]}" --user=root --connect-timeout=3 shutdown >/dev/null 2>&1 ;;
    *) exit 1 ;;
esac
`

func (executor *Executor) handoffCommand(
	ctx context.Context,
	launch Launch,
	action string,
	password, sql []byte,
) (string, error) {
	var input []byte
	if len(password) != 0 {
		input = make([]byte, 0, len(password)+1+len(sql))
		input = append(input, password...)
		input = append(input, '\n')
		input = append(input, sql...)
		defer clear(input)
	}
	result, err := executor.commands.Run(ctx, runner.RunCmdOpts{
		Name: dockerCLI, Args: []string{"--host=unix:///var/run/docker.sock", "container", "exec", "--interactive",
			launch.ContainerID, "/bin/bash", "-euc", handoffScript, "groundplane-mysql-restore-handoff", action},
		Env: []string{
			"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
			"LC_ALL=C",
		}, ReplaceEnv: true,
		Stdin: input, Timeout: 30 * time.Second, CaptureLimitBytes: 1024,
	})
	defer clear(result.Stdout)
	defer clear(result.Stderr)
	if err != nil || result.ExitCode != 0 || len(result.Stderr) != 0 || len(result.Stdout) >= 1024 {
		return "", stateError(ctx, "MySQL candidate handoff command could not be verified")
	}
	return strings.TrimSuffix(string(result.Stdout), "\n"), nil
}
