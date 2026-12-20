package pginstancebackup

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	restoreSocketDirectory = "/run/gp-postgres-restore"
	restoreSocketOptions   = "rw,noexec,nosuid,nodev,size=16m,mode=0700,uid=70,gid=70"
	restoreDataDirectory   = "data"
	restoreMountDirectory  = "/var/lib/postgresql/data"
	restoreClusterPath     = restoreMountDirectory + "/" + restoreDataDirectory
	restoreProgram         = "gp-postgres16-restore-candidate"
	restorePointLabel      = "com.groundplane.pg-instance-restore.point"
	restoreCatalogLabel    = "com.groundplane.pg-instance-restore.catalog"
)

// Boot directly from the verified disposable copy. The archived operator
// configuration and generated ALTER SYSTEM settings cannot control this boot.
// Neither the base image's initialize-if-empty entrypoint nor recovery hooks
// are executed by this launcher.
const restoreCandidateScript = `
umask 077
[ -d '` + restoreClusterPath + `' ]
[ ! -L '` + restoreClusterPath + `' ]
[ -f '` + restoreClusterPath + `/PG_VERSION' ]
[ ! -L '` + restoreClusterPath + `/PG_VERSION' ]
IFS= read -r major < '` + restoreClusterPath + `/PG_VERSION'
[ "$major" = 16 ]
[ ! -e '` + restoreClusterPath + `/standby.signal' ]
[ ! -L '` + restoreClusterPath + `/standby.signal' ]
[ ! -e '` + restoreClusterPath + `/recovery.signal' ]
[ ! -L '` + restoreClusterPath + `/recovery.signal' ]
[ ! -e '` + restoreClusterPath + `/postmaster.pid' ]
[ ! -L '` + restoreClusterPath + `/postmaster.pid' ]
/bin/rm -f -- '` + restoreClusterPath + `/postgresql.auto.conf'
printf 'local all postgres peer\n' > '` + restoreSocketDirectory + `/pg_hba.conf'
: > '` + restoreSocketDirectory + `/pg_ident.conf'
: > '` + restoreSocketDirectory + `/postgresql.conf'
exec /usr/local/bin/postgres -D '` + restoreClusterPath + `' \
  -c config_file='` + restoreSocketDirectory + `/postgresql.conf' \
  -c hba_file='` + restoreSocketDirectory + `/pg_hba.conf' \
  -c ident_file='` + restoreSocketDirectory + `/pg_ident.conf' \
  -c listen_addresses= -c unix_socket_directories='` + restoreSocketDirectory + `' \
  -c ssl=off -c archive_mode=off -c archive_command= -c archive_library= \
  -c restore_command= -c recovery_end_command= -c archive_cleanup_command= \
  -c primary_conninfo= -c primary_slot_name= -c hot_standby=off \
  -c shared_preload_libraries= -c local_preload_libraries= -c session_preload_libraries= \
  -c dynamic_library_path= -c default_transaction_read_only=on
`

type restoreCandidateInspection struct {
	captureWriterInspection
	HostConfig struct {
		NetworkMode    string                `json:"NetworkMode"`
		PidMode        string                `json:"PidMode"`
		IpcMode        string                `json:"IpcMode"`
		ReadonlyRootfs bool                  `json:"ReadonlyRootfs"`
		Privileged     bool                  `json:"Privileged"`
		AutoRemove     bool                  `json:"AutoRemove"`
		PublishAll     bool                  `json:"PublishAllPorts"`
		PortBindings   map[string][]struct{} `json:"PortBindings"`
		Tmpfs          map[string]string     `json:"Tmpfs"`
		CapAdd         []string              `json:"CapAdd"`
		CapDrop        []string              `json:"CapDrop"`
		SecurityOpt    []string              `json:"SecurityOpt"`
		RestartPolicy  struct {
			Name string `json:"Name"`
		} `json:"RestartPolicy"`
	} `json:"HostConfig"`
}

func restoreCandidateName(request RestoreCandidateRequest) string {
	return request.Stage.VolumeName() + "-restore"
}

func (executor *Executor) createRestoreCandidate(ctx context.Context, request RestoreCandidateRequest) (string, error) {
	return executor.createPrivateRestoreCandidate(ctx, request, restoreCandidateName(request),
		restoreCatalogLabel+"="+hex.EncodeToString(request.ExpectedCatalogSHA256[:]),
		[]string{"-ec", restoreCandidateScript, restoreProgram})
}

func (executor *Executor) createPrivateRestoreCandidate(ctx context.Context, request RestoreCandidateRequest,
	name, authorityLabel string, program []string,
) (string, error) {
	output, err := executor.docker(ctx, inspectionTime, "create restore candidate",
		append([]string{"container", "create", "--pull=never", "--restart=no", "--name=" + name,
			"--label=" + AttemptLabel + "=" + request.Stage.AttemptID, "--label=" + captureTaskLabel + "=" + request.Stage.TaskID,
			"--label=" + restorePointLabel + "=" + request.PointID, "--label=" + authorityLabel,
			"--network=none", "--read-only", "--user=70:70", "--cap-drop=ALL", "--security-opt=no-new-privileges",
			"--pids-limit=512", "--log-driver=none", "--no-healthcheck", "--entrypoint=/bin/sh",
			"--tmpfs=" + restoreSocketDirectory + ":" + restoreSocketOptions,
			// Mount over the official image's VOLUME to avoid an automatically
			// allocated second writable volume at its default PGDATA location.
			"--mount=" + volumeMount(request.Stage.VolumeName(), restoreMountDirectory, false),
			request.ImageReference}, program...)...)
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(string(output))
	if !validContainerID(id) {
		return "", errs.New(errs.KindStateConflict, "postgres restore candidate creation has uncertain ownership")
	}
	return id, nil
}

func (executor *Executor) requireUnstartedRestoreCandidate(ctx context.Context, request RestoreCandidateRequest,
	launch RestoreCandidateLaunch,
) error {
	observed, err := executor.observeRestoreCandidate(ctx, request, launch)
	if err != nil {
		return err
	}
	state := observed.State
	if state.Status != "created" || state.Running || state.OOMKilled || state.ExitCode != 0 ||
		!state.StartedAt.IsZero() ||
		!state.FinishedAt.IsZero() {
		return errs.New(
			errs.KindStateConflict,
			"postgres restore candidate must remain unstarted until launch is recorded",
		)
	}
	return nil
}

func (executor *Executor) observeRestoreCandidate(ctx context.Context, request RestoreCandidateRequest,
	launch RestoreCandidateLaunch,
) (restoreCandidateInspection, error) {
	if err := validateRestoreLaunch(request, launch); err != nil {
		return restoreCandidateInspection{}, err
	}
	observed, err := executor.inspectPrivateRestoreCandidate(ctx, request.Stage, launch.ContainerID)
	if err != nil {
		return restoreCandidateInspection{}, err
	}
	if !matchesRestoreCandidate(request, observed) {
		return restoreCandidateInspection{}, errs.New(
			errs.KindStateConflict,
			"postgres restore candidate differs from its isolated runtime authority",
		)
	}
	return observed, nil
}

func (executor *Executor) inspectPrivateRestoreCandidate(
	ctx context.Context,
	stage Stage,
	containerID string,
) (restoreCandidateInspection, error) {
	if err := executor.observeStage(ctx, stage); err != nil {
		return restoreCandidateInspection{}, err
	}
	// Avoid exporting a database image's environment through the inspection.
	const format = `{"Id":{{json .Id}},"Name":{{json .Name}},"Image":{{json .Image}},` +
		`"Config":{"Image":{{json .Config.Image}},"Entrypoint":{{json .Config.Entrypoint}},"Cmd":{{json .Config.Cmd}},"User":{{json .Config.User}},"Labels":{{json .Config.Labels}}},` +
		`"HostConfig":{{json .HostConfig}},"Mounts":{{json .Mounts}},"State":{{json .State}}}`
	value, err := executor.docker(
		ctx,
		inspectionTime,
		"inspect restore candidate",
		"container",
		"inspect",
		"--format",
		format,
		containerID,
	)
	if err != nil {
		return restoreCandidateInspection{}, err
	}
	defer clear(value)
	var observed restoreCandidateInspection
	if json.Unmarshal(value, &observed) != nil || observed.ID != containerID {
		return restoreCandidateInspection{}, errs.New(
			errs.KindStateConflict,
			"postgres restore candidate differs from its isolated runtime authority",
		)
	}
	if observed.State.Paused || observed.State.Restarting || observed.State.Dead {
		return restoreCandidateInspection{}, errs.New(
			errs.KindStateConflict,
			"postgres restore candidate state is indeterminate",
		)
	}
	return observed, nil
}

func matchesRestoreCandidate(request RestoreCandidateRequest, observed restoreCandidateInspection) bool {
	return matchesPrivateRestoreCandidateEnvelope(
		request,
		observed,
		restoreCandidateName(request),
		[]string{"-ec", restoreCandidateScript, restoreProgram},
	) &&
		observed.Config.Labels[restoreCatalogLabel] == hex.EncodeToString(request.ExpectedCatalogSHA256[:])
}

func matchesPrivateRestoreCandidateEnvelope(
	request RestoreCandidateRequest,
	observed restoreCandidateInspection,
	name string,
	command []string,
) bool {
	configuration := observed.Config
	host := observed.HostConfig
	if observed.Name != "/"+name || observed.Image != request.ImageID ||
		configuration.Image != request.ImageReference ||
		configuration.User != "70:70" ||
		!slices.Equal(configuration.Entrypoint, []string{"/bin/sh"}) ||
		!slices.Equal(configuration.Command, command) ||
		configuration.Labels[AttemptLabel] != request.Stage.AttemptID ||
		configuration.Labels[captureTaskLabel] != request.Stage.TaskID ||
		configuration.Labels[restorePointLabel] != request.PointID ||
		host.NetworkMode != "none" ||
		!host.ReadonlyRootfs ||
		host.Privileged ||
		host.AutoRemove ||
		host.PublishAll ||
		len(host.PortBindings) != 0 ||
		host.PidMode == "host" ||
		strings.HasPrefix(host.PidMode, "container:") ||
		host.IpcMode == "host" ||
		strings.HasPrefix(host.IpcMode, "container:") ||
		len(host.Tmpfs) != 1 ||
		host.Tmpfs[restoreSocketDirectory] != restoreSocketOptions ||
		len(host.CapAdd) != 0 ||
		len(host.CapDrop) != 1 ||
		strings.TrimPrefix(host.CapDrop[0], "CAP_") != "ALL" ||
		len(host.SecurityOpt) != 1 ||
		(host.SecurityOpt[0] != "no-new-privileges" && host.SecurityOpt[0] != "no-new-privileges:true") ||
		(host.RestartPolicy.Name != "no" && host.RestartPolicy.Name != "") {
		return false
	}
	var stageMounts, tmpfsMounts int
	for _, mount := range observed.Mounts {
		switch mount.Destination {
		case restoreMountDirectory:
			if mount.Type != "volume" || mount.Name != request.Stage.VolumeName() || !mount.Writable {
				return false
			}
			stageMounts++
		case restoreSocketDirectory:
			if mount.Type != "tmpfs" || mount.Name != "" {
				return false
			}
			tmpfsMounts++
		default:
			return false
		}
	}
	return stageMounts == 1 && tmpfsMounts <= 1
}
