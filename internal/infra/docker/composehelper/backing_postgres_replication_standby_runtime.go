package composehelper

import (
	"context"
	"encoding/json"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

const (
	privateStandbyDataMount = "/var/lib/postgresql/data"
	privateStandbyData      = privateStandbyDataMount + "/data"
	privateStandbyAccess    = "/run/gp-postgres-standby"
	privateStandbySocket    = postgres16protocol.SocketDirectory
	privateStandbyTmpfs     = "rw,noexec,nosuid,nodev,size=16m,mode=0700,uid=70,gid=70"
	privateStandbyProgram   = "groundplane-pg16-private-standby"
)

// The WAL receiver is a PostgreSQL module. Resolve it only from the pinned
// image's built-in library directory, never from the restored data volume.
const postgresPrivateStandbyScript = `
[ -f '` + privateStandbyData + `/PG_VERSION' ] && [ ! -L '` + privateStandbyData + `/PG_VERSION' ]
IFS= read -r major < '` + privateStandbyData + `/PG_VERSION'
[ "$major" = 16 ]
[ -f '` + privateStandbyData + `/standby.signal' ] && [ ! -L '` + privateStandbyData + `/standby.signal' ]
[ ! -s '` + privateStandbyData + `/standby.signal' ]
[ -f '` + privateStandbyData + `/postgresql.auto.conf' ] && [ ! -L '` + privateStandbyData + `/postgresql.auto.conf' ]
[ ! -s '` + privateStandbyData + `/postgresql.auto.conf' ]
[ ! -e '` + privateStandbyData + `/recovery.signal' ] && [ ! -L '` + privateStandbyData + `/recovery.signal' ]
[ ! -e '` + privateStandbyData + `/postmaster.pid' ] && [ ! -L '` + privateStandbyData + `/postmaster.pid' ]
exec /usr/local/bin/postgres -D '` + privateStandbyData + `' \
 -c config_file='` + privateStandbyAccess + `/postgresql.conf' \
 -c hba_file='` + privateStandbyAccess + `/pg_hba.conf' \
 -c ident_file='` + privateStandbyAccess + `/pg_ident.conf' \
 -c listen_addresses= -c unix_socket_directories='` + privateStandbySocket + `' -c unix_socket_permissions=0700 \
 -c hot_standby=on -c default_transaction_read_only=on -c primary_slot_name="$1" -c recovery_target_timeline="$2" \
 -c recovery_target_action=pause \
 -c archive_mode=off -c archive_command= -c archive_library= -c restore_command= -c recovery_end_command= -c archive_cleanup_command= \
 -c shared_preload_libraries= -c local_preload_libraries= -c session_preload_libraries= -c dynamic_library_path='$libdir'
`

func privatePostgresStandbyCommand(input PostgresReplicationStandbyInput) []string {
	return []string{"-ec", postgresPrivateStandbyScript, privateStandbyProgram, input.SlotReceipt.Intent.Slot,
		strconv.FormatUint(uint64(input.SlotReceipt.Source.Timeline), 10)}
}

func privatePostgresStandbyAccessVolume(input PostgresReplicationStandbyInput) string {
	return "gp-pg-standby-access-" + strings.ToLower(input.Scope.Attempt.ID)
}

type privatePostgresStandbyEndpoint struct {
	NetworkID  string
	EndpointID string
	Address    netip.Addr
}

type privatePostgresStandbyInspection struct {
	Status, ContainerID string
	Running             bool
	CreatedAt           time.Time
	StartedAt           time.Time
	FinishedAt          time.Time
	CleanExitStatus     bool
	ExitCode            int
	ExitKnown           bool
	OOMKilled           bool
	Endpoint            privatePostgresStandbyEndpoint
}

func (runtime privatePostgresStandbyInspection) created() bool {
	return runtime.Status == "created" && !runtime.Running && runtime.StartedAt.IsZero()
}
func (runtime privatePostgresStandbyInspection) running() bool {
	return runtime.Status == "running" && runtime.Running && !runtime.StartedAt.IsZero() &&
		validReplicationDockerID(runtime.Endpoint.EndpointID)
}

func (runtime privatePostgresStandbyInspection) cleanlyExited() bool {
	return runtime.Status == "exited" && !runtime.Running && runtime.CleanExitStatus &&
		!runtime.StartedAt.IsZero() && runtime.FinishedAt.After(runtime.StartedAt)
}

func (runtime privatePostgresStandbyInspection) exited() bool {
	return runtime.Status == "exited" && !runtime.Running && runtime.ExitKnown &&
		!runtime.StartedAt.IsZero() && runtime.FinishedAt.After(runtime.StartedAt)
}

type privatePostgresStandbyDocker struct {
	ID, Image, Name string
	Created         time.Time
	Config          struct {
		Image, User     string
		Entrypoint, Cmd []string
		Labels          map[string]string
		Healthcheck     struct{ Test []string }
	}
	State struct {
		Status     string
		StartedAt  time.Time
		FinishedAt time.Time
		ExitCode   *int
		OOMKilled  *bool
		Running    bool
		Paused     bool
		Restarting bool
		Dead       bool
	}
	Host struct {
		NetworkMode, PidMode, IpcMode                           string
		ReadonlyRootfs, Privileged, AutoRemove, PublishAllPorts bool
		CapAdd, CapDrop, SecurityOpt                            []string
		Binds, GroupAdd, Links, ExtraHosts                      []string
		Devices, DeviceRequests                                 []json.RawMessage
		Tmpfs                                                   map[string]string
		PortBindings                                            map[string][]json.RawMessage
		RestartPolicy                                           struct{ Name string }
		Mounts                                                  []privatePostgresStandbyMountSpec
	}
	Networks map[string]struct {
		NetworkID, EndpointID, IPAddress, GlobalIPv6Address string
		IPAMConfig                                          struct{ IPv4Address, IPv6Address string }
	}
	Mounts []struct {
		Type, Name, Destination string
		RW                      bool
	}
}

type privatePostgresStandbyMountSpec struct {
	Type, Source, Target string
	ReadOnly             bool
	VolumeOptions        struct{ NoCopy bool }
}

func inspectPrivatePostgresStandby(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresReplicationStandbyInput,
) (
	privatePostgresStandbyInspection, error,
) {
	return inspectPrivatePostgresStandbyAt(ctx, taskRunner, input, input.ContainerID)
}

func inspectPrivatePostgresStandbyAt(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresReplicationStandbyInput,
	selector string,
) (privatePostgresStandbyInspection, error) {
	return inspectPrivatePostgresStandbyLifecycle(ctx, taskRunner, input, selector, false)
}

func inspectPrivatePostgresStandbyLifecycle(ctx context.Context, taskRunner runner.Runner,
	input PostgresReplicationStandbyInput, selector string, recoverExit bool,
) (privatePostgresStandbyInspection, error) {
	const format = `{"Id":{{json .Id}},"Image":{{json .Image}},"Name":{{json .Name}},"Created":{{json .Created}},"State":{{json .State}},` +
		`"Config":{"Image":{{json .Config.Image}},"User":{{json .Config.User}},"Entrypoint":{{json .Config.Entrypoint}},"Cmd":{{json .Config.Cmd}},"Labels":{{json .Config.Labels}},"Healthcheck":{{json .Config.Healthcheck}}},` +
		`"Host":{{json .HostConfig}},"Networks":{{json .NetworkSettings.Networks}},"Mounts":{{json .Mounts}}}`
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "inspect", "--format", format, selector}})
	if err != nil {
		return privatePostgresStandbyInspection{}, err
	}
	defer clear(result.Stdout)
	var observed privatePostgresStandbyDocker
	if json.Unmarshal(result.Stdout, &observed) != nil {
		return privatePostgresStandbyInspection{}, invalidReplicationProbe()
	}
	if input.ContainerID == "" {
		if selector != privatePostgresStandbyName(input) || !validReplicationDockerID(observed.ID) {
			return privatePostgresStandbyInspection{}, invalidReplicationProbe()
		}
		input.ContainerID = observed.ID
	}
	return matchPrivatePostgresStandbyLifecycle(input, observed, recoverExit)
}

func matchPrivatePostgresStandby(
	input PostgresReplicationStandbyInput,
	observed privatePostgresStandbyDocker,
) (privatePostgresStandbyInspection, error) {
	return matchPrivatePostgresStandbyLifecycle(input, observed, false)
}

func matchPrivatePostgresStandbyLifecycle(input PostgresReplicationStandbyInput, observed privatePostgresStandbyDocker,
	recoverExit bool,
) (privatePostgresStandbyInspection, error) {
	var zero privatePostgresStandbyInspection
	config, host, state := observed.Config, observed.Host, observed.State
	network, err := networkname.New(input.Network)
	if err != nil || observed.ID != input.ContainerID || observed.Image != input.ImageID ||
		observed.Name != "/"+privatePostgresStandbyName(
			input,
		) || config.Image != input.ImageReference || config.User != "70:70" ||
		!slices.Equal(
			config.Entrypoint,
			[]string{"/bin/sh"},
		) || !slices.Equal(config.Cmd, privatePostgresStandbyCommand(input)) ||
		!slices.Equal(
			config.Healthcheck.Test,
			[]string{"NONE"},
		) || config.Labels[postgresStandbyAttemptLabel] != input.Scope.Attempt.ID ||
		config.Labels[postgresStandbyManifestLabel] != input.Seed.ManifestSHA256 ||
		host.NetworkMode != network && host.NetworkMode != input.NetworkID || !host.ReadonlyRootfs || host.Privileged ||
		host.AutoRemove || host.PublishAllPorts || len(host.PortBindings) != 0 || len(host.CapAdd) != 0 ||
		len(host.CapDrop) != 1 || strings.TrimPrefix(host.CapDrop[0], "CAP_") != "ALL" ||
		len(
			host.SecurityOpt,
		) != 1 || host.SecurityOpt[0] != "no-new-privileges" && host.SecurityOpt[0] != "no-new-privileges:true" ||
		host.PidMode == "host" || strings.HasPrefix(host.PidMode, "container:") || host.IpcMode != "private" ||
		len(host.Binds) != 0 || len(host.GroupAdd) != 0 || len(host.Links) != 0 || len(host.ExtraHosts) != 0 ||
		len(host.Devices) != 0 || len(host.DeviceRequests) != 0 ||
		len(host.Tmpfs) != 1 || host.Tmpfs[privateStandbySocket] != privateStandbyTmpfs ||
		host.RestartPolicy.Name != "no" &&
			host.RestartPolicy.Name != "" || state.Paused || state.Restarting || state.Dead ||
		!privatePostgresStandbyMountsMatch(input, observed) || len(observed.Networks) != 1 {
		return zero, invalidReplicationProbe()
	}
	endpoint, exists := observed.Networks[network]
	if !exists {
		endpoint, exists = observed.Networks[input.NetworkID]
	}
	if !exists || endpoint.IPAMConfig.IPv4Address != input.StandbyAddress.String() ||
		endpoint.IPAMConfig.IPv6Address != "" ||
		endpoint.GlobalIPv6Address != "" {
		return zero, invalidReplicationProbe()
	}
	result := privatePostgresStandbyInspection{Status: state.Status, ContainerID: observed.ID, Running: state.Running,
		CreatedAt: observed.Created, StartedAt: state.StartedAt, FinishedAt: state.FinishedAt,
		CleanExitStatus: state.ExitCode != nil && *state.ExitCode == 0 && state.OOMKilled != nil && !*state.OOMKilled}
	if state.Status == "exited" && state.ExitCode != nil && *state.ExitCode >= 0 && *state.ExitCode <= 255 &&
		state.OOMKilled != nil {
		result.ExitCode, result.ExitKnown, result.OOMKilled = *state.ExitCode, true, *state.OOMKilled
	}
	if (result.created() || result.cleanlyExited() || recoverExit && result.exited()) && endpoint.EndpointID == "" &&
		endpoint.IPAddress == "" &&
		(endpoint.NetworkID == "" || endpoint.NetworkID == input.NetworkID) {
		return result, nil
	}
	address, err := netip.ParseAddr(endpoint.IPAddress)
	if err != nil || address != input.StandbyAddress || endpoint.NetworkID != input.NetworkID ||
		!validReplicationDockerID(endpoint.EndpointID) ||
		state.Status != "running" ||
		!state.Running ||
		state.StartedAt.IsZero() {
		return zero, invalidReplicationProbe()
	}
	result.Endpoint = privatePostgresStandbyEndpoint{
		NetworkID:  endpoint.NetworkID,
		EndpointID: endpoint.EndpointID,
		Address:    address,
	}
	return result, nil
}

func privatePostgresStandbyMountsMatch(
	input PostgresReplicationStandbyInput,
	observed privatePostgresStandbyDocker,
) bool {
	if len(observed.Host.Mounts) != 2 {
		return false
	}
	specs := map[string]string{
		privateStandbyDataMount: input.Seed.Launch.StageVolume,
		privateStandbyAccess:    privatePostgresStandbyAccessVolume(input),
	}
	for _, spec := range observed.Host.Mounts {
		name, found := specs[spec.Target]
		if !found || spec.Type != "volume" || spec.Source != name || !spec.VolumeOptions.NoCopy ||
			spec.ReadOnly != (spec.Target == privateStandbyAccess) {
			return false
		}
		delete(specs, spec.Target)
	}
	data, access, socket := 0, 0, 0
	for _, mount := range observed.Mounts {
		switch {
		case mount.Destination == privateStandbyDataMount && mount.Type == "volume" && mount.Name == input.Seed.Launch.StageVolume && mount.RW:
			data++
		case mount.Destination == privateStandbyAccess && mount.Type == "volume" && mount.Name == privatePostgresStandbyAccessVolume(input) && !mount.RW:
			access++
		case mount.Destination == privateStandbySocket && mount.Type == "tmpfs" && mount.Name == "":
			socket++
		default:
			return false
		}
	}
	return data == 1 && access == 1 && socket <= 1
}
