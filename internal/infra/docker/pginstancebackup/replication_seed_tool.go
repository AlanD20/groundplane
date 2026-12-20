package pginstancebackup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
)

const replicationSeedLabel = "com.groundplane.pg-replication-seed"

func replicationSeedTool(
	request ReplicationSeedRequest,
	storage backingchange.PostgresStorageIdentity,
	socket string,
) toolboxRequest {
	receipt := request.SlotReceipt
	return toolboxRequest{
		stage:  request.Stage,
		phase:  "replication-seed",
		socket: socket,
		mount:  toolboxMountStageWrite,
		tool:   "sh",
		labels: []string{
			replicationSeedLabel + ".slot=" + receipt.Intent.Slot,
			replicationSeedLabel + ".receipt=" + request.SlotReceiptEvidence.SHA256,
			replicationSeedLabel + ".receipt-revision=" + strconv.FormatInt(request.SlotReceiptRevision, 10),
			replicationSeedLabel + ".source=" + request.Source.Target.ContainerID,
			replicationSeedLabel + ".stage-device=" + strconv.FormatUint(storage.Device, 10),
			replicationSeedLabel + ".stage-inode=" + strconv.FormatUint(storage.Inode, 10),
		},
		arguments: []string{"-ec", replicationSeedScript, "groundplane-pg16-replication-seed",
			receipt.Intent.Slot, receipt.Source.SystemID, strconv.FormatUint(uint64(receipt.Source.Timeline), 10)},
	}
}

func replicationSeedToolName(request ReplicationSeedRequest) string {
	return (toolboxRequest{stage: request.Stage, phase: "replication-seed"}).name()
}

type replicationSeedMount = struct {
	Type        string `json:"Type"`
	Name        string `json:"Name"`
	Destination string `json:"Destination"`
	Writable    bool   `json:"RW"`
}

func replicationSeedSocketMount(target backingchange.FenceTarget, mounts []replicationSeedMount,
	writable bool,
) (postgres16protocol.SocketVolume, error) {
	var socket postgres16protocol.SocketVolume
	for _, mount := range mounts {
		destination := path.Clean(mount.Destination)
		if destination == "/" || strings.HasPrefix(destination, socketDirectory+"/") ||
			strings.HasPrefix(socketDirectory, destination+"/") {
			return postgres16protocol.SocketVolume{}, invalidReplicationSeed()
		}
		if destination == socketDirectory {
			if socket.ServiceID != "" || mount.Destination != socketDirectory || mount.Type != "volume" ||
				mount.Writable != writable {
				return postgres16protocol.SocketVolume{}, invalidReplicationSeed()
			}
			var err error
			socket, err = postgres16protocol.OpenSocketVolumeName(
				target.EnvironmentID,
				target.ServiceID,
				target.DataVolumeID,
				mount.Name,
			)
			if err != nil {
				return postgres16protocol.SocketVolume{}, invalidReplicationSeed()
			}
		}
	}
	if socket.ServiceID == "" {
		return socket, invalidReplicationSeed()
	}
	return socket, nil
}

func validSeedSlotName(slot string) bool {
	if !strings.HasPrefix(slot, "gp_r_") || len(slot) != len("gp_r_")+48 {
		return false
	}
	for _, character := range slot[len("gp_r_"):] {
		if !(character >= '0' && character <= '9' || character >= 'a' && character <= 'f') {
			return false
		}
	}
	return true
}

var replicationSeedScript = `
identity() {
    result="$(
        ` + toolDirectory + `/psql --dbname='host=` + socketDirectory + ` port=5432 user=postgres dbname=postgres replication=true passfile=/dev/null' \
            --no-password --no-psqlrc --quiet --tuples-only --no-align --set=ON_ERROR_STOP=1 --command IDENTIFY_SYSTEM
    )"
    case "$result" in "$1|$2|"*) return 0 ;; *) return 1 ;; esac
}
preflight() {
    result="$(
        ` + toolDirectory + `/psql --host=` + socketDirectory + ` --username=postgres --dbname=postgres --no-password \
            --no-psqlrc --quiet --tuples-only --no-align --set=ON_ERROR_STOP=1 --command ` + quoteShellLiteral(
	"SELECT CASE WHEN current_setting('server_version_num')::integer / 10000 = 16 AND NOT pg_is_in_recovery() "+
		"AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_tablespace WHERE spcname NOT IN ('pg_default', 'pg_global')) THEN 'ready' ELSE 'unsupported' END;") + `
    )"
    [ "$result" = ready ]
}
umask 077
set -C
export PGCONNECT_TIMEOUT=3 PGPASSFILE=/dev/null PGSERVICEFILE=/dev/null
export PGOPTIONS='-c search_path=pg_catalog -c statement_timeout=4s -c local_preload_libraries= -c session_preload_libraries= -c dynamic_library_path='
[ ! -e '` + clusterDirectory + `' ]
[ ! -L '` + clusterDirectory + `' ]
identity "$2" "$3"
preflight
# A backup can legitimately outlive the metadata query statement timeout.
unset PGOPTIONS
` + toolDirectory + `/pg_basebackup --host=` + socketDirectory + ` --username=postgres --no-password --pgdata=` + clusterDirectory + ` \
    --format=plain --wal-method=stream --slot="$1" --manifest-checksums=SHA256
export PGOPTIONS='-c search_path=pg_catalog -c statement_timeout=4s -c local_preload_libraries= -c session_preload_libraries= -c dynamic_library_path='
identity "$2" "$3"
preflight
[ -f '` + clusterDirectory + `/postgresql.auto.conf' ]
[ ! -L '` + clusterDirectory + `/postgresql.auto.conf' ]
[ ! -e '` + clusterDirectory + `/recovery.signal' ]
[ ! -L '` + clusterDirectory + `/recovery.signal' ]
: >| '` + clusterDirectory + `/postgresql.auto.conf'
: > '` + clusterDirectory + `/standby.signal'
exec /bin/fsync '` + clusterDirectory + `/postgresql.auto.conf' '` + clusterDirectory + `/standby.signal' '` + clusterDirectory + `' '` + stageDirectory + `'
`

func (executor *Executor) inspectReplicationSeedWriter(ctx context.Context, request ReplicationSeedRequest,
	storage backingchange.PostgresStorageIdentity, id string,
) (replicationSeedObservation, error) {
	var zero replicationSeedObservation
	if !validContainerID(id) || id == request.Source.Target.ContainerID {
		return zero, invalidReplicationSeed()
	}
	const format = `{"Id":{{json .Id}},"Name":{{json .Name}},"Image":{{json .Image}},"Created":{{json .Created}},` +
		`"Config":{"Image":{{json .Config.Image}},"Entrypoint":{{json .Config.Entrypoint}},"Cmd":{{json .Config.Cmd}},"User":{{json .Config.User}},"Labels":{{json .Config.Labels}}},` +
		`"HostConfig":{{json .HostConfig}},"Mounts":{{json .Mounts}},"State":{{json .State}}}`
	value, err := executor.docker(ctx, inspectionTime, "inspect", "container", "inspect", "--format", format, id)
	if err != nil {
		return zero, err
	}
	defer clear(value)
	var observed captureWriterInspection
	if json.Unmarshal(value, &observed) != nil || observed.ID != id {
		return zero, invalidReplicationSeed()
	}
	socket, err := replicationSeedSocketMount(request.Source.Target, observed.Mounts, false)
	if err != nil {
		return zero, err
	}
	tool := replicationSeedTool(request, storage, socket.DockerName())
	if !executor.matchesReplicationSeedWriter(tool, observed) {
		return zero, invalidReplicationSeed()
	}
	volume, err := executor.observeVolume(ctx, socket.DockerName())
	if err != nil || len(volume.Options) != 0 || !socket.MatchesDockerLabels(volume.Labels) {
		return zero, invalidReplicationSeed()
	}
	state := replicationSeedWriterState(observed.State, request.SlotReceipt.ObservedAt)
	hash, err := replicationSeedConfigHash(tool, executor.tools.RepositoryDigest)
	if err != nil {
		return zero, err
	}
	effect := request.SlotReceipt.Intent.Effect
	return replicationSeedObservation{
		State:       state,
		CreatedAt:   observed.Created,
		StartedAt:   observed.State.StartedAt,
		DockerState: observed.State,
		Socket:      socket,
		Launch: backingchange.PostgresReplicationSeedLaunch{
			SlotReceiptEvidence: request.SlotReceiptEvidence, SlotReceiptRevision: request.SlotReceiptRevision,
			CandidateInput: effect.CandidateInput, CandidateVolume: effect.Target.VolumeID,
			HelperContainerID: id, HelperConfigSHA256: hash, StageVolume: request.Stage.VolumeName(), StageStorage: storage,
			ToolRepository: executor.tools.RepositoryDigest, ToolImageID: observed.Image,
			ObservedAt: time.Now().UTC(), CreatedOnly: state == CaptureUnstarted,
		},
	}, nil
}

func replicationSeedConfigHash(tool toolboxRequest, repository string) (string, error) {
	config, err := json.Marshal(struct {
		Name, Stage, Socket, Entrypoint, Repository string
		Arguments, Labels                           []string
	}{tool.name(), tool.stage.VolumeName(), tool.socket, tool.entrypoint(), repository, tool.arguments, tool.labels})
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256(config)
	return hex.EncodeToString(hash[:]), nil
}

func (executor *Executor) matchesReplicationSeedWriter(tool toolboxRequest, observed captureWriterInspection) bool {
	config, host := observed.Config, observed.HostConfig
	if observed.Name != "/"+tool.name() ||
		observed.Image != executor.tools.ImageID && observed.Image != executor.tools.ManifestDigest() ||
		config.Image != executor.tools.RepositoryDigest ||
		config.User != "70:70" ||
		!slices.Equal(config.Entrypoint, []string{tool.entrypoint()}) ||
		!slices.Equal(config.Command, tool.arguments) ||
		config.Labels[AttemptLabel] != tool.stage.AttemptID ||
		host.NetworkMode != "none" ||
		!host.ReadonlyRootfs ||
		host.Privileged ||
		host.AutoRemove ||
		len(host.CapAdd) != 0 ||
		host.PidMode == "host" ||
		strings.HasPrefix(host.PidMode, "container:") ||
		host.IpcMode == "host" ||
		strings.HasPrefix(host.IpcMode, "container:") ||
		len(host.CapDrop) != 1 ||
		strings.TrimPrefix(host.CapDrop[0], "CAP_") != "ALL" ||
		len(host.SecurityOpt) != 1 ||
		(host.SecurityOpt[0] != "no-new-privileges" && host.SecurityOpt[0] != "no-new-privileges:true") ||
		(host.RestartPolicy.Name != "no" && host.RestartPolicy.Name != "") ||
		len(observed.Mounts) != 2 {
		return false
	}
	for _, label := range tool.labels {
		key, value, _ := strings.Cut(label, "=")
		if config.Labels[key] != value {
			return false
		}
	}
	var socket, stage bool
	for _, mount := range observed.Mounts {
		if mount.Type != "volume" {
			return false
		}
		switch mount.Destination {
		case socketDirectory:
			socket = mount.Name == tool.socket && !mount.Writable
		case stageDirectory:
			stage = mount.Name == tool.stage.VolumeName() && mount.Writable
		default:
			return false
		}
	}
	return socket && stage
}

func (executor *Executor) attestReplicationSeedStage(ctx context.Context, request ReplicationSeedRequest,
	stage *instancestage.Stage,
) (backingchange.PostgresStorageIdentity, error) {
	var zero backingchange.PostgresStorageIdentity
	fd, device, inode, err := stage.DuplicateDirectory()
	if err != nil {
		return zero, err
	}
	if err := fd.Close(); err != nil {
		return zero, err
	}
	storage := backingchange.PostgresStorageIdentity{Device: device, Inode: inode}
	volume, err := executor.observeVolume(ctx, request.Stage.VolumeName())
	if err != nil {
		return zero, err
	}
	expectedStage, err := backingchange.PostgresReplicationSeedStageVolume(request.Attempt.ID)
	if err != nil || volume.Name != expectedStage || !storage.Valid() || storage == request.Source.Storage ||
		volume.Labels["com.groundplane.backup-instance.device"] != strconv.FormatUint(device, 10) ||
		volume.Labels["com.groundplane.backup-instance.inode"] != strconv.FormatUint(inode, 10) {
		return zero, invalidReplicationSeed()
	}
	if err := executor.validateStageVolume(ctx, request.Stage, volume); err != nil {
		return zero, err
	}
	return storage, nil
}
