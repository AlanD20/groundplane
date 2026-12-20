// Package mysqlinstancebackup runs the closed MySQL 8.4 instance dump and
// load operations against a captured managed Docker runtime.
package mysqlinstancebackup

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
)

const (
	// RestoreCandidateLabel must be set by the owner of the prepared runtime.
	RestoreCandidateLabel = "com.groundplane.mysql-instance-restore-task"
	// StagingTaskLabel binds a private archive staging volume to its Task.
	StagingTaskLabel = "com.groundplane.mysql-instance-backup-task"
	requestLabel     = "com.groundplane.mysql-instance-request-sha256"
	managedLabel     = "com.groundplane.managed"
	kindLabel        = "com.groundplane.kind"
	helperKind       = "mysql-instance-backup"
	archiveRoot      = "/groundplane-stage"
	mysqlData        = "/var/lib/mysql"
)

var (
	containerIDPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
	volumeNamePattern  = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{1,254}$`)
	serverUUIDPattern  = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)
	accountNamePattern = regexp.MustCompile(`^[a-zA-Z0-9_]{1,32}$`)
)

type Operation = mysql84protocol.InstanceToolOperation

const (
	Capture = mysql84protocol.InstanceToolCapture
	Restore = mysql84protocol.InstanceToolRestore
)

type Runtime = mysql84protocol.InstanceRuntime
type Request = mysql84protocol.InstanceToolRequest

type Credential struct {
	User     string
	Password []byte
}

type Launch struct {
	HelperID      string
	RequestSHA256 string
	Request       Request
}

// LaunchRecorder commits the exact helper identity before it is started. The
// recorder must allow at most one launch per attempt. It never authorizes
// another writer after an existing launch was retired or its start is unknown.
type LaunchRecorder interface {
	RecordMySQLInstanceBackupLaunch(context.Context, Launch) error
}

type engine interface {
	ImageInspect(context.Context, string, ...client.ImageInspectOption) (client.ImageInspectResult, error)
	VolumeInspect(context.Context, string, client.VolumeInspectOptions) (client.VolumeInspectResult, error)
	NetworkInspect(context.Context, string, client.NetworkInspectOptions) (client.NetworkInspectResult, error)
	ContainerInspect(context.Context, string, client.ContainerInspectOptions) (client.ContainerInspectResult, error)
	ContainerCreate(context.Context, client.ContainerCreateOptions) (client.ContainerCreateResult, error)
	ContainerAttach(context.Context, string, client.ContainerAttachOptions) (client.ContainerAttachResult, error)
	ContainerWait(context.Context, string, client.ContainerWaitOptions) client.ContainerWaitResult
	ContainerStart(context.Context, string, client.ContainerStartOptions) (client.ContainerStartResult, error)
	ContainerRemove(context.Context, string, client.ContainerRemoveOptions) (client.ContainerRemoveResult, error)
	CopyFromContainer(context.Context, string, client.CopyFromContainerOptions) (client.CopyFromContainerResult, error)
	Close() error
}

type Executor struct {
	engine         engine
	validateVolume func(context.Context, instancestage.Spec, instancestage.Volume) error
}

func New() (*Executor, error) {
	docker, err := client.New(client.WithHost("unix:///var/run/docker.sock"))
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	return &Executor{engine: docker, validateVolume: instancestage.ValidateVolume}, nil
}

func (executor *Executor) Close() error {
	return executor.engine.Close()
}

// Run expects an empty capture volume or an authenticated restore archive
// under its dump directory. The caller owns task progress, artifact retention,
// volume quotas, candidate promotion, and the retained helper's retirement.
func (executor *Executor) Run(
	ctx context.Context,
	request Request,
	credential Credential,
	recorder LaunchRecorder,
) (Launch, error) {
	if _, bounded := ctx.Deadline(); !bounded || recorder == nil || !validRequest(request) ||
		!validCredential(credential) {
		return Launch{}, errs.New(errs.KindValidationFailed, "MySQL instance backup execution input is invalid")
	}
	request.ExcludedUsers = slices.Clone(request.ExcludedUsers)
	digest, err := requestDigest(request)
	if err != nil {
		return Launch{}, err
	}
	if err := executor.attestRuntime(ctx, request); err != nil {
		return Launch{}, err
	}
	if err := executor.attestToolAndStage(ctx, request); err != nil {
		return Launch{}, err
	}
	encoded, err := json.Marshal(toolInput{
		User: credential.User, Password: string(credential.Password), UUID: request.Runtime.ServerUUID,
		ExcludedUsers:                  append([]string{credential.User}, request.ExcludedUsers...),
		ExpectedCatalogInventorySHA256: request.ExpectedCatalogInventorySHA256,
	})
	if err != nil {
		return Launch{}, errs.New(errs.KindInternal, "encode MySQL instance backup input")
	}
	defer clear(encoded)

	created, err := executor.engine.ContainerCreate(ctx, helperOptions(request, digest))
	if err != nil || !containerIDPattern.MatchString(created.ID) {
		return Launch{}, operationError(ctx, "create MySQL instance backup helper")
	}
	launch := Launch{HelperID: created.ID, RequestSHA256: digest, Request: request}
	if err := executor.requireUnstarted(ctx, launch); err != nil {
		return launch, err
	}
	checkpoint := launch
	checkpoint.Request.ExcludedUsers = slices.Clone(request.ExcludedUsers)
	if err := recorder.RecordMySQLInstanceBackupLaunch(ctx, checkpoint); err != nil {
		return launch, err
	}
	if err := executor.requireUnstarted(ctx, launch); err != nil {
		return launch, err
	}
	if err := executor.runHelper(ctx, launch, encoded); err != nil {
		return launch, err
	}
	if request.Operation == Capture {
		_, err := executor.Resume(ctx, request, launch)
		return launch, err
	}
	return launch, executor.VerifyRestore(ctx, request, launch)
}

func (executor *Executor) runHelper(ctx context.Context, launch Launch, input []byte) error {
	attached, err := executor.engine.ContainerAttach(
		ctx,
		launch.HelperID,
		client.ContainerAttachOptions{Stream: true, Stdin: true},
	)
	if err != nil || attached.Conn == nil {
		return operationError(ctx, "attach MySQL instance backup helper input")
	}
	stopCancellation := context.AfterFunc(ctx, attached.Close)
	defer stopCancellation()
	defer attached.Close()
	if _, err := executor.engine.ContainerStart(ctx, launch.HelperID, client.ContainerStartOptions{}); err != nil {
		return operationError(ctx, "start MySQL instance backup helper")
	}
	written, err := attached.Conn.Write(input)
	if err != nil || written != len(input) {
		return operationError(ctx, "deliver MySQL instance backup helper input")
	}
	if err := attached.CloseWrite(); err != nil {
		return operationError(ctx, "close MySQL instance backup helper input")
	}
	return executor.waitHelper(ctx, launch.HelperID)
}

func (executor *Executor) waitHelper(ctx context.Context, containerID string) error {
	wait := executor.engine.ContainerWait(
		ctx,
		containerID,
		client.ContainerWaitOptions{Condition: container.WaitConditionNotRunning},
	)
	if wait.Result == nil || wait.Error == nil {
		return operationError(ctx, "wait for MySQL instance backup helper")
	}
	// The engine completes the wait with a result or a transport error when
	// the bound context expires. Consume it even if operation cancellation
	// races a successful response.
	select {
	case outcome, open := <-wait.Result:
		if !open || outcome.Error != nil || outcome.StatusCode != 0 {
			return operationError(ctx, "MySQL instance backup tool failed")
		}
		return nil
	case <-wait.Error:
		return operationError(ctx, "read MySQL instance backup tool result")
	}
}

type toolInput struct {
	User                           string   `json:"user"`
	Password                       string   `json:"password"`
	UUID                           string   `json:"uuid"`
	ExcludedUsers                  []string `json:"excludedUsers"`
	ExpectedCatalogInventorySHA256 string   `json:"expected_catalog_inventory_sha256,omitempty"`
}

func validRequest(request Request) bool {
	runtime := request.Runtime
	if (request.Operation != Capture && request.Operation != Restore) ||
		ids.Validate(ids.KindTask, request.TaskID) != nil || ids.Validate(ids.KindService, runtime.ServiceID) != nil ||
		ids.Validate(ids.KindAttempt, request.AttemptID) != nil ||
		(request.Operation == Capture && ids.Validate(ids.KindRecoveryPoint, request.PointID) != nil) ||
		!containerIDPattern.MatchString(runtime.ContainerID) || !workloadimage.LocalIDValid(runtime.ImageID) ||
		runtime.StartedAt.IsZero() || !serverUUIDPattern.MatchString(runtime.ServerUUID) ||
		!volumeNamePattern.MatchString(runtime.DataVolume) || !volumeNamePattern.MatchString(request.StagingVolume) ||
		request.StagingVolume == runtime.DataVolume || !imageref.IsDigestPinned(request.ToolImageReference) ||
		request.StagingVolume != stageSpec(request).VolumeName() ||
		!workloadimage.LocalIDValid(request.ToolImageID) ||
		(request.Operation == Restore && (!containerIDPattern.MatchString(runtime.IsolationNetwork) ||
			ids.Validate(ids.KindRecoveryPoint, request.PointID) != nil || !validCatalogDigest(request.ExpectedCatalogInventorySHA256))) ||
		(request.Operation == Capture && request.ExpectedCatalogInventorySHA256 != "") ||
		len(request.ExcludedUsers) > 64 {
		return false
	}
	for _, excluded := range request.ExcludedUsers {
		if !accountNamePattern.MatchString(excluded) {
			return false
		}
	}
	return true
}

func validCredential(credential Credential) bool {
	return accountNamePattern.MatchString(credential.User) && len(credential.Password) > 0 &&
		len(credential.Password) <= 1024 && utf8.Valid(credential.Password)
}

func stageSpec(request Request) instancestage.Spec {
	return instancestage.Spec{TaskID: request.TaskID, AttemptID: request.AttemptID, Engine: instancestage.MySQL}
}

func requestDigest(request Request) (string, error) {
	digest, err := request.Digest()
	if err != nil {
		return "", errs.New(errs.KindValidationFailed, "encode MySQL instance backup request authority")
	}
	return hex.EncodeToString(digest[:]), nil
}

func (executor *Executor) attestToolAndStage(ctx context.Context, request Request) error {
	tool, err := executor.engine.ImageInspect(ctx, request.ToolImageReference)
	if err != nil || tool.ID != request.ToolImageID || tool.Os != "linux" ||
		(tool.Architecture != "amd64" && tool.Architecture != "arm64") {
		return operationError(ctx, "pinned MySQL instance backup tool is unavailable")
	}
	return executor.attestStage(ctx, request)
}

func (executor *Executor) attestStage(ctx context.Context, request Request) error {
	stage, err := executor.engine.VolumeInspect(ctx, request.StagingVolume, client.VolumeInspectOptions{})
	if err != nil || executor.validateVolume == nil || stage.Volume.Labels[StagingTaskLabel] != request.TaskID {
		return operationError(ctx, "MySQL instance backup staging volume identity changed")
	}
	return executor.validateVolume(ctx, stageSpec(request), instancestage.Volume{
		Name: stage.Volume.Name, Driver: stage.Volume.Driver, Scope: stage.Volume.Scope,
		Options: stage.Volume.Options, Labels: stage.Volume.Labels,
	})
}

func (executor *Executor) attestRuntime(ctx context.Context, request Request) error {
	expected := request.Runtime
	result, err := executor.engine.ContainerInspect(ctx, expected.ContainerID, client.ContainerInspectOptions{})
	observed := result.Container
	if err != nil || observed.ID != expected.ContainerID || observed.Image != expected.ImageID ||
		observed.Config == nil || observed.State == nil || !observed.State.Running || observed.HostConfig == nil ||
		observed.Config.Labels[managedLabel] != "true" || observed.Config.Labels["com.groundplane.service-id"] != expected.ServiceID {
		return operationError(ctx, "managed MySQL instance runtime identity changed")
	}
	started, err := time.Parse(time.RFC3339Nano, observed.State.StartedAt)
	mode := string(observed.HostConfig.NetworkMode)
	if err != nil || !started.Equal(expected.StartedAt) || observed.HostConfig.Privileged || mode == "host" ||
		strings.HasPrefix(mode, "container:") || !hasDataMount(observed.Mounts, expected.DataVolume) {
		return operationError(ctx, "managed MySQL instance isolation changed")
	}
	if request.Operation == Restore {
		if !isRestoreCandidate(observed, request) {
			return operationError(ctx, "MySQL instance restore requires the isolated prepared candidate")
		}
		result, err := executor.engine.NetworkInspect(ctx, expected.IsolationNetwork, client.NetworkInspectOptions{})
		isolated := result.Network
		_, joined := isolated.Containers[expected.ContainerID]
		if err != nil || isolated.ID != expected.IsolationNetwork || isolated.Driver != "bridge" ||
			isolated.Scope != "local" || !isolated.Internal || len(isolated.Containers) != 1 || !joined {
			return operationError(ctx, "MySQL instance restore network is not isolated")
		}
	}
	return nil
}

func hasDataMount(mounts []container.MountPoint, name string) bool {
	for _, item := range mounts {
		if item.Destination == mysqlData {
			return item.Type == mount.TypeVolume && item.Name == name && item.RW
		}
	}
	return false
}

func isRestoreCandidate(observed container.InspectResponse, request Request) bool {
	if observed.Config.Labels[RestoreCandidateLabel] != request.TaskID || observed.NetworkSettings == nil ||
		len(observed.NetworkSettings.Networks) != 1 || len(observed.HostConfig.PortBindings) != 0 ||
		observed.HostConfig.PublishAllPorts {
		return false
	}
	for _, endpoint := range observed.NetworkSettings.Networks {
		return endpoint != nil && endpoint.NetworkID == request.Runtime.IsolationNetwork
	}
	return false
}

func operationError(ctx context.Context, message string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return errs.New(errs.KindStateConflict, message)
}
