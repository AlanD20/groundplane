// Package pginstancebackup runs PostgreSQL whole-instance backup tools in an
// isolated toolbox against one attested local PostgreSQL socket.
package pginstancebackup

import (
	"context"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	toolDirectory    = postgres16protocol.HelperDirectoryPath + "/bin"
	socketDirectory  = postgres16protocol.SocketDirectory
	stageDirectory   = postgres16protocol.HelperDirectoryPath + "/instance-stage"
	clusterDirectory = stageDirectory + "/data"
	inspectionTime   = 15 * time.Second
	cleanupTime      = 30 * time.Second
	maximumToolTime  = 6 * time.Hour
	maximumOutput    = 64 * 1024
)

// AttemptLabel identifies both the stage volume and toolbox containers.
const AttemptLabel = "com.groundplane.pg-instance-backup.attempt"

// Stage identifies the shared task/attempt-owned filesystem and Docker bind
// volume. The caller owns capacity, preparation, and retirement of the stage.
type Stage = instancestage.Spec

// Source is sealed by the caller from the acknowledged backing runtime.
// Socket must be selected by the immutable artifact for the same source.
type Source struct {
	ContainerID string
	ImageID     string
	StartedAt   time.Time
	Socket      postgres16protocol.SocketVolume
}

type CaptureRequest struct {
	PointID string
	Source  Source
	Stage   Stage
	Timeout time.Duration
}

type VerifyRequest struct {
	Stage   Stage
	Timeout time.Duration
}

// Executor uses one artifact selected from authenticated release packaging.
// It never pulls a missing tools image or accepts caller-supplied commands.
type Executor struct {
	commands            runner.Runner
	toolImage           string
	tools               postgres16protocol.ManagedReleaseImage
	validateStageVolume func(context.Context, Stage, instancestage.Volume) error
}

func New(commands runner.Runner, tools postgres16protocol.ManagedReleaseImage) (*Executor, error) {
	if commands == nil || tools.Validate() != nil {
		return nil, errs.New(errs.KindValidationFailed, "postgres instance backup requires authenticated tools")
	}
	return &Executor{
		commands:            commands,
		toolImage:           tools.RepositoryDigest,
		tools:               tools,
		validateStageVolume: instancestage.ValidateVolume,
	}, nil
}

// Capture writes the cluster and streamed WAL to data/ in the attempt stage.
// The caller records the exact writer before it is started and acknowledges
// the verified staged bytes before retiring that writer.
func (executor *Executor) Capture(
	ctx context.Context,
	request CaptureRequest,
	record LaunchRecorder,
) (CatalogEvidence, error) {
	if err := validateCaptureRequest(request); err != nil {
		return CatalogEvidence{}, err
	}
	if record == nil {
		return CatalogEvidence{}, errs.New(
			errs.KindValidationFailed,
			"postgres instance backup requires a durable launch recorder",
		)
	}
	ctx, cancel := context.WithTimeout(ctx, request.Timeout)
	defer cancel()
	if err := executor.requireCapturedSource(ctx, request.Source); err != nil {
		return CatalogEvidence{}, err
	}
	if err := executor.observeStage(ctx, request.Stage); err != nil {
		return CatalogEvidence{}, err
	}
	socketName := request.Source.Socket.DockerName()
	if err := executor.checkSource(ctx, request.Stage, socketName); err != nil {
		return CatalogEvidence{}, err
	}
	baseline, err := executor.observeCatalog(ctx, request)
	if err != nil {
		return CatalogEvidence{}, err
	}
	writerID, err := executor.createTool(ctx, captureTool(request, baseline))
	if err != nil {
		return CatalogEvidence{}, err
	}
	start := CaptureStart{
		PointID:                 request.PointID,
		ToolContainerID:         writerID,
		DockerStagingVolumeName: request.Stage.VolumeName(),
	}
	// Retain the writer even if the recorder returns an error. The caller may
	// have committed the checkpoint and lost its acknowledgement.
	if err := executor.requireUnstartedWriter(ctx, request, start, baseline); err != nil {
		return CatalogEvidence{}, err
	}
	if err := record(ctx, start); err != nil {
		return CatalogEvidence{}, err
	}
	if err := executor.requireUnstartedWriter(ctx, request, start, baseline); err != nil {
		return CatalogEvidence{}, err
	}
	if _, err := executor.docker(ctx, inspectionTime, "start", "container", "start", start.ToolContainerID); err != nil {
		return CatalogEvidence{}, err
	}
	return executor.finishCapture(ctx, request, start)
}

// Verify checks all files and WAL in a previously unpacked plain base backup.
// An isolated boot and authenticated catalog checks are separate restore gates.
func (executor *Executor) Verify(ctx context.Context, request VerifyRequest) error {
	if err := validateStage(request.Stage, request.Timeout); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, request.Timeout)
	defer cancel()
	return executor.verify(ctx, request.Stage)
}

func (executor *Executor) verify(ctx context.Context, stage Stage) error {
	if err := executor.observeStage(ctx, stage); err != nil {
		return err
	}
	// The packaged v16 pg_verifybackup locates its v16 pg_waldump companion
	// in the same fixed executable directory. Do not disable WAL parsing.
	_, err := executor.runTool(ctx, stage, "verify", "", toolboxMountStageRead,
		"pg_verifybackup", "--exit-on-error", clusterDirectory)
	return err
}

func (executor *Executor) checkSource(ctx context.Context, stage Stage, socket string) error {
	const query = `SELECT CASE WHEN pg_catalog.current_setting('server_version_num')::integer / 10000 = 16
	AND NOT pg_catalog.pg_is_in_recovery()
	AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_tablespace WHERE spcname NOT IN ('pg_default', 'pg_global'))
	THEN 'ready' ELSE 'unsupported' END;`
	ctx, cancel := context.WithTimeout(ctx, inspectionTime)
	defer cancel()
	output, err := executor.runTool(ctx, stage, "preflight", socket, toolboxMountStageNone, "psql",
		"--host="+socketDirectory, "--username=postgres", "--dbname=postgres", "--no-password",
		"--no-psqlrc", "--quiet", "--tuples-only", "--no-align", "--set=ON_ERROR_STOP=1", "--command", query,
	)
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(output)) != "ready" {
		return errs.New(
			errs.KindStateConflict,
			"postgres instance capture requires a PostgreSQL 16 primary without custom tablespaces",
		)
	}
	return nil
}

func validateStage(stage Stage, timeout time.Duration) error {
	if stage.Validate() != nil || stage.Engine != instancestage.Postgres || timeout <= 0 || timeout > maximumToolTime {
		return errs.New(errs.KindValidationFailed, "postgres instance backup stage or time budget is invalid")
	}
	return nil
}

func validateCaptureRequest(request CaptureRequest) error {
	if err := validateStage(request.Stage, request.Timeout); err != nil {
		return err
	}
	if ids.Validate(ids.KindRecoveryPoint, request.PointID) != nil || !validContainerID(request.Source.ContainerID) ||
		!workloadimage.LocalIDValid(request.Source.ImageID) || request.Source.StartedAt.IsZero() ||
		request.Source.StartedAt.Unix() <= 0 || request.Source.Socket.Validate() != nil {
		return errs.New(errs.KindValidationFailed, "postgres instance backup source or recovery point is invalid")
	}
	return nil
}

func validContainerID(value string) bool {
	return len(value) == 64 && workloadimage.LocalIDValid("sha256:"+value)
}
