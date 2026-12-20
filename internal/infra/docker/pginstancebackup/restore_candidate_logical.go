package pginstancebackup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/internal/infra/backupstage"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const logicalRestoreArchiveName = "groundplane-recovery.dump"

type LogicalRestoreCandidateRequest struct {
	Plan                 backingchange.Plan
	Effect               backingchange.Effect
	GrantRevision        int64
	Attempt              workexecution.Attempt
	Artifact             *agentpb.BackupInstanceRestoreArtifact
	Stage                Stage
	RuntimeInput         []byte
	ManagedEndpoint      *backingchange.ManagedEndpointAuthority
	ManagedEndpointInput workexecution.Input
}

// LogicalRestoreCandidateStart records one unstarted container holding only
// the approved source and its private stage. This authority is consumed even
// when an acknowledgement is lost. No restore is retried in that stage.
type LogicalRestoreCandidateStart struct {
	Effect          backingchange.Effect
	AttemptID       string
	Executor        workexecution.Identity
	GrantRevision   int64
	Artifact        workexecution.Input
	CandidateVolume string
	SourceBytes     uint64
	SourceSHA256    [sha256.Size]byte
	Launch          RestoreCandidateLaunch
	StageDevice     uint64
	StageInode      uint64
}

type LogicalRestoreCandidateResult struct {
	Start       LogicalRestoreCandidateStart
	Runtime     RestoreCandidateEvidence
	ToolVersion string
}

// PrepareLogicalRestoreCandidate initializes a blank cluster and imports the
// authenticated dump as the single restricted database owner. The container
// remains private. On any failure its exact owned stage is retained for
// explicit reconciliation, with no transfer or serving permission.
func (executor *RestoreExecutor) PrepareLogicalRestoreCandidate(
	ctx context.Context,
	request LogicalRestoreCandidateRequest,
	stage *instancestage.Stage,
	source *backupstage.ArtifactReader,
	record func(context.Context, LogicalRestoreCandidateStart) error,
) (LogicalRestoreCandidateResult, error) {
	var zero LogicalRestoreCandidateResult
	if ctx == nil || executor == nil || stage == nil || source == nil || record == nil {
		return zero, invalidLogicalRestoreCandidate()
	}
	ctx, cancel := context.WithDeadline(ctx, request.Attempt.Deadline)
	defer cancel()
	private, identity, err := request.open(ctx)
	if err != nil {
		return zero, err
	}
	engine := &executor.runtime
	volume, err := engine.observeVolume(ctx, private.Stage.VolumeName())
	if err != nil {
		return zero, err
	}
	if err := engine.validateStageVolume(ctx, private.Stage, volume); err != nil {
		return zero, err
	}
	device, deviceErr := strconv.ParseUint(volume.Labels["com.groundplane.backup-instance.device"], 10, 64)
	inode, inodeErr := strconv.ParseUint(volume.Labels["com.groundplane.backup-instance.inode"], 10, 64)
	if deviceErr != nil || inodeErr != nil || inode == 0 {
		return zero, invalidLogicalRestoreCandidate()
	}
	if _, _, err := stageLogicalRestoreArchive(ctx, stage, source, device, inode, identity.SourceBytes, identity.SourceSHA256); err != nil {
		return zero, err
	}
	identity.StageDevice, identity.StageInode = device, inode
	logical := request.Artifact.GetPostgresLogicalReplacement()
	program := logicalRestoreProgram(logical.GetDatabaseName(), logical.GetDatabaseRole())
	name, label := logicalRestoreCandidateName(private), logicalRestoreArchiveLabel(identity.SourceSHA256)
	id, err := engine.createPrivateRestoreCandidate(ctx, private, name, label, program)
	if err != nil {
		return zero, err
	}
	identity.Launch = RestoreCandidateLaunch{
		PointID:         private.PointID,
		ContainerID:     id,
		StageVolumeName: private.Stage.VolumeName(),
	}
	if err := engine.requireLogicalRestoreUnstarted(ctx, private, identity, program); err != nil {
		return zero, err
	}
	if err := record(ctx, identity); err != nil {
		return zero, err
	}
	if err := engine.requireLogicalRestoreUnstarted(ctx, private, identity, program); err != nil {
		return zero, err
	}
	if _, err := engine.docker(ctx, inspectionTime, "start logical restore candidate", "container", "start", id); err != nil {
		return zero, err
	}
	return engine.importLogicalRestoreCandidate(
		ctx,
		private,
		identity,
		program,
		logical.GetDatabaseName(),
		logical.GetDatabaseRole(),
	)
}

func (request LogicalRestoreCandidateRequest) open(
	ctx context.Context,
) (RestoreCandidateRequest, LogicalRestoreCandidateStart, error) {
	var private RestoreCandidateRequest
	var identity LogicalRestoreCandidateStart
	if err := ctx.Err(); err != nil {
		return private, identity, err
	}
	now := time.Now()
	if request.Plan.Operation != backingchange.ReplaceWithDatabase || request.GrantRevision <= 0 ||
		request.Attempt.Validate() != nil ||
		request.Attempt.Direction != workexecution.Forward ||
		request.Attempt.Executor.Executor != workexecution.Agent ||
		request.Attempt.StartedAt == nil ||
		request.Attempt.FinishedAt != nil ||
		now.Before(*request.Attempt.StartedAt) ||
		!now.Before(request.Attempt.Deadline) ||
		request.Stage.TaskID != request.Attempt.TaskID ||
		request.Stage.AttemptID != request.Attempt.ID {
		return private, identity, invalidLogicalRestoreCandidate()
	}
	first, err := (backingchange.Cutover{Plan: request.Attempt.Input}).Begin(request.Plan)
	if err != nil || first.Pending == nil || first.Pending.Step != backingchange.VerifyCandidate ||
		*first.Pending != request.Effect {
		return private, identity, invalidLogicalRestoreCandidate()
	}
	if err := executionplan.ValidateBackupInstanceRestoreArtifactForPlan(request.Plan, request.Artifact); err != nil {
		return private, identity, err
	}
	var image *agentpb.BackingInstanceRuntime
	if request.Plan.Mode == backingchange.Managed {
		if request.ManagedEndpoint == nil {
			return private, identity, invalidLogicalRestoreCandidate()
		}
		image, err = executionplan.OpenManagedPostgresPreparation(
			request.Plan,
			*request.ManagedEndpoint,
			request.ManagedEndpointInput,
			request.Attempt.Executor.HostID,
			request.RuntimeInput,
		)
	} else {
		if request.ManagedEndpoint != nil || request.ManagedEndpointInput != (workexecution.Input{}) {
			return private, identity, invalidLogicalRestoreCandidate()
		}
		image, err = executionplan.OpenBackingInstanceRuntime(request.RuntimeInput, request.Plan)
	}
	if err != nil {
		return private, identity, err
	}
	volumeDir, err := environmentpath.Derive(
		request.Stage.PostgresRestore.VolumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: request.Plan.BackingProject, EnvironmentID: request.Plan.Environment},
	)
	private = RestoreCandidateRequest{Stage: request.Stage, PointID: request.Plan.RecoveryPoint,
		ImageReference: image.GetImageReference(), ImageID: "sha256:" + hex.EncodeToString(image.GetLocalImageIdSha256()),
		Timeout: min(request.Attempt.Deadline.Sub(now), maximumToolTime)}
	if err != nil || volumeDir != request.Stage.PostgresRestore.VolumeDir ||
		volumeDir != image.GetCompose().GetAuthorizedVolumeDir() ||
		validateStage(private.Stage, private.Timeout) != nil ||
		!postgres16protocol.ValidDatabaseImage(private.ImageReference) ||
		!strings.Contains(private.ImageReference, "@sha256:") ||
		!workloadimage.LocalIDValid(private.ImageID) {
		return RestoreCandidateRequest{}, identity, invalidLogicalRestoreCandidate()
	}
	evidence := request.Artifact.GetExpectedEvidence()
	identity = LogicalRestoreCandidateStart{Effect: request.Effect, AttemptID: request.Attempt.ID,
		Executor: request.Attempt.Executor, GrantRevision: request.GrantRevision, Artifact: *request.Plan.RestoreArtifact,
		CandidateVolume: request.Plan.CandidateVolume, SourceBytes: evidence.GetSourceSizeBytes()}
	copy(identity.SourceSHA256[:], evidence.GetSourceSha256())
	return private, identity, nil
}

func invalidLogicalRestoreCandidate() error {
	return errs.New(
		errs.KindStateConflict,
		"private PostgreSQL logical restore candidate differs from the authorized recovery point",
	)
}
