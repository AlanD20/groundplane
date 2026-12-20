package backupruntime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupvolume"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/backupstage"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// PreparePostgresLogicalCandidate consumes the first logical VerifyCandidate
// grant and records the actual private import. The result is not serving
// authority. A retained launch without a result requires reconciliation and
// never dispatches another initdb or import.
func PreparePostgresLogicalCandidate(
	ctx context.Context,
	bound executionplan.BoundBackingChange,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	effect backingchange.Effect,
	revision int64,
	volumeRoot string,
	dependencies PostgresInstanceCandidateDependencies,
) (pginstancebackup.LogicalRestoreCandidateRequest, pginstancebackup.LogicalRestoreCandidateResult, error) {
	var noRequest pginstancebackup.LogicalRestoreCandidateRequest
	var noResult pginstancebackup.LogicalRestoreCandidateResult
	if ctx == nil || assignment == nil || dependencies.Stages == nil || dependencies.Postgres == nil ||
		dependencies.Lookup == nil ||
		dependencies.Record == nil ||
		dependencies.LookupRecovery == nil ||
		dependencies.RecordRecovery == nil {
		return noRequest, noResult, invalidPostgresInstanceCandidate()
	}
	if err := validateLogicalPostgresCandidateAuthority(bound, started, effect, revision, time.Now()); err != nil {
		return noRequest, noResult, err
	}
	volumeDir, err := environmentpath.Derive(
		volumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: bound.Plan.BackingProject, EnvironmentID: bound.Plan.Environment},
	)
	if err != nil {
		return noRequest, noResult, err
	}
	request := pginstancebackup.LogicalRestoreCandidateRequest{
		Plan:                 bound.Plan,
		Effect:               effect,
		GrantRevision:        revision,
		Attempt:              started,
		Artifact:             bound.Artifact,
		RuntimeInput:         assignment.GetRuntimeInput(),
		ManagedEndpoint:      bound.ManagedEndpoint,
		ManagedEndpointInput: bound.ManagedEndpointInput,
		Stage: instancestage.Spec{TaskID: started.TaskID, AttemptID: started.ID,
			Engine: instancestage.Postgres, PostgresRestore: instancestage.PostgresRestoreTarget{VolumeRoot: volumeRoot, VolumeDir: volumeDir}},
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	launch, err := dependencies.Lookup(ctx)
	if err != nil {
		return noRequest, noResult, err
	}
	if launch != nil {
		retained, err := dependencies.LookupRecovery(ctx)
		if err != nil {
			return noRequest, noResult, err
		}
		if retained == nil {
			return noRequest, noResult, errs.New(
				errs.KindStateConflict,
				"private PostgreSQL logical restore was admitted without a verified import result",
			)
		}
		result, err := readPostgresLogicalCandidate(request, bound, launch, retained, time.Now().UTC())
		return request, result, err
	}
	result, err := executePostgresLogicalCandidate(ctx, bound, request, dependencies)
	return request, result, err
}

func executePostgresLogicalCandidate(ctx context.Context, bound executionplan.BoundBackingChange,
	request pginstancebackup.LogicalRestoreCandidateRequest, dependencies PostgresInstanceCandidateDependencies,
) (pginstancebackup.LogicalRestoreCandidateResult, error) {
	var zero pginstancebackup.LogicalRestoreCandidateResult
	source, release, err := StagePostgresLogicalReplacement(
		ctx,
		bound,
		request.Attempt,
		request.Effect,
		request.GrantRevision,
		dependencies.Download,
	)
	if err != nil {
		return zero, err
	}
	if release != nil {
		defer release()
	}
	var result pginstancebackup.LogicalRestoreCandidateResult
	var recorded *agentpb.BackingChangeCandidateLaunch
	err = source.ReadArchive(
		ctx,
		func(ctx context.Context, reader *backupstage.ArtifactReader, _ backupstage.ArtifactEvidence,
			_ *agentpb.BackupPostgresLogicalReplacement,
		) (readErr error) {
			stage, err := dependencies.Stages.Prepare(ctx, request.Stage,
				request.Artifact.GetExpectedEvidence().GetSourceSizeBytes()+backupvolume.RestoreHeadroom)
			if err != nil {
				return err
			}
			defer func() {
				if err := stage.Close(); err != nil {
					readErr = errs.WrapJoined(errs.KindStorageUnavailable, readErr, err)
				}
			}()
			result, err = dependencies.Postgres.PrepareLogicalRestoreCandidate(ctx, request, stage, reader,
				func(ctx context.Context, start pginstancebackup.LogicalRestoreCandidateStart) error {
					recorded, err = encodeLogicalPostgresCandidateLaunch(start)
					if err != nil {
						return err
					}
					if err := validateLogicalPostgresCandidateLaunch(request, recorded); err != nil {
						return err
					}
					return dependencies.Record(ctx, recorded)
				})
			return err
		},
	)
	if err != nil {
		return zero, err
	}
	observed, err := logicalPostgresRecoveryObservation(result)
	if err != nil {
		return zero, err
	}
	if err := executionplan.ValidatePostgresLogicalRecoveryObservation(observed, recorded, request.Attempt, bound.Runtime, time.Now().UTC()); err != nil {
		return zero, err
	}
	if err := dependencies.RecordRecovery(ctx, executionplan.EncodePostgresRecoveryObservation(observed)); err != nil {
		return zero, err
	}
	return result, nil
}

func encodeLogicalPostgresCandidateLaunch(
	start pginstancebackup.LogicalRestoreCandidateStart,
) (*agentpb.BackingChangeCandidateLaunch, error) {
	digest, err := hex.DecodeString(start.Artifact.SHA256)
	if err != nil {
		return nil, invalidPostgresInstanceCandidate()
	}
	return &agentpb.BackingChangeCandidateLaunch{ContainerId: start.Launch.ContainerID,
		Engine: &agentpb.BackingChangeCandidateLaunch_PostgresLogical{
			PostgresLogical: &agentpb.BackingChangePostgresLogicalLaunch{
				StageVolumeName: start.Launch.StageVolumeName, PayloadDevice: start.StageDevice, PayloadInode: start.StageInode,
				CandidateVolumeId: start.CandidateVolume, Artifact: &agentpb.WorkInputReference{InputId: start.Artifact.ID, Sha256: digest},
				SourceBytes: start.SourceBytes, SourceSha256: start.SourceSHA256[:],
			},
		}}, nil
}

func validateLogicalPostgresCandidateLaunch(
	request pginstancebackup.LogicalRestoreCandidateRequest,
	launch *agentpb.BackingChangeCandidateLaunch,
) error {
	attempt, err := workexecution.EncodeAgentAttempt(request.Attempt)
	if err != nil {
		return err
	}
	wire := &agentpb.BackingChangeLaunchRequest{
		Attempt:        attempt,
		EffectSequence: request.Effect.Sequence,
		GrantRevision:  request.GrantRevision,
		Action:         &agentpb.BackingChangeLaunchRequest_Record{Record: launch},
	}
	return executionplan.ValidateBackingChangeLogicalLaunch(wire, request.Attempt, request.Plan, request.Artifact)
}

func logicalPostgresRecoveryObservation(
	result pginstancebackup.LogicalRestoreCandidateResult,
) (executionplan.PostgresRecoveryObservation, error) {
	runtime, storage := result.Runtime, result.Runtime.Storage
	image, err := hex.DecodeString(strings.TrimPrefix(runtime.ImageID, "sha256:"))
	if err != nil || len(image) != sha256.Size {
		return executionplan.PostgresRecoveryObservation{}, invalidPostgresInstanceCandidate()
	}
	return executionplan.PostgresRecoveryObservation{ContainerID: runtime.ContainerID, StartedAt: runtime.StartedAt,
		ServerVersion: runtime.ServerVersion, ImageID: [sha256.Size]byte(image), CatalogSHA256: runtime.CatalogSHA256,
		PayloadDevice: storage.PayloadDevice, PayloadInode: storage.PayloadInode, DataInode: storage.DataInode,
		LogicalRestoreToolVersion: result.ToolVersion}, nil
}

func readPostgresLogicalCandidate(
	request pginstancebackup.LogicalRestoreCandidateRequest,
	bound executionplan.BoundBackingChange,
	launch *agentpb.BackingChangeCandidateLaunch,
	wire *agentpb.BackingChangePostgresRecovery,
	now time.Time,
) (pginstancebackup.LogicalRestoreCandidateResult, error) {
	var zero pginstancebackup.LogicalRestoreCandidateResult
	if err := validateLogicalPostgresCandidateLaunch(request, launch); err != nil {
		return zero, err
	}
	observed, err := executionplan.DecodePostgresRecoveryObservation(wire)
	if err != nil {
		return zero, err
	}
	if err := executionplan.ValidatePostgresLogicalRecoveryObservation(observed, launch, request.Attempt, bound.Runtime, now); err != nil {
		return zero, err
	}
	logical := launch.GetPostgresLogical()
	engine := pginstancebackup.RestoreCandidateLaunch{
		PointID:         request.Plan.RecoveryPoint,
		ContainerID:     launch.GetContainerId(),
		StageVolumeName: logical.GetStageVolumeName(),
	}
	return pginstancebackup.LogicalRestoreCandidateResult{ToolVersion: observed.LogicalRestoreToolVersion,
		Start: pginstancebackup.LogicalRestoreCandidateStart{
			Effect:          request.Effect,
			AttemptID:       request.Attempt.ID,
			Executor:        request.Attempt.Executor,
			GrantRevision:   request.GrantRevision,
			Artifact:        *request.Plan.RestoreArtifact,
			CandidateVolume: request.Plan.CandidateVolume,
			SourceBytes:     logical.GetSourceBytes(),
			SourceSHA256:    [sha256.Size]byte(logical.GetSourceSha256()),
			Launch:          engine,
			StageDevice:     logical.GetPayloadDevice(),
			StageInode:      logical.GetPayloadInode(),
		},
		Runtime: pginstancebackup.RestoreCandidateEvidence{
			ContainerID:   observed.ContainerID,
			StartedAt:     observed.StartedAt,
			ServerVersion: observed.ServerVersion,
			ImageID:       "sha256:" + hex.EncodeToString(observed.ImageID[:]),
			CatalogSHA256: observed.CatalogSHA256,
			Storage: pginstancebackup.RestoreCandidateStorage{
				Stage:         request.Stage,
				DockerVolume:  logical.GetStageVolumeName(),
				PayloadDevice: observed.PayloadDevice,
				PayloadInode:  observed.PayloadInode,
				DataDirectory: "data",
				DataDevice:    observed.PayloadDevice,
				DataInode:     observed.DataInode,
			},
		},
	}, nil
}
