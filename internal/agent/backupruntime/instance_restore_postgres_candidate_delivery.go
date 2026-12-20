package backupruntime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// RestorePostgresInstanceCandidate recovers and stops the private cluster, then
// adopts its original inode into the reviewed serving volume. Resume reads the
// durable clean-stop proof before touching either storage location.
func RestorePostgresInstanceCandidate(
	ctx context.Context, assignment *agentpb.BackingChangeAssignment, started workexecution.Attempt,
	effect backingchange.Effect, revision int64, volumeRoot string, dependencies PostgresInstanceCandidateDependencies,
) (pginstancebackup.RestoreCandidateTransfer, error) {
	var zero pginstancebackup.RestoreCandidateTransfer
	if ctx == nil {
		return zero, invalidPostgresInstanceCandidate()
	}
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, started.Executor)
	if err != nil {
		return zero, err
	}
	target, err := postgresCandidateTransferTarget(bound, volumeRoot)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	result, shutdown, err := restorePostgresInstanceCandidateForHandoff(
		ctx,
		bound,
		assignment,
		started,
		effect,
		revision,
		volumeRoot,
		dependencies,
	)
	if err != nil {
		return zero, err
	}
	return transferPostgresCandidateStorage(ctx, result, shutdown, target, dependencies, false)
}

func transferPostgresCandidateStorage(
	ctx context.Context,
	result postgresInstanceCandidateResult,
	shutdown pginstancebackup.RestoreCandidateShutdown,
	target pginstancebackup.RestoreCandidateVolumeTarget,
	dependencies PostgresInstanceCandidateDependencies,
	inspectReplay bool,
) (_ pginstancebackup.RestoreCandidateTransfer, resultErr error) {
	request := result.request(ctx)
	stage, err := dependencies.Stages.Open(ctx, request.Stage)
	if err != nil {
		return pginstancebackup.RestoreCandidateTransfer{}, err
	}
	defer func() {
		if err := stage.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	if inspectReplay {
		observed, err := dependencies.Postgres.ObserveRestoreCandidateTransfer(
			ctx,
			request,
			result.Launch.Engine,
			shutdown,
			target,
			stage,
		)
		if err != nil {
			return pginstancebackup.RestoreCandidateTransfer{}, err
		}
		if observed.State == pginstancebackup.RestoreCandidateTransferAdopted {
			return observed.Transfer, nil
		}
		if observed.State != pginstancebackup.RestoreCandidateTransferPrivate {
			return pginstancebackup.RestoreCandidateTransfer{}, invalidPostgresInstanceCandidate()
		}
	}
	return dependencies.Postgres.TransferRestoreCandidateStorage(
		ctx,
		request,
		result.Launch.Engine,
		shutdown,
		target,
		stage,
	)
}

func postgresCandidateTransferTarget(bound executionplan.BoundBackingChange, volumeRoot string) (
	pginstancebackup.RestoreCandidateVolumeTarget, error,
) {
	var target pginstancebackup.RestoreCandidateVolumeTarget
	plan := bound.Plan
	if plan.Mode != backingchange.Direct {
		return target, invalidPostgresInstanceCandidate()
	}
	compose := bound.Runtime.GetCompose()
	volumeDir, err := environmentpath.Derive(
		volumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: plan.BackingProject, EnvironmentID: plan.Environment},
	)
	if err != nil || compose.GetAuthorizedVolumeDir() != volumeDir {
		return target, invalidPostgresInstanceCandidate()
	}
	candidateKey := "db-" + strings.ToLower(plan.CandidateVolume)
	var found bool
	for _, volume := range compose.GetVolumes() {
		if volume.GetVolumeId() == plan.CandidateVolume && volume.GetComposeName() == candidateKey {
			found = true
			break
		}
	}
	if !found {
		return target, invalidPostgresInstanceCandidate()
	}
	var priorKey string
	if plan.PriorRuntime != nil {
		prior := bound.Prior
		if prior == nil || prior.Validate(volumeRoot) != nil || prior.HostID != bound.Attempt.Executor.HostID ||
			prior.AuthorizedVolumeDirectory != volumeDir || prior.Target.Engine != backingchange.Postgres || prior.Target.DataVolumeID != plan.PriorVolume {
			return target, invalidPostgresInstanceCandidate()
		}
		priorKey = prior.Target.DataVolumeKey
	} else {
		absence := bound.PriorAbsence
		if absence == nil || absence.Validate(volumeRoot) != nil || absence.HostID != bound.Attempt.Executor.HostID ||
			absence.AuthorizedVolumeDirectory != volumeDir || absence.ServiceID != plan.Service {
			return target, invalidPostgresInstanceCandidate()
		}
		if absence.RetainedVolume != nil {
			if absence.RetainedVolume.ID != plan.PriorVolume {
				return target, invalidPostgresInstanceCandidate()
			}
			priorKey = absence.RetainedVolume.Key
		} else if plan.PriorVolume != "" {
			return target, invalidPostgresInstanceCandidate()
		}
	}
	if plan.PriorVolume == plan.CandidateVolume || priorKey == candidateKey {
		return target, invalidPostgresInstanceCandidate()
	}
	return pginstancebackup.RestoreCandidateVolumeTarget{VolumeRoot: volumeRoot, BackingServiceID: plan.BackingProject,
		EnvironmentID: plan.Environment, AuthorizedVolumeDir: volumeDir, CandidateVolumeID: plan.CandidateVolume,
		CandidateComposeKey: candidateKey, PriorVolumeID: plan.PriorVolume, PriorComposeKey: priorKey}, nil
}

func restorePostgresInstanceCandidateForHandoff(
	ctx context.Context,
	bound executionplan.BoundBackingChange,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	effect backingchange.Effect,
	revision int64,
	volumeRoot string,
	dependencies PostgresInstanceCandidateDependencies,
) (postgresInstanceCandidateResult, pginstancebackup.RestoreCandidateShutdown, error) {
	var noCandidate postgresInstanceCandidateResult
	var zero pginstancebackup.RestoreCandidateShutdown
	if !workexecution.SameAssignment(bound.Attempt, started) ||
		dependencies.LookupShutdown == nil || dependencies.RecordShutdown == nil ||
		dependencies.LookupAccess == nil || dependencies.ReconcileAccess == nil || dependencies.RecordAccess == nil {
		return noCandidate, zero, invalidPostgresInstanceCandidate()
	}
	result, err := restorePostgresInstanceCandidate(ctx, postgresInstanceCandidateGrant{
		Plan: bound.Plan, Effect: effect, GrantRevision: revision, Executor: started.Executor, Attempt: started,
		VolumeRoot: volumeRoot, RestoreArtifact: assignment.GetRestoreArtifact(), RuntimeInput: assignment.GetRuntimeInput(),
		ManagedEndpoint: bound.ManagedEndpoint, ManagedEndpointInput: bound.ManagedEndpointInput,
	}, dependencies)
	if err != nil {
		return noCandidate, zero, err
	}
	verified := result.Runtime
	observation, err := result.recoveryObservation()
	if err != nil {
		return noCandidate, zero, err
	}
	if err := dependencies.RecordRecovery(ctx, executionplan.EncodePostgresRecoveryObservation(observation)); err != nil {
		return noCandidate, zero, err
	}
	access, err := dependencies.LookupAccess(ctx, observation)
	if err != nil {
		return noCandidate, zero, err
	}
	if access == nil {
		proof, err := dependencies.ReconcileAccess(
			ctx,
			result.request(ctx),
			result.Launch.Engine,
			verified,
			observation,
		)
		if err != nil {
			return noCandidate, zero, err
		}
		if err := dependencies.RecordAccess(ctx, observation, proof); err != nil {
			return noCandidate, zero, err
		}
	}
	retained, err := dependencies.LookupShutdown(ctx)
	if err != nil {
		return noCandidate, zero, err
	}
	if retained != nil {
		shutdown, err := restoreRecordedPostgresShutdown(verified, observation, retained, started.Deadline, time.Now())
		return result, shutdown, err
	}
	shutdown, err := dependencies.Postgres.ShutdownRestoreCandidate(
		ctx,
		result.request(ctx),
		result.Launch.Engine,
		verified,
	)
	if err != nil {
		return noCandidate, zero, err
	}
	evidence := executionplan.PostgresShutdownObservation{
		ContainerID:   verified.ContainerID,
		StartedAt:     verified.StartedAt,
		FinishedAt:    shutdown.FinishedAt,
		ControlSHA256: shutdown.ControlSHA256,
	}
	if err := dependencies.RecordShutdown(ctx, executionplan.EncodePostgresShutdownObservation(evidence)); err != nil {
		return noCandidate, zero, err
	}
	return result, shutdown, nil
}

func (result postgresInstanceCandidateResult) recoveryObservation() (executionplan.PostgresRecoveryObservation, error) {
	verified := result.Runtime
	imageHex, canonical := strings.CutPrefix(verified.ImageID, "sha256:")
	image, err := hex.DecodeString(imageHex)
	if !canonical || err != nil || len(image) != sha256.Size {
		return executionplan.PostgresRecoveryObservation{}, invalidPostgresInstanceCandidate()
	}
	return executionplan.PostgresRecoveryObservation{
		ContainerID: verified.ContainerID, StartedAt: verified.StartedAt, ServerVersion: verified.ServerVersion,
		ImageID: [sha256.Size]byte(
			image,
		), CatalogSHA256: verified.CatalogSHA256, PayloadDevice: verified.Storage.PayloadDevice,
		PayloadInode: verified.Storage.PayloadInode, DataInode: verified.Storage.DataInode,
	}, nil
}

func (result postgresInstanceCandidateResult) request(ctx context.Context) pginstancebackup.RestoreCandidateRequest {
	launch := result.Launch
	return pginstancebackup.RestoreCandidateRequest{
		Stage: result.Runtime.Storage.Stage, PointID: launch.Engine.PointID, ImageReference: launch.Binding.ImageReference,
		ImageID: launch.Binding.ImageID, ExpectedCatalogSHA256: launch.Binding.CatalogSHA256, Timeout: postgresInstanceCandidateTimeout(ctx),
	}
}

func restoreRecordedPostgresShutdown(
	verified pginstancebackup.RestoreCandidateEvidence,
	recovered executionplan.PostgresRecoveryObservation,
	wire *agentpb.BackingChangePostgresShutdown,
	deadline, at time.Time,
) (pginstancebackup.RestoreCandidateShutdown, error) {
	var zero pginstancebackup.RestoreCandidateShutdown
	retained, err := executionplan.DecodePostgresShutdownObservation(wire)
	if err != nil {
		return zero, err
	}
	if err := executionplan.ValidatePostgresShutdownObservation(retained, recovered, deadline, at); err != nil {
		return zero, err
	}
	return pginstancebackup.RestoreCandidateShutdown{Verified: verified, FinishedAt: retained.FinishedAt,
		ControlSHA256: retained.ControlSHA256}, nil
}

func restoreRecordedPostgresRecovery(
	request pginstancebackup.RestoreCandidateRequest,
	launch postgresInstanceCandidateLaunch,
	wire *agentpb.BackingChangePostgresRecovery,
) (postgresInstanceCandidateResult, error) {
	stored, err := executionplan.DecodePostgresRecoveryObservation(wire)
	if err != nil {
		return postgresInstanceCandidateResult{}, err
	}
	evidence := pginstancebackup.RestoreCandidateEvidence{
		ContainerID: stored.ContainerID, ImageID: "sha256:" + hex.EncodeToString(stored.ImageID[:]), StartedAt: stored.StartedAt,
		ServerVersion: stored.ServerVersion, CatalogSHA256: stored.CatalogSHA256,
		Storage: pginstancebackup.RestoreCandidateStorage{
			Stage:         request.Stage,
			DockerVolume:  launch.Engine.StageVolumeName,
			PayloadDevice: stored.PayloadDevice,
			PayloadInode:  stored.PayloadInode,
			DataDirectory: "data",
			DataDevice:    stored.PayloadDevice,
			DataInode:     stored.DataInode,
		},
	}
	return launch.result(request, evidence)
}

func (launch postgresInstanceCandidateLaunch) wire() *agentpb.BackingChangeCandidateLaunch {
	return &agentpb.BackingChangeCandidateLaunch{
		ContainerId: launch.Engine.ContainerID,
		Engine: &agentpb.BackingChangeCandidateLaunch_Postgres{Postgres: &agentpb.BackingChangePostgresLaunch{
			StageVolumeName: launch.Engine.StageVolumeName, PayloadDevice: launch.Storage.Device,
			PayloadInode: launch.Storage.PayloadInode, DataInode: launch.Storage.DataInode,
		}},
	}
}

func openPostgresInstanceCandidateLaunch(
	wire *agentpb.BackingChangeCandidateLaunch, binding postgresInstanceCandidateBinding,
	request pginstancebackup.RestoreCandidateRequest,
) (postgresInstanceCandidateLaunch, error) {
	postgres := wire.GetPostgres()
	if postgres == nil || executionplan.RejectUnknown(wire) != nil {
		return postgresInstanceCandidateLaunch{}, invalidPostgresInstanceCandidate()
	}
	launch := postgresInstanceCandidateLaunch{
		Binding: binding,
		Engine: pginstancebackup.RestoreCandidateLaunch{
			PointID: request.PointID, ContainerID: wire.GetContainerId(), StageVolumeName: postgres.GetStageVolumeName(),
		},
		Storage: postgresInstanceCandidateInodes{
			Device: postgres.GetPayloadDevice(), PayloadInode: postgres.GetPayloadInode(), DataInode: postgres.GetDataInode(),
		},
	}
	if err := launch.validate(binding, request); err != nil {
		return postgresInstanceCandidateLaunch{}, err
	}
	return launch, nil
}
