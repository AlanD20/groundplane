package backupruntime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"sync"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupartifact"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupvolume"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// postgresInstanceCandidateGrant is supplied by the authenticated native
// attempt and its committed VerifyCandidate grant. The referenced runtime input
// and restore object are separate approved artifacts.
type postgresInstanceCandidateGrant struct {
	Plan                 backingchange.Plan
	Effect               backingchange.Effect
	GrantRevision        int64
	Executor             workexecution.Identity
	Attempt              workexecution.Attempt
	VolumeRoot           string
	RestoreArtifact      []byte
	RuntimeInput         []byte
	ManagedEndpoint      *backingchange.ManagedEndpointAuthority
	ManagedEndpointInput workexecution.Input
}

type PostgresInstanceCandidateDependencies struct {
	Stages   *instancestage.Manager
	Postgres *pginstancebackup.RestoreExecutor
	Download func(context.Context) (backupartifact.DownloadInput, func(), error)
	Lookup   func(context.Context) (*agentpb.BackingChangeCandidateLaunch, error)
	// Record must acknowledge durable storage of this exact unstarted launch.
	// A lost acknowledgement must be resolved by rereading the durable grant.
	Record          func(context.Context, *agentpb.BackingChangeCandidateLaunch) error
	LookupRecovery  func(context.Context) (*agentpb.BackingChangePostgresRecovery, error)
	RecordRecovery  func(context.Context, *agentpb.BackingChangePostgresRecovery) error
	LookupAccess    func(context.Context, executionplan.PostgresRecoveryObservation) (*postgrescandidateaccess.Proof, error)
	ReconcileAccess func(context.Context, pginstancebackup.RestoreCandidateRequest, pginstancebackup.RestoreCandidateLaunch,
		pginstancebackup.RestoreCandidateEvidence, executionplan.PostgresRecoveryObservation) (postgrescandidateaccess.Proof, error)
	ReconcileLogicalAccess func(context.Context, pginstancebackup.LogicalRestoreCandidateRequest,
		pginstancebackup.LogicalRestoreCandidateResult, executionplan.PostgresRecoveryObservation) (postgrescandidateaccess.Proof, error)
	RecordAccess   func(context.Context, executionplan.PostgresRecoveryObservation, postgrescandidateaccess.Proof) error
	LookupShutdown func(context.Context) (*agentpb.BackingChangePostgresShutdown, error)
	RecordShutdown func(context.Context, *agentpb.BackingChangePostgresShutdown) error
}

type postgresInstanceCandidateBinding struct {
	Effect         backingchange.Effect
	GrantRevision  int64
	TaskID         string
	WorkItemID     string
	AttemptID      string
	Executor       workexecution.Identity
	RestoreInput   workexecution.Input
	ImageReference string
	ImageID        string
	ToolsImage     string
	CatalogSHA256  [sha256.Size]byte
}

type postgresInstanceCandidateInodes struct {
	Device       uint64
	PayloadInode uint64
	DataInode    uint64
}

type postgresInstanceCandidateLaunch struct {
	Binding postgresInstanceCandidateBinding
	Storage postgresInstanceCandidateInodes
	Engine  pginstancebackup.RestoreCandidateLaunch
}

type postgresInstanceCandidateResult struct {
	Launch  postgresInstanceCandidateLaunch
	Runtime pginstancebackup.RestoreCandidateEvidence
}

func restorePostgresInstanceCandidate(
	ctx context.Context,
	grant postgresInstanceCandidateGrant,
	dependencies PostgresInstanceCandidateDependencies,
) (postgresInstanceCandidateResult, error) {
	if ctx == nil || dependencies.Stages == nil || dependencies.Postgres == nil || dependencies.Lookup == nil ||
		dependencies.LookupRecovery == nil || dependencies.RecordRecovery == nil {
		return postgresInstanceCandidateResult{}, invalidPostgresInstanceCandidate()
	}
	if err := validatePostgresInstanceCandidateGrant(grant, time.Now()); err != nil {
		return postgresInstanceCandidateResult{}, err
	}
	ctx, cancel := context.WithDeadline(ctx, grant.Attempt.Deadline)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return postgresInstanceCandidateResult{}, err
	}
	authority, err := openInstanceRestoreArchiveAuthority(grant.Plan, grant.RestoreArtifact)
	if err != nil {
		return postgresInstanceCandidateResult{}, err
	}
	selection, ok := authority.InstanceSelection()
	if !ok || selection.Archive.GetFormat() !=
		agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1 {
		return postgresInstanceCandidateResult{}, invalidPostgresInstanceCandidate()
	}
	binding, request, err := openPostgresInstanceCandidateRuntime(
		grant,
		selection.PointID,
		selection.Archive.GetCatalogInventorySha256(),
	)
	if err != nil {
		return postgresInstanceCandidateResult{}, err
	}

	// The resume branch opens only the originally owned filesystem stage and
	// observes the recorded engine. It cannot reach the downloader or writer.
	retained, err := dependencies.Lookup(ctx)
	if err != nil {
		return postgresInstanceCandidateResult{}, err
	}
	if retained != nil {
		launch, err := openPostgresInstanceCandidateLaunch(retained, binding, request)
		if err != nil {
			return postgresInstanceCandidateResult{}, err
		}
		recovery, err := dependencies.LookupRecovery(ctx)
		if err != nil {
			return postgresInstanceCandidateResult{}, err
		}
		if recovery != nil {
			return restoreRecordedPostgresRecovery(request, launch, recovery)
		}
		return resumePostgresInstanceCandidate(ctx, binding, request, launch, dependencies)
	}
	return preparePostgresInstanceCandidate(ctx, binding, request, authority, selection, dependencies)
}

func openPostgresInstanceCandidateRuntime(grant postgresInstanceCandidateGrant, point string, catalog []byte) (
	postgresInstanceCandidateBinding, pginstancebackup.RestoreCandidateRequest, error,
) {
	var zero postgresInstanceCandidateBinding
	var runtime *agentpb.BackingInstanceRuntime
	var err error
	if grant.Plan.Mode == backingchange.Managed {
		if grant.ManagedEndpoint == nil {
			return zero, pginstancebackup.RestoreCandidateRequest{}, invalidPostgresInstanceCandidate()
		}
		runtime, err = executionplan.OpenManagedPostgresPreparation(
			grant.Plan,
			*grant.ManagedEndpoint,
			grant.ManagedEndpointInput,
			grant.Executor.HostID,
			grant.RuntimeInput,
		)
	} else {
		if grant.ManagedEndpoint != nil || grant.ManagedEndpointInput != (workexecution.Input{}) {
			return zero, pginstancebackup.RestoreCandidateRequest{}, invalidPostgresInstanceCandidate()
		}
		runtime, err = executionplan.OpenBackingInstanceRuntime(grant.RuntimeInput, grant.Plan)
	}
	if err != nil {
		return zero, pginstancebackup.RestoreCandidateRequest{}, err
	}
	if !postgres16protocol.ValidDatabaseImage(runtime.GetImageReference()) || grant.Plan.RestoreArtifact == nil ||
		point != grant.Plan.RecoveryPoint || len(catalog) != sha256.Size {
		return zero, pginstancebackup.RestoreCandidateRequest{}, invalidPostgresInstanceCandidate()
	}
	volumeDir, err := environmentpath.Derive(
		grant.VolumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: grant.Plan.BackingProject, EnvironmentID: grant.Plan.Environment},
	)
	if err != nil || runtime.GetCompose().GetAuthorizedVolumeDir() != volumeDir {
		return zero, pginstancebackup.RestoreCandidateRequest{}, invalidPostgresInstanceCandidate()
	}
	binding := postgresInstanceCandidateBinding{
		Effect: grant.Effect, GrantRevision: grant.GrantRevision,
		TaskID: grant.Attempt.TaskID, WorkItemID: grant.Attempt.WorkItemID, AttemptID: grant.Attempt.ID,
		Executor: grant.Executor, RestoreInput: *grant.Plan.RestoreArtifact,
		ImageReference: runtime.GetImageReference(), ImageID: "sha256:" + hex.EncodeToString(runtime.GetLocalImageIdSha256()),
		ToolsImage: runtime.GetCompose().GetServices()[0].GetPostgresToolsImage(),
	}
	copy(binding.CatalogSHA256[:], catalog)
	return binding, pginstancebackup.RestoreCandidateRequest{
		Stage: instancestage.Spec{
			TaskID:          binding.TaskID,
			AttemptID:       binding.AttemptID,
			Engine:          instancestage.Postgres,
			PostgresRestore: instancestage.PostgresRestoreTarget{VolumeRoot: grant.VolumeRoot, VolumeDir: volumeDir},
		},
		PointID: point, ImageReference: binding.ImageReference, ImageID: binding.ImageID, ExpectedCatalogSHA256: binding.CatalogSHA256,
	}, nil
}

func validatePostgresInstanceCandidateGrant(grant postgresInstanceCandidateGrant, now time.Time) error {
	if grant.Plan.Operation != backingchange.RestoreInstance || grant.GrantRevision <= 0 ||
		grant.Executor.Executor != workexecution.Agent || grant.Attempt.Executor != grant.Executor ||
		grant.Attempt.Validate() != nil || grant.Attempt.Direction != workexecution.Forward ||
		grant.Attempt.StartedAt == nil || grant.Attempt.FinishedAt != nil ||
		now.Before(*grant.Attempt.StartedAt) || !now.Before(grant.Attempt.Deadline) {
		return invalidPostgresInstanceCandidate()
	}
	cutover, err := grant.Plan.NewCutover(grant.Attempt.Input)
	if err != nil {
		return err
	}
	cutover, err = cutover.Begin(grant.Plan)
	if err != nil {
		return err
	}
	if cutover.Pending == nil || cutover.Pending.Step != backingchange.VerifyCandidate ||
		*cutover.Pending != grant.Effect {
		return invalidPostgresInstanceCandidate()
	}
	return nil
}

func preparePostgresInstanceCandidate(
	ctx context.Context,
	binding postgresInstanceCandidateBinding,
	request pginstancebackup.RestoreCandidateRequest,
	authority *backupartifact.RestoreAuthority,
	selection backupartifact.InstanceRestoreSelection,
	dependencies PostgresInstanceCandidateDependencies,
) (_ postgresInstanceCandidateResult, resultErr error) {
	if dependencies.Record == nil || dependencies.Download == nil {
		return postgresInstanceCandidateResult{}, invalidPostgresInstanceCandidate()
	}
	download, release, err := dependencies.Download(ctx)
	if release != nil {
		release = sync.OnceFunc(release)
		defer release()
	}
	if err != nil {
		return postgresInstanceCandidateResult{}, err
	}
	if download.Authority != nil {
		return postgresInstanceCandidateResult{}, invalidPostgresInstanceCandidate()
	}
	download.Authority = authority
	archive, err := downloadInstanceRestoreArchive(ctx, download)
	if err != nil {
		return postgresInstanceCandidateResult{}, err
	}
	stage, err := dependencies.Stages.Prepare(ctx, request.Stage,
		selection.Archive.GetTreeSizeBytes()+backupvolume.RestoreHeadroom)
	if err != nil {
		return postgresInstanceCandidateResult{}, err
	}
	defer func() {
		if err := stage.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	materialized, err := archive.materialize(ctx, stage)
	if err != nil {
		return postgresInstanceCandidateResult{}, err
	}
	if release != nil {
		release()
	}
	inodes, err := observePostgresInstanceCandidateInodes(ctx, stage)
	if err != nil {
		return postgresInstanceCandidateResult{}, err
	}
	if materialized.Device != inodes.Device || materialized.Inode != inodes.PayloadInode ||
		materialized.PointID != request.PointID {
		return postgresInstanceCandidateResult{}, invalidPostgresInstanceCandidate()
	}

	request.Timeout = postgresInstanceCandidateTimeout(ctx)
	var durable postgresInstanceCandidateLaunch
	evidence, err := dependencies.Postgres.PrepareRestoreCandidate(ctx, request,
		func(ctx context.Context, engine pginstancebackup.RestoreCandidateLaunch) error {
			durable = postgresInstanceCandidateLaunch{Binding: binding, Storage: inodes, Engine: engine}
			if err := durable.validate(binding, request); err != nil {
				return err
			}
			return dependencies.Record(ctx, durable.wire())
		})
	if err != nil {
		return postgresInstanceCandidateResult{}, err
	}
	return durable.result(request, evidence)
}

func resumePostgresInstanceCandidate(
	ctx context.Context,
	binding postgresInstanceCandidateBinding,
	request pginstancebackup.RestoreCandidateRequest,
	launch postgresInstanceCandidateLaunch,
	dependencies PostgresInstanceCandidateDependencies,
) (_ postgresInstanceCandidateResult, resultErr error) {
	if err := launch.validate(binding, request); err != nil {
		return postgresInstanceCandidateResult{}, err
	}
	stage, err := dependencies.Stages.Open(ctx, request.Stage)
	if err != nil {
		return postgresInstanceCandidateResult{}, err
	}
	defer func() {
		if err := stage.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	inodes, err := observePostgresInstanceCandidateInodes(ctx, stage)
	if err != nil {
		return postgresInstanceCandidateResult{}, err
	}
	if inodes != launch.Storage {
		return postgresInstanceCandidateResult{}, invalidPostgresInstanceCandidate()
	}
	request.Timeout = postgresInstanceCandidateTimeout(ctx)
	evidence, err := dependencies.Postgres.ResumeRestoreCandidate(ctx, request, launch.Engine)
	if err != nil {
		return postgresInstanceCandidateResult{}, err
	}
	return launch.result(request, evidence)
}

func (launch postgresInstanceCandidateLaunch) validate(
	binding postgresInstanceCandidateBinding,
	request pginstancebackup.RestoreCandidateRequest,
) error {
	if launch.Binding != binding || launch.Engine.PointID != request.PointID || len(launch.Engine.ContainerID) != 64 ||
		strings.ToLower(launch.Engine.ContainerID) != launch.Engine.ContainerID ||
		launch.Engine.StageVolumeName != request.Stage.VolumeName() ||
		launch.Storage.PayloadInode == 0 || launch.Storage.DataInode == 0 || launch.Storage.PayloadInode == launch.Storage.DataInode {
		return invalidPostgresInstanceCandidate()
	}
	if _, err := hex.DecodeString(launch.Engine.ContainerID); err != nil {
		return invalidPostgresInstanceCandidate()
	}
	return nil
}

func (launch postgresInstanceCandidateLaunch) result(
	request pginstancebackup.RestoreCandidateRequest,
	evidence pginstancebackup.RestoreCandidateEvidence,
) (postgresInstanceCandidateResult, error) {
	storage := evidence.Storage
	if evidence.ContainerID != launch.Engine.ContainerID || evidence.ImageID != request.ImageID ||
		evidence.StartedAt.IsZero() || evidence.CatalogSHA256 != request.ExpectedCatalogSHA256 ||
		storage.Stage != request.Stage || storage.DockerVolume != launch.Engine.StageVolumeName ||
		storage.DataDirectory != "data" || storage.PayloadDevice != launch.Storage.Device ||
		storage.DataDevice != launch.Storage.Device || storage.PayloadInode != launch.Storage.PayloadInode ||
		storage.DataInode != launch.Storage.DataInode {
		return postgresInstanceCandidateResult{}, invalidPostgresInstanceCandidate()
	}
	if version, err := postgres16protocol.ParseServerVersion(evidence.ServerVersion); err != nil ||
		version != evidence.ServerVersion {
		return postgresInstanceCandidateResult{}, invalidPostgresInstanceCandidate()
	}
	return postgresInstanceCandidateResult{Launch: launch, Runtime: evidence}, nil
}

func postgresInstanceCandidateTimeout(ctx context.Context) time.Duration {
	deadline, _ := ctx.Deadline()
	// This is the PostgreSQL instance executor's maximum tool lifetime.
	return min(time.Until(deadline), 6*time.Hour)
}

func invalidPostgresInstanceCandidate() error {
	return errs.New(errs.KindStateConflict, "PostgreSQL candidate differs from its granted instance Restore")
}
