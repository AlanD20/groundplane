package backupruntime

import (
	"context"
	"io"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/checkpointdelivery"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/backupvolume"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/backupstage"
	"github.com/AlanD20/groundplane/internal/infra/backupvolumefs"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type instanceCatalog struct {
	serverVersion string
	toolVersion   string
	inventory     [32]byte
}

type instanceStageCapture func(context.Context, *agentpb.BackupInstanceCaptureStart) (instanceCatalog, error)

func captureInstanceStage(ctx context.Context, manager *instancestage.Manager, spec instancestage.Spec,
	start *agentpb.BackupInstanceCaptureStart, run instanceStageCapture, captured *CaptureStage,
	format backupobject.SourceFormat, wireFormat agentpb.BackupInstanceArchiveFormat,
	limits *agentpb.BackupInstanceCaptureAuthority,
) (_ *agentpb.BackupInstanceArchiveEvidence, resultErr error) {
	var stage *instancestage.Stage
	var err error
	if start == nil {
		stage, err = manager.Prepare(ctx, spec, backupvolume.RestoreHeadroom)
	} else {
		stage, err = manager.Open(ctx, spec)
	}
	if err != nil {
		return nil, err
	}
	defer func() {
		if closeErr := stage.Close(); closeErr != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, closeErr)
		}
	}()
	catalog, err := run(ctx, start)
	if err != nil {
		return nil, err
	}
	fd, device, inode, err := stage.DuplicateDirectory()
	if err != nil {
		return nil, err
	}
	archive, openErr := backupvolumefs.OpenInstanceStage(ctx, fd, device, inode, backupvolumefs.InstanceArchiveBounds{
		MaxEntries:        limits.GetStaging().GetMaxEntries(),
		MaxTreeBytes:      limits.GetStaging().GetMaxTreeBytes(),
		MaxPlaintextBytes: limits.GetStaging().GetMaxPlaintextBytes(),
	})
	if closeErr := fd.Close(); openErr != nil || closeErr != nil {
		if archive != nil {
			return nil, errs.WrapJoined(errs.KindStorageUnavailable, openErr, closeErr, archive.Close())
		}
		return nil, errs.WrapJoined(errs.KindStorageUnavailable, openErr, closeErr)
	}
	defer func() {
		if closeErr := archive.Close(); closeErr != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, closeErr)
		}
	}()
	var destination io.Writer = io.Discard
	if captured.SourceEvidence.Name == "" {
		destination = &volumeArtifactWriter{ctx: ctx, artifact: captured.Source}
	}
	evidence, err := archive.Capture(ctx, destination, format)
	if err != nil {
		return nil, err
	}
	staged := captured.SourceEvidence
	if staged.Name == "" {
		staged, err = captured.Source.Publish(ctx)
		if err != nil {
			return nil, err
		}
	}
	if evidence.Archive.Source.SizeBytes != staged.Size || evidence.Archive.Source.SHA256 != staged.SHA256 {
		return nil, errs.New(errs.KindStateConflict, "instance backup archive differs from its retained staging")
	}
	captured.SourceEvidence = staged
	return &agentpb.BackupInstanceArchiveEvidence{
		Format: wireFormat, AdapterContractVersion: limits.GetAdapterContractVersion(),
		SourceServerVersion: catalog.serverVersion, BackupToolVersion: catalog.toolVersion,
		CatalogInventorySha256: catalog.inventory[:],
		ContentManifestSha256:  evidence.Archive.Archive.ContentManifestSHA256[:],
		FullTreeSha256:         evidence.Archive.Archive.FullTreeSHA256[:],
		EntryCount:             evidence.Archive.Archive.EntryCount, TreeSizeBytes: evidence.TreeSizeBytes,
	}, nil
}

func captureInstance(ctx context.Context, assignment *agentpb.BackupWorkAssignment,
	identity workexecution.Identity, ordinal uint32, staging *Staging,
	delivery *checkpointdelivery.Backup, exchange Exchange,
) (resultErr error) {
	authority, err := resolveInstanceCaptureAuthority(assignment, identity, ordinal)
	if err != nil {
		return err
	}
	step := assignment.Input.Steps[ordinal]
	ctx, cancel := context.WithDeadline(ctx, time.Unix(0, int64(step.GetStepDeadlineUnixNano())))
	defer cancel()
	publisher, err := delivery.Source(ordinal)
	if err != nil {
		return err
	}
	cursor, err := publisher.Current(ctx)
	if err != nil {
		return err
	}
	resume := cursor.GetCapture()
	if resume == nil {
		return invalidDatabaseStaging()
	}
	manager, err := instancestage.New()
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := manager.Close(); closeErr != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, closeErr)
		}
	}()
	spec := instanceStageSpec(assignment.Attempt.TaskId, assignment.Attempt.AttemptId, authority)
	if resume.GetSourceCleanupCompleted() != nil {
		engineAbsent, err := manager.Absent(ctx, spec)
		if err != nil {
			return err
		}
		archiveAbsent, err := staging.SourceAbsent(assignment, identity, ordinal)
		if err != nil {
			return err
		}
		if !engineAbsent || !archiveAbsent {
			return errs.New(errs.KindStateConflict, "completed instance backup still has staged files")
		}
		return nil
	}
	if resume.GetUploadVerified() != nil {
		return finishInstanceCapture(ctx, assignment, ordinal, staging, publisher, manager, spec, authority, resume)
	}
	captured, err := staging.DatabaseCapture(ctx, assignment, identity, ordinal, resume)
	if err != nil {
		return err
	}
	if err := exchange.RequestBackupSecrets(ctx, assignment.Attempt, ordinal); err != nil {
		return err
	}
	archive := resume.GetPreparedArtifact().GetInstance()
	if archive == nil {
		archive, err = runInstanceCapture(
			ctx,
			assignment,
			ordinal,
			publisher,
			manager,
			spec,
			authority,
			resume,
			&captured,
			exchange,
		)
		if err != nil {
			return err
		}
	}
	if _, err := uploadInstanceCapture(ctx, assignment, ordinal, captured, archive, resume, delivery, exchange); err != nil {
		return err
	}
	cursor, err = publisher.Current(ctx)
	if err != nil {
		return err
	}
	return finishInstanceCapture(
		ctx,
		assignment,
		ordinal,
		staging,
		publisher,
		manager,
		spec,
		authority,
		cursor.GetCapture(),
	)
}

func finishInstanceCapture(
	ctx context.Context,
	assignment *agentpb.BackupWorkAssignment,
	ordinal uint32,
	staging *Staging,
	publisher *checkpointdelivery.BackupSource,
	manager *instancestage.Manager,
	spec instancestage.Spec,
	authority instanceCaptureAuthority,
	resume *agentpb.BackupCaptureResume,
) error {
	if resume.GetUploadVerified().GetEvidence() == nil || resume.GetInstanceStart() == nil {
		return invalidDatabaseStaging()
	}
	if err := retireInstanceCapture(ctx, manager, spec, authority, resume); err != nil {
		return err
	}
	if err := staging.cleanupCapturedSource(ctx, backupstage.IDs{
		Task: spec.TaskID, Step: assignment.Input.Steps[ordinal].GetExecutionId(), Point: authority.capture.GetPointId(),
	}); err != nil {
		return err
	}
	if resume.GetSourceCleanupCompleted() != nil {
		return nil
	}
	return publisher.SourceCleanupCompleted(ctx, &agentpb.BackupSourceCleanupCompleted{
		PointId: authority.capture.GetPointId(), Evidence: proto.CloneOf(resume.GetUploadVerified().GetEvidence()),
	})
}
