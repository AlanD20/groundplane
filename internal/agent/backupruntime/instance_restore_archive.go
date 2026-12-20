package backupruntime

import (
	"context"
	"os"

	"github.com/AlanD20/groundplane/internal/agent/backupartifact"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/backupvolume"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/backupstage"
	"github.com/AlanD20/groundplane/internal/infra/backupvolumefs"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type instanceRestoreArchive struct {
	selection backupartifact.InstanceRestoreSelection
	download  backupartifact.DownloadResult
	format    backupobject.SourceFormat
	bounds    backupvolumefs.InstanceArchiveBounds
	expected  backupvolumefs.InstanceTarEvidence
}

// instanceRestoreMaterialized is evidence of private filesystem construction.
// The native operation still owns engine verification and acknowledgement before
// the candidate can serve. Device and inode identify the exact owned stage.
type instanceRestoreMaterialized struct {
	PointID  string
	Object   *agentpb.BackupObjectIdentity
	Evidence *agentpb.BackupArtifactEvidence
	Archive  *agentpb.BackupInstanceArchiveEvidence
	Finals   *agentpb.BackupStagingFinals
	Device   uint64
	Inode    uint64
}

// openInstanceRestoreArchiveAuthority verifies the separate restore artifact reference
// and the whole-instance restore scope of its authenticated native plan.
func openInstanceRestoreArchiveAuthority(
	plan backingchange.Plan,
	encoded []byte,
) (*backupartifact.RestoreAuthority, error) {
	if err := plan.Validate(); err != nil {
		return nil, err
	}
	if plan.Operation != backingchange.RestoreInstance || plan.RestoreArtifact == nil {
		return nil, errs.New(errs.KindStateConflict, "database instance restore requires its approved native operation")
	}
	artifact, err := executionplan.OpenBackupInstanceRestoreArtifact(encoded, *plan.RestoreArtifact)
	if err != nil {
		return nil, err
	}
	if artifact.GetBackingProjectId() != plan.BackingProject || artifact.GetEnvironmentId() != plan.Environment ||
		artifact.GetBackingServiceId() != plan.Service || artifact.GetPointId() != plan.RecoveryPoint {
		return nil, errs.New(errs.KindStateConflict, "database instance restore artifact differs from its native scope")
	}
	return backupartifact.NewInstanceRestoreAuthority(backupartifact.InstanceRestoreSelection{
		EnvironmentID:    artifact.GetEnvironmentId(),
		SourceID:         artifact.GetSourceId(),
		PointID:          artifact.GetPointId(),
		Object:           artifact.GetObject(),
		ExpectedEvidence: artifact.GetExpectedEvidence(),
		Encryption:       artifact.GetEncryption(),
		Archive:          artifact.GetArchive(),
		Staging:          artifact.GetStaging(),
	})
}

// downloadInstanceRestoreArchive authenticates the selected immutable object
// and its canonical engine archive. The caller supplies the exact source
// staging lease and scoped secrets from the authenticated Task. No candidate
// directory is opened until this returns a verified archive.
func downloadInstanceRestoreArchive(
	ctx context.Context,
	input backupartifact.DownloadInput,
) (*instanceRestoreArchive, error) {
	selection, ok := input.Authority.InstanceSelection()
	if !ok {
		return nil, errs.New(errs.KindStateConflict, "database instance Restore requires its sealed object selection")
	}
	format, _, err := executionplan.BackupInstanceArchiveForObject(selection.Archive)
	if err != nil {
		return nil, err
	}
	archive := &instanceRestoreArchive{
		selection: selection,
		format:    format,
		bounds: backupvolumefs.InstanceArchiveBounds{
			MaxEntries:        selection.Staging.GetMaxEntries(),
			MaxTreeBytes:      selection.Staging.GetMaxTreeBytes(),
			MaxPlaintextBytes: selection.Staging.GetMaxPlaintextBytes(),
		},
	}
	archive.expected.TreeSizeBytes = selection.Archive.GetTreeSizeBytes()
	archive.expected.Archive.Source.SizeBytes = selection.ExpectedEvidence.GetSourceSizeBytes()
	copy(archive.expected.Archive.Source.SHA256[:], selection.ExpectedEvidence.GetSourceSha256())
	archive.expected.Archive.Archive = backupvolume.ArchiveEvidence{
		EntryCount:      selection.Archive.GetEntryCount(),
		SourceSizeBytes: selection.ExpectedEvidence.GetSourceSizeBytes(),
	}
	copy(archive.expected.Archive.Archive.ContentManifestSHA256[:], selection.Archive.GetContentManifestSha256())
	copy(archive.expected.Archive.Archive.FullTreeSHA256[:], selection.Archive.GetFullTreeSha256())
	limits := backupvolume.ArchiveLimits{
		MaxEntries: archive.bounds.MaxEntries, MaxSourceBytes: archive.bounds.MaxPlaintextBytes,
	}
	if err := limits.ValidateEvidence(archive.expected.Archive); err != nil {
		return nil, err
	}

	archive.download, err = backupartifact.Download(ctx, input)
	if err != nil {
		return nil, err
	}
	if archive.download.Source == nil || archive.download.Stored == nil ||
		archive.download.Source == archive.download.Stored ||
		archive.download.SourceEvidence.Name != executionplan.BackupSourceStagingFinal ||
		archive.download.StoredEvidence.Name != executionplan.BackupStoredStagingFinal {
		return nil, errs.New(errs.KindStateConflict, "database instance Restore requires both sealed representations")
	}
	if err := archive.withSource(ctx, func(reader *backupstage.ArtifactReader) error {
		_, err := backupvolumefs.InspectInstanceArchive(ctx, reader, archive.format, archive.bounds, archive.expected)
		return err
	}); err != nil {
		return nil, err
	}
	return archive, nil
}

// materialize constructs only the explicitly owned private candidate stage.
// Its owner keeps the lease through engine validation or retirement.
func (archive *instanceRestoreArchive) materialize(
	ctx context.Context,
	candidate *instancestage.Stage,
) (instanceRestoreMaterialized, error) {
	if archive == nil || archive.download.Source == nil || candidate == nil {
		return instanceRestoreMaterialized{}, errs.New(
			errs.KindStateConflict,
			"database instance candidate stage is missing",
		)
	}
	fd, device, inode, err := candidate.DuplicateDirectory()
	if err != nil {
		return instanceRestoreMaterialized{}, err
	}
	return archive.materializeDirectory(ctx, fd, device, inode)
}

// materializeDirectory consumes the candidate owner's duplicated descriptor.
func (archive *instanceRestoreArchive) materializeDirectory(
	ctx context.Context,
	directory *os.File,
	device, inode uint64,
) (_ instanceRestoreMaterialized, resultErr error) {
	destination, openErr := backupvolumefs.OpenInstanceStage(ctx, directory, device, inode, archive.bounds)
	if closeErr := directory.Close(); closeErr != nil {
		if destination != nil {
			return instanceRestoreMaterialized{}, errs.WrapJoined(errs.KindStorageUnavailable,
				openErr, closeErr, destination.Close())
		}
		return instanceRestoreMaterialized{}, errs.WrapJoined(errs.KindStorageUnavailable, openErr, closeErr)
	}
	if openErr != nil {
		return instanceRestoreMaterialized{}, openErr
	}
	defer func() {
		if closeErr := destination.Close(); closeErr != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, closeErr)
		}
	}()
	if err := archive.withSource(ctx, func(reader *backupstage.ArtifactReader) error {
		return destination.Materialize(ctx, reader, archive.format, archive.expected)
	}); err != nil {
		return instanceRestoreMaterialized{}, err
	}
	return instanceRestoreMaterialized{
		PointID:  archive.selection.PointID,
		Object:   proto.CloneOf(archive.selection.Object),
		Evidence: proto.CloneOf(archive.selection.ExpectedEvidence),
		Archive:  proto.CloneOf(archive.selection.Archive),
		Finals: &agentpb.BackupStagingFinals{
			SourceRelativeName: archive.download.SourceEvidence.Name,
			StoredRelativeName: archive.download.StoredEvidence.Name,
			SameInode:          proto.Bool(false),
		},
		Device: device,
		Inode:  inode,
	}, nil
}

func (archive *instanceRestoreArchive) withSource(
	ctx context.Context,
	read func(*backupstage.ArtifactReader) error,
) (resultErr error) {
	reader, err := archive.download.Source.OpenPrefix(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := reader.Close(); closeErr != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, closeErr)
		}
	}()
	return read(reader)
}
