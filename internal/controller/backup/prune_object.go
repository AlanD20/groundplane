package backup

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/backupobject"
	backupplanning "github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	backupruntime "github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func buildBackupPruneObject(
	evidence backupplanning.PruneExecutionEvidence,
	ordinal uint32,
) (*agentpb.BackupPruneObject, error) {
	point := evidence.Prune.Point
	if err := backupruntime.ValidateBackupRecoveryPointSnapshot(point); err != nil {
		return nil, err
	}
	policyDigest, err := hex.DecodeString(evidence.Prune.PolicySHA256)
	if err != nil || len(policyDigest) != sha256.Size || evidence.Prune.PolicyRevision <= 0 ||
		evidence.RetentionPolicy == nil || evidence.RetentionPolicy.ModRevision != evidence.Prune.PolicyRevision ||
		!bytes.Equal(evidence.RetentionPolicy.Sha256, policyDigest) || evidence.ConnectorAuthority == nil ||
		evidence.PointRevision != evidence.Prune.PointRevision || evidence.PointRevision <= 0 || len(evidence.PointSHA256) != sha256.Size {
		return nil, errs.New(
			errs.KindValidationFailed,
			"backup prune retained policy or point authority is incomplete or changed",
		)
	}
	artifact, err := backupruntime.BackupObjectArtifact(point)
	if err != nil {
		return nil, err
	}
	metadataCount, metadataDigest := artifact.MetadataEvidence()
	object := &agentpb.BackupObjectIdentity{
		Connector: proto.CloneOf(evidence.ConnectorAuthority), Bucket: point.Object.Target.ConnectorBucket,
		ObjectKey: point.Object.Target.ObjectKey,
	}
	switch point.Object.Discriminator.Kind {
	case backupobject.DiscriminatorVersionID:
		object.Discriminator = &agentpb.BackupObjectIdentity_VersionId{
			VersionId: &agentpb.BackupS3VersionId{Value: point.Object.Discriminator.Value},
		}
	case backupobject.DiscriminatorETag:
		object.Discriminator = &agentpb.BackupObjectIdentity_Etag{
			Etag: &agentpb.BackupS3ETag{Value: point.Object.Discriminator.Value},
		}
	default:
		return nil, errs.New(errs.KindValidationFailed, "backup prune selected immutable discriminator is missing")
	}
	return &agentpb.BackupPruneObject{
		Ordinal: ordinal, PointId: point.ID,
		Point: &agentpb.RevisionDigest{
			ModRevision: evidence.PointRevision,
			Sha256:      append([]byte(nil), evidence.PointSHA256...),
		},
		Evidence: &agentpb.BackupArtifactEvidence{
			SourceSizeBytes: point.Evidence.SourceSizeBytes,
			SourceSha256:    artifact.Evidence.SourceSHA256[:],
			StoredSizeBytes: point.Evidence.StoredSizeBytes,
			StoredSha256:    artifact.Evidence.StoredSHA256[:],
		},
		Object: object, MetadataCount: metadataCount, MetadataSha256: append([]byte(nil), metadataDigest[:]...),
	}, nil
}
