package backup

import (
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func backupObjectAuthority(point backupruntime.BackupRecoveryPointSnapshot,
	identity backupruntime.BackupObjectIdentity,
) (backupobject.Artifact, backupobject.PruneAuthority, error) {
	if identity.Target != point.ObjectTarget() ||
		point.Object != (backupruntime.BackupObjectIdentity{}) && identity != point.Object {
		return backupobject.Artifact{}, backupobject.PruneAuthority{},
			errs.New(errs.KindStateConflict, "backup selected object changed")
	}
	artifact, err := backupruntime.BackupObjectArtifact(point)
	if err != nil {
		return backupobject.Artifact{}, backupobject.PruneAuthority{}, err
	}
	count, digest := artifact.MetadataEvidence()
	authority := backupobject.PruneAuthority{Key: artifact.Key, EnvironmentID: artifact.EnvironmentID,
		SourceID: artifact.SourceID, RecoveryPointID: artifact.RecoveryPointID,
		Evidence: artifact.Evidence,
		Discriminator: backupobject.Discriminator{
			Kind:  identity.Discriminator.Kind,
			Value: identity.Discriminator.Value,
		},
		MetadataCount: count, MetadataSHA256: digest}
	if err := authority.Validate(point.ConnectorPrefix); err != nil {
		return backupobject.Artifact{}, backupobject.PruneAuthority{}, err
	}
	return artifact, authority, nil
}
