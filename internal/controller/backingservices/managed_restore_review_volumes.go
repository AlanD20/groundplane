package backingservices

import (
	"context"

	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func reviewManagedPostgresAdditionalVolumes(
	ctx context.Context,
	store directRestoreSnapshotReader,
	owner backingrecords.BackupOwner,
	projection environmentprojection.EnvironmentComposeProjection,
	applied *agentpb.ComposeArtifact,
	workload *agentpb.ComposeService,
	priorVolume, candidateVolume string,
	settings *PostgresRuntimeChangeSettings,
) ([]reviewedPostgresVolumeMount, []keyvalue.Condition, error) {
	if len(projection.DesiredServices) != 1 {
		return nil, nil, invalidManagedPostgresReviewSource()
	}
	if len(projection.DesiredServices[0].Desired.Mounts) == 1 && len(applied.GetVolumes()) == 1 &&
		(settings == nil || settings.AdditionalVolumes == nil) {
		return nil, nil, nil
	}
	owned, found, err := blueprints.ReadOwnedIdentitiesRevision(
		ctx, store, owner.EnvironmentID, projection.RevisionID, owner.ReadRevision,
	)
	if err != nil {
		return nil, nil, err
	}
	if !found || owned.ReadRevision != owner.ReadRevision || owned.Revision <= 0 ||
		owned.Revision > owner.ReadRevision || owned.Record.RenderGeneration != projection.RenderGeneration {
		return nil, nil, invalidManagedPostgresReviewSource()
	}
	mounts, err := reviewPostgresAdditionalVolumes(
		InstanceRestoreRuntimeRequest{Owner: owner, CandidateVolumeID: candidateVolume, Settings: settings},
		projection, owned.Record, applied, workload, priorVolume,
	)
	if err != nil {
		return nil, nil, err
	}
	return mounts, []keyvalue.Condition{{
		Key:         blueprints.EnvironmentBlueprintOwnedIdentitiesKey(owner.EnvironmentID, projection.RevisionID),
		ModRevision: owned.Revision,
	}}, nil
}
