package backingservices

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type postgresReplacementCatalogOwner interface {
	ReadBackupOwner(context.Context, string, int64) (backingrecords.BackupOwner, error)
}

type postgresReplacementCatalogChannel interface {
	ObservePostgresRecoveryCatalog(
		context.Context,
		workexecution.Identity,
		[16]byte,
		string,
		*agentpb.ObservePostgresRecoveryCatalog,
	) (
		executionplan.PostgresRecoveryCatalogObservation, error,
	)
}

// NewPostgresReplacementInventory joins the fixed Backing owner and exact
// acknowledged runtime to an authenticated observation on its owning Agent.
func NewPostgresReplacementInventory(store directRestoreSnapshotReader, owners postgresReplacementCatalogOwner,
	placement *hostplacement.Resolver, channel postgresReplacementCatalogChannel, volumeRoot string,
	observe DirectBackingRestoreObserver,
) (backupplanning.DatabaseReplacementInventoryResolver, error) {
	if store == nil || owners == nil || placement == nil || channel == nil || observe == nil {
		return nil, errs.New(errs.KindInternal, "PostgreSQL replacement inventory dependencies are incomplete")
	}
	if err := environmentpath.ValidateRoot(volumeRoot); err != nil {
		return nil, err
	}
	return backupplanning.NewPostgresDatabaseReplacementInventoryResolver(volumeRoot,
		func(ctx context.Context, revision int64, authority backupplanning.DatabaseReplacementInventoryAuthority) (
			executionplan.PostgresRecoveryCatalogTarget, error,
		) {
			owner, err := owners.ReadBackupOwner(ctx, authority.ProjectID, revision)
			if err != nil {
				return executionplan.PostgresRecoveryCatalogTarget{}, err
			}
			if authority.Managed.InstallationRevision != 0 {
				return captureManagedPostgresReplacementCatalogTarget(
					ctx,
					store,
					owner,
					authority,
					volumeRoot,
					revision,
				)
			}
			return captureDirectPostgresReplacementCatalogTarget(
				ctx,
				store,
				owner,
				revision,
				authority,
				volumeRoot,
				observe,
			)
		}, func(ctx context.Context, request backupplanning.PostgresDatabaseReplacementCatalogRequest) (
			executionplan.PostgresRecoveryCatalogObservation, error,
		) {
			wire, err := request.Encode(volumeRoot)
			if err != nil {
				return executionplan.PostgresRecoveryCatalogObservation{}, err
			}
			executor, err := placement.Resolve(
				ctx,
				request.Target.Predecessor.HostID,
				request.ReadRevision,
				workexecution.BackingChange,
			)
			if err != nil {
				return executionplan.PostgresRecoveryCatalogObservation{}, err
			}
			if request.Target.Managed.InstallationRevision != 0 && !executor.BackingPostgresManaged {
				return executionplan.PostgresRecoveryCatalogObservation{}, errs.New(errs.KindAgentReadinessChanged,
					"Managed PostgreSQL catalog requires its verified owning Agent")
			}
			return channel.ObservePostgresRecoveryCatalog(
				ctx,
				executor.Identity,
				executor.ProcessGeneration,
				volumeRoot,
				wire,
			)
		})
}

func captureManagedPostgresReplacementCatalogTarget(
	ctx context.Context,
	store directRestoreSnapshotReader,
	owner backingrecords.BackupOwner,
	authority backupplanning.DatabaseReplacementInventoryAuthority,
	volumeRoot string,
	revision int64,
) (executionplan.PostgresRecoveryCatalogTarget, error) {
	var zero executionplan.PostgresRecoveryCatalogTarget
	managed := authority.Managed
	topology := managed.Topology
	primary := topology.Primary
	if owner.ReadRevision != revision || authority.RuntimeRevision <= 0 || authority.RuntimeRevision > revision ||
		managed.InstallationRevision <= 0 || managed.InstallationRevision > revision || owner.Adapter != "postgres" || owner.AdapterVersion != "16" ||
		owner.ProjectID != authority.ProjectID || owner.EnvironmentID != authority.EnvironmentID || owner.ServiceID != authority.ServiceID ||
		owner.ProjectID != primary.ProjectID || owner.EnvironmentID != primary.EnvironmentID || owner.ServiceID != topology.ServiceID ||
		owner.RenderGeneration != topology.RenderGeneration || owner.BackingNetworkID != authority.NetworkID ||
		owner.BackingNetworkID != topology.ConsumerNetwork.ID || !owner.OwnsRetainedVolume(primary.DataVolumeID, primary.DataVolumeKey) ||
		authority.AppliedArtifactID != topology.PrimaryArtifactID || authority.AppliedArtifactSHA256 != topology.PrimaryArtifactSHA256 ||
		authority.LocalImageID != primary.ImageID {
		return zero, invalidDatabaseReplacementCatalogTarget()
	}
	record, err := readExactPostgresCatalogRuntime(ctx, store, owner, authority)
	if err != nil {
		return zero, err
	}
	defer clear(record.Artifact)
	applied, workload, err := backingpostgresruntime.Select(record)
	if err != nil {
		return zero, err
	}
	artifactSHA := sha256.Sum256(record.Artifact)
	if hex.EncodeToString(artifactSHA[:]) != topology.PrimaryArtifactSHA256 ||
		applied.GetArtifactId() != topology.PrimaryArtifactID ||
		applied.GetAuthorizedVolumeDir() != owner.Environment.VolumeDir ||
		workload.GetServiceId() != primary.ServiceID ||
		workload.GetComposeName() != primary.ComposeName {
		return zero, invalidDatabaseReplacementCatalogTarget()
	}
	data, err := readPostgresDataVolume(ctx, store, owner, applied, workload)
	if err != nil {
		return zero, err
	}
	if data.ID != primary.DataVolumeID || data.Key != primary.DataVolumeKey {
		return zero, invalidDatabaseReplacementCatalogTarget()
	}
	at, err := ids.Timestamp(ids.KindConfig, topology.PrimaryArtifactID)
	if err != nil {
		return zero, err
	}
	return executionplan.CaptureManagedPostgresRecoveryCatalogTarget(
		ids.DeriveAt(ids.KindPlan, at, topology.PrimaryArtifactID, "managed-postgres-replacement-catalog"), volumeRoot,
		owner.Environment.VolumeDir, authority.RuntimeRevision, managed,
	)
}

func captureDirectPostgresReplacementCatalogTarget(
	ctx context.Context,
	store directRestoreSnapshotReader,
	owner backingrecords.BackupOwner,
	revision int64,
	authority backupplanning.DatabaseReplacementInventoryAuthority,
	volumeRoot string,
	observe DirectBackingRestoreObserver,
) (executionplan.PostgresRecoveryCatalogTarget, error) {
	var zero executionplan.PostgresRecoveryCatalogTarget
	if owner.ReadRevision != revision || authority.RuntimeRevision <= 0 || authority.RuntimeRevision > revision ||
		owner.ProjectID != authority.ProjectID || owner.EnvironmentID != authority.EnvironmentID ||
		owner.ServiceID != authority.ServiceID || owner.BackingNetworkID != authority.NetworkID ||
		owner.Adapter != "postgres" || owner.AdapterVersion != "16" {
		return zero, invalidDatabaseReplacementCatalogTarget()
	}
	record, err := readExactPostgresCatalogRuntime(ctx, store, owner, authority)
	if err != nil {
		return zero, err
	}
	defer clear(record.Artifact)
	applied, workload, err := backingpostgresruntime.Select(record)
	if err != nil {
		return zero, err
	}
	if applied.GetArtifactId() != authority.AppliedArtifactID ||
		applied.GetAuthorizedVolumeDir() != owner.Environment.VolumeDir {
		return zero, invalidDatabaseReplacementCatalogTarget()
	}
	data, err := readPostgresDataVolume(ctx, store, owner, applied, workload)
	if err != nil {
		return zero, err
	}
	at, err := ids.Timestamp(ids.KindConfig, applied.GetArtifactId())
	if err != nil {
		return zero, err
	}
	request := InstanceRestoreRuntimeRequest{Owner: owner,
		ReviewID: ids.DeriveAt(ids.KindPlan, at, applied.GetArtifactId(), "postgres-replacement-catalog")}
	prior, err := captureDirectPostgresPredecessor(
		ctx,
		request,
		authority.RuntimeRevision,
		record,
		applied,
		workload,
		data,
		volumeRoot,
		observe,
	)
	if err != nil {
		return zero, err
	}
	defer clear(prior.RuntimeBytes)
	defer clear(prior.AbsenceBytes)
	if prior.Runtime == nil || prior.Absence != nil {
		return zero, invalidDatabaseReplacementCatalogTarget()
	}
	target, err := executionplan.OpenPostgresRecoveryCatalogTarget(prior.RuntimeBytes, *prior.Runtime, volumeRoot)
	if err != nil || target.Predecessor.AppliedArtifactSHA256 != authority.AppliedArtifactSHA256 {
		return zero, invalidDatabaseReplacementCatalogTarget()
	}
	return target, nil
}

func readExactPostgresCatalogRuntime(
	ctx context.Context,
	store directRestoreSnapshotReader,
	owner backingrecords.BackupOwner,
	authority backupplanning.DatabaseReplacementInventoryAuthority,
) (backingpostgresruntime.Record, error) {
	var zero backingpostgresruntime.Record
	key := backingpostgresruntime.Key(owner.EnvironmentID, owner.ServiceID)
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: owner.ReadRevision})
	if err != nil {
		return zero, err
	}
	if read == nil || read.ReadRevision != owner.ReadRevision || len(read.Values) != 1 || read.Values[0] == nil {
		return zero, invalidDatabaseReplacementCatalogTarget()
	}
	defer keyvalue.ClearValues(read.Values)
	row := read.Values[0]
	digest := sha256.Sum256(row.Value)
	if row.Key != key || row.ModRevision != authority.RuntimeRevision ||
		hex.EncodeToString(digest[:]) != authority.RuntimeSHA256 {
		return zero, invalidDatabaseReplacementCatalogTarget()
	}
	record, err := backingpostgresruntime.Decode(row.Value)
	if err != nil {
		return zero, err
	}
	if record.EnvironmentID != owner.EnvironmentID || record.ServiceID != owner.ServiceID ||
		record.LocalImageID != authority.LocalImageID {
		clear(record.Artifact)
		return zero, invalidDatabaseReplacementCatalogTarget()
	}
	return record, nil
}

func invalidDatabaseReplacementCatalogTarget() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL replacement catalog requires the exact acknowledged Backing Service primary",
	)
}
