package backingservices

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	changeledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// ManagedPostgresAdoptionSource binds the acknowledged Direct primary and its
// current consumer closure. It contains neither proxy placement nor an
// authority to move the stable alias or start another primary.
type ManagedPostgresAdoptionSource struct {
	Owner             backingrecords.BackupOwner
	Reference         workexecution.Input
	PriorRuntime      workexecution.Input
	PriorRuntimeBytes []byte
	Applied           *agentpb.ComposeArtifact
	Service           core.Service
	ConsumerZone      core.Zone
	StableAlias       string
	Volume            environmentprojection.EnvironmentVolumeIdentity
	Consumers         []backupplanning.InstanceRestoreConsumer
	ConsumerReference workexecution.Input
	Conditions        []keyvalue.Condition
	Preflight         executionplan.ManagedPostgresAdoptionPreflight
	readReference     workexecution.Input
}

type ManagedPostgresAdoptionReviewer struct {
	store      directRestoreSnapshotReader
	backings   *backingrecords.Repository
	releases   *releasequeries.Reader
	consumers  *backupplanning.Planner
	volumeRoot string
	observe    DirectBackingRestoreObserver
	preflight  ManagedPostgresAdoptionObserver
}

func NewManagedPostgresAdoptionReviewer(
	store directRestoreSnapshotReader,
	backings *backingrecords.Repository,
	releases *releasequeries.Reader,
	consumers *backupplanning.Planner,
	volumeRoot string,
	observe DirectBackingRestoreObserver,
	preflight ManagedPostgresAdoptionObserver,
) (*ManagedPostgresAdoptionReviewer, error) {
	if store == nil || backings == nil || releases == nil || consumers == nil || observe == nil || preflight == nil {
		return nil, errs.New(errs.KindInternal, "Managed PostgreSQL adoption review dependencies are incomplete")
	}
	if err := environmentpath.ValidateRoot(volumeRoot); err != nil {
		return nil, err
	}
	return &ManagedPostgresAdoptionReviewer{store: store, backings: backings, releases: releases, consumers: consumers,
		volumeRoot: volumeRoot, observe: observe, preflight: preflight}, nil
}

// Review selects one MVCC snapshot for the existing Backing Service, required
// Direct installation absence, desired projection and acknowledged bindings.
// The live read is scoped to the Agent that owns the selected Direct runtime.
func (reviewer *ManagedPostgresAdoptionReviewer) Review(
	ctx context.Context,
	projectID, reviewID string,
	revision int64,
) (
	ManagedPostgresAdoptionSource, error,
) {
	var zero ManagedPostgresAdoptionSource
	if reviewer == nil || ctx == nil || revision < 0 || ids.Validate(ids.KindProject, projectID) != nil ||
		ids.Validate(ids.KindPlan, reviewID) != nil {
		return zero, invalidManagedPostgresAdoptionSource()
	}
	owner, err := reviewer.backings.ReadBackupOwner(ctx, projectID, revision)
	if err != nil {
		return zero, err
	}
	if owner.Adapter != "postgres" || owner.AdapterVersion != "16" {
		return zero, invalidManagedPostgresAdoptionSource()
	}
	if _, installed, err := reviewer.backings.FindManagedPostgresInstallation(ctx, owner); err != nil {
		return zero, err
	} else if installed {
		return zero, invalidManagedPostgresAdoptionSource()
	}
	desired, found, err := blueprints.ReadCurrentProjection(
		ctx,
		reviewer.store,
		owner.EnvironmentID,
		owner.ReadRevision,
	)
	if err != nil {
		return zero, err
	}
	if !found {
		return zero, invalidManagedPostgresAdoptionSource()
	}
	if len(desired.Record.Volumes) > 1 {
		owned, found, err := blueprints.ReadOwnedIdentitiesRevision(ctx, reviewer.store, owner.EnvironmentID,
			desired.Record.RevisionID, owner.ReadRevision)
		if err != nil {
			return zero, err
		}
		if !found || owned.ReadRevision != owner.ReadRevision || owned.Revision <= 0 ||
			owned.Record.RenderGeneration != desired.Record.RenderGeneration ||
			!managedAdoptionVolumeOwnershipMatches(desired.Record, owned.Record) {
			return zero, invalidManagedPostgresAdoptionSource()
		}
		owner.Conditions = append(slices.Clone(owner.Conditions), keyvalue.Condition{
			Key: blueprints.EnvironmentBlueprintOwnedIdentitiesKey(
				owner.EnvironmentID,
				desired.Record.RevisionID,
			), ModRevision: owned.Revision,
		})
	}
	serving, found, err := reviewer.releases.GetPostgresRuntimeAt(
		ctx,
		owner.EnvironmentID,
		owner.ServiceID,
		owner.ReadRevision,
	)
	if err != nil {
		return zero, err
	}
	if !found {
		return zero, invalidManagedPostgresAdoptionSource()
	}
	consumers, err := reviewer.consumers.PrepareInstanceRestoreConsumers(ctx, owner.ProjectID, owner.ReadRevision)
	if err != nil {
		return zero, err
	}
	source, err := captureManagedPostgresAdoptionSource(
		ctx,
		owner,
		desired,
		serving,
		consumers,
		reviewID,
		reviewer.volumeRoot,
		reviewer.observe,
	)
	if err != nil {
		return zero, err
	}
	sentAt := time.Now().UTC()
	observed, err := reviewer.preflight(ctx, source)
	if err != nil {
		clear(source.PriorRuntimeBytes)
		return zero, err
	}
	verified, err := sealManagedPostgresAdoptionObservation(
		source,
		observed,
		reviewer.volumeRoot,
		sentAt,
		time.Now().UTC(),
	)
	if err != nil {
		clear(source.PriorRuntimeBytes)
		return zero, err
	}
	return verified, nil
}

func captureManagedPostgresAdoptionSource(
	ctx context.Context,
	owner backingrecords.BackupOwner,
	desired keyvalue.Versioned[environmentprojection.EnvironmentComposeProjection],
	serving keyvalue.Versioned[backingpostgresruntime.Record],
	consumers backupplanning.InstanceRestoreConsumerSelection,
	reviewID, volumeRoot string,
	observe DirectBackingRestoreObserver,
) (_ ManagedPostgresAdoptionSource, resultErr error) {
	var zero ManagedPostgresAdoptionSource
	projection, record := desired.Record, serving.Record
	if owner.Adapter != "postgres" || owner.AdapterVersion != "16" || owner.ReadRevision <= 0 ||
		desired.ReadRevision != owner.ReadRevision || desired.Revision <= 0 || desired.Revision > owner.ReadRevision ||
		serving.ReadRevision != owner.ReadRevision || serving.Revision <= 0 || serving.Revision > owner.ReadRevision ||
		consumers.ReadRevision != owner.ReadRevision || projection.EnvironmentID != owner.EnvironmentID ||
		record.EnvironmentID != owner.EnvironmentID || record.ServiceID != owner.ServiceID || projection.ManagedPostgresProvision != nil ||
		projection.RenderGeneration == 0 || projection.RenderGeneration != owner.RenderGeneration ||
		len(projection.DesiredServices) != 1 || len(projection.DesiredZones) != 1 || len(projection.Volumes) == 0 {
		return zero, invalidManagedPostgresAdoptionSource()
	}
	service, zone := projection.DesiredServices[0], projection.DesiredZones[0]
	data := slices.IndexFunc(service.Desired.Mounts, func(mount core.Mount) bool {
		return mount.Mount == backingchange.Postgres.DataPath() && mount.File == "" && !mount.RO
	})
	if data < 0 {
		return zero, invalidManagedPostgresAdoptionSource()
	}
	volumeIndex := slices.IndexFunc(
		projection.Volumes,
		func(volume environmentprojection.EnvironmentVolumeIdentity) bool {
			return volume.ID == service.Desired.Mounts[data].Volume
		},
	)
	if volumeIndex < 0 {
		return zero, invalidManagedPostgresAdoptionSource()
	}
	volume := projection.Volumes[volumeIndex]
	if service.EnvironmentID != owner.EnvironmentID || service.Desired.ID != owner.ServiceID ||
		service.BackingNetworkID != owner.BackingNetworkID || zone.EnvironmentID != owner.EnvironmentID ||
		zone.Desired.ID != owner.BackingNetworkID || zone.Desired.OwnerKind != core.ZoneOwnerBackingProject ||
		zone.Desired.OwnerID != owner.ProjectID || !owner.OwnsRetainedVolume(volume.ID, volume.Key) {
		return zero, invalidManagedPostgresAdoptionSource()
	}
	applied, workload, err := backingpostgresruntime.Select(record)
	if err != nil {
		return zero, err
	}
	_, _, _, generation := directPostgresAppliedIdentity(record)
	if generation != projection.RenderGeneration || workload.GetServiceId() != owner.ServiceID ||
		applied.GetAuthorizedVolumeDir() != owner.Environment.VolumeDir {
		return zero, invalidManagedPostgresAdoptionSource()
	}
	if len(projection.Volumes) > 1 || len(service.Desired.Mounts) != 1 || len(applied.GetVolumes()) != 1 {
		if err := environmentprojection.ValidatePriorDirectPostgresVolumeProjection(projection, applied, volume.ID, volume.Key); err != nil {
			return zero, err
		}
		if _, err := executionplan.ManagedPostgresAdoptionAdditionalVolumes(applied, volume.ID); err != nil {
			return zero, errs.New(
				errs.KindStateConflict,
				"Managed adoption requires read-only additional PostgreSQL Volume mounts",
			)
		}
	}
	prior, err := captureDirectPostgresPredecessor(ctx, InstanceRestoreRuntimeRequest{Owner: owner, ReviewID: reviewID},
		serving.Revision, record, applied, workload, volume, volumeRoot, observe)
	if err != nil {
		return zero, err
	}
	defer func() {
		clear(prior.AbsenceBytes)
		if resultErr != nil {
			clear(prior.RuntimeBytes)
		}
	}()
	if prior.Absence != nil || prior.Runtime == nil || len(prior.Conditions) == 0 {
		return zero, invalidManagedPostgresAdoptionSource()
	}
	guards, err := changeledger.JoinPostgresCredentialReadConditions(
		owner.Conditions,
		consumers.Conditions,
		prior.Conditions,
		[]keyvalue.Condition{
			{Key: blueprints.EnvironmentBlueprintHeadKey(owner.EnvironmentID), ModRevision: desired.Revision},
			{Key: backingpostgresruntime.Key(owner.EnvironmentID, owner.ServiceID), ModRevision: serving.Revision},
			{Key: backingrecords.ManagedPostgresInstallationKey(owner.ProjectID)},
		},
	)
	if err != nil {
		return zero, err
	}
	slices.SortFunc(guards, func(left, right keyvalue.Condition) int {
		return cmp.Compare(left.Key, right.Key)
	})
	at, err := ids.Timestamp(ids.KindPlan, reviewID)
	if err != nil {
		return zero, err
	}
	consumerReference, err := changeledger.InstanceConsumerReference(
		ids.DeriveAt(ids.KindPlan, at, reviewID, "managed-postgres-adoption-consumers"), consumers.Consumers)
	if err != nil {
		return zero, err
	}
	alias := backingendpoint.New(owner.ServiceID)
	raw, err := json.Marshal(struct {
		Prior, Consumers       workexecution.Input
		ConsumerNetwork, Alias string
		Conditions             []keyvalue.Condition
	}{*prior.Runtime, consumerReference, owner.BackingNetworkID, alias, guards})
	if err != nil {
		return zero, errs.Wrap(errs.KindInternal, err)
	}
	digest := sha256.Sum256(append([]byte("groundplane/managed-postgres-adoption-source/v1\x00"), raw...))
	return ManagedPostgresAdoptionSource{
		Owner:             owner,
		Reference:         workexecution.Input{ID: reviewID, SHA256: hex.EncodeToString(digest[:])},
		PriorRuntime:      *prior.Runtime,
		PriorRuntimeBytes: prior.RuntimeBytes,
		Applied:           applied,
		Service:           service.Desired,
		ConsumerZone:      zone.Desired,
		StableAlias:       alias,
		Volume:            volume,
		Consumers:         consumers.Consumers,
		ConsumerReference: consumerReference,
		Conditions:        guards,
	}, nil
}

func managedAdoptionVolumeOwnershipMatches(projection environmentprojection.EnvironmentComposeProjection,
	owned environmentprojection.EnvironmentOwnedIdentities,
) bool {
	if len(projection.Volumes) != len(owned.Volumes) {
		return false
	}
	for _, volume := range projection.Volumes {
		if _, found := exactOwnedPostgresVolumeKey(projection.Volumes, owned.Volumes, volume.ID); !found {
			return false
		}
	}
	return true
}

func invalidManagedPostgresAdoptionSource() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed switchover adoption requires an acknowledged Direct PostgreSQL 16 primary and current consumer bindings",
	)
}
