package backingservices

import (
	"context"
	"encoding/hex"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// DirectBackingRestoreObservation is the exact current container generation.
// The provider must inspect on the authenticated assigned host, bound to the
// requested artifact and serving revision. Review never starts or stops it.
type DirectBackingRestoreObservation struct {
	HostID          string
	ArtifactID      string
	ServingRevision int64
	ContainerID     string
	LocalImageID    string
	StartedAt       time.Time
	RestartPolicy   backingchange.RestartPolicy
	Conditions      []keyvalue.Condition
	Absence         *DirectBackingRestoreAbsenceObservation
}

type DirectBackingRestoreAbsenceObservation struct {
	ConsumerNetworkID string
	ConsumerDockerID  string
	PriorContainerID  string
	RetainedVolume    backingchange.RetainedPredecessorVolume
}

type DirectBackingRestoreObserveRequest struct {
	HostID            string
	ServingRevision   int64
	ReadRevision      int64
	Applied           *agentpb.ComposeArtifact
	ContainerID       string
	LocalImageID      string
	ConsumerNetworkID string
	RetainedVolume    backingchange.RetainedPredecessorVolume
}

type DirectBackingRestoreObserver func(context.Context, DirectBackingRestoreObserveRequest) (DirectBackingRestoreObservation, error)

// DirectPostgresRestoreConfiguration contains only metadata. Capture must
// select the current protected configuration at Request.Owner.ReadRevision.
// Guards cover its source generations and the Direct endpoint mode authority.
type DirectPostgresRestoreConfiguration struct {
	ReadRevision            int64
	Mode                    backingchange.ConnectionMode
	Image                   composerender.BackingRuntimeImage
	Files                   []*agentpb.MaterializeFile
	Conditions              []keyvalue.Condition
	ReplacementImage        composerender.BackingRuntimeImage
	ReplacementLocalImageID string
}

type DirectPostgresRestoreConfigurationRequest struct {
	Request          InstanceRestoreRuntimeRequest
	Desired          environmentprojection.EnvironmentComposeProjection
	RenderGeneration uint64
	LocalImageID     string
	HostID           string
}

type DirectPostgresRestoreConfigurationCapture func(context.Context, DirectPostgresRestoreConfigurationRequest) (DirectPostgresRestoreConfiguration, error)

type directRestoreSnapshotReader interface {
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
}

// NewDirectPostgresRestoreRuntimeReviewer reads the effective Blueprint and
// last acknowledged PostgreSQL state at the owner revision. It seals either
// the exact live runtime generation or a positive missing-primary census.
func NewDirectPostgresRestoreRuntimeReviewer(
	store directRestoreSnapshotReader,
	releases *releasequeries.Reader,
	volumeRoot string,
	observe DirectBackingRestoreObserver,
	capture DirectPostgresRestoreConfigurationCapture,
) (InstanceRestoreRuntimeReviewer, error) {
	if store == nil || releases == nil || observe == nil || capture == nil {
		return nil, errs.New(errs.KindInternal, "Direct PostgreSQL restore reviewer dependencies are incomplete")
	}
	if err := environmentpath.ValidateRoot(volumeRoot); err != nil {
		return nil, err
	}
	return func(ctx context.Context, request InstanceRestoreRuntimeRequest) (InstanceRestoreRuntimeReview, error) {
		owner := request.Owner
		if ctx == nil || owner.ReadRevision <= 0 || owner.Adapter != "postgres" || owner.AdapterVersion != "16" {
			return InstanceRestoreRuntimeReview{}, invalidDirectPostgresRestore()
		}
		desired, found, err := blueprints.ReadCurrentProjection(ctx, store, owner.EnvironmentID, owner.ReadRevision)
		if err != nil {
			return InstanceRestoreRuntimeReview{}, err
		}
		if !found || desired.ReadRevision != owner.ReadRevision || desired.Revision <= 0 {
			return InstanceRestoreRuntimeReview{}, invalidDirectPostgresRestore()
		}
		owned, found, err := blueprints.ReadOwnedIdentitiesRevision(
			ctx, store, owner.EnvironmentID, desired.Record.RevisionID, owner.ReadRevision,
		)
		if err != nil {
			return InstanceRestoreRuntimeReview{}, err
		}
		if !found {
			return InstanceRestoreRuntimeReview{}, invalidDirectPostgresRestore()
		}
		serving, found, err := releases.GetPostgresRuntimeAt(
			ctx,
			owner.EnvironmentID,
			owner.ServiceID,
			owner.ReadRevision,
		)
		if err != nil {
			return InstanceRestoreRuntimeReview{}, err
		}
		if !found {
			return InstanceRestoreRuntimeReview{}, invalidDirectPostgresRestore()
		}
		return reviewAcknowledgedDirectPostgres(ctx, request, desired, owned, serving, volumeRoot, observe, capture)
	}, nil
}

func reviewAcknowledgedDirectPostgres(
	ctx context.Context,
	request InstanceRestoreRuntimeRequest,
	desired keyvalue.Versioned[environmentprojection.EnvironmentComposeProjection],
	owned keyvalue.Versioned[environmentprojection.EnvironmentOwnedIdentities],
	serving keyvalue.Versioned[backingpostgresruntime.Record],
	volumeRoot string,
	observe DirectBackingRestoreObserver,
	capture DirectPostgresRestoreConfigurationCapture,
) (InstanceRestoreRuntimeReview, error) {
	var zero InstanceRestoreRuntimeReview
	owner, projection, record := request.Owner, desired.Record, serving.Record
	if desired.ReadRevision != owner.ReadRevision || desired.Revision <= 0 ||
		serving.ReadRevision != owner.ReadRevision ||
		serving.Revision <= 0 ||
		serving.Revision > owner.ReadRevision ||
		desired.Revision > owner.ReadRevision ||
		projection.EnvironmentID != owner.EnvironmentID ||
		record.EnvironmentID != owner.EnvironmentID ||
		record.ServiceID != owner.ServiceID ||
		len(projection.DesiredServices) != 1 ||
		len(projection.DesiredZones) != 1 ||
		projection.RenderGeneration == 0 ||
		projection.RenderGeneration == math.MaxUint64 {
		return zero, invalidDirectPostgresRestore()
	}
	volume, err := bindDirectPostgresRestoreVolume(request, desired, owned)
	if err != nil {
		return zero, err
	}
	service, zone := projection.DesiredServices[0], projection.DesiredZones[0]
	if service.EnvironmentID != owner.EnvironmentID || service.Desired.ID != owner.ServiceID ||
		service.BackingNetworkID != owner.BackingNetworkID || zone.EnvironmentID != owner.EnvironmentID ||
		zone.Desired.ID != owner.BackingNetworkID {
		return zero, invalidDirectPostgresRestore()
	}
	applied, workload, err := backingpostgresruntime.Select(record)
	if err != nil {
		return zero, err
	}
	additionalVolumes, err := reviewPostgresAdditionalVolumes(
		request,
		projection,
		owned.Record,
		applied,
		workload,
		volume.ID,
	)
	if err != nil {
		return zero, err
	}
	prior, err := captureDirectPostgresPredecessor(ctx, request, serving.Revision, record,
		applied, workload, volume, volumeRoot, observe)
	if err != nil {
		return zero, err
	}
	generation := projection.RenderGeneration + 1
	configuration, err := capture(ctx, DirectPostgresRestoreConfigurationRequest{Request: request,
		Desired: environmentprojection.CloneEnvironmentComposeProjection(projection), RenderGeneration: generation,
		LocalImageID: record.LocalImageID, HostID: prior.HostID})
	if err != nil {
		return zero, err
	}
	if configuration.ReadRevision != owner.ReadRevision || configuration.Mode != backingchange.Direct ||
		len(
			configuration.Conditions,
		) == 0 || !matchesBackingRestoreImage(configuration.Image, workload, service.Desired) {
		return zero, invalidDirectPostgresRestore()
	}
	proposed, image, localID := service.Desired, configuration.Image, record.LocalImageID
	if request.Settings != nil {
		proposed, err = postgresRuntimeChangeProposedService(proposed, *request.Settings)
		if err != nil {
			return zero, err
		}
		if request.Settings.Image != nil {
			image, localID = configuration.ReplacementImage, configuration.ReplacementLocalImageID
			if !matchesPostgresRestoreReplacementImage(image, proposed.Image) {
				return zero, invalidDirectPostgresRestore()
			}
		}
	}
	runtime, err := RenderDirectInstanceRestoreCompose(request, InstanceRestoreDirectProfile{
		Service: proposed, Zone: zone.Desired, RenderGeneration: generation, Image: image,
		LocalImageID: localID, PostgresToolsImage: record.ToolsImage, Files: configuration.Files,
		additionalVolumes: additionalVolumes,
	})
	if err != nil {
		return zero, err
	}
	guards, err := keyvalue.MergeExactGuards([]keyvalue.Condition{
		{Key: blueprints.EnvironmentBlueprintHeadKey(owner.EnvironmentID), ModRevision: desired.Revision},
		{
			Key:         blueprints.EnvironmentBlueprintOwnedIdentitiesKey(owner.EnvironmentID, projection.RevisionID),
			ModRevision: owned.Revision,
		},
		{Key: backingpostgresruntime.Key(owner.EnvironmentID, owner.ServiceID), ModRevision: serving.Revision},
	}, slices.Concat(prior.Conditions, configuration.Conditions))
	if err != nil {
		return zero, err
	}
	config, err := postgresInstanceRestoreConfigDiff(applied, runtime, request.Settings != nil)
	if err != nil {
		return zero, err
	}
	return InstanceRestoreRuntimeReview{ProjectID: owner.ProjectID, ReadRevision: owner.ReadRevision,
		Mode: backingchange.Direct, Maintenance: true, Predecessor: prior, Compose: runtime, Conditions: guards, Config: config}, nil
}

// bindDirectPostgresRestoreVolume opens the reviewed storage against the exact
// Blueprint ownership revision before host inspection. The candidate must use
// independent storage that is absent from both authority views.
func bindDirectPostgresRestoreVolume(
	request InstanceRestoreRuntimeRequest,
	desired keyvalue.Versioned[environmentprojection.EnvironmentComposeProjection],
	owned keyvalue.Versioned[environmentprojection.EnvironmentOwnedIdentities],
) (environmentprojection.EnvironmentVolumeIdentity, error) {
	var zero environmentprojection.EnvironmentVolumeIdentity
	owner, projection, identities := request.Owner, desired.Record, owned.Record
	if owned.ReadRevision != owner.ReadRevision || owned.Revision <= 0 || owned.Revision > owner.ReadRevision ||
		identities.EnvironmentID != owner.EnvironmentID || identities.RevisionID != projection.RevisionID ||
		identities.RenderGeneration != projection.RenderGeneration ||
		ids.Validate(ids.KindVolume, request.CandidateVolumeID) != nil ||
		managedCandidateVolumeOccupied(owner, request.CandidateVolumeID) {
		return zero, invalidDirectPostgresRestore()
	}
	data, ok := selectInstanceRestoreDataMount(projection, owner.ServiceID, "")
	if !ok {
		return zero, invalidDirectPostgresRestore()
	}
	volume := projection.Volumes[data.volume]
	candidateKey := managedBackingVolumeKey(request.CandidateVolumeID)
	ownedKey, found := exactOwnedPostgresVolumeKey(projection.Volumes, identities.Volumes, volume.ID)
	if !found || ownedKey != volume.Key || !owner.OwnsRetainedVolume(volume.ID, volume.Key) ||
		slices.ContainsFunc(identities.Volumes, func(identity environmentprojection.OwnedIdentity) bool {
			return identity.ID == request.CandidateVolumeID || strings.EqualFold(identity.Name, candidateKey)
		}) {
		return zero, invalidDirectPostgresRestore()
	}
	return volume, nil
}

func matchesBackingRestoreImage(
	image composerender.BackingRuntimeImage,
	applied *agentpb.ComposeService,
	desired core.Service,
) bool {
	if image.SelectedReference() != desired.Image || image.Architecture != applied.GetImageArchitecture() ||
		image.Variant != applied.GetImageVariant() {
		return false
	}
	// Legacy native provisioning captured the local image and CPU platform.
	// Once a full registry selection exists, every part must also agree.
	if applied.GetImageRepository() == "" {
		return true
	}
	return image.Repository == applied.GetImageRepository() && image.SelectedTag == applied.GetImageSelectedTag() &&
		image.IndexDigest == hex.EncodeToString(applied.GetImageIndexDigest()) &&
		image.ChildDigest == hex.EncodeToString(applied.GetImageChildDigest()) &&
		image.ConfigDigest == hex.EncodeToString(applied.GetImageConfigDigest())
}

func invalidDirectPostgresRestore() error {
	return errs.New(
		errs.KindStateConflict,
		"Direct PostgreSQL restore requires the exact current serving runtime and configuration",
	)
}
