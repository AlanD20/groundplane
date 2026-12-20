package backingservices

import (
	"context"
	"math"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/internal/controller/workloadseal"
	"github.com/AlanD20/groundplane/internal/core"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	dockerreference "github.com/distribution/reference"
)

// PostgresRuntimeChangeSettings holds the proposed overrides. An omitted
// setting keeps the acknowledged desired value. The renderer owns the
// replacement data volume and its PGDATA mount.
type PostgresRuntimeChangeSettings = change.PostgresRuntimeChangeSettings

type PostgresRuntimeChangeCandidate struct {
	Plan             change.Plan
	Runtime          []byte
	Endpoint         *change.ManagedEndpointAuthority
	EndpointApproval workexecution.Input
	ImageReference   string
	Conditions       []keyvalue.Condition
}

type PostgresRuntimeChangeCandidateCompiler struct {
	store   directRestoreSnapshotReader
	sources *runtimeconfiguration.Repository
	resolve ResolveBackingRestoreImage
	images  workloadseal.Resolver
}

func NewPostgresRuntimeChangeCandidateCompiler(
	store directRestoreSnapshotReader,
	sources *runtimeconfiguration.Repository,
	resolve ResolveBackingRestoreImage,
	images workloadseal.Resolver,
) (*PostgresRuntimeChangeCandidateCompiler, error) {
	if store == nil || sources == nil || resolve == nil || images == nil {
		return nil, errs.New(errs.KindInternal, "PostgreSQL replacement configuration and image readers are required")
	}
	return &PostgresRuntimeChangeCandidateCompiler{
		store:   store,
		sources: sources,
		resolve: resolve,
		images:  images,
	}, nil
}

// Compile renders an inert serving candidate from the fixed Blueprint,
// acknowledged generated file and the exact image available on the target
// Agent process. The reviewed replication steps govern when it can run.
func (compiler *PostgresRuntimeChangeCandidateCompiler) Compile(
	ctx context.Context,
	owner backingrecords.BackupOwner,
	draft change.Plan,
	primary PostgresRuntimeChangePrimary,
	settings PostgresRuntimeChangeSettings,
) (PostgresRuntimeChangeCandidate, error) {
	var zero PostgresRuntimeChangeCandidate
	if compiler == nil || ctx == nil || owner.ReadRevision <= 0 ||
		primary.Placement.ReadRevision != owner.ReadRevision ||
		owner.Adapter != "postgres" ||
		owner.AdapterVersion != "16" ||
		draft.Operation != change.ChangeRuntime ||
		draft.BackingProject != owner.ProjectID ||
		draft.Environment != owner.EnvironmentID ||
		draft.Service != owner.ServiceID ||
		draft.PriorVolume != primary.Source.Target.DataVolumeID ||
		draft.PriorRuntime == nil ||
		draft.CandidateInput != (workexecution.Input{}) ||
		managedCandidateVolumeOccupied(owner, draft.CandidateVolume) ||
		(primary.Managed != nil) != (draft.Mode == change.Managed) {
		return zero, invalidPostgresRuntimeChangeReview()
	}
	at, err := ids.Timestamp(ids.KindPlan, draft.ID)
	if err != nil {
		return zero, err
	}
	desired, found, err := blueprints.ReadCurrentProjection(
		ctx,
		compiler.store,
		owner.EnvironmentID,
		owner.ReadRevision,
	)
	if err != nil {
		return zero, err
	}
	projection := desired.Record
	if !found || desired.ReadRevision != owner.ReadRevision || desired.Revision <= 0 ||
		projection.EnvironmentID != owner.EnvironmentID || projection.RenderGeneration != owner.RenderGeneration ||
		owner.RenderGeneration == math.MaxUint64 || len(projection.DesiredServices) != 1 || len(projection.DesiredZones) != 1 {
		return zero, invalidPostgresRuntimeChangeReview()
	}
	service, zone := projection.DesiredServices[0], projection.DesiredZones[0]
	if service.EnvironmentID != owner.EnvironmentID || service.Desired.ID != owner.ServiceID ||
		service.BackingNetworkID != owner.BackingNetworkID ||
		zone.EnvironmentID != owner.EnvironmentID ||
		zone.Desired.ID != owner.BackingNetworkID {
		return zero, invalidPostgresRuntimeChangeReview()
	}
	proposed, err := postgresRuntimeChangeProposedService(service.Desired, settings)
	if err != nil {
		return zero, err
	}
	snapshot, configRevision, err := compiler.sources.ReadAcknowledged(ctx, owner.EnvironmentID, owner.ReadRevision)
	if err != nil {
		return zero, err
	}
	if configRevision <= 0 || configRevision > owner.ReadRevision {
		return zero, invalidPostgresRuntimeChangeReview()
	}
	ctx = imagefence.WithScope(ctx)
	image, localID, err := captureFetchedPostgresImage(
		ctx,
		proposed.Image,
		owner.ServiceID,
		primary.Placement,
		compiler.resolve,
		compiler.images,
	)
	if err != nil {
		return zero, err
	}
	imageRevision, captured := imagefence.Revision(ctx)
	if !captured || imageRevision > owner.ReadRevision {
		return zero, invalidPostgresRuntimeChangeReview()
	}
	result := PostgresRuntimeChangeCandidate{
		Plan:           draft,
		ImageReference: image.SelectedReference(),
		Conditions: []keyvalue.Condition{
			{Key: blueprints.EnvironmentBlueprintHeadKey(owner.EnvironmentID), ModRevision: desired.Revision},
			{Key: runtimeconfiguration.HeadKey(owner.EnvironmentID), ModRevision: configRevision},
			{Key: imagefence.Key, ModRevision: imageRevision},
		},
	}
	inputID, err := postgresRuntimeChangeRuntimeInputID(at, draft.ID, settings)
	if err != nil {
		return zero, err
	}
	workload, valid := postgresRuntimeChangeWorkload(primary.Applied)
	if !valid {
		return zero, invalidPostgresRuntimeChangeReview()
	}
	if primary.Managed == nil {
		artifactID := ids.DeriveAt(ids.KindConfig, at, draft.ID, "postgres-runtime-change-compose")
		request := InstanceRestoreRuntimeRequest{
			Owner:               owner,
			ReviewID:            draft.ID,
			CandidateVolumeID:   draft.CandidateVolume,
			CandidateArtifactID: artifactID,
			Settings:            &settings,
		}
		owned, found, err := blueprints.ReadOwnedIdentitiesRevision(ctx, compiler.store, owner.EnvironmentID,
			projection.RevisionID, owner.ReadRevision)
		if err != nil {
			return zero, err
		}
		if !found {
			return zero, invalidPostgresRuntimeChangeReview()
		}
		data, err := bindDirectPostgresRestoreVolume(request, desired, owned)
		if err != nil {
			return zero, err
		}
		if data.ID != draft.PriorVolume || data.Key != primary.Source.Target.DataVolumeKey {
			return zero, invalidPostgresRuntimeChangeReview()
		}
		mounts, err := reviewPostgresAdditionalVolumes(
			request,
			projection,
			owned.Record,
			primary.Applied,
			workload,
			data.ID,
		)
		if err != nil {
			return zero, err
		}
		file, err := captureDirectRestoreFile(projection, snapshot, artifactID)
		if err != nil {
			return zero, err
		}
		raw, candidateRef, err := PrepareDirectPostgresRuntimeChange(
			inputID,
			draft,
			request,
			InstanceRestoreDirectProfile{
				Service:            proposed,
				Zone:               zone.Desired,
				RenderGeneration:   owner.RenderGeneration + 1,
				Image:              image,
				LocalImageID:       localID,
				PostgresToolsImage: workload.GetPostgresToolsImage(),
				Files:              []*agentpb.MaterializeFile{file},
				additionalVolumes:  mounts,
			},
			primary.Applied,
		)
		if err != nil {
			return zero, err
		}
		result.Runtime, result.Plan.CandidateInput = raw, candidateRef
		result.Conditions = append(result.Conditions, keyvalue.Condition{
			Key: blueprints.EnvironmentBlueprintOwnedIdentitiesKey(
				owner.EnvironmentID,
				projection.RevisionID,
			), ModRevision: owned.Revision,
		})
		return result, nil
	}
	spec, err := managedRestoreCreationSpec(proposed, draft.PriorVolume)
	if err != nil {
		return zero, err
	}
	spec.Command = slices.Clone(proposed.Command)
	mounts, mountGuards, err := reviewManagedPostgresAdditionalVolumes(
		ctx,
		compiler.store,
		owner,
		projection,
		primary.Applied,
		workload,
		draft.PriorVolume,
		draft.CandidateVolume,
		&settings,
	)
	if err != nil {
		return zero, err
	}
	result.Conditions = append(result.Conditions, mountGuards...)
	identity, err := ManagedPostgresCandidateIdentity(draft.ID)
	if err != nil {
		return zero, err
	}
	image.ServiceID = identity.ID
	file, err := captureManagedPostgresRestoreFile(projection, snapshot, draft.ID, identity.ID)
	if err != nil {
		return zero, err
	}
	profile, err := managedPostgresReplacementProfile(owner, draft, ManagedPostgresCandidateReview{
		ConsumerZone: zone.Desired, Spec: spec, Image: image, LocalImageID: localID,
		PostgresTools: workload.GetPostgresToolsImage(), GeneratedEnv: file, additionalVolumes: mounts,
	}, primary.Managed.Installation.Topology)
	if err != nil {
		return zero, err
	}
	prepared, err := PrepareManagedPostgresRuntimeChange(inputID, draft, profile)
	if err != nil {
		return zero, err
	}
	result.Plan, result.Runtime, result.Endpoint, result.EndpointApproval = prepared.Plan, prepared.RuntimeInput, &prepared.Authority, prepared.AuthorityInput
	return result, nil
}

func postgresRuntimeChangeProposedService(
	desired core.Service,
	settings PostgresRuntimeChangeSettings,
) (core.Service, error) {
	if settings.Image != nil {
		desired.Image = *settings.Image
	}
	if settings.CPUs != nil {
		desired.Resources.CPUs = *settings.CPUs
	}
	if settings.Memory != nil {
		desired.Resources.Mem = *settings.Memory
	}
	if err := applyPostgresTuning(&desired, settings); err != nil {
		return core.Service{}, err
	}
	if !backingcatalog.ValidImage("postgres", "16", desired.Image) || !backingcatalog.ValidPinnedImage(desired.Image) ||
		!(desired.Resources.CPUs >= 0 && desired.Resources.CPUs <= math.MaxFloat32) || len(desired.Command) > 128 {
		return core.Service{}, invalidPostgresRuntimeChangeReview()
	}
	length := 0
	for _, arg := range desired.Command {
		length += len(arg)
		if length > 16<<10 || strings.ContainsRune(arg, 0) {
			return core.Service{}, invalidPostgresRuntimeChangeReview()
		}
	}
	return desired, nil
}

func captureFetchedPostgresImage(ctx context.Context, reference, serviceID string, placement hostplacement.Snapshot,
	resolve ResolveBackingRestoreImage, images workloadseal.Resolver,
) (composerender.BackingRuntimeImage, string, error) {
	var zero composerender.BackingRuntimeImage
	named, err := dockerreference.ParseNormalizedNamed(reference)
	tag, tagged := named.(dockerreference.NamedTagged)
	pinned, digested := named.(dockerreference.Digested)
	if err != nil || !tagged || !digested || placement.Platform.OS != "linux" {
		return zero, "", invalidPostgresRuntimeChangeReview()
	}
	repository := dockerreference.TrimNamed(named).String()
	requested := repository + "@" + pinned.Digest().String()
	selection, err := resolve(ctx, requested, placement.Platform.Architecture)
	if err != nil {
		return zero, "", err
	}
	platform := placement.Platform
	if selection.Validate() != nil || selection.Requested != requested || selection.Repository != repository ||
		selection.Architecture != platform.Architecture || selection.ManifestDigest != pinned.Digest().String() ||
		selection.Variant != platform.Variant &&
			!(platform.Architecture == "arm64" && (selection.Variant == "" || platform.Variant == "")) {
		return zero, "", invalidPostgresRuntimeChangeReview()
	}
	seals, err := workloadseal.ResolveForProcess(ctx, images, placement.Identity.AgentID, placement.ProcessGeneration,
		[]workloadseal.Selection{{Requested: &workloadseal.Requested{Reference: selection.Reference(), Replicas: 1}}})
	if err != nil {
		return zero, "", err
	}
	local := seals[0].LocalImageID
	if local != selection.ConfigDigest && local != selection.ManifestDigest {
		return zero, "", invalidPostgresRuntimeChangeReview()
	}
	return composerender.BackingRuntimeImage{ServiceID: serviceID, Repository: repository, SelectedTag: tag.Tag(),
		IndexDigest: pinned.Digest().
			Encoded(),
		ChildDigest: pinned.Digest().Encoded(), ConfigDigest: strings.TrimPrefix(selection.ConfigDigest, "sha256:"),
		Architecture: selection.Architecture, Variant: selection.Variant}, local, nil
}
