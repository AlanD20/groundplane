package controllerbackup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/netip"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	"github.com/AlanD20/groundplane/internal/controller/agentchannel"
	"github.com/AlanD20/groundplane/internal/controller/backingservices"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/internal/controller/imagedelivery"
	"github.com/AlanD20/groundplane/internal/controller/workloadseal"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/registryimages"
	"github.com/AlanD20/groundplane/pkg/errs"
	dockerreference "github.com/distribution/reference"
)

type ManagedPostgresAdoptionProxyImage func(serviceproxy.Implementation, string, string, string) (release.ProxyImage, error)

func newManagedPostgresAdoption(
	store keyvalue.Store,
	volumeRoot string,
	records *etcd.BackupRuntimeRepository,
	registry *agentchannel.Registry,
	accepted *acceptedaction.Submitter,
	owners *backingrecords.Repository,
	placement *hostplacement.Resolver,
	releases *releasequeries.Reader,
	observe backingservices.DirectBackingRestoreObserver,
	proxyImage ManagedPostgresAdoptionProxyImage,
) (*backingservices.ManagedPostgresAdoptionService, error) {
	if proxyImage == nil {
		return nil, errs.New(errs.KindInternal, "Managed PostgreSQL adoption requires the compiled Envoy image catalog")
	}
	preflight, err := backingservices.NewManagedPostgresAdoptionObserver(
		placement,
		registry,
		records.Planner,
		volumeRoot,
	)
	if err != nil {
		return nil, err
	}
	reviews, err := backingservices.NewManagedPostgresAdoptionReviewer(
		store,
		owners,
		releases,
		records.Planner,
		volumeRoot,
		observe,
		preflight,
	)
	if err != nil {
		return nil, err
	}
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		return nil, err
	}
	images := imagedelivery.SelectionResolver{Images: registry, Store: store}
	selectPlacement := newManagedPostgresAdoptionPlacement(owners, placement, images, proxyImage)
	return backingservices.NewManagedPostgresAdoptionService(
		reviews,
		selectPlacement,
		records,
		owners,
		queue,
		accepted,
		volumeRoot,
	)
}

func newManagedPostgresAdoptionPlacement(owners *backingrecords.Repository, placement *hostplacement.Resolver,
	images workloadseal.Resolver, proxyImage ManagedPostgresAdoptionProxyImage,
) backingservices.ManagedPostgresAdoptionPlacementResolver {
	return func(ctx context.Context, source backingservices.ManagedPostgresAdoptionSource) (backingservices.ManagedPostgresAdoptionPlacement, error) {
		var zero backingservices.ManagedPostgresAdoptionPlacement
		revision, actor := source.Owner.ReadRevision, source.Preflight.Actor
		selected, err := placement.Resolve(ctx, actor.HostID, revision, workexecution.BackingChange)
		if err != nil {
			return zero, err
		}
		if selected.Identity != actor || !selected.ManagedPostgresAdoption || selected.Platform.OS != "linux" ||
			len(source.Applied.GetServices()) != 1 {
			return zero, unavailableManagedPostgresAdoptionPlacement()
		}
		postgres, err := managedAdoptionPostgresManifest(ctx, source, selected)
		if err != nil {
			return zero, err
		}
		upstreamID := ids.New(ids.KindNetwork)
		upstream, err := owners.ReadManagedPostgresAdoptionUpstream(ctx, source.Owner, upstreamID)
		if err != nil {
			return zero, err
		}
		network := upstream.Networks
		subnet, err := netip.ParsePrefix(network.Upstream.Desired.Subnet)
		if err != nil {
			return zero, unavailableManagedPostgresAdoptionPlacement()
		}
		if postgres.Validate() != nil || postgres.Variant != selected.Platform.Variant &&
			!(postgres.Architecture == "arm64" && (postgres.Variant == "" || selected.Platform.Variant == "")) {
			return zero, unavailableManagedPostgresAdoptionPlacement()
		}
		envoy, err := proxyImage(serviceproxy.Envoy, selected.Platform.OS, postgres.Architecture, postgres.Variant)
		if err != nil {
			return zero, err
		}
		ctx = imagefence.WithScope(ctx)
		seals, err := workloadseal.ResolveForProcess(
			ctx,
			images,
			actor.AgentID,
			selected.ProcessGeneration,
			[]workloadseal.Selection{
				{
					Historical: &release.WorkloadSeal{
						RequestedReference: postgres.Requested,
						LocalImageID:       source.Preflight.ImageID,
						ReplicaCount:       1,
					},
				},
				{Requested: &workloadseal.Requested{Reference: envoy.Reference(), Replicas: 1}},
			},
		)
		if err != nil {
			return zero, err
		}
		imageRevision, captured := imagefence.Revision(ctx)
		if !captured || imageRevision > revision || seals[0].LocalImageID != source.Preflight.ImageID ||
			seals[0].LocalImageID == seals[1].LocalImageID {
			return zero, unavailableManagedPostgresAdoptionPlacement()
		}
		guards, err := keyvalue.MergeExactGuards(upstream.Change.Conditions, selected.Conditions)
		if err != nil {
			return zero, err
		}
		guards, err = keyvalue.MergeExactGuards(
			guards,
			[]keyvalue.Condition{{Key: imagefence.Key, ModRevision: imageRevision}},
		)
		if err != nil {
			return zero, err
		}
		return backingservices.ManagedPostgresAdoptionPlacement{
			Actor:            actor,
			ReadRevision:     revision,
			UpstreamID:       upstreamID,
			UpstreamSubnet:   subnet,
			PrimaryIP:        network.PrimaryIP,
			ProxyIP:          network.ProxyIP,
			SpareIP:          network.SpareIP,
			PostgresManifest: postgres,
			EnvoyPlatform:    envoy,
			Envoy:            seals[1],
			Conditions:       guards,
		}, nil
	}
}

func managedAdoptionPostgresManifest(ctx context.Context, source backingservices.ManagedPostgresAdoptionSource,
	selected hostplacement.Snapshot,
) (imagefetch.Plan, error) {
	incumbent := source.Applied.GetServices()[0]
	child, config := incumbent.GetImageChildDigest(), incumbent.GetImageConfigDigest()
	if incumbent.GetImageRepository() != "" && len(child) == sha256.Size && len(config) == sha256.Size &&
		incumbent.GetImageOs() == selected.Platform.OS && incumbent.GetImageArchitecture() == selected.Platform.Architecture {
		manifest := imagefetch.Plan{
			Repository:     incumbent.GetImageRepository(),
			ManifestDigest: "sha256:" + hex.EncodeToString(child),
			ConfigDigest: "sha256:" + hex.EncodeToString(
				config,
			),
			Architecture: incumbent.GetImageArchitecture(),
			Variant:      incumbent.GetImageVariant(),
		}
		manifest.Requested = manifest.Reference()
		return manifest, nil
	}

	// Native Direct creation seals Compose to the local image ID and keeps the
	// exact registry manifest in the desired service image.
	ref := source.Service.Image
	if incumbent.GetImageRepository() != "" || len(child) != 0 || len(config) != 0 ||
		incumbent.GetImageReference() != source.Preflight.ImageID ||
		!backingcatalog.ValidPinnedImage(ref) || !backingcatalog.ValidImage("postgres", "16", ref) {
		return imagefetch.Plan{}, unavailableManagedPostgresAdoptionPlacement()
	}
	named, err := dockerreference.ParseNormalizedNamed(ref)
	if err != nil {
		return imagefetch.Plan{}, unavailableManagedPostgresAdoptionPlacement()
	}
	pinned, ok := named.(dockerreference.Canonical)
	if !ok {
		return imagefetch.Plan{}, unavailableManagedPostgresAdoptionPlacement()
	}
	digest := pinned.Digest().String()
	requested := dockerreference.TrimNamed(pinned).String() + "@" + digest
	manifest, err := (registryimages.Local{}).ResolvePublicImage(ctx, requested, selected.Platform.Architecture)
	if err != nil {
		return imagefetch.Plan{}, err
	}
	if manifest.Reference() != requested || manifest.Architecture != selected.Platform.Architecture ||
		(source.Preflight.ImageID != digest && source.Preflight.ImageID != manifest.ConfigDigest) {
		return imagefetch.Plan{}, unavailableManagedPostgresAdoptionPlacement()
	}
	return manifest, nil
}

func unavailableManagedPostgresAdoptionPlacement() error {
	return errs.New(
		errs.KindRequestUnavailable,
		"The selected Agent cannot verify the PostgreSQL and Envoy adoption placement",
	)
}
