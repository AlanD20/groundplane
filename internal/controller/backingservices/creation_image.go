package backingservices

import (
	"context"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/internal/controller/workloadseal"
	releasedomain "github.com/AlanD20/groundplane/internal/core/release"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/pkg/errs"
	dockerreference "github.com/distribution/reference"
)

type creationImageRegistry interface {
	Resolve(context.Context, string) (imagefetch.Plan, error)
}

type creationImage struct {
	reference    string
	localID      string
	architecture string
	variant      string
}

// sealCreationImage captures exact host bytes before publishing native runtime.
// Desired state keeps the authored family tag; execution never resolves it again.
func (service *CreationService) sealCreationImage(ctx context.Context, reference string) (creationImage, error) {
	if service.agents == nil || service.images == nil || service.imageRegistry == nil {
		return creationImage{}, errs.New(errs.KindInternal, "Backing creation image authority is unavailable")
	}
	agent, err := service.agents.GetSingleton(ctx)
	if err != nil {
		return creationImage{}, err
	}
	selected, pinned, err := resolveCreationManifest(ctx, service.imageRegistry, reference)
	if err != nil {
		return creationImage{}, err
	}
	seals, err := workloadseal.Resolve(ctx, service.images, agent.Record.ID,
		[]workloadseal.Selection{{Requested: &workloadseal.Requested{Reference: selected.Reference(), Replicas: 1}}})
	if err != nil {
		return creationImage{}, err
	}
	return creationImage{
		reference:    pinned,
		localID:      seals[0].LocalImageID,
		architecture: selected.Architecture,
		variant:      selected.Variant,
	}, nil
}

func resolveCreationManifest(
	ctx context.Context,
	registry creationImageRegistry,
	reference string,
) (imagefetch.Plan, string, error) {
	// The managed catalog's tag constrains its server line; the digest alone
	// selects delivery bytes. Do not pass both selectors to the image resolver.
	authored := reference
	if backingcatalog.ValidPinnedImage(reference) {
		named, err := dockerreference.ParseNormalizedNamed(reference)
		if err != nil {
			return imagefetch.Plan{}, "", errs.Wrap(errs.KindValidationFailed, err)
		}
		pinned, ok := named.(dockerreference.Canonical)
		if !ok {
			return imagefetch.Plan{}, "", errs.New(errs.KindValidationFailed, "managed Backing image requires a digest")
		}
		reference = dockerreference.TrimNamed(named).String() + "@" + pinned.Digest().String()
	}
	selected, err := registry.Resolve(ctx, reference)
	if err != nil {
		return imagefetch.Plan{}, "", err
	}
	if selected.Requested != reference || selected.Validate() != nil {
		return imagefetch.Plan{}, "", errs.New(errs.KindStateConflict, "Backing creation image selection changed")
	}
	return selected, strings.SplitN(authored, "@", 2)[0] + "@" + selected.ManifestDigest, nil
}

// selectManagedPostgresCreationImages checks both pinned images in one
// authenticated local Agent lookup. Placement consumes the same image fence
// revision captured by the selection resolver in the caller's context.
func (service *CreationService) selectManagedPostgresCreationImages(
	ctx context.Context,
	reference string,
	host hostbindings.Binding,
	selectProxy func(serviceproxy.Implementation, string, string, string) (releasedomain.ProxyImage, error),
) (backingrecords.ManagedPostgresPlacementImages, error) {
	var zero backingrecords.ManagedPostgresPlacementImages
	if service == nil || ctx == nil || service.agents == nil || service.images == nil || service.imageRegistry == nil ||
		selectProxy == nil {
		return zero, errs.New(errs.KindInternal, "Managed PostgreSQL creation image authority is unavailable")
	}
	if host.Validate() != nil || !backingcatalog.ValidImage("postgres", "16", reference) {
		return zero, errs.New(
			errs.KindValidationFailed,
			"Managed PostgreSQL requires its registered Host and a supported PostgreSQL 16 image",
		)
	}
	agent, err := service.agents.GetSingleton(ctx)
	if err != nil {
		return zero, err
	}
	defer clear(agent.Record.EncryptedToken)
	if agent.Record.ID != host.AgentID {
		return zero, errs.New(
			errs.KindStateConflict,
			"Managed PostgreSQL selected Host is not bound to the local Agent",
		)
	}
	postgres, pinned, err := resolveCreationManifest(ctx, service.imageRegistry, reference)
	if err != nil {
		return zero, err
	}
	envoy, err := selectProxy(serviceproxy.Envoy, "linux", postgres.Architecture, postgres.Variant)
	if err != nil {
		return zero, err
	}
	if envoy.Validate() != nil || envoy.Platform.Architecture != postgres.Architecture ||
		envoy.Platform.Variant != postgres.Variant &&
			!(postgres.Architecture == "arm64" && (envoy.Platform.Variant == "" || postgres.Variant == "")) ||
		postgres.Reference() == envoy.Reference() {
		return zero, errs.New(
			errs.KindStateConflict,
			"compiled Envoy image differs from the selected PostgreSQL platform",
		)
	}
	seals, err := workloadseal.Resolve(ctx, service.images, host.AgentID, []workloadseal.Selection{
		{Requested: &workloadseal.Requested{Reference: postgres.Reference(), Replicas: 1}},
		{Requested: &workloadseal.Requested{Reference: envoy.Reference(), Replicas: 1}},
	})
	if err != nil {
		return zero, err
	}
	if _, captured := imagefence.Revision(ctx); !captured {
		return zero, errs.New(
			errs.KindStateConflict,
			"Managed PostgreSQL images require the native image selection fence",
		)
	}
	if seals[0].LocalImageID != postgres.ConfigDigest && seals[0].LocalImageID != postgres.ManifestDigest ||
		!envoy.MatchesLocalImageID(seals[1].LocalImageID) || seals[0].LocalImageID == seals[1].LocalImageID {
		return zero, errs.New(
			errs.KindStateConflict,
			"Managed PostgreSQL images do not match the captured PostgreSQL and Envoy manifests",
		)
	}
	return backingrecords.ManagedPostgresPlacementImages{
		Host:              host,
		PostgresReference: pinned,
		PostgresManifest:  postgres,
		Postgres:          seals[0],
		EnvoyPlatform:     envoy,
		Envoy:             seals[1],
	}, nil
}
