package controllerbackup

import (
	"net/netip"

	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	"github.com/AlanD20/groundplane/internal/controller/agentchannel"
	"github.com/AlanD20/groundplane/internal/controller/backingservices"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/imagedelivery"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/internal/infra/registryimages"
)

func newPostgresRuntimeChange(
	store keyvalue.Store,
	volumeRoot string,
	environmentPool netip.Prefix,
	records *etcd.BackupRuntimeRepository,
	registry *agentchannel.Registry,
	accepted *acceptedaction.Submitter,
	replay requestidempotency.EvidenceRepository,
	intents *requestidempotency.Coordinator,
	owners *backingrecords.Repository,
	placement *hostplacement.Resolver,
	configurations *runtimeconfiguration.Repository,
	releases *releasequeries.Reader,
) (*backingservices.PostgresRuntimeChangeService, error) {
	planner := records.Planner
	primaries, err := backingservices.NewPostgresRuntimeChangePrimaryReader(
		store,
		releases,
		owners,
		placement,
		registry,
	)
	if err != nil {
		return nil, err
	}
	images := imagedelivery.SelectionResolver{Images: registry, Store: store}
	candidates, err := backingservices.NewPostgresRuntimeChangeCandidateCompiler(
		store,
		configurations,
		(registryimages.Local{}).ResolvePublicImage,
		images,
	)
	if err != nil {
		return nil, err
	}
	direct, err := backingservices.NewDirectPostgresReplicationEndpointReviewer(
		owners,
		planner,
		placement,
		registry,
		volumeRoot,
	)
	if err != nil {
		return nil, err
	}
	reviews, err := backingservices.NewPostgresRuntimeChangeReviewService(
		candidates,
		primaries,
		owners,
		planner,
		environmentPool,
		direct,
	)
	if err != nil {
		return nil, err
	}
	writer, err := etcd.NewIdempotencyRepository(store)
	if err != nil {
		return nil, err
	}
	return backingservices.NewPostgresRuntimeChangeService(reviews, writer, records, accepted, replay, intents)
}
