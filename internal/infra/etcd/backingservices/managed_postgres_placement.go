package backingservices

import (
	"context"
	"net/netip"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/zones"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/distribution/reference"
)

// ManagedPostgresPlacementImages uses the authorized Agent image resolver
// and the compiled Envoy platform selection. Resolution and fetching occur
// before this placement read under the caller's imagefence scope.
type ManagedPostgresPlacementImages struct {
	Host              hostbindings.Binding
	PostgresReference string
	PostgresManifest  imagefetch.Plan
	Postgres          release.WorkloadSeal
	EnvoyPlatform     release.ProxyImage
	Envoy             release.WorkloadSeal
}

type ManagedPostgresPlacementInput struct {
	Root        netip.Prefix
	Environment hierarchy.EnvironmentRecord
	Consumer    zones.Record
	UpstreamID  string
	Images      ManagedPostgresPlacementImages
}

type ManagedPostgresPlacement struct {
	Placement    workexecution.Placement
	Environment  hierarchy.EnvironmentRecord
	Networks     networkreservations.ManagedPostgresNetworks
	Images       ManagedPostgresPlacementImages
	ReadRevision int64
	Change       workqueue.Change
}

func (repository *Repository) ReadLocalManagedPostgresHost(ctx context.Context) (hostbindings.Binding, error) {
	host, err := hostbindings.ReadLocal(ctx, repository.store, 0)
	return host.Binding, err
}

// PrepareManagedPostgresPlacement captures the exact enrolled host, two
// installed images and fresh network reservation. The returned comparisons
// and mutations must replace the ordinary initial pool/index/host preparation
// inside native creation admission. Nothing is written here.
func (repository *Repository) PrepareManagedPostgresPlacement(
	ctx context.Context,
	input ManagedPostgresPlacementInput,
) (
	ManagedPostgresPlacement, error,
) {
	var zero ManagedPostgresPlacement
	if repository == nil || keyvalue.ValidateContext(ctx) != nil || input.Images.validate() != nil ||
		hierarchy.ValidateEnvironment(input.Environment) != nil ||
		input.Environment.ProvisioningState != hierarchy.EnvironmentProvisioningProvisioning {
		return zero, invalidManagedPostgresPlacement()
	}
	imageRevision, captured := imagefence.Revision(ctx)
	if !captured {
		return zero, errs.New(
			errs.KindStateConflict,
			"Managed PostgreSQL requires exact host images selected under the native image fence",
		)
	}
	host, err := hostbindings.ReadLocal(ctx, repository.store, 0)
	if err != nil {
		return zero, err
	}
	if host.Binding != input.Images.Host {
		return zero, errs.New(
			errs.KindStateConflict,
			"Managed PostgreSQL selected images belong to a different host binding",
		)
	}
	projectKey := hierarchy.ProjectKey(input.Environment.ProjectID)
	environmentKey := hierarchy.EnvironmentKey(input.Environment.ID)
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{
		Revision: host.ReadRevision, Keys: []string{imagefence.Key, projectKey, environmentKey},
	})
	if err != nil {
		return zero, err
	}
	if read == nil || read.ReadRevision != host.ReadRevision || len(read.Values) != 3 {
		return zero, invalidManagedPostgresPlacement()
	}
	defer keyvalue.ClearValues(read.Values)
	if read.Values[1] != nil || read.Values[2] != nil {
		return zero, errs.New(
			errs.KindStateConflict,
			"Managed PostgreSQL installation requires a fresh Backing Project and Environment",
		)
	}
	selected := read.Values[0]
	if keyvalue.RevisionOf(selected) != imageRevision || selected != nil &&
		(selected.Key != imagefence.Key || selected.ModRevision <= 0 || selected.ModRevision > host.ReadRevision) {
		return zero, errs.New(errs.KindResourceInUse, "host images changed during Managed PostgreSQL placement")
	}
	prepared, err := networkreservations.NewPlanner(repository.store).PrepareManagedPostgresNetworks(ctx, input.Root,
		input.Environment, input.Consumer, input.UpstreamID, host.ReadRevision)
	if err != nil {
		return zero, err
	}
	change := prepared.Change
	change.Conditions = append(change.Conditions, host.Conditions...)
	change.Conditions = append(
		change.Conditions,
		keyvalue.Condition{Key: projectKey},
		keyvalue.Condition{Key: environmentKey},
	)
	change.Conditions = keyvalue.ImageSelectionConditions(ctx, change.Conditions)
	return ManagedPostgresPlacement{
		Placement:   workexecution.Placement{Executor: workexecution.Agent, HostID: host.Binding.HostID},
		Environment: input.Environment, Networks: prepared.Networks, Images: input.Images,
		ReadRevision: host.ReadRevision, Change: change,
	}, nil
}

// VerifyProvision binds a compiled native input to this reservation and image
// selection before publication acquires the Work claims.
func (placement ManagedPostgresPlacement) VerifyProvision(input backingprovision.ManagedPostgresProvision) error {
	networks, environment := placement.Networks, placement.Environment
	path, err := environmentpath.Derive(
		input.VolumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: environment.ProjectID, EnvironmentID: environment.ID},
	)
	if err != nil || path != environment.VolumeDir ||
		placement.ReadRevision <= 0 || input.TaskID != environment.CreateTaskID || input.ProjectID != environment.ProjectID ||
		input.EnvironmentID != environment.ID || input.Placement != placement.Placement ||
		input.PrimaryImageID != placement.Images.Postgres.LocalImageID || input.ProxyImageID != placement.Images.Envoy.LocalImageID ||
		input.ConsumerID != networks.Consumer.Desired.ID || input.ConsumerSubnet.String() != networks.Consumer.Desired.Subnet ||
		input.ConsumerInternal != networks.Consumer.Desired.Internal || input.UpstreamID != networks.Upstream.Desired.ID ||
		input.UpstreamSubnet.String() != networks.Upstream.Desired.Subnet || input.Route.Upstream != networks.PrimaryIP ||
		input.ProxyIP != networks.ProxyIP || input.SpareIP != networks.SpareIP {
		return invalidManagedPostgresPlacement()
	}
	return nil
}

func (input ManagedPostgresPlacementImages) validate() error {
	selected, err := reference.ParseNormalizedNamed(input.PostgresReference)
	exact, pinned := selected.(reference.Canonical)
	if err != nil || !pinned || input.Host.Validate() != nil ||
		!backingcatalog.ValidImage(
			"postgres",
			"16",
			input.PostgresReference,
		) || input.PostgresManifest.Validate() != nil ||
		reference.TrimNamed(exact).String() != input.PostgresManifest.Repository ||
		exact.Digest().String() != input.PostgresManifest.ManifestDigest ||
		release.ValidateWorkloadSeal(input.Postgres) != nil || input.Postgres.ReplicaCount != 1 ||
		input.Postgres.RequestedReference != input.PostgresManifest.Reference() ||
		input.Postgres.LocalImageID != input.PostgresManifest.ConfigDigest &&
			input.Postgres.LocalImageID != input.PostgresManifest.ManifestDigest ||
		input.EnvoyPlatform.Validate() != nil || release.ValidateWorkloadSeal(input.Envoy) != nil || input.Envoy.ReplicaCount != 1 ||
		input.EnvoyPlatform.Platform.Architecture != input.PostgresManifest.Architecture ||
		input.Envoy.RequestedReference != input.EnvoyPlatform.Reference() || !input.EnvoyPlatform.MatchesLocalImageID(input.Envoy.LocalImageID) ||
		input.Envoy.LocalImageID == input.Postgres.LocalImageID {
		return invalidManagedPostgresPlacement()
	}
	return nil
}

func invalidManagedPostgresPlacement() error {
	return errs.New(
		errs.KindValidationFailed,
		"Managed PostgreSQL requires exact native host placement, reserved networks and selected platform images",
	)
}
