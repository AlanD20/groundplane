package backingservices

import (
	"bytes"
	"context"
	"encoding/json"
	"net/netip"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresRuntimeChangeReviewRequest struct {
	ProjectID   string
	ReviewID    string
	Maintenance bool
	Settings    PostgresRuntimeChangeSettings
}

type PostgresRuntimeChangeReviewService struct {
	compiler   *PostgresRuntimeChangeCandidateCompiler
	primaries  *PostgresRuntimeChangePrimaryReader
	owners     postgresReplacementCatalogOwner
	consumers  *backupplanning.Planner
	networks   *networkreservations.Planner
	bridgePool netip.Prefix
	direct     *DirectPostgresReplicationEndpointReviewer
}

func NewPostgresRuntimeChangeReviewService(
	compiler *PostgresRuntimeChangeCandidateCompiler,
	primaries *PostgresRuntimeChangePrimaryReader,
	owners postgresReplacementCatalogOwner,
	consumers *backupplanning.Planner,
	bridgePool netip.Prefix,
	direct *DirectPostgresReplicationEndpointReviewer,
) (*PostgresRuntimeChangeReviewService, error) {
	if compiler == nil || primaries == nil || owners == nil || consumers == nil || direct == nil ||
		!bridgePool.IsValid() || bridgePool != bridgePool.Masked() || !bridgePool.Addr().Is4() || bridgePool.Bits() > 29 {
		return nil, errs.New(
			errs.KindInternal,
			"PostgreSQL runtime change requires review readers and the Environment allocation root",
		)
	}
	return &PostgresRuntimeChangeReviewService{
		compiler:   compiler,
		primaries:  primaries,
		owners:     owners,
		consumers:  consumers,
		networks:   networkreservations.NewPlanner(compiler.store),
		bridgePool: bridgePool,
		direct:     direct,
	}, nil
}

func (service *PostgresRuntimeChangeReviewService) Review(
	ctx context.Context,
	request PostgresRuntimeChangeReviewRequest,
) (PreparedPostgresRuntimeChangeReview, error) {
	var zero PreparedPostgresRuntimeChangeReview
	if ctx == nil || service == nil || ids.Validate(ids.KindProject, request.ProjectID) != nil {
		return zero, invalidPostgresRuntimeChangeReview()
	}
	request.Settings = clonePostgresRuntimeChangeSettings(request.Settings)
	if err := validatePostgresRuntimeChangeInput(request.Settings); err != nil {
		return zero, err
	}
	reviewID := request.ReviewID
	if reviewID == "" {
		reviewID = ids.New(ids.KindPlan)
	}
	at, err := ids.Timestamp(ids.KindPlan, reviewID)
	if err != nil {
		return zero, err
	}
	owner, err := service.owners.ReadBackupOwner(ctx, request.ProjectID, 0)
	if err != nil {
		return zero, err
	}
	if owner.ProjectID != request.ProjectID || owner.Adapter != "postgres" || owner.AdapterVersion != "16" {
		return zero, invalidPostgresRuntimeChangeReview()
	}
	saved, settingsGuard, err := backingpostgresruntime.ReadSettings(
		ctx,
		service.compiler.store,
		owner.EnvironmentID,
		owner.ServiceID,
		owner.ReadRevision,
	)
	if err != nil {
		return zero, err
	}
	if saved.Changes != nil {
		expected, e1 := json.Marshal(saved.Changes)
		requested, e2 := json.Marshal(request.Settings)
		if e1 != nil || e2 != nil || !bytes.Equal(expected, requested) {
			return zero, errs.New(
				errs.KindStateConflict,
				"Review the saved PostgreSQL settings or discard them before applying different changes",
			)
		}
	}
	primary, err := service.primaries.Read(ctx, owner)
	if err != nil {
		return zero, err
	}
	defer clear(primary.Applied.GetCanonicalYaml())
	prior, err := primary.Source.Reference(ids.DeriveAt(ids.KindPlan, at, reviewID, "postgres-runtime-change-prior"))
	if err != nil {
		return zero, err
	}
	consumers, err := service.consumers.PrepareInstanceRestoreConsumers(ctx, owner.ProjectID, owner.ReadRevision)
	if err != nil {
		return zero, err
	}
	consumerRef, err := native.InstanceConsumerReference(
		ids.DeriveAt(ids.KindPlan, at, reviewID, "postgres-runtime-change-consumers"),
		consumers.Consumers,
	)
	if err != nil {
		return zero, err
	}
	draft := change.Plan{
		ID:              reviewID,
		BackingProject:  owner.ProjectID,
		Environment:     owner.EnvironmentID,
		Service:         owner.ServiceID,
		Operation:       change.ChangeRuntime,
		Mode:            change.Direct,
		Maintenance:     request.Maintenance,
		PriorRuntime:    &prior.Runtime,
		PriorVolume:     prior.VolumeID,
		Consumers:       consumerRef,
		CandidateVolume: ids.DeriveAt(ids.KindVolume, at, reviewID, "postgres-runtime-change-volume"),
	}
	if primary.Managed != nil {
		draft.Mode, draft.EndpointEpoch = change.Managed, primary.Managed.Installation.Topology.Route.Generation
	} else if !request.Maintenance {
		return zero, errs.New(errs.KindValidationFailed, "Direct PostgreSQL runtime changes require an approved maintenance window")
	}
	bridge, err := service.networks.ReviewPostgresReplicationBridge(ctx, service.bridgePool,
		ids.DeriveAt(ids.KindNetwork, at, reviewID, "postgres-runtime-change-private-bridge"), owner.ReadRevision)
	if err != nil {
		return zero, err
	}
	slots, policyGuards, err := ReadPostgresRuntimeChangeSlotPolicy(ctx, service.compiler.store, draft, primary)
	if err != nil {
		return zero, err
	}
	candidate, err := service.compiler.Compile(ctx, owner, draft, primary, request.Settings)
	if err != nil {
		return zero, err
	}
	defer clear(candidate.Runtime)
	guards, err := native.JoinPostgresCredentialReadConditions(
		bridge.Conditions,
		candidate.Conditions,
		policyGuards,
		[]keyvalue.Condition{settingsGuard},
	)
	if err != nil {
		return zero, err
	}
	work := etcd.PostgresRuntimeChangeWorkInput{HostID: primary.Placement.Identity.HostID, Plan: candidate.Plan,
		Runtime: candidate.Runtime, Managed: candidate.Endpoint, ManagedEndpointApproval: candidate.EndpointApproval,
		ReadRevision: owner.ReadRevision, ReviewGuards: guards, Slot: slots, Bridge: bridge.Topology, BridgePool: service.bridgePool,
		ProtectedSetup: native.PostgresReplicationProtectedSetupReview{
			CandidateImage: candidate.ImageReference, SourceConfigSHA256: primary.Source.ConfigHash,
		},
	}
	if draft.Mode == change.Direct {
		work.DirectEndpoint = service.direct.Prepare
	}
	review, err := PreparePostgresRuntimeChangeReview(
		PostgresRuntimeChangeReviewInput{Work: work, Primary: primary, Consumers: consumers},
	)
	if err != nil {
		return zero, err
	}
	if err := keyvalue.CheckExactConditions(ctx, service.compiler.store, review.work.ReviewGuards, 0); err != nil {
		review.ClearRuntimeInputs()
		return zero, err
	}
	return review, nil
}
