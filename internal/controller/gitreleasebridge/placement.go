package gitreleasebridge

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentqueries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// Placement is the current Host selection for one Git deployment target. Its
// conditions must join the transaction that depends on it.
type Placement struct {
	HostID                   string
	ServingReleaseID         string
	Remote                   bool
	servingSingletonRecreate bool
	Desired                  core.Service
	ReadRevision             int64
	Conditions               []keyvalue.Condition
}

// CapturePlacement selects the acknowledged serving Host at one storage
// revision. A Service without a serving history or runtime selects the local
// Host. A durable Environment reservation makes either selection unavailable.
func (service *Service) CapturePlacement(ctx context.Context, target gitdelivery.Target) (Placement, error) {
	return service.capturePlacement(ctx, target, 0)
}

// CapturePlacementAt joins placement proof to another operation's fixed read.
func (service *Service) CapturePlacementAt(
	ctx context.Context,
	target gitdelivery.Target,
	revision int64,
) (Placement, error) {
	if revision <= 0 {
		return Placement{}, errs.New(errs.KindValidationFailed, "Git deployment placement revision is invalid")
	}
	return service.capturePlacement(ctx, target, revision)
}

func (service *Service) capturePlacement(
	ctx context.Context,
	target gitdelivery.Target,
	revision int64,
) (Placement, error) {
	if ids.Validate(ids.KindTenant, target.TenantID) != nil ||
		ids.Validate(ids.KindProject, target.ProjectID) != nil ||
		ids.Validate(ids.KindEnvironment, target.EnvironmentID) != nil ||
		ids.Validate(ids.KindService, target.ServiceID) != nil {
		return Placement{}, errs.New(errs.KindValidationFailed, "Git deployment target is invalid")
	}
	var scope releasequeries.ReleasePlanningScope
	var err error
	if revision == 0 {
		scope, err = service.ledger.LoadPlanningScope(ctx, target.EnvironmentID)
	} else {
		scope, err = service.ledger.LoadPlanningScopeAtRevision(ctx, target.EnvironmentID, revision)
	}
	if err != nil {
		return Placement{}, err
	}
	if scope.Tenant.Record.ID != target.TenantID || scope.Project.Record.ID != target.ProjectID ||
		scope.Environment.Record.ID != target.EnvironmentID {
		return Placement{}, errs.New(
			errs.KindStateConflict,
			"Git deployment target no longer has its captured ancestry",
		)
	}
	if environmentqueries.IsComponentService(scope.Compose.Record.Components, target.ServiceID) {
		return Placement{}, errs.New(errs.KindServiceNotFound, "Git deployment requires an ordinary Service")
	}
	sources, err := service.ledger.LoadPlanningServices(ctx, scope, []string{target.ServiceID})
	if err != nil {
		return Placement{}, err
	}
	source := sources[0]
	if source.ProjectionRevision < 0 || source.ProjectionRevision > scope.ReadRevision {
		return Placement{}, placementConflict()
	}
	if source.Projection.ActiveOperationID != "" {
		return Placement{}, errs.New(errs.KindResourceInUse, "Git deployment target already has an active Release")
	}
	local, err := hostbindings.ReadLocalIdentity(ctx, service.store, scope.ReadRevision)
	if err != nil {
		return Placement{}, err
	}
	if local.Revision <= 0 {
		return Placement{}, errs.New(
			errs.KindStateConflict,
			"Git deployment requires the installation's local Host identity",
		)
	}
	conditions, err := placementConditions(ctx, service.store, target, scope, source.ProjectionRevision, local.Revision)
	if err != nil {
		return Placement{}, err
	}
	placed := Placement{
		HostID:       local.Record,
		Desired:      source.Service.Record.Desired,
		ReadRevision: scope.ReadRevision,
		Conditions:   conditions,
	}
	if source.Projection.ServingReleaseID == "" {
		if source.Projection.CurrentSuccessfulReleaseID != "" || source.Projection.ServingSlot != "" {
			return Placement{}, placementConflict()
		}
		runtime, err := readUnplacedRuntime(ctx, service.store, target.ServiceID, scope.ReadRevision)
		if err != nil {
			return Placement{}, err
		}
		placed.Conditions = append(placed.Conditions, runtime)
		return placed, nil
	}
	return service.captureServingPlacement(ctx, target, source, placed)
}

func (service *Service) captureServingPlacement(ctx context.Context, target gitdelivery.Target,
	source releasequeries.ReleasePlanningService, placed Placement,
) (Placement, error) {
	revision := placed.ReadRevision
	serving, err := service.ledger.ResolveServing(ctx, target.EnvironmentID, target.ServiceID, revision)
	if err != nil {
		return Placement{}, err
	}
	if serving.Revision != revision || serving.ProjectionRevision != source.ProjectionRevision ||
		serving.ProjectionRevision <= 0 || serving.ProjectionRevision > revision ||
		serving.IntentRevision <= 0 || serving.IntentRevision > revision ||
		serving.Intent.ID != source.Projection.ServingReleaseID ||
		serving.Projection.ServingSlot != serving.Intent.Slot ||
		serving.Intent.Workspace.TenantID != target.TenantID || serving.Intent.Workspace.ProjectID != target.ProjectID {
		return Placement{}, placementConflict()
	}
	workload, err := release.TargetFor(serving.Intent.Strategy, serving.Intent.Slot)
	if err != nil {
		return Placement{}, err
	}
	runtimes, err := service.ledger.LoadAcknowledgedServiceRuntimesAtRevision(
		ctx, target.EnvironmentID, []string{target.ServiceID}, revision,
	)
	if err != nil {
		return Placement{}, err
	}
	runtime := runtimes[0]
	defer clear(runtime.Record.Runtime.CurrentArtifact)
	defer clear(runtime.Record.Runtime.RetainedPriorArtifact)
	if runtime.ReadRevision != revision || runtime.Revision <= 0 || runtime.Revision > revision ||
		runtime.Record.Runtime.ReleaseID != serving.Intent.ID || runtime.Record.Runtime.Target != string(workload) {
		return Placement{}, placementConflict()
	}
	hostID := runtime.Record.Source.Executor.HostID
	placed.Remote = hostID != placed.HostID
	placed.HostID = hostID
	placed.ServingReleaseID = serving.Intent.ID
	placed.servingSingletonRecreate = serving.Intent.Strategy == release.StrategyRecreate &&
		serving.Intent.CandidateWorkload.ReplicaCount == 1
	placed.Conditions = append(
		placed.Conditions,
		keyvalue.Condition{Key: serviceruntimerecord.Key(target.ServiceID), ModRevision: runtime.Revision},
		keyvalue.Condition{
			Key:         releases.ReleaseIntentStagingKey("", serving.Intent.ID),
			ModRevision: serving.IntentRevision,
		},
	)
	return placed, nil
}

func placementConditions(ctx context.Context, reader hostbindings.Reader, target gitdelivery.Target,
	scope releasequeries.ReleasePlanningScope, projection, local int64,
) ([]keyvalue.Condition, error) {
	claim := workexecution.Claim{ScopeID: target.EnvironmentID}
	reservation, err := readAbsentPlacementKey(ctx, reader, workqueue.TaskReservationKey(claim), scope.ReadRevision,
		"Git deployment target Environment has reserved work")
	if err != nil {
		return nil, err
	}
	return []keyvalue.Condition{
		reservation,
		{Key: workqueue.ClaimKey(claim)},
		{Key: hierarchy.EnvironmentOperationLockKey(target.EnvironmentID)},
		{Key: hierarchy.TenantKey(target.TenantID), ModRevision: scope.Tenant.Revision},
		{Key: hierarchy.ProjectKey(target.ProjectID), ModRevision: scope.Project.Revision},
		{Key: hierarchy.EnvironmentKey(target.EnvironmentID), ModRevision: scope.Environment.Revision},
		{Key: blueprints.EnvironmentBlueprintHeadKey(target.EnvironmentID), ModRevision: scope.Compose.Revision},
		{Key: hierarchy.EnvironmentMutationEpochKey(target.EnvironmentID), ModRevision: scope.EnvironmentEpochRevision},
		{Key: deletions.TombstoneKey("tenant", target.TenantID)},
		{Key: deletions.TombstoneKey("project", target.ProjectID)},
		{Key: deletions.TombstoneKey("environment", target.EnvironmentID)},
		{Key: deletions.TombstoneKey("service", target.ServiceID)},
		{Key: releases.ReleaseProjectionKey(target.ServiceID), ModRevision: projection},
		{Key: hostbindings.LocalIdentityKey(), ModRevision: local},
	}, nil
}

func readUnplacedRuntime(ctx context.Context, reader hostbindings.Reader, serviceID string,
	revision int64,
) (keyvalue.Condition, error) {
	return readAbsentPlacementKey(ctx, reader, serviceruntimerecord.Key(serviceID), revision,
		"Git deployment target has runtime without a serving Release")
}

func readAbsentPlacementKey(ctx context.Context, reader hostbindings.Reader, key string, revision int64,
	message string,
) (keyvalue.Condition, error) {
	read, err := reader.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return keyvalue.Condition{}, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 {
		return keyvalue.Condition{}, placementConflict()
	}
	defer keyvalue.ClearValues(read.Values)
	if read.Values[0] != nil {
		return keyvalue.Condition{}, errs.New(errs.KindResourceInUse, message)
	}
	return keyvalue.Condition{Key: key}, nil
}

func placementConflict() error {
	return errs.New(errs.KindStateConflict, "Git deployment target lacks a matching serving Release and Host")
}
