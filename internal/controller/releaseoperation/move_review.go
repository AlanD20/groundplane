package releaseoperation

import (
	"context"
	"encoding/hex"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/remotefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	ingressrecords "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releaserender"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	servicerecord "github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
)

type moveIncumbent struct {
	sourceHostID  string
	release       domain.Intent
	render        keyvalue.Versioned[releaserender.ReleaseRenderInput]
	configuration runtimeconfiguration.Reference
	conditions    []keyvalue.Condition
	image         string
	edge          ingressrecords.State
}

// ReviewMoveSource returns the serving source while its runtime and the managed
// edge agree. It performs only reads and the managed edge's live receipt probe.
func (service *Service) ReviewMoveSource(
	ctx context.Context,
	current keyvalue.Versioned[servicerecord.ServiceRecord],
	edgeHostID string,
) (string, string, error) {
	if service.remotePlacement == nil || service.remotePlacement.moveIngress == nil ||
		ids.Validate(ids.KindHost, edgeHostID) != nil {
		return "", "", remotePlacementUnavailable()
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	serviceID := current.Record.Desired.ID
	environmentID := current.Record.EnvironmentID
	scope, err := service.ledger.LoadPlanningScopeAtRevision(
		ctx,
		environmentID,
		current.ReadRevision,
	)
	if err != nil {
		return "", "", err
	}
	if scope.Project.Record.TenantID == "" {
		return "", "", remotePlacementUnavailable()
	}
	planning, err := service.ledger.LoadPlanningServices(ctx, scope, []string{serviceID})
	if err != nil {
		return "", "", err
	}
	incumbent, err := service.readMoveIncumbent(ctx, scope, planning[0], edgeHostID)
	if err != nil {
		return "", "", err
	}
	process, err := service.remotePlacement.moveIngress.ObserveMoveIncumbent(
		ctx,
		incumbent.edge,
		environmentID,
		incumbent.release.ID,
	)
	if err != nil {
		return "", "", err
	}
	if process == ([16]byte{}) {
		return "", "", moveIncumbentChanged()
	}
	conditions := append(
		incumbent.conditions,
		servicerecord.ServiceDesiredCondition(current),
		keyvalue.Condition{
			Key:         ingressrecords.Key(edgeHostID),
			ModRevision: incumbent.edge.Revision,
		},
		keyvalue.Condition{Key: hierarchy.EnvironmentMutationEpochKey(environmentID),
			ModRevision: scope.EnvironmentEpochRevision},
		keyvalue.Condition{
			Key: workqueue.TaskReservationKey(workexecution.Claim{ScopeID: environmentID}),
		},
		keyvalue.Condition{Key: deletions.TombstoneKey("service", serviceID)},
	)
	stillCurrent, err := service.queue.AuthorizeRead(ctx, conditions)
	if err != nil {
		return "", "", err
	}
	if !stillCurrent {
		return "", "", moveIncumbentChanged()
	}
	return incumbent.sourceHostID, incumbent.release.ID, nil
}

func (service *Service) readMoveIncumbent(
	ctx context.Context,
	scope releasequeries.ReleasePlanningScope,
	planning releasequeries.ReleasePlanningService,
	edgeHostID string,
) (moveIncumbent, error) {
	var empty moveIncumbent
	status := planning.Service.Record.Runtime
	if status.RuntimeIntent != core.ServiceRuntimeIntentRunning ||
		status.UnconfirmedLifecycleTaskID != "" {
		return empty, moveIncumbentChanged()
	}
	if err := validateRemoteDeploymentProjection(scope, scope.Compose.Record,
		releaseCandidateInput{planning: planning}); err != nil {
		return empty, err
	}
	attaches, err := service.ledger.LoadPlanningAttaches(ctx, scope)
	if err != nil {
		return empty, err
	}
	environmentID := scope.Environment.Record.ID
	applied, found, err := service.ledger.GetAppliedProjectionAt(
		ctx,
		environmentID,
		scope.ReadRevision,
	)
	if err != nil {
		return empty, err
	}
	if len(attaches) != 0 || (found && !remoteIngressIsExclusive(applied.Record)) {
		return empty, unsupportedRemoteEnvironment()
	}

	serving, found, err := service.ledger.GetPlanningServingIntent(ctx, scope, planning)
	if err != nil {
		return empty, err
	}
	if !found || serving.ID != planning.Projection.ServingReleaseID ||
		serving.Strategy != domain.StrategyRecreate ||
		serving.CandidateWorkload.ReplicaCount != 1 {
		return empty, moveIncumbentChanged()
	}
	image, err := moveWorkloadReference(serving.CandidateWorkload)
	if err != nil {
		return empty, err
	}
	serviceID := planning.Service.Record.Desired.ID
	runtimes, err := service.ledger.LoadAcknowledgedServiceRuntimesAtRevision(ctx, environmentID,
		[]string{serviceID}, scope.ReadRevision)
	if err != nil {
		return empty, err
	}
	runtime := runtimes[0]
	defer clear(runtime.Record.Runtime.CurrentArtifact)
	defer clear(runtime.Record.Runtime.RetainedPriorArtifact)
	sourceHostID := runtime.Record.Source.Executor.HostID
	if runtime.Record.Runtime.ReleaseID != serving.ID || runtime.Record.Configuration == nil ||
		sourceHostID == edgeHostID || runtime.Record.Runtime.ProxyGeneration == 0 ||
		len(runtime.Record.Runtime.RetainedPriorArtifact) != 0 {
		return empty, moveIncumbentChanged()
	}
	render, err := service.ledger.GetReleaseRenderInputAt(ctx, serving.ID, scope.ReadRevision)
	if err != nil {
		return empty, err
	}
	if render.Record.Projection.RevisionID != scope.Compose.Record.RevisionID ||
		render.Record.Projection.RenderGeneration != scope.Compose.Record.RenderGeneration ||
		runtime.Record.Source.RenderGeneration != render.Record.Projection.RenderGeneration {
		return empty, moveIncumbentChanged()
	}

	edge, err := ingressrecords.NewRepository(service.remotePlacement.store).
		ReadAt(ctx, edgeHostID, scope.ReadRevision)
	if err != nil {
		return empty, err
	}
	servingEdge := edge.ServingPrivateEdge()
	if edge.Move != nil || edge.GitRefresh != nil || edge.Pending != nil || edge.Active == nil ||
		edge.PrivateEdge == nil ||
		edge.Applied == nil ||
		servingEdge == nil {
		return empty, moveIncumbentChanged()
	}
	manifest, err := servingEdge.Manifest.Observation()
	if err != nil || manifest != *edge.PrivateEdge {
		return empty, moveIncumbentChanged()
	}
	proxyDigest := hex.EncodeToString(runtime.Record.Runtime.ProxyConfigSHA256)
	for _, route := range scope.Compose.Record.DesiredRoutes {
		if !currentMoveSourceRoute(edge, environmentID, serving.ID, proxyDigest, route.Desired) {
			return empty, moveIncumbentChanged()
		}
	}
	return moveIncumbent{
		sourceHostID: sourceHostID, release: serving, render: render, configuration: *runtime.Record.Configuration,
		image: image, edge: edge,
		conditions: []keyvalue.Condition{
			{Key: serviceruntimerecord.Key(serviceID), ModRevision: runtime.Revision},
			{
				Key:         releases.ReleaseProjectionKey(serviceID),
				ModRevision: planning.ProjectionRevision,
			},
			servicerecord.ServiceRuntimeCondition(planning.Service),
		},
	}, nil
}

// Release captures retain Docker's requested spelling. Fetch witnesses are
// scoped by the normalized registry, repository, and exact manifest digest.
func moveWorkloadReference(workload domain.WorkloadSeal) (string, error) {
	image, err := remotefetch.Reference(workload.RequestedReference)
	if err != nil {
		return "", moveIncumbentChanged()
	}
	return image, nil
}

func currentMoveSourceRoute(edge ingressrecords.State, environmentID, releaseID, proxyDigest string,
	route core.Route,
) bool {
	serving := edge.ServingPrivateEdge()
	if serving == nil || edge.Applied == nil || edge.Active == nil ||
		!slices.Contains(edge.Applied.Desired.RouteIDs, route.ID) ||
		!slices.Contains(
			edge.Applied.Claims,
			ingressrecords.Claim{Hostname: route.Host, EnvironmentID: environmentID},
		) {
		return false
	}
	path := route.Path
	if path == "/" {
		path = "/*"
	}
	matches := 0
	for _, binding := range serving.Manifest.Publications {
		origin := binding.Origin
		if binding.Capture == ingressexecution.Receipt(*edge.Active) && origin.Serving &&
			origin.ReleaseID == releaseID &&
			origin.ProxyDigest == proxyDigest &&
			origin.Host == route.Host &&
			origin.Path == path &&
			origin.Workload.Port() == route.TargetPort {
			matches++
		}
	}
	return matches == 1
}
