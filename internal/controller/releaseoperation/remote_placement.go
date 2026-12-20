package releaseoperation

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/remotefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/internal/controller/publicingress"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	"github.com/AlanD20/groundplane/internal/core"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/core/serviceports"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/components"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprovision"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releaserender"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remoteimages"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RemoteOriginReadiness checks the enrolled peer through the managed edge
// process. The peer's enrollment and identity are fenced by the publication.
type RemoteOriginReadiness func(context.Context, privateorigin.Peer) error

func validateRemoteDeployRequest(request domain.ServiceDeployInput) error {
	if ids.Validate(ids.KindHost, request.HostID) != nil {
		return errs.New(errs.KindValidationFailed, "deployment requires a stable Host identity")
	}
	if request.Tag != "" || request.SourceReleaseID != "" {
		return errs.New(
			errs.KindValidationFailed,
			"remote deployment requires an explicit digest-pinned image",
		)
	}
	if request.Strategy != "" && request.Strategy != domain.StrategyRecreate {
		return errs.New(
			errs.KindValidationFailed,
			"remote deployment requires the recreate strategy",
		)
	}
	_, err := remotefetch.Reference(request.Image)
	return err
}

type remoteDeploymentPreparation struct {
	hosts       *hostplacement.Resolver
	moveIngress *publicingress.Service
	gitRefresh  GitRefreshCapture
	directory   *environmentprovision.Repository
	origin      RemoteOriginReadiness
	proxy       *RemoteProxyImageAuthority
	store       keyvalue.Store
	volumeRoot  string
}

// ConfigureRemoteDeployment is called during composition, before any requests
// can reach the Service. Remote placement requires each readiness authority.
func (service *Service) ConfigureRemoteDeployment(
	store keyvalue.Store,
	origin RemoteOriginReadiness,
	volumeRoot string,
) error {
	if service == nil || origin == nil || environmentpath.ValidateRoot(volumeRoot) != nil {
		return remotePlacementUnavailable()
	}
	hosts, err := hostplacement.New(store)
	if err != nil {
		return err
	}
	proxy, err := NewRemoteProxyImageAuthority(store, service.plans)
	if err != nil {
		return err
	}
	directory, err := environmentprovision.NewRepository(store)
	if err != nil {
		return err
	}
	service.remotePlacement = &remoteDeploymentPreparation{
		hosts: hosts, directory: directory, origin: origin, proxy: proxy, store: store, volumeRoot: volumeRoot,
	}
	return nil
}

func (service *Service) prepareRemoteServiceWork(
	ctx context.Context,
	scope releasequeries.ReleasePlanningScope,
	candidate releaseCandidateInput,
	task workexecution.Task,
	hostID string,
) (taskdependencies.Prepared, error) {
	remote := service.remotePlacement
	if remote == nil || (task.Action != workexecution.ActionDeploy && task.Action != workexecution.ActionMove) ||
		(task.Action == workexecution.ActionMove) != (candidate.move != nil) || task.Scope.TenantID == "" ||
		candidate.strategy != domain.StrategyRecreate ||
		candidate.selection.Requested == nil {
		return taskdependencies.Prepared{}, remotePlacementUnavailable()
	}
	requested := candidate.selection.Requested
	imageReference := requested.Reference
	if candidate.gitPredecessor == nil {
		canonical, err := remotefetch.Reference(imageReference)
		if err != nil {
			return taskdependencies.Prepared{}, err
		}
		imageReference = canonical
	}
	if requested.Replicas != 1 {
		return taskdependencies.Prepared{}, errs.New(
			errs.KindValidationFailed,
			"remote deployment requires exactly one replica",
		)
	}
	selected, err := remote.hosts.ResolveRemote(
		ctx,
		hostID,
		scope.ReadRevision,
		workexecution.Release,
		workexecution.Network,
		workexecution.Environment,
		workexecution.PrivateOrigin,
	)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	peer, originGuards, err := privateorigin.ReadPeer(ctx, remote.store, hostID, scope.ReadRevision)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	if peer.Record.Enrollment.AgentID != selected.Identity.AgentID {
		return taskdependencies.Prepared{}, remotePlacementUnavailable()
	}
	directory := remote.directoryInput(scope, selected, task)
	directoryGuards, err := remote.directory.CaptureRemoteAuthority(ctx, directory)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	var prior *keyvalue.Versioned[releaserender.ReleaseRenderInput]
	if candidate.move != nil {
		prior = &candidate.move.render
	} else if candidate.priorReleaseID != "" {
		render, err := service.ledger.GetReleaseRenderInputAt(ctx, candidate.priorReleaseID, scope.ReadRevision)
		if err != nil {
			return taskdependencies.Prepared{}, err
		}
		prior = &render
	}
	proxy, proxyGuards, err := remote.proxy.Capture(
		ctx,
		selected,
		scope.Compose,
		task.TargetID,
		prior,
	)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	localImageID, imageGuards, err := service.readRemoteDeploymentImage(
		ctx, task, candidate.gitPredecessor, selected, imageReference, scope.ReadRevision,
	)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	if candidate.move != nil && localImageID != candidate.workload.LocalImageID {
		return taskdependencies.Prepared{}, errs.New(
			errs.KindStateConflict,
			"Move destination image differs from the serving workload",
		)
	}
	applied, found, err := service.ledger.GetAppliedProjectionAt(
		ctx,
		task.Scope.EnvironmentID,
		scope.ReadRevision,
	)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	if found && !remoteIngressIsExclusive(applied.Record) {
		return taskdependencies.Prepared{}, unsupportedRemoteEnvironment()
	}
	if err := remote.origin(ctx, peer.Record); err != nil {
		return taskdependencies.Prepared{}, err
	}
	conditions := slices.Concat(selected.Conditions, directoryGuards, originGuards, proxyGuards)
	conditions = append(conditions, imageGuards...)
	if candidate.move != nil {
		conditions = append(conditions, candidate.move.guards...)
	}
	conditions = append(
		conditions,
		keyvalue.Condition{
			Key: environmentprojection.EnvironmentComposeProjectionStorageKey(
				task.Scope.EnvironmentID,
			), ModRevision: applied.Revision,
		},
	)
	authority, err := etcd.CaptureDirectReleaseRemoteSource(
		selected.Identity,
		selected.ProcessGeneration,
		conditions,
		scope.ReadRevision,
	)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	if candidate.gitPredecessor != nil {
		authority.GitFetchTaskID = task.After[0]
	}
	candidate.remoteAuthority = authority
	candidate.remoteProxyImage = &proxy
	candidate.remoteDirectory = &directory
	return service.prepareServiceWorkForHost(ctx, scope, candidate, task, &remoteServiceSelection{
		host: selected, localImageID: localImageID,
	})
}

func (service *Service) readRemoteDeploymentImage(
	ctx context.Context, task workexecution.Task, git *GitPredecessor, selected hostplacement.Snapshot,
	reference string, revision int64,
) (string, []keyvalue.Condition, error) {
	if git != nil {
		return service.readRemoteGitFetch(ctx, task, *git, selected, reference, revision)
	}
	hostID := selected.Identity.HostID
	witness, err := remoteimages.ReadWitness(ctx, service.remotePlacement.store, hostID, reference, revision)
	if err != nil {
		return "", nil, err
	}
	if witness.Revision <= 0 || witness.Record.Executor.AgentID != selected.Identity.AgentID ||
		witness.Record.Executor.Generation > selected.Identity.Generation {
		return "", nil, errs.New(errs.KindStateConflict, "selected host has no matching successful image Fetch")
	}
	return witness.Record.LocalImageID, []keyvalue.Condition{{
		Key: remoteimages.WitnessKey(hostID, reference), ModRevision: witness.Revision,
	}}, nil
}

func (remote *remoteDeploymentPreparation) directoryInput(scope releasequeries.ReleasePlanningScope,
	selected hostplacement.Snapshot, task workexecution.Task,
) environmentprovision.RemoteInput {
	return environmentprovision.RemoteInput{
		TaskID: task.ID, WorkItemID: ids.DeriveAt(ids.KindWorkItem, task.CreatedAt, task.ID, "remote-runtime-directory"),
		PlanID: ids.DeriveAt(ids.KindPlan, task.CreatedAt, task.ID, "remote-runtime-directory"),
		Scope:  task.Scope, ServiceID: task.TargetID, Executor: selected.Identity,
		ProcessGeneration: selected.ProcessGeneration, VolumeRoot: remote.volumeRoot,
		Environment: scope.Environment.Record, CreatedAt: task.CreatedAt,
		Source: environmentprovision.RemoteSource{
			ReadRevision: scope.ReadRevision, TenantRevision: scope.Tenant.Revision, ProjectRevision: scope.Project.Revision,
			EnvironmentRevision: scope.Environment.Revision, DesiredRevision: scope.Compose.Revision,
			EpochRevision: scope.EnvironmentEpochRevision,
		},
	}
}

func validateRemoteDeploymentProjection(scope releasequeries.ReleasePlanningScope,
	projection environmentprojection.EnvironmentComposeProjection, candidate releaseCandidateInput,
) error {
	desired := candidate.planning.Service.Record.Desired
	if projection.EnvironmentID != scope.Environment.Record.ID || projection.BackingRuntime != nil ||
		len(projection.RuntimeFiles) != 0 || len(projection.Volumes) != 0 || len(projection.VolumeMounts) != 0 ||
		projection.Backup != nil || len(projection.Authored) != 0 || len(projection.DesiredServices) != 1 ||
		projection.DesiredServices[0].Desired.ID != desired.ID || len(projection.DesiredRoutes) == 0 ||
		len(desired.Mounts) != 0 || len(desired.DependsOn) != 0 || desired.Hooks != nil ||
		desired.Adapter != "" || candidate.planning.Service.Record.BackingNetworkID != "" ||
		len(desired.ProxyExposures()) == 0 {
		return unsupportedRemoteEnvironment()
	}
	for _, entry := range projection.Entries {
		if entry.Entry.Kind != core.EntryKindEnv ||
			(entry.Entry.Source.Kind != core.SourceLiteral && entry.Entry.Source.Kind != core.SourceEntryRef) {
			return unsupportedRemoteEnvironment()
		}
	}
	for _, entry := range desired.Environment {
		if entry.Kind != core.EntryKindEnv || entry.Source.Kind != core.SourceLiteral {
			return unsupportedRemoteEnvironment()
		}
	}
	ports, err := domain.ProxyPorts(desired.ProxyExposures())
	if err != nil {
		return err
	}
	for _, route := range projection.DesiredRoutes {
		if route.Desired.TargetServiceID != desired.ID || route.Desired.Exposure != "public" ||
			!slices.Contains(
				ports,
				domain.ProxyPort{Port: route.Desired.TargetPort, Protocol: serviceports.TCP},
			) {
			return unsupportedRemoteEnvironment()
		}
	}
	if !remoteIngressIsExclusive(projection) {
		return unsupportedRemoteEnvironment()
	}
	// The frozen router slot selects the implementation of the Service's
	// stable proxy even while Environment ingress is disabled.
	if _, err := environmentprojection.ServiceProxyImplementation(projection); err != nil {
		return unsupportedRemoteEnvironment()
	}
	return nil
}

func remoteIngressIsExclusive(projection environmentprojection.EnvironmentComposeProjection) bool {
	return !slices.ContainsFunc(projection.Components, func(component components.Record) bool {
		return component.Desired.Enabled
	}) && !slices.ContainsFunc(projection.ManagedComponentRuntimeSources, func(source environmentprojection.ManagedComponentRuntimeSource) bool {
		return source.ComponentKind.IsEnvironmentProxy() ||
			source.ComponentKind == core.ComponentKindEdgeCloudflare
	})
}

func unsupportedRemoteEnvironment() error {
	return errs.New(
		errs.KindValidationFailed,
		"remote deployment requires an isolated stateless HTTP Environment with one Service, a selected Service proxy implementation, and Host ingress as its sole public provider",
	)
}

func remotePlacementUnavailable() error {
	return errs.New(
		errs.KindStateConflict,
		"remote Service placement is unavailable",
	)
}
