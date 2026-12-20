package releaseoperation

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/blueprintrelease"
	"github.com/AlanD20/groundplane/internal/controller/rollingpredecessor"
	"github.com/AlanD20/groundplane/internal/controller/servicelifecycle"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releaserender"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"google.golang.org/protobuf/proto"
)

// captureServiceWork compiles execution authority after whole-Task prerequisites
// succeed. Staged Release records are inert until the original accepted Task is
// atomically promoted with this capture; later work never reselects its inputs.
func (service *Service) captureServiceWork(
	ctx context.Context,
	scope releasequeries.ReleasePlanningScope,
	projection environmentprojection.EnvironmentComposeProjection,
	candidate releaseCandidateInput,
	addresses networkreservations.ProxyAddresses,
	accepted workexecution.Task,
	placement workexecution.Placement,
) (workexecution.Task, workexecution.Item, etcd.DirectReleasePreparation, releaserender.ServiceRolloutCapture, error) {
	var task workexecution.Task
	var item workexecution.Item
	var request etcd.DirectReleasePreparation
	var err error
	workID, planID := ids.DeriveAt(
		ids.KindWorkItem,
		accepted.CreatedAt,
		accepted.ID,
		"service-release",
	), ids.DeriveAt(
		ids.KindPlan,
		accepted.CreatedAt,
		accepted.ID,
		"service-release-plan",
	)
	task = accepted
	task.Intent = workexecution.Input{ID: planID, SHA256: accepted.AcceptedIntent.SHA256}
	task.ExpectedItems = 1
	item = capturedReleaseItem(task, workID, task.TargetID, placement, workexecution.Release)
	task, item, request, capture, err := service.captureReleaseMember(
		ctx,
		scope,
		projection,
		candidate,
		addresses,
		task,
		item,
		planID,
		ids.New(ids.KindConfig),
		nil,
	)
	if err != nil {
		return task, item, request, capture, err
	}
	task.ExpectedItems = request.WorkItemCount()
	graph, err := request.WorkGraph(task, item)
	if err != nil {
		return task, item, request, capture, err
	}
	for _, member := range graph {
		if member.ID == item.ID {
			item = member
			break
		}
	}
	value, reference, err := etcd.EncodeDirectReleasePreparation(request)
	clear(value)
	if err != nil {
		return task, item, request, capture, err
	}
	task.Intent = reference
	return task, item, request, capture, request.Matches(task, item, capture)
}

// captureReleaseMember is shared by a standalone action and a declared Group
// member. The caller owns the visible Task and network seed; every member keeps
// its own Release, operation, hooks and configuration ownership.
func (service *Service) captureReleaseMember(
	ctx context.Context,
	scope releasequeries.ReleasePlanningScope,
	projection environmentprojection.EnvironmentComposeProjection,
	candidate releaseCandidateInput,
	addresses networkreservations.ProxyAddresses,
	task workexecution.Task,
	item workexecution.Item,
	planID, networkSeed string,
	group *releaserender.GroupMemberBinding,
) (workexecution.Task, workexecution.Item, etcd.DirectReleasePreparation, releaserender.ServiceRolloutCapture, error) {
	var request etcd.DirectReleasePreparation
	var capture releaserender.ServiceRolloutCapture
	operation, err := releaserender.ReleaseOperationKind(task.Action)
	if err != nil {
		return task, item, request, capture, err
	}
	at, taskID, workID, scopeID, placement := task.CreatedAt, task.ID, item.ID, task.Scope, item.Placement
	operationID, publicationID, releaseID := ids.New(
		ids.KindOperation,
	), ids.NewULID(), ids.New(
		ids.KindDeployment,
	)
	if task.Validate() != nil || item.Validate() != nil {
		return task, item, request, capture, errs.New(
			errs.KindValidationFailed,
			"Direct Release native identity is invalid",
		)
	}
	render, predecessor, err := service.captureServiceWorkRender(
		ctx,
		scope,
		projection,
		candidate,
		addresses,
		placement,
		releaseID,
		planID,
	)
	if err != nil {
		return task, item, request, capture, err
	}
	raw, err := releaserender.EncodeReleaseRenderInput(render)
	if err != nil {
		return task, item, request, capture, err
	}
	renderDigest, err := domain.Digest(json.RawMessage(raw))
	if err != nil {
		return task, item, request, capture, err
	}
	intent := domain.Intent{
		ID:                       releaseID,
		EnvironmentID:            scopeID.EnvironmentID,
		ServiceID:                item.TargetID,
		OperationID:              operationID,
		OperationKind:            operation,
		CandidateWorkload:        candidate.workload,
		Tag:                      candidate.tag,
		Strategy:                 candidate.strategy,
		Slot:                     candidate.slot,
		OnFailure:                candidate.onFailure,
		RollbackSourceReleaseID:  candidate.rollbackSource,
		PriorServingReleaseID:    candidate.planning.Projection.ServingReleaseID,
		PriorSuccessfulReleaseID: candidate.planning.Projection.CurrentSuccessfulReleaseID,
		RenderInputID:            render.ArtifactID,
		RenderInputDigest:        renderDigest,
		CreatedAt:                at,
		Actor:                    "operator",
		OriginatingTaskID:        taskID,
		Workspace: domain.Workspace{Kind: domain.WorkspaceTenant,
			TenantID: scopeID.TenantID, ProjectID: scopeID.ProjectID, EnvironmentID: scopeID.EnvironmentID},
	}
	if scopeID.TenantID == "" {
		intent.Workspace.Kind = domain.WorkspacePlatform
	}
	if group != nil {
		if group.Validate() != nil || task.TargetID != group.GroupID {
			return task, item, request, capture, errs.New(
				errs.KindValidationFailed,
				"Group Release member binding is invalid",
			)
		}
		intent.GroupOperationID, intent.GroupMemberOrdinal = group.OperationID, group.Ordinal
	}
	manifest, err := service.ledger.Stage(
		ctx,
		releases.ReleaseStage{PublicationID: publicationID, OperationID: operationID,
			CreatedAt: at, Members: []releases.ReleaseStageMember{{Intent: intent, RenderInput: raw,
				Checkpoint: domain.Checkpoint{
					ReleaseID: releaseID,
					State:     domain.StatePending,
					UpdatedAt: at,
				}}}},
	)
	if err != nil {
		return task, item, request, capture, err
	}
	work := workqueue.View{
		Task:         workqueue.TaskSnapshot{Task: task},
		Item:         workqueue.ItemSnapshot{Item: item},
		ReadRevision: scope.ReadRevision,
	}
	hooks, err := service.prepareReleaseHooks(
		ctx,
		scope,
		manifest.ReadRevision,
		operation,
		work,
		operationID,
		planID,
		[]releaserender.ReleaseTaskRenderMember{
			{Intent: intent, Render: render},
		},
		candidate.remoteAuthority != nil,
	)
	if err != nil {
		return task, item, request, capture, err
	}
	if err := service.validateServiceWorkBudget(candidate, hooks, render); err != nil {
		return task, item, request, capture, err
	}
	render = hooks.members[0].Render
	artifact, err := blueprintrelease.RenderServiceReleaseArtifact(ctx, hooks.members[0])
	if err != nil {
		return task, item, request, capture, err
	}
	artifactBytes, err := (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	if err != nil {
		return task, item, request, capture, errs.Wrap(errs.KindInternal, err)
	}
	capture = releaserender.ServiceRolloutCapture{
		Action:             task.Action,
		TaskID:             taskID,
		WorkItemID:         workID,
		OperationID:        operationID,
		PublicationID:      publicationID,
		SourceReadRevision: scope.ReadRevision,
		Scope:              scopeID,
		Placement:          placement,
		CreatedAt:          at,
		Deadline:           item.Deadline,
		Render:             render,
		CandidateArtifact:  artifactBytes,
		Group:              group,
	}
	rollout, err := releaserender.ServiceRolloutInput(capture)
	if err != nil {
		return task, item, request, capture, err
	}
	var configuration runtimeconfiguration.WorkCapture
	if candidate.move != nil {
		configuration, err = service.ledger.PrepareMoveReleaseWorkConfiguration(
			ctx, work, candidate.move.configuration, projection.RenderGeneration,
		)
	} else {
		var files []taskmaterialization.Record
		if candidate.gitPredecessor != nil {
			var fileErr error
			files, fileErr = service.previewReleaseFiles(ctx, work, projection)
			if fileErr != nil {
				return task, item, request, capture, fileErr
			}
		}
		configuration, err = service.ledger.PrepareReleaseWorkConfiguration(ctx, work, ids.New(ids.KindConfig),
			projection.RenderGeneration, files, func(previous runtimeconfiguration.Snapshot) ([]taskmaterialization.Record, error) {
				return service.requiredReleaseEntryFiles(ctx, work, projection, artifact, files, previous.Files)
			})
	}
	if err != nil {
		return task, item, request, capture, err
	}
	request = etcd.DirectReleasePreparation{
		Remote:          candidate.remoteAuthority,
		RemoteDirectory: candidate.remoteDirectory,
		GitRefresh:      candidate.gitRefresh,
		Rollout:         rollout,
		Intent:          intent,
		Manifest:        manifest,
		Predecessor:     predecessor,
		Configuration:   configuration,
		Source: etcd.DirectReleaseSource{ReadRevision: scope.ReadRevision,
			EnvironmentRevision: scope.Environment.Revision, ProjectRevision: scope.Project.Revision,
			TenantRevision: scope.Tenant.Revision, DesiredRevision: candidate.planning.Service.Revision,
			EpochRevision: scope.EnvironmentEpochRevision},
	}
	if candidate.move != nil {
		request.Move = &candidate.move.source
	}
	if group != nil {
		request.GroupID = group.GroupID
	}
	if request.Remote != nil {
		for _, route := range render.Projection.DesiredRoutes {
			request.PrivateOriginRouteIDs = append(request.PrivateOriginRouteIDs, route.Desired.ID)
		}
		slices.Sort(request.PrivateOriginRouteIDs)
		if err := request.ValidatePrivateOriginRoutes(render); err != nil {
			return task, item, request, capture, err
		}
	}
	// All Group members use this same immutable Task intent and network seed,
	// so a shared bridge has one byte-identical native prerequisite.
	intentSHA, err := hex.DecodeString(task.Intent.SHA256)
	if err != nil {
		return task, item, request, capture, errs.New(
			errs.KindValidationFailed,
			"Release request intent digest is invalid",
		)
	}
	selectNetworks := executionplan.ReleaseNetworkWorkInputs
	networkPurpose := "dns-network"
	if candidate.remoteAuthority != nil {
		selectNetworks = executionplan.RemoteReleaseNetworkWorkInputs
		networkPurpose = "remote-network"
	}
	networks, err := selectNetworks(artifact, intentSHA, networkSeed)
	if err != nil {
		return task, item, request, capture, err
	}
	for _, network := range networks {
		inputID := ids.DeriveAt(
			ids.KindPlan,
			at,
			task.ID,
			networkPurpose+"-input/"+network.NetworkId,
		)
		_, raw, reference, err := executionplan.CaptureNetworkWorkInput(inputID, network)
		if err != nil {
			return task, item, request, capture, err
		}
		request.Networks = append(request.Networks, etcd.DirectReleaseNetwork{
			WorkItemID: ids.DeriveAt(
				ids.KindWorkItem,
				at,
				task.ID,
				networkPurpose+"/"+network.NetworkId,
			),
			NetworkID: network.NetworkId, Input: reference, Data: raw,
		})
	}
	for _, hook := range render.Hooks {
		sources, found := hooks.sources[hook.ScriptExecutionID]
		if !found {
			return task, item, request, capture, errs.New(
				errs.KindInternal,
				"Direct Release hook has no captured source",
			)
		}
		request.Hooks = append(
			request.Hooks,
			etcd.DirectReleaseHookSources{ExecutionID: hook.ScriptExecutionID, Sources: sources},
		)
	}
	return task, item, request, capture, nil
}

func capturedReleaseItem(
	task workexecution.Task,
	workID, serviceID string,
	placement workexecution.Placement,
	operation workexecution.Operation,
) workexecution.Item {
	return workexecution.Item{ID: workID, TaskID: task.ID, Operation: operation,
		TargetID: serviceID, Placement: placement, Phase: workexecution.Waiting,
		Wait: &workexecution.Wait{
			Reason: workexecution.WaitInput,
		}, Cleanup: workexecution.CleanupNone,
		CreatedAt: task.CreatedAt, UpdatedAt: task.CreatedAt, Deadline: task.Deadline,
		Claims: []workexecution.Claim{
			{ScopeID: task.Scope.EnvironmentID},
			{HostID: placement.HostID, ScopeID: task.Scope.EnvironmentID},
			{ScopeID: serviceID},
			{HostID: placement.HostID, ScopeID: serviceID},
		}}
}

func (service *Service) validateServiceWorkBudget(
	candidate releaseCandidateInput,
	hooks preparedReleaseHooks,
	render releaserender.ReleaseRenderInput,
) error {
	budget := 30 * time.Minute
	if candidate.onFailure == domain.OnFailureSwitchBack {
		budget += 10 * time.Minute
	}
	if render.Rolling != nil {
		changes := max(len(render.Rolling.Prior), len(render.Rolling.Candidate))
		budget += time.Duration(
			changes+1,
		)*time.Duration(
			render.Rolling.ReplicaTimeoutSeconds,
		)*time.Second - 10*time.Minute
	}
	budget += time.Duration(
		hooks.executions,
	) * time.Duration(
		executionplan.ScriptExecutionTimeoutSeconds,
	) * time.Second
	if service.timeout < budget {
		return errs.New(
			errs.KindReleaseDeadlineTooShort,
			"configured Release deadline is below its captured rollout and hook budget",
		)
	}
	return nil
}

func (service *Service) captureServiceWorkRender(
	ctx context.Context,
	scope releasequeries.ReleasePlanningScope,
	projection environmentprojection.EnvironmentComposeProjection,
	candidate releaseCandidateInput,
	addresses networkreservations.ProxyAddresses,
	placement workexecution.Placement,
	releaseID, planID string,
) (releaserender.ReleaseRenderInput, etcd.BlueprintNativePredecessorCapture, error) {
	priorStrategy := candidate.priorStrategy
	if candidate.move != nil {
		// The destination starts with the topology of a first Release. The
		// incumbent appears in the global lineage, outside this Host's render.
		priorStrategy = releasePriorStrategy(domain.Intent{}, false)
	}
	priorSlot := candidate.planning.Projection.ServingSlot
	if priorStrategy != domain.StrategyBlueGreen {
		priorSlot = ""
	}
	render := releaserender.ReleaseRenderInput{
		ProxyAddresses:         addresses.ForService(candidate.planning.Service.Record.Desired.ID),
		ReleaseID:              releaseID,
		PlanID:                 planID,
		ArtifactID:             ids.New(ids.KindConfig),
		ServiceID:              candidate.planning.Service.Record.Desired.ID,
		ServiceName:            candidate.planning.Service.Record.Desired.Name,
		CandidateWorkload:      candidate.workload,
		Strategy:               candidate.strategy,
		PriorStrategy:          priorStrategy,
		Slot:                   candidate.slot,
		PriorSlot:              priorSlot,
		ServiceDependencyPlans: scope.Compose.Record.ServiceDependencyPlans.Clone(),
		ProxyImage:             candidate.remoteProxyImage,
		TenantID:               scope.Tenant.Record.ID,
		TenantSlug:             scope.Tenant.Record.Slug,
		ProjectID:              scope.Project.Record.ID,
		ProjectSlug:            scope.Project.Record.Slug,
		EnvironmentID:          scope.Environment.Record.ID,
		EnvironmentName:        scope.Environment.Record.Name,
		AuthorizedVolumeDir:    scope.Environment.Record.VolumeDir,
		Projection:             projection,
	}
	predecessor := etcd.BlueprintNativePredecessorCapture{
		ServiceID:          render.ServiceID,
		FixedReadRevision:  scope.ReadRevision,
		ProjectionRevision: candidate.planning.ProjectionRevision,
	}
	var err error
	render.CandidateTarget, err = domain.TargetFor(render.Strategy, render.Slot)
	if err != nil {
		return render, predecessor, err
	}
	render.PriorTarget, err = domain.TargetFor(render.PriorStrategy, render.PriorSlot)
	if err != nil {
		return render, predecessor, err
	}
	var priorRender *releaserender.ReleaseRenderInput
	if candidate.priorReleaseID != "" {
		render.PriorWorkload = candidate.priorWorkload
		prior, err := service.ledger.GetReleaseRenderInputAt(
			ctx,
			candidate.priorReleaseID,
			scope.ReadRevision,
		)
		if err != nil {
			return render, predecessor, err
		}
		priorRender = &prior.Record
		captured, err := servicelifecycle.CaptureAcknowledgedRuntime(
			ctx,
			service.ledger,
			keyvalue.Versioned[environmentprojection.EnvironmentComposeProjection]{
				ReadRevision: scope.ReadRevision,
			},
			render.EnvironmentID,
			render.ServiceID,
		)
		if err != nil {
			return render, predecessor, err
		}
		if captured.HostID != placement.HostID {
			captured.Clear()
			return render, predecessor, errs.New(
				errs.KindStateConflict,
				"release host differs from the acknowledged serving host; a host move requires an explicit cutover",
			)
		}
		if err := bindServingRuntime(&render, candidate.priorReleaseID, captured); err != nil {
			return render, predecessor, err
		}
		predecessor.RuntimeRevision, predecessor.Serving = captured.RuntimeRevision, &captured.Release
		predecessor.RetainedPriorReleaseID = captured.RetainedPriorReleaseID
		predecessor.CurrentArtifact, predecessor.RetainedPriorArtifact = captured.CurrentArtifact, captured.RetainedPriorArtifact
	}
	if err := rollingpredecessor.Capture(ctx, service.agents, service.observer, &render, candidate.planning.Service.Record.Desired.RollingReplicaTimeoutSeconds); err != nil {
		return render, predecessor, err
	}
	if err := configureReleaseProxy(&render, candidate.planning.Service.Record.Desired.ProxyExposures(), priorRender, candidate.planning.Projection.Revision); err != nil {
		return render, predecessor, err
	}
	if err := service.plans.PrepareReleaseProxyImage(&render, priorRender); err != nil {
		return render, predecessor, err
	}
	if candidate.remoteProxyImage != nil &&
		(render.ProxyImage == nil || *render.ProxyImage != *candidate.remoteProxyImage) {
		return render, predecessor, errs.New(
			errs.KindStateConflict,
			"remote release proxy image differs from its prepared host asset",
		)
	}
	return render, predecessor, nil
}
