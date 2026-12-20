package backingservices

import (
	"context"
	"strconv"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type directBackingGenerationChannel interface {
	ObserveServicesForProcess(
		context.Context,
		string,
		uint64,
		[16]byte,
		[]*agentpb.ServiceObservationTarget,
	) (*agentpb.ServiceObservationResult, error)
}

// NewDirectPostgresRestoreObserver binds the incumbent inspection to the
// specific authenticated Agent process selected at the planning revision.
func NewDirectPostgresRestoreObserver(
	placement *hostplacement.Resolver,
	channel directBackingGenerationChannel,
) (DirectBackingRestoreObserver, error) {
	return newDirectBackingRestoreObserver(placement, channel, backingchange.Postgres)
}

func newDirectBackingRestoreObserver(placement *hostplacement.Resolver, channel directBackingGenerationChannel,
	engine backingchange.DatabaseEngine,
) (DirectBackingRestoreObserver, error) {
	if placement == nil || channel == nil {
		return nil, errs.New(errs.KindInternal, "Direct Backing Service predecessor observation is not configured")
	}
	return func(ctx context.Context, input DirectBackingRestoreObserveRequest) (DirectBackingRestoreObservation, error) {
		var zero DirectBackingRestoreObservation
		if ctx == nil || input.ServingRevision <= 0 || input.ReadRevision < input.ServingRevision {
			return zero, invalidDirectBackingRestoreObservation()
		}
		request, err := directBackingGenerationRequest(input, engine)
		if err != nil {
			return zero, err
		}
		selected, err := placement.Resolve(ctx, input.HostID, input.ReadRevision, workexecution.BackingChange)
		if err != nil {
			if kind, _ := errs.KindOf(err); kind == errs.KindAgentReadinessChanged {
				return zero, errs.New(
					errs.KindRequestUnavailable,
					"The selected Agent is not ready for Backing Service restore",
				)
			}
			return zero, err
		}
		result, err := channel.ObserveServicesForProcess(ctx, selected.Identity.AgentID, selected.Identity.Generation,
			selected.ProcessGeneration, request.Targets)
		if err != nil {
			return zero, err
		}
		request.RequestId = result.GetRequestId()
		if err := serviceobservation.ValidateResult(request, result); err != nil {
			return zero, err
		}
		row := result.Observations[0]
		observed, generation := row.GetPostgresAbsence(), row.GetPostgresGeneration()
		if engine == backingchange.MySQL {
			observed, generation = row.GetMysqlAbsence(), row.GetMysqlGeneration()
		}
		if observed != nil {
			return DirectBackingRestoreObservation{HostID: selected.Identity.HostID, ArtifactID: observed.ArtifactId,
				ServingRevision: input.ServingRevision, Conditions: selected.Conditions,
				Absence: &DirectBackingRestoreAbsenceObservation{ConsumerNetworkID: observed.Scope.ConsumerNetworkId,
					ConsumerDockerID: observed.ConsumerDockerId, PriorContainerID: observed.PriorContainerId,
					RetainedVolume: backingchange.RetainedPredecessorVolume{
						ID: observed.Scope.RetainedVolumeId, Key: observed.Scope.RetainedVolumeKey,
					},
				},
			}, nil
		}
		if generation == nil {
			return zero, invalidDirectBackingRestoreObservation()
		}
		return DirectBackingRestoreObservation{HostID: selected.Identity.HostID, ArtifactID: generation.ArtifactId,
			ServingRevision: input.ServingRevision, ContainerID: generation.ContainerId, LocalImageID: generation.LocalImageId,
			StartedAt: generation.StartedAt.AsTime(), Conditions: selected.Conditions,
			RestartPolicy: backingchange.RestartPolicy{
				Name:              generation.RestartPolicy,
				MaximumRetryCount: int(generation.MaximumRestartRetries),
			},
		}, nil
	}, nil
}

func directBackingGenerationRequest(
	input DirectBackingRestoreObserveRequest,
	engine backingchange.DatabaseEngine,
) (*agentpb.ObserveServices, error) {
	artifact := input.Applied
	if artifact.GetOwnerKind() != agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT ||
		len(artifact.GetServices()) != 1 {
		return nil, invalidDirectBackingRestoreObservation()
	}
	workload := artifact.GetServices()[0]
	if workload.GetExpectedReplicas() != 1 ||
		(workload.GetPostgresToolsImage() != "") != (engine == backingchange.Postgres) ||
		workload.GetOwnerComponentId() != "" ||
		workload.GetRole() != agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_UNSPECIFIED &&
			workload.GetRole() != agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_RECREATE_SINGLETON {
		return nil, invalidDirectBackingRestoreObservation()
	}
	labels := make(map[string]string, len(workload.GetExpectedLabels()))
	for _, pair := range workload.GetExpectedLabels() {
		if _, found := labels[pair.GetKey()]; found {
			return nil, invalidDirectBackingRestoreObservation()
		}
		labels[pair.GetKey()] = pair.GetValue()
	}
	plan := labels["com.groundplane.plan-id"]
	generation, err := strconv.ParseUint(labels["com.groundplane.render-generation"], 10, 64)
	if err != nil || executionplan.ValidateCapturedArtifact(plan, generation, artifact) != nil ||
		labels["com.groundplane.tenant-id"] != "" {
		return nil, invalidDirectBackingRestoreObservation()
	}
	role := "backing"
	if workload.GetRole() == agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_RECREATE_SINGLETON {
		role = "singleton"
	}
	target := &agentpb.ServiceObservationTarget{
		EnvironmentId: artifact.GetOwnerId(),
		ServiceId:     workload.GetServiceId(),
		RuntimeRole:   role,
		ReleaseId:     labels["com.groundplane.release-id"],
		Workloads: []*agentpb.ServiceWorkloadObservation{
			{PlanId: plan, RenderGeneration: generation, ComposeName: workload.GetComposeName()},
		},
	}
	probe := &agentpb.PostgresGenerationProbe{ArtifactId: artifact.GetArtifactId(),
		ProjectId: labels["com.groundplane.project-id"], ComposeProject: artifact.GetProjectName(),
		ContainerId: input.ContainerID, LocalImageId: input.LocalImageID,
		AbsenceScope: &agentpb.PostgresAbsenceScope{ConsumerNetworkId: input.ConsumerNetworkID,
			RetainedVolumeId: input.RetainedVolume.ID, RetainedVolumeKey: input.RetainedVolume.Key}}
	switch engine {
	case backingchange.Postgres:
		target.PostgresGenerationProbe = probe
	case backingchange.MySQL:
		target.MysqlGenerationProbe = probe
	default:
		return nil, invalidDirectBackingRestoreObservation()
	}
	request := &agentpb.ObserveServices{RequestId: ids.NewULID(), Targets: []*agentpb.ServiceObservationTarget{target}}
	return request, serviceobservation.ValidateRequest(request)
}

func invalidDirectBackingRestoreObservation() error {
	return errs.New(errs.KindStateConflict, "Direct restore requires the exact acknowledged predecessor observation")
}
