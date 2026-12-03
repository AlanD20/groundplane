package servicelogs

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/agentchannel"
	"github.com/AlanD20/groundplane/internal/controller/serviceobservation"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ServingDiagnostic binds the authorized log read to one acknowledged Service
// runtime. It carries no artifact contents or credentials.
type ServingDiagnostic struct {
	ServiceID       string `json:"service_id"`
	EnvironmentID   string `json:"environment_id"`
	ReleaseID       string `json:"release_id"`
	HostID          string `json:"host_id"`
	AgentID         string `json:"agent_id"`
	RuntimeRevision int64  `json:"runtime_revision"`
}

func (service *Service) ReviewServingDiagnostic(ctx context.Context, serviceID string) (ServingDiagnostic, error) {
	source, _, err := service.captureServingDiagnostic(ctx, serviceID)
	return source, err
}

func (service *Service) OpenServingDiagnostic(
	ctx context.Context, expected ServingDiagnostic, enrollmentGeneration uint64, tail uint32,
) (*agentchannel.LogSubscription, error) {
	source, target, err := service.captureServingDiagnostic(ctx, expected.ServiceID)
	if err != nil {
		return nil, err
	}
	if source != expected {
		return nil, errs.New(errs.KindStateConflict, "Service log runtime changed")
	}
	return service.registry.OpenLogsOnHost(
		ctx,
		agentchannel.LogScope{EnvironmentID: source.EnvironmentID, ServiceID: source.ServiceID},
		[]agentchannel.LogTarget{target},
		tail,
		agentchannel.LogAgent{
			HostID:               source.HostID,
			AgentID:              source.AgentID,
			EnrollmentGeneration: enrollmentGeneration,
		},
	)
}

func (service *Service) captureServingDiagnostic(
	ctx context.Context, serviceID string,
) (ServingDiagnostic, agentchannel.LogTarget, error) {
	if service == nil || service.services == nil || service.releases == nil || service.registry == nil ||
		ids.Validate(ids.KindService, serviceID) != nil {
		return ServingDiagnostic{}, agentchannel.LogTarget{}, unavailableDiagnostic()
	}
	stored, err := service.services.GetService(ctx, serviceID)
	if err != nil {
		return ServingDiagnostic{}, agentchannel.LogTarget{}, err
	}
	record := stored.Record
	if stored.ReadRevision <= 0 || record.Desired.ID != serviceID || record.BackingNetworkID != "" {
		return ServingDiagnostic{}, agentchannel.LogTarget{}, unavailableDiagnostic()
	}
	target, err := serviceobservation.CaptureLogSource(ctx, service.releases, stored)
	if err != nil {
		return ServingDiagnostic{}, agentchannel.LogTarget{}, err
	}
	if target == nil {
		return ServingDiagnostic{}, agentchannel.LogTarget{}, unavailableDiagnostic()
	}
	runtimes, err := service.releases.LoadAcknowledgedServiceRuntimesAtRevision(
		ctx, record.EnvironmentID, []string{serviceID}, stored.ReadRevision,
	)
	if err != nil {
		return ServingDiagnostic{}, agentchannel.LogTarget{}, err
	}
	if len(runtimes) != 1 || runtimes[0].ReadRevision != stored.ReadRevision || runtimes[0].Revision <= 0 {
		return ServingDiagnostic{}, agentchannel.LogTarget{}, unavailableDiagnostic()
	}
	runtime := runtimes[0].Record
	defer clear(runtime.Runtime.CurrentArtifact)
	defer clear(runtime.Runtime.RetainedPriorArtifact)
	executor := runtime.Source.Executor
	if runtime.EnvironmentID != target.EnvironmentId || runtime.Runtime.ServiceID != target.ServiceId ||
		runtime.Runtime.ReleaseID != target.ReleaseId || executor.Validate() != nil ||
		executor.Executor != workexecution.Agent {
		return ServingDiagnostic{}, agentchannel.LogTarget{}, unavailableDiagnostic()
	}
	return ServingDiagnostic{
		ServiceID: serviceID, EnvironmentID: target.EnvironmentId, ReleaseID: target.ReleaseId,
		HostID: executor.HostID, AgentID: executor.AgentID, RuntimeRevision: runtimes[0].Revision,
	}, agentchannel.LogTarget{Runtime: target, ServiceName: record.Desired.Name}, nil
}

func unavailableDiagnostic() error {
	return errs.New(
		errs.KindRequestUnavailable,
		"A serving Service with an acknowledged Host is required for log diagnostics",
	)
}
