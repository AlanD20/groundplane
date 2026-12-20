package serviceobservation

import (
	"context"
	"time"

	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	localagentrecord "github.com/AlanD20/groundplane/internal/infra/etcd/localagents"
	servicerecord "github.com/AlanD20/groundplane/internal/infra/etcd/services"

	wire "github.com/AlanD20/groundplane/internal/common/serviceobservation"

	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// Agents supplies the one enrolled host identity, never an arbitrary online
// connection. The channel separately fences its authenticated session.
type Agents interface {
	GetSingleton(context.Context) (etcdstore.Versioned[localagentrecord.LocalAgentRecord], error)
}

type Reader struct {
	agents   Agents
	observer *Observer
}

func NewReader(agents Agents, observer *Observer) (*Reader, error) {
	if agents == nil || observer == nil {
		return nil, errs.New(errs.KindInternal, "Service observation reader dependencies are required")
	}
	return &Reader{agents: agents, observer: observer}, nil
}

// ObserveServices serves the existing human read surfaces without creating an
// operator action. Unavailable evidence never prevents the desired read.
func (reader *Reader) ObserveServices(
	ctx context.Context, services []etcdstore.Versioned[servicerecord.ServiceRecord],
) []api.ServiceObservation {
	result := unavailablePublic(len(services))
	if ctx == nil || reader == nil || !validBatch(services) {
		return result
	}
	ctx, cancel := context.WithTimeout(ctx, wire.Timeout)
	defer cancel()
	agent, err := reader.agents.GetSingleton(ctx)
	if err != nil || agent.Record.Phase != localagentrecord.LocalAgentPhaseReady || agent.Record.Generation == 0 {
		return result
	}
	observations := reader.observer.Observe(ctx, agent.Record.ID, services)
	current, err := reader.agents.GetSingleton(ctx)
	if err != nil || ctx.Err() != nil || current.Revision != agent.Revision ||
		current.Record.ID != agent.Record.ID || current.Record.Generation != agent.Record.Generation ||
		current.Record.Phase != localagentrecord.LocalAgentPhaseReady {
		return result
	}
	now := reader.observer.now()
	for index, observation := range observations {
		result[index] = publicObservation(observation, now)
	}
	return result
}

func publicObservation(observation Observation, now time.Time) api.ServiceObservation {
	snapshot := observation.Snapshot
	if observation.State == wire.Unavailable || snapshot == nil ||
		now.Before(snapshot.ObservedAt) || !now.Before(snapshot.ExpiresAt) {
		return api.ServiceObservation{State: api.ServiceObservationUnavailable}
	}
	counts := snapshot.Replicas
	var releaseID *string
	if snapshot.ServingReleaseID != "" {
		releaseID = &snapshot.ServingReleaseID
	}
	containers := make([]api.ServiceContainerObservation, 0, len(snapshot.Containers))
	for _, item := range snapshot.Containers {
		containers = append(containers, api.ServiceContainerObservation{
			ID: item.Id, Name: item.Name, Image: item.Image, State: item.State, Health: item.Health, Replica: item.Replica,
		})
	}
	return api.ServiceObservation{
		State:      api.ServiceObservationState(observation.State),
		ObservedAt: &snapshot.ObservedAt, ExpiresAt: &snapshot.ExpiresAt,
		ProxyStatus: snapshot.ProxyStatus, ServingReleaseID: releaseID, ExpectedReplicas: &snapshot.ExpectedReplicas,
		Containers: containers,
		Replicas: &api.ServiceReplicaCounts{
			Running: counts.Running, Healthy: counts.Healthy, Starting: counts.Starting,
			Unhealthy: counts.Unhealthy, Transitional: counts.Transitional, Stopped: counts.Stopped, Failed: counts.Failed,
		},
	}
}

func unavailablePublic(count int) []api.ServiceObservation {
	result := make([]api.ServiceObservation, count)
	for index := range result {
		result[index].State = api.ServiceObservationUnavailable
	}
	return result
}
