package serviceobservation

import (
	"context"
	"strconv"

	"github.com/AlanD20/groundplane/internal/common/backingchange"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	servicerecord "github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// Backing provisioning acknowledges an Environment artifact, not a Release.
// Observe its exact owned container set and recheck that receipt after the read.
func captureBacking(
	ctx context.Context,
	releases Releases,
	service etcdstore.Versioned[servicerecord.ServiceRecord],
) (source, bool) {
	environmentID, serviceID := service.Record.EnvironmentID, service.Record.Desired.ID
	if service.Record.Desired.Adapter == "postgres" {
		return capturePostgres(ctx, releases, service)
	}
	applied, found, err := releases.GetAppliedProjectionAt(ctx, environmentID, service.ReadRevision)
	if err != nil || !found || applied.ReadRevision != service.ReadRevision || applied.Revision <= 0 ||
		applied.Revision > service.ReadRevision || applied.Record.EnvironmentID != environmentID {
		return source{}, false
	}
	artifact := &agentpb.ComposeArtifact{}
	if proto.Unmarshal(applied.Record.ComposeArtifact, artifact) != nil ||
		artifact.OwnerId != environmentID || artifact.OwnerKind != agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT {
		return source{}, false
	}
	var workload *agentpb.ComposeService
	for _, candidate := range artifact.Services {
		if candidate.ServiceId == serviceID {
			if workload != nil {
				return source{}, false
			}
			workload = candidate
		}
	}
	if workload == nil || workload.ExpectedReplicas == 0 || workload.ComposeName == "" ||
		workload.Role != agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_UNSPECIFIED {
		return source{}, false
	}
	labels := make(map[string]string, len(workload.ExpectedLabels))
	for _, label := range workload.ExpectedLabels {
		if label == nil {
			return source{}, false
		}
		if _, duplicate := labels[label.Key]; duplicate {
			return source{}, false
		}
		labels[label.Key] = label.Value
	}
	planID := labels["com.groundplane.plan-id"]
	generation, err := strconv.ParseUint(labels["com.groundplane.render-generation"], 10, 64)
	if err != nil || generation == 0 || generation != applied.Record.RenderGeneration ||
		strconv.FormatUint(generation, 10) != labels["com.groundplane.render-generation"] ||
		ids.Validate(ids.KindPlan, planID) != nil || labels["com.groundplane.managed"] != "true" ||
		labels["com.groundplane.kind"] != "service" || labels["com.groundplane.environment-id"] != environmentID ||
		labels["com.groundplane.service-id"] != serviceID || labels["com.groundplane.release-id"] != "" ||
		labels["com.groundplane.runtime-role"] != "" || labels["com.groundplane.slot"] != "" ||
		labels["com.groundplane.component-id"] != "" {
		return source{}, false
	}
	return source{
		target: &agentpb.ServiceObservationTarget{EnvironmentId: environmentID, ServiceId: serviceID,
			Workloads: []*agentpb.ServiceWorkloadObservation{{PlanId: planID, RenderGeneration: generation,
				ComposeName: workload.ComposeName}}, RuntimeRole: "backing"},
		expected: workload.ExpectedReplicas, runtimeRevision: servicerecord.ServiceRuntimeRevision(service),
		projectionRevision: applied.Revision,
		monitoringArtifact: artifact,
		monitoringVolumes:  applied.Record.Volumes,
		monitoringMounts:   applied.Record.VolumeMounts,
	}, true
}

func capturePostgres(ctx context.Context, releases Releases,
	service etcdstore.Versioned[servicerecord.ServiceRecord],
) (source, bool) {
	applied, found, err := releases.GetPostgresRuntimeAt(
		ctx,
		service.Record.EnvironmentID,
		service.Record.Desired.ID,
		service.ReadRevision,
	)
	if err != nil || !found || applied.ReadRevision != service.ReadRevision || applied.Revision <= 0 ||
		applied.Record.ServiceID != service.Record.Desired.ID || applied.Record.EnvironmentID != service.Record.EnvironmentID ||
		applied.Revision > service.ReadRevision {
		return source{}, false
	}
	artifact, workload, err := backingpostgresruntime.Select(applied.Record)
	if err != nil {
		return source{}, false
	}
	target, ok := postgresObservationTarget(applied.Record, workload)
	if !ok {
		return source{}, false
	}
	return source{target: target, expected: workload.ExpectedReplicas,
		physicalID: workload.ServiceId, backingProxy: postgresProxyTarget(applied.Record),
		runtimeRevision: servicerecord.ServiceRuntimeRevision(service), projectionRevision: applied.Revision,
		monitoringArtifact: artifact, monitoringArtifactVolumes: true}, true
}

// The runtime record is validated by Select. Each publication carries the
// installed listener identity separately from the replaceable primary.
func postgresProxyTarget(record backingpostgresruntime.Record) *agentpb.ServiceObservationTarget {
	var proxy backingchange.ManagedEndpointProxy
	switch {
	case record.Provisioning != nil && record.Provisioning.ManagedProvision != nil:
		proxy = record.Provisioning.ManagedProvision.Topology.Proxy
	case record.ManagedAdoption != nil:
		proxy = record.ManagedAdoption.ManagedAdoption.Topology.Proxy
	case record.Restore != nil && record.Restore.Restore.ManagedEndpoint != nil:
		proxy = record.Restore.Restore.ManagedEndpoint.Proxy
	case record.ManagedRollback != nil:
		proxy = record.ManagedRollback.ManagedRollback.Assignment.Original.Proxy
	case record.RuntimeChange != nil && record.RuntimeChange.RuntimeChange.ManagedEndpoint != nil:
		proxy = record.RuntimeChange.RuntimeChange.ManagedEndpoint.Proxy
	default:
		return nil
	}
	return &agentpb.ServiceObservationTarget{EnvironmentId: record.EnvironmentID, ServiceId: proxy.ServiceID,
		RuntimeRole: "backing", Workloads: []*agentpb.ServiceWorkloadObservation{{
			ComposeName: proxy.ComposeName, PlanId: proxy.AppliedPlanID, RenderGeneration: proxy.RenderGeneration,
		}}}
}

// postgresObservationTarget preserves the labels on the selected Docker
// artifact. A native rollback can restart a previously deployed singleton.
func postgresObservationTarget(
	record backingpostgresruntime.Record,
	workload *agentpb.ComposeService,
) (*agentpb.ServiceObservationTarget, bool) {
	labels := make(map[string]string, len(workload.GetExpectedLabels()))
	for _, pair := range workload.GetExpectedLabels() {
		if _, duplicate := labels[pair.GetKey()]; pair == nil || duplicate {
			return nil, false
		}
		labels[pair.Key] = pair.Value
	}
	planID := labels["com.groundplane.plan-id"]
	encodedGeneration := labels["com.groundplane.render-generation"]
	generation, err := strconv.ParseUint(encodedGeneration, 10, 64)
	if err != nil || generation == 0 || strconv.FormatUint(generation, 10) != encodedGeneration ||
		ids.Validate(ids.KindPlan, planID) != nil || workload.GetComposeName() == "" {
		return nil, false
	}
	target := &agentpb.ServiceObservationTarget{EnvironmentId: record.EnvironmentID, ServiceId: record.ServiceID,
		Workloads: []*agentpb.ServiceWorkloadObservation{
			{ComposeName: workload.ComposeName, PlanId: planID, RenderGeneration: generation},
		}}
	releaseID, role := labels["com.groundplane.release-id"], labels["com.groundplane.runtime-role"]
	switch workload.GetRole() {
	case agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_UNSPECIFIED:
		if releaseID != "" || role != "" {
			return nil, false
		}
		target.RuntimeRole = "backing"
	case agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_RECREATE_SINGLETON:
		if ids.Validate(ids.KindDeployment, releaseID) != nil || role != "singleton" ||
			record.Deployment != nil && record.DeploymentReleaseID != releaseID {
			return nil, false
		}
		target.RuntimeRole, target.ReleaseId = role, releaseID
	default:
		return nil, false
	}
	return target, true
}
