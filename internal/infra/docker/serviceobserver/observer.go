// Package serviceobserver reads only the Controller-selected serving workloads.
package serviceobserver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"sort"
	"strconv"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
)

// Engine exposes no mutation, log, exec or storage operation. The composition
// root owns its connection lifetime, including Close.
type Engine interface {
	ContainerList(context.Context, client.ContainerListOptions) (client.ContainerListResult, error)
	ContainerInspect(context.Context, string, client.ContainerInspectOptions) (client.ContainerInspectResult, error)
	ExecCreate(context.Context, string, client.ExecCreateOptions) (client.ExecCreateResult, error)
	ExecAttach(context.Context, string, client.ExecAttachOptions) (client.ExecAttachResult, error)
	ExecInspect(context.Context, string, client.ExecInspectOptions) (client.ExecInspectResult, error)
}

type Observer struct {
	engine               Engine
	provePostgresAbsence postgresAbsenceCensus
	postgresSource       *postgresReplicationSourceReader
}

func NewWithEngine(engine Engine) (*Observer, error) {
	if engine == nil {
		return nil, errs.New(errs.KindValidationFailed, "service observation engine is required")
	}
	return &Observer{engine: engine}, nil
}

func (observer *Observer) Observe(
	ctx context.Context,
	request *agentpb.ObserveServices,
) (*agentpb.ServiceObservationResult, error) {
	if ctx == nil || observer == nil || observer.engine == nil {
		return nil, errs.New(errs.KindInternal, "service observer is not configured")
	}
	if err := serviceobservation.ValidateRequest(request); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, serviceobservation.Timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	listed, err := observer.engine.ContainerList(ctx, client.ContainerListOptions{
		All: true,
		// One extra row detects truncation; it is never inspected or counted.
		Limit:   serviceobservation.MaximumContainers + 1,
		Filters: client.Filters{}.Add("label", "com.groundplane.environment-id="+request.Targets[0].EnvironmentId),
	})
	if contextErr := ctx.Err(); contextErr != nil {
		return nil, contextErr
	}
	if err != nil {
		return nil, errs.Wrap(errs.KindStorageUnavailable, err)
	}
	if len(listed.Items) > serviceobservation.MaximumContainers {
		return nil, errs.New(errs.KindResourceInUse, "service observation container limit exceeded")
	}
	result := &agentpb.ServiceObservationResult{RequestId: request.RequestId}
	for _, target := range request.Targets {
		row, observeErr := observer.observeTarget(ctx, target, listed.Items)
		if observeErr != nil {
			return nil, observeErr
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if row.GetUnavailable() && serviceobservation.BackingGenerationProbe(target).GetAbsenceScope() != nil &&
			observer.provePostgresAbsence != nil {
			observer.observePostgresAbsence(ctx, target, row)
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		result.Observations = append(result.Observations, row)
	}
	return result, nil
}

func (observer *Observer) observeTarget(
	ctx context.Context,
	target *agentpb.ServiceObservationTarget,
	candidates []container.Summary,
) (*agentpb.ServiceObservationRow, error) {
	row := &agentpb.ServiceObservationRow{
		ServiceId: target.ServiceId, ReleaseId: target.ReleaseId,
		Outcome: &agentpb.ServiceObservationRow_Unavailable{Unavailable: true},
	}
	counts := &agentpb.ServiceReplicaCounts{}
	probe := serviceobservation.BackingGenerationProbe(target)
	var generation *agentpb.PostgresGenerationObservation
	containers := make([]*agentpb.ServiceContainerObservation, 0)
	seenIDs := make(map[string]bool)
	seenReplicas := make(map[uint64]bool)
	for _, candidate := range candidates {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !serviceobservation.SelectsWorkload(candidate.Labels, target) {
			continue
		}
		replica, valid := serviceobservation.WorkloadReplica(candidate.Labels, target)
		postgresVersions := target.GetDatabaseProbe().GetAuthority().GetRestore().GetPostgres() != nil
		pinnedPostgres := target.GetPostgresGenerationProbe().GetContainerId()
		if !valid && (postgresVersions || pinnedPostgres != "" && pinnedPostgres != candidate.ID) &&
			target.RuntimeRole == "backing" && len(target.Workloads) == 1 && candidate.State == container.StateExited {
			// Restore and rollback retain fenced containers under the same Service.
			retained, err := observer.isFencedBackingGeneration(ctx, candidate, target)
			if err != nil {
				return nil, err
			}
			if retained {
				continue
			}
		}
		if !valid || candidate.ID == "" || seenIDs[candidate.ID] || seenReplicas[replica] {
			return row, nil
		}
		seenIDs[candidate.ID], seenReplicas[replica] = true, true
		inspected, err := observer.engine.ContainerInspect(ctx, candidate.ID, client.ContainerInspectOptions{})
		if contextErr := ctx.Err(); contextErr != nil {
			return nil, contextErr
		}
		if err != nil || inspected.Container.ID != candidate.ID || inspected.Container.Config == nil {
			return row, nil
		}
		actualReplica, valid := serviceobservation.WorkloadReplica(inspected.Container.Config.Labels, target)
		if !valid || actualReplica != replica || !countState(counts, inspected.Container.State) {
			return row, nil
		}
		if probe != nil {
			generation = postgresGenerationFromInspect(probe, inspected.Container)
			if generation == nil || replica != 1 {
				return row, nil
			}
			if probe.GetReplicationSource() != nil {
				generation.ReplicationSource = observer.observePostgresReplicationSource(
					ctx,
					target,
					inspected.Container,
					generation,
				)
			}
			if !serviceobservation.PostgresGenerationMatches(probe, generation) {
				return row, nil
			}
		}
		name := strings.TrimPrefix(inspected.Container.Name, "/")
		if name == "" {
			name = candidate.ID
		}
		health := "none"
		if inspected.Container.State.Health != nil {
			health = string(inspected.Container.State.Health.Status)
		}
		containers = append(containers, &agentpb.ServiceContainerObservation{
			Id: candidate.ID, Name: name, Image: inspected.Container.Config.Image,
			State: string(inspected.Container.State.Status), Health: health, Replica: uint32(replica),
		})
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if probe != nil && (generation == nil || len(containers) != 1) {
		return row, nil
	}
	if target.ProxyComposeName != "" {
		proxyState, valid := observer.observeProxy(ctx, target, candidates)
		if !valid {
			return row, nil
		}
		row.ProxyState = proxyState
	}
	row.Outcome = &agentpb.ServiceObservationRow_Replicas{Replicas: counts}
	row.Containers = containers
	if target.GetMysqlGenerationProbe() != nil {
		row.MysqlGeneration = generation
	} else {
		row.PostgresGeneration = generation
	}
	sort.Slice(row.Containers, func(left, right int) bool {
		return row.Containers[left].Replica < row.Containers[right].Replica
	})
	return row, nil
}

func (observer *Observer) isFencedBackingGeneration(ctx context.Context, candidate container.Summary,
	target *agentpb.ServiceObservationTarget,
) (bool, error) {
	if candidate.ID == "" {
		return false, nil
	}
	result, err := observer.engine.ContainerInspect(ctx, candidate.ID, client.ContainerInspectOptions{})
	if err != nil {
		return false, ctx.Err()
	}
	actual := result.Container
	if actual.ID != candidate.ID || actual.Config == nil || actual.HostConfig == nil || actual.State == nil ||
		actual.NetworkSettings == nil || !serviceobservation.SelectsWorkload(actual.Config.Labels, target) ||
		actual.State.Status != container.StateExited || actual.State.Running || actual.State.Restarting ||
		actual.State.Pid != 0 || actual.State.ExitCode != 0 || actual.State.Error != "" ||
		actual.State.Paused || actual.State.Dead || actual.State.OOMKilled ||
		actual.HostConfig.RestartPolicy.Name != container.RestartPolicyDisabled ||
		actual.HostConfig.RestartPolicy.MaximumRetryCount != 0 ||
		actual.NetworkSettings.SandboxID != "" || actual.NetworkSettings.SandboxKey != "" {
		return false, nil
	}
	labels := actual.Config.Labels
	selected := target.Workloads[0]
	planID := labels["com.groundplane.plan-id"]
	renderLabel := labels["com.groundplane.render-generation"]
	render, err := strconv.ParseUint(renderLabel, 10, 64)
	if err != nil || render == 0 || render >= selected.RenderGeneration && !retiredPostgresCandidate(actual, target) ||
		strconv.FormatUint(render, 10) != renderLabel ||
		planID == selected.PlanId ||
		ids.Validate(ids.KindPlan, planID) != nil ||
		labels["com.docker.compose.project"] != "gp-"+strings.ToLower(target.EnvironmentId) ||
		labels["com.docker.compose.container-number"] != "1" ||
		labels["com.docker.compose.oneoff"] != "False" {
		return false, nil
	}
	for _, endpoint := range actual.NetworkSettings.Networks {
		if endpoint == nil || endpoint.EndpointID != "" {
			return false, nil
		}
	}
	return true, nil
}

// Rollback restores an earlier generation. A subsequent change can reuse
// the discarded generation number, but never its volume or plan identity.
// The caller also verifies the stopped container's full restart and network fence.
func retiredPostgresCandidate(actual container.InspectResponse, target *agentpb.ServiceObservationTarget) bool {
	probe := target.GetPostgresGenerationProbe()
	if probe.GetContainerId() == "" || probe.ContainerId == actual.ID {
		return false
	}
	labels := actual.Config.Labels
	name := labels["com.docker.compose.service"]
	suffix, ok := strings.CutPrefix(name, "instance-db-vol_")
	return ok && ids.Validate(ids.KindVolume, "vol_"+strings.ToUpper(suffix)) == nil &&
		name == strings.ToLower(name) && name != target.Workloads[0].ComposeName &&
		labels["com.groundplane.project-id"] == probe.ProjectId &&
		actual.Name == "/"+probe.ComposeProject+"-"+name+"-1"
}

func (observer *Observer) observeProxy(
	ctx context.Context,
	target *agentpb.ServiceObservationTarget,
	candidates []container.Summary,
) (agentpb.ServiceProxyObservationState, bool) {
	containerID := ""
	for _, candidate := range candidates {
		if !proxyCandidate(candidate.Labels, target) {
			continue
		}
		if candidate.ID == "" || containerID != "" || !proxyIdentity(candidate.Labels, target) {
			return agentpb.ServiceProxyObservationState_SERVICE_PROXY_OBSERVATION_STATE_UNSPECIFIED, false
		}
		containerID = candidate.ID
	}
	if containerID == "" {
		return agentpb.ServiceProxyObservationState_SERVICE_PROXY_OBSERVATION_STATE_MISSING, true
	}
	inspected, err := observer.engine.ContainerInspect(ctx, containerID, client.ContainerInspectOptions{})
	if contextErr := ctx.Err(); contextErr != nil {
		return agentpb.ServiceProxyObservationState_SERVICE_PROXY_OBSERVATION_STATE_UNSPECIFIED, false
	}
	if err != nil || inspected.Container.ID != containerID || inspected.Container.Config == nil ||
		!proxyIdentity(inspected.Container.Config.Labels, target) {
		return agentpb.ServiceProxyObservationState_SERVICE_PROXY_OBSERVATION_STATE_UNSPECIFIED, false
	}
	proxyCounts := &agentpb.ServiceReplicaCounts{}
	if !countState(proxyCounts, inspected.Container.State) {
		return agentpb.ServiceProxyObservationState_SERVICE_PROXY_OBSERVATION_STATE_UNSPECIFIED, false
	}
	if inspected.Container.State.Status != container.StateRunning {
		return agentpb.ServiceProxyObservationState_SERVICE_PROXY_OBSERVATION_STATE_STOPPED, true
	}
	networkID := ""
	if target.ProxyAddress != "" {
		networkID = proxyNetworkAt(inspected.Container, target.ProxyAddress)
		if networkID == "" {
			return agentpb.ServiceProxyObservationState_SERVICE_PROXY_OBSERVATION_STATE_CONFIG_MISMATCH, true
		}
	}
	matching, valid := observer.proxyConfigMatches(
		ctx,
		containerID,
		target.ProxyImplementation,
		target.ProxyConfigSha256,
	)
	if !valid {
		return agentpb.ServiceProxyObservationState_SERVICE_PROXY_OBSERVATION_STATE_UNSPECIFIED, false
	}
	if !matching {
		return agentpb.ServiceProxyObservationState_SERVICE_PROXY_OBSERVATION_STATE_CONFIG_MISMATCH, true
	}
	if networkID != "" && !observer.sameProxyOwner(ctx, inspected.Container, target, networkID) {
		return agentpb.ServiceProxyObservationState_SERVICE_PROXY_OBSERVATION_STATE_UNSPECIFIED, false
	}
	return agentpb.ServiceProxyObservationState_SERVICE_PROXY_OBSERVATION_STATE_MATCHING, true
}

func proxyNetworkAt(proxy container.InspectResponse, address string) string {
	if proxy.NetworkSettings == nil {
		return ""
	}
	var resolved string
	for _, endpoint := range proxy.NetworkSettings.Networks {
		if endpoint != nil && endpoint.NetworkID != "" && endpoint.IPAddress.String() == address {
			if resolved != "" {
				return ""
			}
			resolved = endpoint.NetworkID
		}
	}
	return resolved
}

func (observer *Observer) sameProxyOwner(ctx context.Context, before container.InspectResponse,
	target *agentpb.ServiceObservationTarget, networkID string,
) bool {
	seen, err := observer.engine.ContainerInspect(ctx, before.ID, client.ContainerInspectOptions{})
	after := seen.Container
	return err == nil && ctx.Err() == nil && after.ID == before.ID && after.Config != nil &&
		proxyIdentity(
			after.Config.Labels,
			target,
		) && after.State != nil && after.State.Status == container.StateRunning &&
		before.State.Pid > 0 && before.State.StartedAt != "" &&
		before.State.Pid == after.State.Pid && before.State.StartedAt == after.State.StartedAt &&
		proxyNetworkAt(after, target.ProxyAddress) == networkID
}

func (observer *Observer) proxyConfigMatches(ctx context.Context, containerID string,
	implementation agentpb.ServiceProxyImplementation, expected []byte,
) (bool, bool) {
	selected, err := executionplan.OpenProxyImplementation(implementation)
	if err != nil {
		return false, false
	}
	command := []string{"wget", "-q", "-T", "4", "-t", "1", "-O", "-", "http://127.0.0.1:2019/config/"}
	maximumBytes := executionplan.MaximumArtifactYAMLBytes
	if selected == serviceproxy.Envoy {
		command = []string{"sh", "-ec", serviceproxy.EnvoyObservation}
		maximumBytes = serviceproxy.MaximumObservationBytes
	}
	tty := selected == serviceproxy.Caddy
	created, err := observer.engine.ExecCreate(ctx, containerID, client.ExecCreateOptions{
		TTY: tty, AttachStdout: true,
		Cmd: command,
	})
	if err != nil || created.ID == "" {
		return false, false
	}
	attached, err := observer.engine.ExecAttach(ctx, created.ID, client.ExecAttachOptions{TTY: tty})
	if err != nil || attached.Conn == nil {
		return false, false
	}
	defer attached.Close()
	if attached.Reader == nil {
		return false, false
	}
	stopClose := context.AfterFunc(ctx, attached.Close)
	defer stopClose()
	deadline, ok := ctx.Deadline()
	if !ok || attached.Conn.SetReadDeadline(deadline) != nil {
		return false, false
	}
	observed, err := readProxyObservation(attached.Reader, tty, maximumBytes)
	if err != nil || len(observed) == 0 || len(observed) > maximumBytes || ctx.Err() != nil {
		return false, false
	}
	finished, err := observer.engine.ExecInspect(ctx, created.ID, client.ExecInspectOptions{})
	if err != nil || finished.ID != created.ID || finished.ContainerID != containerID ||
		finished.Running || finished.ExitCode != 0 {
		return false, false
	}
	if selected == serviceproxy.Envoy {
		matching, err := serviceproxy.VerifyEnvoyObservation(observed, expected)
		return matching, err == nil
	}
	canonical, err := serviceproxy.NormalizeCaddyObservation(observed)
	if err != nil {
		return false, false
	}
	digest := sha256.Sum256(canonical)
	return bytes.Equal(digest[:], expected), true
}

func proxyCandidate(labels map[string]string, target *agentpb.ServiceObservationTarget) bool {
	return labels["com.groundplane.managed"] == "true" && labels["com.groundplane.kind"] == "service" &&
		labels["com.groundplane.component-id"] == "" &&
		labels["com.groundplane.environment-id"] == target.EnvironmentId &&
		labels["com.groundplane.service-id"] == target.ServiceId &&
		labels["com.groundplane.release-id"] == "" && labels["com.groundplane.runtime-role"] == "proxy" &&
		labels["com.groundplane.slot"] == "" && labels["com.docker.compose.oneoff"] != "True"
}

func proxyIdentity(labels map[string]string, target *agentpb.ServiceObservationTarget) bool {
	return proxyCandidate(labels, target) && labels["com.groundplane.plan-id"] == target.ProxyPlanId &&
		labels["com.groundplane.render-generation"] == strconv.FormatUint(target.ProxyRenderGeneration, 10) &&
		labels["com.docker.compose.service"] == target.ProxyComposeName &&
		labels["com.docker.compose.container-number"] == "1" && labels["com.docker.compose.oneoff"] == "False"
}
