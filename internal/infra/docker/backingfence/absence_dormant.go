package backingfence

import (
	"context"
	"encoding/hex"
	"net/netip"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

// DormantCandidate identifies only the independently verified Direct candidate.
// The caller binds this to the accepted candidate receipt and must recheck the
// sealed candidate configuration and filesystem inode under its lifecycle claim.
type DormantCandidate struct {
	ContainerID      string
	ImageID          string
	ComposeName      string
	AppliedPlanID    string
	RenderGeneration uint64
	ConfigSHA256     [32]byte
	Volume           AbsenceVolume
}

// ProveDirectAbsence permits one exact never-started PostgreSQL candidate in
// the census. Its configured network must have no operational attachment.
func (executor *Executor) ProveDirectAbsence(
	ctx context.Context,
	target AbsenceTarget,
	dormant DormantCandidate,
) (AbsenceReceipt, error) {
	if !validDirectCensusCandidate(target, dormant) {
		return AbsenceReceipt{}, invalidDormantCandidateCensus()
	}
	return executor.proveAbsence(ctx, target, nil, &directCensusCandidate{DormantCandidate: dormant})
}

type DirectStartedCandidate struct {
	DormantCandidate
	StartedAt  time.Time
	NetworkID  string
	EndpointID string
	Address    netip.Addr
}

type directCensusCandidate struct {
	DormantCandidate
	started        *DirectStartedCandidate
	observerID     string
	mysql          *mysqlCensusSource
	mysqlPrior     *mysqlPresentOriginal
	mysqlConsumers []executionplan.MySQLFenceConsumer
}

func (executor *Executor) proveDirectOnlyCandidate(
	ctx context.Context,
	target AbsenceTarget,
	candidate DirectStartedCandidate,
	observerID string,
) (AbsenceReceipt, error) {
	if !validDirectCensusCandidate(target, candidate.DormantCandidate) || candidate.StartedAt.IsZero() ||
		!lowerHexID(
			candidate.NetworkID,
		) || !lowerHexID(candidate.EndpointID) || !candidate.Address.Is4() || !candidate.Address.IsGlobalUnicast() ||
		target.ConsumerNetwork.DockerID != "" && target.ConsumerNetwork.DockerID != candidate.NetworkID {
		return AbsenceReceipt{}, invalidDormantCandidateCensus()
	}
	return executor.proveAbsence(
		ctx,
		target,
		nil,
		&directCensusCandidate{
			DormantCandidate: candidate.DormantCandidate,
			started:          &candidate,
			observerID:       observerID,
		},
	)
}

func validDirectCensusCandidate(target AbsenceTarget, dormant DormantCandidate) bool {
	if target.PrivateNetwork != (AbsenceNetwork{}) || target.Candidate != nil ||
		dormant.ContainerID == target.PriorContainerID ||
		!lowerHexID(dormant.ContainerID) ||
		!workloadimage.LocalIDValid(dormant.ImageID) ||
		!validComposeKey(dormant.ComposeName) ||
		ids.Validate(ids.KindPlan, dormant.AppliedPlanID) != nil ||
		dormant.RenderGeneration == 0 ||
		dormant.ConfigSHA256 == ([32]byte{}) ||
		ids.Validate(ids.KindVolume, dormant.Volume.ID) != nil ||
		!validComposeKey(dormant.Volume.Key) {
		return false
	}
	return true
}

func (executor *Executor) attestDirectCandidate(ctx context.Context, owner AbsenceTarget, direct directCensusCandidate,
	consumer network.Inspect, volumeDir string,
) error {
	candidate := direct.DormantCandidate
	if _, active := consumer.Containers[candidate.ContainerID]; active != (direct.started != nil) || consumer.ID == "" {
		return invalidDormantCandidateCensus()
	}
	result, err := executor.docker.ContainerInspect(ctx, candidate.ContainerID, client.ContainerInspectOptions{})
	if err != nil {
		return censusConflict("dormant database candidate could not be inspected", err)
	}
	entry := result.Container
	engine := Postgres
	if direct.mysql != nil {
		engine = MySQL
		if len(entry.Mounts) != 1 || entry.RestartCount != 0 || entry.HostConfig == nil || entry.HostConfig.Privileged {
			return invalidMySQLAbsenceCensus()
		}
	}
	target := Target{Engine: engine, ContainerID: candidate.ContainerID, ImageID: candidate.ImageID,
		ProjectID: owner.ProjectID, EnvironmentID: owner.EnvironmentID, ServiceID: owner.ServiceID,
		ComposeName: candidate.ComposeName, AppliedPlanID: candidate.AppliedPlanID, RenderGeneration: candidate.RenderGeneration,
		DataVolumeID: candidate.Volume.ID, DataVolumeKey: candidate.Volume.Key}
	if entry.ID != candidate.ContainerID || entry.Image != candidate.ImageID || entry.Config == nil ||
		entry.HostConfig == nil ||
		entry.Config.Labels["com.docker.compose.config-hash"] != hex.EncodeToString(candidate.ConfigSHA256[:]) ||
		!sameRuntimeLabels(entry.Config.Labels, target) {
		return invalidDormantCandidateCensus()
	}
	if direct.started == nil {
		if !neverStartedDormantCandidate(entry.State) || !inactiveDormantCandidateNetwork(entry, consumer) {
			return invalidDormantCandidateCensus()
		}
	} else if !activeDirectCandidate(entry, consumer, *direct.started, owner.ServiceID) {
		return invalidDormantCandidateCensus()
	}
	return executor.inspectVolume(ctx, target, volumeDir, entry.Mounts)
}

func activeDirectCandidate(
	entry container.InspectResponse,
	consumer network.Inspect,
	candidate DirectStartedCandidate,
	serviceID string,
) bool {
	return activeDirectRuntime(entry, consumer, candidate, serviceID, time.Time{})
}

func activeDirectRuntime(entry container.InspectResponse, consumer network.Inspect, candidate DirectStartedCandidate,
	serviceID string, priorFinish time.Time,
) bool {
	state, settings := entry.State, entry.NetworkSettings
	if state == nil || settings == nil || state.Status != container.StateRunning || !state.Running || state.Paused ||
		state.Restarting ||
		state.Dead ||
		state.OOMKilled ||
		state.Pid <= 0 ||
		state.ExitCode != 0 ||
		state.Error != "" ||
		entry.RestartCount != 0 ||
		consumer.ID != candidate.NetworkID ||
		len(settings.Networks) != 1 ||
		string(entry.HostConfig.NetworkMode) != consumer.Name ||
		entry.HostConfig.PublishAllPorts ||
		len(entry.HostConfig.PortBindings) != 0 {
		return false
	}
	if !directRuntimeEpochMatches(state, candidate.StartedAt, priorFinish) {
		return false
	}
	endpoint := settings.Networks[consumer.Name]
	resource, attached := consumer.Containers[candidate.ContainerID]
	if endpoint == nil || endpoint.NetworkID != candidate.NetworkID || endpoint.EndpointID != candidate.EndpointID ||
		endpoint.IPAddress != candidate.Address ||
		!slices.Contains(endpoint.Aliases, backingendpoint.New(serviceID)) ||
		!attached ||
		resource.EndpointID != candidate.EndpointID ||
		resource.IPv4Address.Addr() != candidate.Address {
		return false
	}
	for _, bindings := range settings.Ports {
		if len(bindings) != 0 {
			return false
		}
	}
	return true
}

func directRuntimeEpochMatches(state *container.State, expectedStart, priorFinish time.Time) bool {
	started, startErr := time.Parse(time.RFC3339Nano, state.StartedAt)
	finished, finishErr := time.Parse(time.RFC3339Nano, state.FinishedAt)
	if startErr != nil || finishErr != nil || !started.Equal(expectedStart) {
		return false
	}
	// Docker may retain the prior stop timestamp when starting an existing
	// container. A never-started candidate still requires an empty history.
	return finished.IsZero() || !priorFinish.IsZero() && finished.Equal(priorFinish) && finished.Before(started)
}

func neverStartedDormantCandidate(state *container.State) bool {
	if state == nil || state.Status != container.StateCreated || state.Running || state.Paused || state.Restarting ||
		state.Dead ||
		state.OOMKilled ||
		state.Pid != 0 ||
		state.ExitCode != 0 ||
		state.Error != "" {
		return false
	}
	started, startErr := time.Parse(time.RFC3339Nano, state.StartedAt)
	finished, finishErr := time.Parse(time.RFC3339Nano, state.FinishedAt)
	return startErr == nil && finishErr == nil && started.IsZero() && finished.IsZero()
}

func inactiveDormantCandidateNetwork(entry container.InspectResponse, consumer network.Inspect) bool {
	settings := entry.NetworkSettings
	if settings == nil || settings.SandboxID != "" || settings.SandboxKey != "" || len(settings.Networks) > 1 ||
		string(
			entry.HostConfig.NetworkMode,
		) != consumer.Name || entry.HostConfig.PublishAllPorts || len(entry.HostConfig.PortBindings) != 0 {
		return false
	}
	for name, endpoint := range settings.Networks {
		if name != consumer.Name || endpoint == nil || endpoint.NetworkID != "" && endpoint.NetworkID != consumer.ID ||
			endpoint.EndpointID != "" || endpoint.Gateway.IsValid() || endpoint.IPAddress.IsValid() || endpoint.IPv6Gateway.IsValid() ||
			endpoint.GlobalIPv6Address.IsValid() {
			return false
		}
	}
	for _, bindings := range settings.Ports {
		if len(bindings) != 0 {
			return false
		}
	}
	return true
}

func invalidDormantCandidateCensus() error {
	return errs.New(errs.KindStateConflict, "database absence census found a changed or active dormant candidate")
}
