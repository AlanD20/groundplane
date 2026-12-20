package serviceobserver

import (
	"math"
	"time"

	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/moby/moby/api/types/container"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func postgresGenerationFromInspect(
	probe *agentpb.PostgresGenerationProbe,
	observed container.InspectResponse,
) *agentpb.PostgresGenerationObservation {
	if observed.Config == nil || observed.State == nil || observed.HostConfig == nil ||
		observed.Config.Labels["com.groundplane.project-id"] != probe.ProjectId ||
		observed.Config.Labels["com.groundplane.tenant-id"] != "" ||
		observed.Config.Labels["com.docker.compose.project"] != probe.ComposeProject {
		return nil
	}
	started, err := time.Parse(time.RFC3339Nano, observed.State.StartedAt)
	restart := observed.HostConfig.RestartPolicy
	if err != nil || restart.MaximumRetryCount < 0 || uint64(restart.MaximumRetryCount) > math.MaxUint32 {
		return nil
	}
	return &agentpb.PostgresGenerationObservation{ArtifactId: probe.ArtifactId, ContainerId: observed.ID,
		LocalImageId: observed.Image, StartedAt: timestamppb.New(started.UTC()),
		RestartPolicy: string(restart.Name), MaximumRestartRetries: uint32(restart.MaximumRetryCount)}
}
