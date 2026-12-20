package serviceobserver

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/moby/moby/api/types/container"
	"google.golang.org/protobuf/proto"
)

func TestObserveExactPostgresGenerationFromDockerInspect(t *testing.T) {
	request := readRequest()
	target := request.Targets[0]
	target.ReleaseId, target.RuntimeRole, target.Slot = "", "backing", ""
	incumbent, image := strings.Repeat("a", 64), "sha256:"+strings.Repeat("b", 64)
	probe := &agentpb.PostgresGenerationProbe{
		ArtifactId: "cfg_01ARZ3NDEKTSV4RRFFQ69G5FAV", ProjectId: "prj_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		ComposeProject: "gp-" + strings.ToLower(target.EnvironmentId), ContainerId: incumbent, LocalImageId: image,
	}
	target.PostgresGenerationProbe = probe
	labels := readLabels(target, 1)
	delete(labels, "com.groundplane.runtime-role")
	labels["com.groundplane.project-id"] = probe.ProjectId
	labels["com.docker.compose.project"] = probe.ComposeProject
	boot := time.Date(2026, 8, 24, 12, 0, 0, 123, time.UTC)
	engine := &readEngine{}
	engine.add(incumbent, labels, &container.State{
		Status: container.StateRunning, Running: true, StartedAt: boot.Format(time.RFC3339Nano),
	})
	item := engine.inspects[incumbent]
	item.Container.Image = image
	// The requested image name may be a registry selector; Docker's actual
	// local content identity is the top-level Image field.
	item.Container.Config.Image = "postgres:16-alpine"
	item.Container.HostConfig = &container.HostConfig{RestartPolicy: container.RestartPolicy{
		Name: container.RestartPolicyOnFailure, MaximumRetryCount: 3,
	}}
	engine.inspects[incumbent] = item
	result := runRead(t, engine, request)
	proof := result.Observations[0].GetPostgresGeneration()
	if proof == nil || !proof.StartedAt.AsTime().Equal(boot) || proof.LocalImageId != image ||
		proof.ContainerId != incumbent || proof.RestartPolicy != "on-failure" || proof.MaximumRestartRetries != 3 {
		t.Fatalf("Docker runtime generation missing or changed: %v", proof)
	}
	if serviceobservation.ValidateTarget(target) == nil {
		t.Fatal("generation-specific request was accepted as an ordinary reusable workload target")
	}
	replayed := proto.CloneOf(result)
	replayed.Observations[0].PostgresGeneration.ArtifactId = "cfg_01ARZ3NDEKTSV4RRFFQ69G5FAW"
	if serviceobservation.ValidateResult(request, replayed) == nil {
		t.Fatal("accepted a response bound to a different applied artifact")
	}
	// After rollback, a newer fenced candidate must not obscure the live
	// generation. Enabling restart on that same candidate invalidates the proof.
	retired := strings.Repeat("c", 64)
	labels["com.groundplane.plan-id"] = "plan_01ARZ3NDEKTSV4RRFFQ69G5FAW"
	labels["com.groundplane.render-generation"] = "4"
	labels["com.docker.compose.service"] = "instance-db-vol_01arz3ndektsv4rrffq69g5faw"
	engine.add(retired, labels, &container.State{Status: container.StateExited})
	engine.listed[1].State = container.StateExited
	old := engine.inspects[retired]
	old.Container.Name = "/" + probe.ComposeProject + "-" + labels["com.docker.compose.service"] + "-1"
	old.Container.NetworkSettings = &container.NetworkSettings{}
	old.Container.HostConfig = &container.HostConfig{
		RestartPolicy: container.RestartPolicy{Name: container.RestartPolicyDisabled},
	}
	engine.inspects[retired] = old
	if got := runRead(t, engine, request).Observations[0].GetPostgresGeneration(); !proto.Equal(got, proof) {
		t.Fatal("fenced replacement obscured the rolled-back primary")
	}
	old.Container.HostConfig.RestartPolicy.Name = container.RestartPolicyAlways
	if !runRead(t, engine, request).Observations[0].GetUnavailable() {
		t.Fatal("ignored a replacement that can restart")
	}
	engine.listed = engine.listed[:1]
	item.Container.Config.Labels["com.docker.compose.project"] = "other-project"
	if seen := runRead(t, engine, request).Observations[0]; !seen.GetUnavailable() ||
		seen.GetPostgresGeneration() != nil {
		t.Fatal("accepted a container outside the exact applied Compose project")
	}
	item.Container.Config.Labels["com.docker.compose.project"] = probe.ComposeProject
	item.Container.State.StartedAt = "0001-01-01T00:00:00Z"
	if seen := runRead(t, engine, request).Observations[0]; !seen.GetUnavailable() ||
		seen.GetPostgresGeneration() != nil {
		t.Fatal("accepted the missing boot identity of an unstarted container")
	}
}
