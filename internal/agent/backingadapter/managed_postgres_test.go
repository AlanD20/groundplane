package backingadapter

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestCapturedPostgresCredentialSelectsOnlyTheExactPhysicalPrimary(t *testing.T) {
	host := ids.New(ids.KindHost)
	started := time.Now().UTC().Add(-time.Minute)
	primary := &agentpb.ManagedPostgresCommandPrimary{HostId: host,
		ContainerId: strings.Repeat("a", 64), ImageId: "sha256:" + strings.Repeat("b", 64),
		ServiceId: ids.New(
			ids.KindService,
		), ProjectId: ids.New(ids.KindProject), EnvironmentId: ids.New(ids.KindEnvironment),
		PlanId: ids.New(ids.KindPlan), RenderGeneration: 2, StartedAt: timestamppb.New(started)}
	procedure := &agentpb.AdapterProcedure{AdapterKey: "postgres", AttachId: ids.New(ids.KindAttach),
		BackingServiceId: ids.New(ids.KindService), Role: "app", Database: "app", Password: []byte("example"),
		Phase:          agentpb.AdapterProcedurePhase_ADAPTER_PROCEDURE_PHASE_PROVISION,
		Authentication: agentpb.BackingAuthentication_BACKING_AUTHENTICATION_USERNAME_PASSWORD, ManagedPrimary: primary}
	labels := map[string]string{
		"com.groundplane.managed": "true", "com.groundplane.kind": "service",
		"com.groundplane.service-id": primary.ServiceId, "com.groundplane.project-id": primary.ProjectId,
		"com.groundplane.environment-id": primary.EnvironmentId, "com.groundplane.plan-id": primary.PlanId,
		"com.groundplane.render-generation": "2", "com.docker.compose.service": "gp-db-instance-" + strings.ToLower(primary.ServiceId),
	}
	docker := runner.NewFake()
	var calls int
	docker.RunFunc = func(_ context.Context, call runner.RunCmdOpts) (runner.Result, error) {
		calls++
		if !slices.Equal(call.Args[:3], []string{"container", "inspect", "--format"}) ||
			call.Args[len(call.Args)-1] != primary.ContainerId {
			t.Fatalf("credential authority used a lookup instead of inspecting the physical primary: %v", call.Args)
		}
		raw, err := json.Marshal(map[string]any{"id": primary.ContainerId, "image": primary.ImageId, "labels": labels,
			"state": map[string]any{"Running": true, "Pid": 42, "StartedAt": started}})
		return runner.Result{Stdout: raw}, err
	}
	runtime := New(docker, nil)
	if id, err := runtime.CapturedProcedureContainer(t.Context(), procedure, host); err != nil ||
		id != primary.ContainerId {
		t.Fatalf("exact physical primary did not resolve: %q, %v", id, err)
	}
	if _, err := runtime.CapturedProcedureContainer(t.Context(), procedure, ids.New(ids.KindHost)); err == nil ||
		calls != 1 {
		t.Fatal("foreign host reached Docker lookup")
	}
	started = started.Add(time.Second)
	if _, err := runtime.CapturedProcedureContainer(t.Context(), procedure, host); err == nil {
		t.Fatal("restarted process inherited the original credential authority")
	}
	started = primary.StartedAt.AsTime()
	labels["com.groundplane.service-id"] = procedure.BackingServiceId
	if _, err := runtime.CapturedProcedureContainer(t.Context(), procedure, host); err == nil {
		t.Fatal("logical service label was accepted as the captured physical primary")
	}
}
