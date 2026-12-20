package serviceobserver

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/moby/moby/api/types/container"
	"google.golang.org/protobuf/proto"
)

func TestObserveMySQLGenerationAndAbsenceRequireExactEngineBranch(t *testing.T) {
	request := readRequest()
	target := request.Targets[0]
	target.RuntimeRole, target.ReleaseId, target.Slot = "backing", "", ""
	incumbent, image := strings.Repeat("a", 64), "sha256:"+strings.Repeat("b", 64)
	probe := &agentpb.PostgresGenerationProbe{ArtifactId: ids.New(ids.KindConfig), ProjectId: ids.New(ids.KindProject),
		ComposeProject: "gp-backing-exact", ContainerId: incumbent, LocalImageId: image,
		AbsenceScope: &agentpb.PostgresAbsenceScope{ConsumerNetworkId: ids.New(ids.KindNetwork),
			RetainedVolumeId: ids.New(ids.KindVolume), RetainedVolumeKey: "mysql-data"}}
	target.MysqlGenerationProbe = probe
	target.PostgresGenerationProbe = proto.CloneOf(probe)
	if serviceobservation.ValidateRequest(request) == nil {
		t.Fatal("approved an ambiguous PostgreSQL and MySQL probe")
	}
	target.PostgresGenerationProbe = nil
	if serviceobservation.ValidateTarget(target) == nil {
		t.Fatal("approved a specialized MySQL probe through ordinary reusable workload reads")
	}
	labels := readLabels(target, 1)
	delete(labels, "com.groundplane.runtime-role")
	labels["com.groundplane.project-id"], labels["com.docker.compose.project"] = probe.ProjectId, probe.ComposeProject
	boot := time.Date(2026, 8, 24, 12, 0, 0, 123, time.UTC)
	engine := &readEngine{}
	engine.add(incumbent, labels, &container.State{
		Status: container.StateRunning, Running: true, StartedAt: boot.Format(time.RFC3339Nano),
	})
	item := engine.inspects[incumbent]
	item.Container.Image, item.Container.Config.Image = image, "mysql:8.4"
	item.Container.HostConfig = &container.HostConfig{RestartPolicy: container.RestartPolicy{Name: "unless-stopped"}}
	engine.inspects[incumbent] = item
	live := runRead(t, engine, request)
	if got := live.Observations[0].GetMysqlGeneration(); got.GetContainerId() != incumbent ||
		got.GetLocalImageId() != image || !got.GetStartedAt().AsTime().Equal(boot) {
		t.Fatal("MySQL probe did not carry exact live Docker generation")
	}
	row := live.Observations[0]
	row.PostgresGeneration, row.MysqlGeneration = row.MysqlGeneration, nil
	if serviceobservation.ValidateResult(request, live) == nil {
		t.Fatal("accepted PostgreSQL evidence for a MySQL observation")
	}
	observer, err := NewWithEngine(&readEngine{})
	if err != nil {
		t.Fatal(err)
	}
	censusErr := errors.New("retained volume read unavailable")
	observer.provePostgresAbsence = func(_ context.Context, input backingfence.AbsenceTarget) (backingfence.AbsenceReceipt, error) {
		if input.ProjectID != probe.ProjectId || input.PriorContainerID != incumbent ||
			input.ConsumerNetwork.ID != probe.GetAbsenceScope().
				GetConsumerNetworkId() ||
			len(input.RetainedVolumes) != 1 ||
			input.RetainedVolumes[0].ID != probe.GetAbsenceScope().GetRetainedVolumeId() {
			t.Fatal("MySQL census lost exact retained scope")
		}
		return backingfence.AbsenceReceipt{
			ProjectID:         input.ProjectID,
			EnvironmentID:     input.EnvironmentID,
			ServiceID:         input.ServiceID,
			PriorContainerID:  input.PriorContainerID,
			ConsumerNetworkID: input.ConsumerNetwork.ID,
			ConsumerDockerID:  strings.Repeat("c", 64),
		}, censusErr
	}
	read := func() *agentpb.ServiceObservationRow {
		t.Helper()
		result, err := observer.Observe(t.Context(), request)
		if err != nil || serviceobservation.ValidateResult(request, result) != nil {
			t.Fatalf("invalid MySQL census response: %v", err)
		}
		return result.Observations[0]
	}
	if failed := read(); !failed.GetUnavailable() || failed.GetMysqlAbsence() != nil {
		t.Fatal("failed census authorized absence")
	}
	censusErr = nil
	if absent := read(); absent.GetMysqlAbsence().GetPriorContainerId() != incumbent ||
		absent.GetPostgresAbsence() != nil || absent.GetMysqlGeneration() != nil {
		t.Fatal("positive scoped census lost its MySQL discriminator")
	}
}
