package serviceobserver

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestObserveMissingPostgresRequiresPositiveScopedCensus(t *testing.T) {
	request := readRequest()
	target := request.Targets[0]
	target.RuntimeRole, target.ReleaseId, target.Slot = "backing", "", ""
	expectedDockerID := strings.Repeat("c", 64)
	probe := &agentpb.PostgresGenerationProbe{ArtifactId: ids.New(ids.KindConfig), ProjectId: ids.New(ids.KindProject),
		ComposeProject: "gp-backing-exact", ContainerId: strings.Repeat("b", 64), LocalImageId: "sha256:" + strings.Repeat("a", 64),
		AbsenceScope: &agentpb.PostgresAbsenceScope{ConsumerNetworkId: ids.New(ids.KindNetwork),
			RetainedVolumeId: ids.New(ids.KindVolume), RetainedVolumeKey: "postgres-data"}}
	target.PostgresGenerationProbe = probe
	observer, err := NewWithEngine(&readEngine{})
	if err != nil {
		t.Fatal(err)
	}
	censusErr := errors.New("volume list unavailable")
	observer.provePostgresAbsence = func(_ context.Context, input backingfence.AbsenceTarget) (backingfence.AbsenceReceipt, error) {
		if input.ProjectID != probe.ProjectId || input.EnvironmentID != target.EnvironmentId ||
			input.ServiceID != target.ServiceId ||
			input.PriorContainerID != probe.ContainerId ||
			input.ConsumerNetwork.ID != probe.AbsenceScope.ConsumerNetworkId ||
			len(input.RetainedVolumes) != 1 ||
			input.RetainedVolumes[0].ID != probe.AbsenceScope.RetainedVolumeId ||
			input.RetainedVolumes[0].Key != probe.AbsenceScope.RetainedVolumeKey ||
			input.Candidate != nil {
			t.Fatalf("unexpected census scope: %+v", input)
		}
		return backingfence.AbsenceReceipt{
			ProjectID:         input.ProjectID,
			EnvironmentID:     input.EnvironmentID,
			ServiceID:         input.ServiceID,
			PriorContainerID:  input.PriorContainerID,
			ConsumerNetworkID: input.ConsumerNetwork.ID,
			ConsumerDockerID:  expectedDockerID,
		}, censusErr
	}
	observe := func() *agentpb.ServiceObservationResult {
		result, err := observer.Observe(t.Context(), request)
		if err != nil {
			t.Fatal(err)
		}
		if err := serviceobservation.ValidateResult(request, result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	if row := observe().Observations[0]; !row.GetUnavailable() || row.GetPostgresAbsence() != nil {
		t.Fatal("absence was reported through a failed independent census")
	}
	censusErr = nil
	result := observe()
	if row := result.Observations[0]; row.GetPostgresAbsence().GetConsumerDockerId() != expectedDockerID ||
		row.GetPostgresGeneration() != nil || len(row.GetContainers()) != 0 {
		t.Fatal("missing-primary result did not carry an exclusive positive census")
	}
	changed := proto.CloneOf(result)
	changed.Observations[0].PostgresAbsence.Scope.RetainedVolumeKey = "other-data"
	if serviceobservation.ValidateResult(request, changed) == nil {
		t.Fatal("an absence result for another retained volume passed the transport check")
	}
}
