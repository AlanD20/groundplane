package releaseoperation

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/taskplanning"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
)

func TestMoveDestinationRendersFirstReleaseTopology(t *testing.T) {
	_, _, host, projection, _, proxyImage := remoteProxyImageFixture(t)
	desired := projection.Record.DesiredServices[0].Desired
	desired.Name = "echo"
	desired.Expose = []string{"8080/tcp"}
	scope := releasequeries.ReleasePlanningScope{
		Compose: projection, ReadRevision: projection.ReadRevision,
		Environment: keyvalue.Versioned[hierarchy.EnvironmentRecord]{
			Record: hierarchy.EnvironmentRecord{ID: projection.Record.EnvironmentID},
		},
	}
	candidate := releaseCandidateInput{
		planning: releasequeries.ReleasePlanningService{
			Service: keyvalue.Versioned[services.ServiceRecord]{
				Record: services.ServiceRecord{Desired: desired},
			},
			Projection:         domain.ServiceProjection{ServingReleaseID: ids.New(ids.KindDeployment)},
			ProjectionRevision: 2,
		},
		move: &moveReleaseCapture{}, strategy: domain.StrategyRecreate, remoteProxyImage: &proxyImage,
	}
	service := &Service{plans: &taskplanning.TaskPlanResolver{}}
	render, predecessor, err := service.captureServiceWorkRender(
		t.Context(), scope, projection.Record, candidate, networkreservations.ProxyAddresses{}, host.Placement,
		ids.New(ids.KindDeployment), ids.New(ids.KindPlan),
	)
	if err != nil {
		t.Fatal(err)
	}
	if render.CandidateTarget != domain.WorkloadSingleton || render.PriorTarget != domain.WorkloadSingleton ||
		render.PriorStrategy != domain.StrategyRecreate || render.PriorSlot != "" || len(render.ProxyPorts) != 1 {
		t.Fatalf("Move destination produced unexpected first Release topology: %+v", render)
	}
	if predecessor.Serving != nil || predecessor.RuntimeRevision != 0 || render.PriorWorkload != nil ||
		render.PriorRuntime != nil || render.PriorArtifactID != "" || render.PriorProxyDigest != "" ||
		render.PriorProxyGeneration != 0 {
		t.Fatal("Move copied the incumbent into the destination's preceding runtime")
	}
}
