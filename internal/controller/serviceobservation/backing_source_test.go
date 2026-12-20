package serviceobservation

import (
	"context"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	testprojection "github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	testkeyvalue "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// Provisioned backing containers have no Release. Status must use their
// acknowledged artifact, reject foreign ownership, and retain the revision fence.
func TestCaptureBackingUsesAcknowledgedOwnership(t *testing.T) {
	fixture := newSourceFixture(t, 80, domain.StrategyRecreate, "", nil, 1)
	fixture.service.Record.BackingNetworkID = "backing-zone"
	input := fixture.render.Record
	artifact := &agentpb.ComposeArtifact{OwnerKind: agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT,
		OwnerId: fixture.service.Record.EnvironmentID, Services: []*agentpb.ComposeService{{
			ServiceId: fixture.service.Record.Desired.ID, ComposeName: "database", ExpectedReplicas: 1,
			ExpectedLabels: []*agentpb.LabelPair{
				{Key: "com.groundplane.managed", Value: "true"}, {Key: "com.groundplane.kind", Value: "service"},
				{Key: "com.groundplane.environment-id", Value: fixture.service.Record.EnvironmentID},
				{Key: "com.groundplane.service-id", Value: fixture.service.Record.Desired.ID},
				{Key: "com.groundplane.plan-id", Value: input.PlanID},
				{Key: "com.groundplane.render-generation", Value: "1"},
			},
		}}}
	encoded, err := proto.Marshal(artifact)
	if err != nil {
		t.Fatal(err)
	}
	applied := testkeyvalue.Versioned[testprojection.EnvironmentComposeProjection]{Revision: 5,
		ReadRevision: fixture.service.ReadRevision, Record: testprojection.EnvironmentComposeProjection{
			EnvironmentID: fixture.service.Record.EnvironmentID, RenderGeneration: 1, ComposeArtifact: encoded,
		}}
	releases := &fakeReleases{applied: &applied}
	captured, ok := capture(context.Background(), releases, fixture.service)
	if !ok || captured.target.RuntimeRole != "backing" || captured.target.ReleaseId != "" || captured.expected != 1 ||
		len(releases.resolveCalls) != 0 {
		t.Fatal("backing observation did not select acknowledged backing runtime")
	}
	applied.Revision++
	changed, ok := capture(context.Background(), releases, fixture.service)
	if !ok || captured.unchanged(changed) {
		t.Fatal("applied runtime revision change was not fenced")
	}
	artifact.Services[0].ExpectedLabels[3].Value = "foreign-service"
	applied.Record.ComposeArtifact, err = proto.Marshal(artifact)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := capture(context.Background(), releases, fixture.service); ok {
		t.Fatal("accepted foreign backing ownership")
	}
	releases.applied = nil
	if _, ok := capture(context.Background(), releases, fixture.service); ok {
		t.Fatal("invented runtime from desired backing state")
	}
}

func TestPostgresObservationKeepsRetainedRuntimeLabels(t *testing.T) {
	record := backingpostgresruntime.Record{
		EnvironmentID: ids.New(ids.KindEnvironment),
		ServiceID:     ids.New(ids.KindService),
		Rollback:      &testprojection.BackingRuntimeReceipt{RenderGeneration: 7},
	}
	planID := ids.New(ids.KindPlan)
	workload := &agentpb.ComposeService{ServiceId: record.ServiceID, ComposeName: "postgres",
		ExpectedLabels: []*agentpb.LabelPair{{Key: "com.groundplane.plan-id", Value: planID},
			{Key: "com.groundplane.render-generation", Value: "7"}}}
	before, ok := postgresObservationTarget(record, workload)
	if !ok || before.RuntimeRole != "backing" || before.ReleaseId != "" ||
		before.Workloads[0].PlanId != planID || before.Workloads[0].RenderGeneration != 7 {
		t.Fatal("rolled back native workload lost its retained render labels")
	}
	releaseID := ids.New(ids.KindDeployment)
	workload.Role = agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_RECREATE_SINGLETON
	workload.ExpectedLabels = append(workload.ExpectedLabels,
		&agentpb.LabelPair{Key: "com.groundplane.runtime-role", Value: "singleton"},
		&agentpb.LabelPair{Key: "com.groundplane.release-id", Value: releaseID})
	after, ok := postgresObservationTarget(record, workload)
	if !ok || after.RuntimeRole != "singleton" || after.ReleaseId != releaseID ||
		after.Workloads[0].RenderGeneration != 7 {
		t.Fatal("rolled back patched workload lost its original Release")
	}
	workload.ExpectedLabels = append(workload.ExpectedLabels, workload.ExpectedLabels[0])
	if _, ok := postgresObservationTarget(record, workload); ok {
		t.Fatal("ambiguous retained plan label was accepted")
	}
}
