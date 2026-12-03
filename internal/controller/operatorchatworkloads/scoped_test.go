package operatorchatworkloads

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/environment"
	"github.com/AlanD20/groundplane/internal/controller/hierarchy"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
)

func TestScopedServiceToolRejectsOtherTenantsBeforePlanningAndExecution(t *testing.T) {
	firstTenant, secondTenant := ids.New(ids.KindTenant), ids.New(ids.KindTenant)
	first, second := ids.New(ids.KindService), ids.New(ids.KindService)
	data := scopedFixture{
		services:     map[string]services.ServiceRecord{},
		environments: map[string]environment.Environment{},
		projects:     map[string]core.Project{},
	}
	data.add(first, firstTenant)
	data.add(second, secondTenant)
	scope := ResourceScope{Hierarchy: data, Environments: data, Services: data}
	var plans, executions int
	tool := scope.Service(operatorchat.Tool{
		Plan: func(_ context.Context, _ operatorchat.Authority, _ json.RawMessage) (operatorchat.Action, error) {
			plans++
			return operatorchat.Action{Target: "serving workload"}, nil
		},
		Execute: func(_ context.Context, _ operatorchat.Authority, _ operatorchat.Action, _ string) (operatorchat.Outcome, error) {
			executions++
			return operatorchat.Outcome{Text: "reviewed action accepted"}, nil
		},
	})
	actor := operatorchat.Authority{OperatorID: "operator", TenantIDs: []string{firstTenant}}
	for _, raw := range []json.RawMessage{
		json.RawMessage(`{"service_id":"` + second + `"}`),
		json.RawMessage(`{"service_id":"` + first + `","SERVICE_ID":"` + second + `"}`),
	} {
		if _, err := tool.Plan(t.Context(), actor, raw); err == nil {
			t.Fatal("planned a cross-Tenant action")
		}
	}
	if plans != 0 {
		t.Fatal("an unauthorized tool was allowed to observe a target")
	}
	plan, err := tool.Plan(t.Context(), actor, json.RawMessage(`{"service_id":"`+first+`"}`))
	if err != nil {
		t.Fatal(err)
	}
	otherActor := operatorchat.Authority{OperatorID: "operator", TenantIDs: []string{secondTenant}}
	if _, err := tool.Execute(t.Context(), otherActor, plan, "approval"); err == nil || executions != 0 {
		t.Fatal("an earlier plan executed outside the current Tenant grant")
	}
	if _, err := tool.Execute(t.Context(), actor, plan, "approval"); err != nil || executions != 1 {
		t.Fatalf("authorized execution = %d, error = %v", executions, err)
	}
}

type scopedFixture struct {
	services     map[string]services.ServiceRecord
	environments map[string]environment.Environment
	projects     map[string]core.Project
}

func (fixture scopedFixture) add(service, tenant string) {
	env, project := ids.New(ids.KindEnvironment), ids.New(ids.KindProject)
	fixture.services[service] = services.ServiceRecord{EnvironmentID: env, Desired: core.Service{ID: service}}
	fixture.environments[env] = environment.Environment{ID: env, ProjectID: project}
	fixture.projects[project] = core.Project{ID: project, TenantID: tenant, Kind: core.ProjectKindTenant}
}

func (fixture scopedFixture) GetProject(_ context.Context, id string) (hierarchy.Versioned[core.Project], error) {
	return hierarchy.Versioned[core.Project]{Record: fixture.projects[id]}, nil
}

func (fixture scopedFixture) Get(_ context.Context, input environment.GetInput) (environment.Environment, error) {
	return fixture.environments[input.ID], nil
}

func (fixture scopedFixture) GetService(
	_ context.Context,
	id string,
) (keyvalue.Versioned[services.ServiceRecord], error) {
	return keyvalue.Versioned[services.ServiceRecord]{Record: fixture.services[id]}, nil
}

func (scopedFixture) ListServices(
	context.Context, string, keyvalue.PageRequest,
) (keyvalue.Page[services.ServiceRecord], error) {
	panic("service listing is outside this test")
}
