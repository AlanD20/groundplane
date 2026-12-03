package operatorchatworkloads

import (
	"context"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/environment"
	"github.com/AlanD20/groundplane/internal/controller/hierarchy"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
)

func TestServiceDiagnosisMatchesAcrossPagesWithoutReadingOtherTenants(t *testing.T) {
	granted, other := ids.New(ids.KindTenant), ids.New(ids.KindTenant)
	project := core.Project{ID: ids.New(ids.KindProject), TenantID: granted, Kind: core.ProjectKindTenant, Slug: "demo"}
	staging := environment.Environment{ID: ids.New(ids.KindEnvironment), ProjectID: project.ID, Name: "staging"}
	production := environment.Environment{ID: ids.New(ids.KindEnvironment), ProjectID: project.ID, Name: "production"}
	service := core.Service{ID: ids.New(ids.KindService), Name: "echo"}
	otherService := core.Service{ID: ids.New(ids.KindService), Name: "echo"}
	fixture := diagnosisFixture{
		t: t, project: project, envs: []environment.Environment{staging, production},
		records: map[string]core.Service{staging.ID: service, production.ID: otherService},
	}
	search := diagnosisSearch{
		tenants: func(_ context.Context, _ operatorchat.Authority, _ pageInput) (page[hierarchyEntry], error) {
			return page[hierarchyEntry]{
				Items: []hierarchyEntry{{ID: other, Slug: "other"}, {ID: granted, Slug: "lab"}},
			}, nil
		},
		projects: fixture, environments: fixture, services: fixture,
	}
	actor := operatorchat.Authority{OperatorID: "operator", TenantIDs: []string{granted}}
	query := diagnosisInput{Project: "demo", Service: "echo"}
	ambiguous, err := search.resolve(t.Context(), actor, query)
	if err != nil || ambiguous.Resolution != "ambiguous" || len(ambiguous.Matches) != 2 {
		t.Fatalf("same-name services across environments = %+v, %v", ambiguous, err)
	}
	query.Environment = "production"
	unique, err := search.resolve(t.Context(), actor, query)
	if err != nil || unique.Resolution != "matched" || len(unique.Matches) != 1 ||
		unique.Matches[0].ServiceID != otherService.ID {
		t.Fatalf("scoped diagnosis = %+v, %v", unique, err)
	}
	query.Tenant = "other"
	denied, err := search.resolve(t.Context(), actor, query)
	if err != nil || denied.Resolution != "not_found" || len(denied.Matches) != 0 {
		t.Fatalf("ungranted Tenant diagnosis = %+v, %v", denied, err)
	}
}

type diagnosisFixture struct {
	t       *testing.T
	project core.Project
	envs    []environment.Environment
	records map[string]core.Service
}

func (f diagnosisFixture) ListProjects(
	_ context.Context, tenant string, _ hierarchy.PageRequest,
) (hierarchy.Page[core.Project], error) {
	if tenant != f.project.TenantID {
		f.t.Fatal("queried projects outside the Tenant grant")
	}
	return hierarchy.Page[core.Project]{Items: []hierarchy.Versioned[core.Project]{{Record: f.project}}}, nil
}

func (f diagnosisFixture) List(_ context.Context, input environment.ListInput) (environment.Page, error) {
	if input.ProjectID != f.project.ID {
		f.t.Fatal("queried environments outside the selected Project")
	}
	if input.Cursor == "" {
		return environment.Page{Items: f.envs[:1], NextCursor: "next"}, nil
	}
	return environment.Page{Items: f.envs[1:]}, nil
}

func (f diagnosisFixture) ListServices(
	_ context.Context, env string, _ keyvalue.PageRequest,
) (keyvalue.Page[services.ServiceRecord], error) {
	service, ok := f.records[env]
	if !ok {
		f.t.Fatal("queried services outside the selected Project")
	}
	return keyvalue.Page[services.ServiceRecord]{Items: []keyvalue.Versioned[services.ServiceRecord]{{
		Record: services.ServiceRecord{EnvironmentID: env, Desired: service},
	}}}, nil
}

func (diagnosisFixture) GetService(context.Context, string) (keyvalue.Versioned[services.ServiceRecord], error) {
	panic("direct Service reads are outside resolver tests")
}
