package operatorchatworkloads

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/environment"
	"github.com/AlanD20/groundplane/internal/controller/hierarchy"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const diagnosisSchema = `{"type":"object","properties":{
	"service":{"type":"string","maxLength":128},
	"environment":{"type":"string","maxLength":128},
	"project":{"type":"string","maxLength":128},
	"tenant":{"type":"string","maxLength":128}
},"required":["service"],"additionalProperties":false}`

type diagnosisInput struct {
	Service     string `json:"service"`
	Environment string `json:"environment,omitempty"`
	Project     string `json:"project,omitempty"`
	Tenant      string `json:"tenant,omitempty"`
}

type serviceMatch struct {
	Tenant        string `json:"tenant"`
	Project       string `json:"project"`
	Environment   string `json:"environment"`
	Service       string `json:"service"`
	ServiceID     string `json:"service_id"`
	environmentID string
}

type serviceDiagnosis struct {
	Resolution       string         `json:"resolution"`
	Matches          []serviceMatch `json:"matches"`
	Health           *serviceHealth `json:"health,omitempty"`
	LifecycleTaskID  string         `json:"lifecycle_task_id,omitempty"`
	ServingReleaseID string         `json:"recorded_serving_release_id,omitempty"`
	DeploymentTaskID string         `json:"deployment_task_id,omitempty"`
}

type diagnosisProjects interface {
	ListProjects(context.Context, string, hierarchy.PageRequest) (hierarchy.Page[core.Project], error)
}

type diagnosisEnvironments interface {
	List(context.Context, environment.ListInput) (environment.Page, error)
}

type diagnosisSearch struct {
	tenants      func(context.Context, operatorchat.Authority, pageInput) (page[hierarchyEntry], error)
	projects     diagnosisProjects
	environments diagnosisEnvironments
	services     ServiceReader
}

func serviceDiagnosisTool(
	hierarchyReader *hierarchy.Service,
	environments *environment.Reader,
	serviceReader ServiceReader,
	observer ServiceObserver,
	releases ReleaseReader,
) operatorchat.Tool {
	scope := ResourceScope{Hierarchy: hierarchyReader, Environments: environments, Services: serviceReader}
	search := diagnosisSearch{
		tenants: func(ctx context.Context, actor operatorchat.Authority, input pageInput) (page[hierarchyEntry], error) {
			return listTenants(ctx, hierarchyReader, actor, input)
		},
		projects: hierarchyReader, environments: environments, services: serviceReader,
	}
	tool := readTool(
		"diagnose_service",
		"Find a Service by exact name and check desired state, replica health, and the linked lifecycle and serving deployment Tasks. "+
			"Pass all known Tenant, Project, and Environment names or slugs. Reports ambiguity or an incomplete search explicitly.",
		"Service diagnosis",
		diagnosisSchema,
		validDiagnosisInput,
		func(ctx context.Context, actor operatorchat.Authority, input diagnosisInput) (serviceDiagnosis, error) {
			result, err := search.resolve(ctx, actor, input)
			if err != nil || result.Resolution != "matched" {
				return result, err
			}
			match := result.Matches[0]
			stored, err := scope.readDiagnosisTarget(ctx, actor, match)
			if err != nil {
				return serviceDiagnosis{}, err
			}
			health := observeService(ctx, observer, stored)
			result.Health = &health
			result.LifecycleTaskID = stored.Record.Runtime.UnconfirmedLifecycleTaskID
			serving, err := releases.ResolveServing(ctx, match.environmentID, match.ServiceID, 0)
			if err == nil {
				result.ServingReleaseID = serving.Intent.ID
				result.DeploymentTaskID = serving.Intent.OriginatingTaskID
			} else if kind, _ := errs.KindOf(err); kind != errs.KindReleaseNotFound {
				return serviceDiagnosis{}, err
			}
			return result, ctx.Err()
		},
	)
	plan := tool.Plan
	tool.Plan = func(ctx context.Context, actor operatorchat.Authority, raw json.RawMessage) (operatorchat.Action, error) {
		action, err := plan(ctx, actor, raw)
		if err != nil {
			return action, err
		}
		var input diagnosisInput
		if err := json.Unmarshal(action.Input, &input); err != nil {
			return operatorchat.Action{}, errs.Wrap(errs.KindInternal, err)
		}
		labels := make([]string, 0, 4)
		for _, label := range []string{input.Tenant, input.Project, input.Environment, input.Service} {
			if label != "" {
				labels = append(labels, label)
			}
		}
		action.Target = strings.Join(labels, " / ")
		return action, nil
	}
	tool.TenantSafe = true
	return tool
}

func validDiagnosisInput(input diagnosisInput) bool {
	if strings.TrimSpace(input.Service) == "" {
		return false
	}
	for _, value := range []string{input.Service, input.Environment, input.Project, input.Tenant} {
		if len(value) > 128 || strings.TrimSpace(value) != value || strings.ContainsAny(value, "\r\n\x00") {
			return false
		}
	}
	return true
}

func (scope ResourceScope) readDiagnosisTarget(
	ctx context.Context, actor operatorchat.Authority, match serviceMatch,
) (keyvalue.Versioned[services.ServiceRecord], error) {
	if err := scope.authorize(ctx, actor, ids.KindService, match.ServiceID); err != nil {
		return keyvalue.Versioned[services.ServiceRecord]{}, err
	}
	stored, err := scope.Services.GetService(ctx, match.ServiceID)
	if err != nil {
		return stored, err
	}
	if stored.Record.Desired.ID != match.ServiceID || stored.Record.Desired.Name != match.Service ||
		stored.Record.EnvironmentID != match.environmentID {
		return keyvalue.Versioned[services.ServiceRecord]{}, errs.New(
			errs.KindStateConflict,
			"Service changed during diagnosis",
		)
	}
	return stored, nil
}

func matchesLabel(query string, labels ...string) bool {
	for _, label := range labels {
		if query == "" || query == label {
			return true
		}
	}
	return false
}

var (
	errDiagnosisAmbiguous = errors.New("multiple Services matched")
	errDiagnosisLimit     = errors.New("Service search reached its read limit")
)

func (search diagnosisSearch) resolve(
	ctx context.Context, actor operatorchat.Authority, input diagnosisInput,
) (serviceDiagnosis, error) {
	budget := 64
	result := serviceDiagnosis{Resolution: "not_found", Matches: make([]serviceMatch, 0, 2)}
	err := scanDiagnosisPages(&budget, func(cursor string) ([]hierarchyEntry, string, error) {
		tenants, err := search.tenants(ctx, actor, pageInput{Cursor: cursor})
		return tenants.Items, tenants.NextCursor, err
	}, func(tenant hierarchyEntry) error {
		if actor.RequireTenant(tenant.ID) != nil || !matchesLabel(input.Tenant, tenant.Slug, tenant.Name, tenant.ID) {
			return nil
		}
		return search.scanTenant(ctx, input, tenant, &budget, func(match serviceMatch) error {
			result.Matches = append(result.Matches, match)
			if len(result.Matches) == 2 {
				return errDiagnosisAmbiguous
			}
			return nil
		})
	})
	switch {
	case errors.Is(err, errDiagnosisAmbiguous):
		result.Resolution = "ambiguous"
	case errors.Is(err, errDiagnosisLimit):
		result.Resolution = "narrow_scope"
	case err != nil:
		return serviceDiagnosis{}, err
	case len(result.Matches) == 1:
		result.Resolution = "matched"
	}
	return result, nil
}

func (search diagnosisSearch) scanTenant(
	ctx context.Context, input diagnosisInput, tenant hierarchyEntry, budget *int, visit func(serviceMatch) error,
) error {
	return scanDiagnosisPages(budget, func(cursor string) ([]hierarchy.Versioned[core.Project], string, error) {
		projects, err := search.projects.ListProjects(ctx, tenant.ID, hierarchy.PageRequest{Limit: 100, Cursor: cursor})
		return projects.Items, projects.NextCursor, err
	}, func(row hierarchy.Versioned[core.Project]) error {
		project := row.Record
		if project.TenantID != tenant.ID || project.Kind != core.ProjectKindTenant ||
			!matchesLabel(input.Project, project.Slug, project.Name, project.ID) {
			return nil
		}
		return scanDiagnosisPages(budget, func(cursor string) ([]environment.Environment, string, error) {
			envs, err := search.environments.List(
				ctx,
				environment.ListInput{ProjectID: project.ID, Limit: 100, Cursor: cursor},
			)
			return envs.Items, envs.NextCursor, err
		}, func(env environment.Environment) error {
			if env.ProjectID != project.ID || !matchesLabel(input.Environment, env.Name, env.ID) {
				return nil
			}
			return scanDiagnosisPages(
				budget,
				func(cursor string) ([]keyvalue.Versioned[services.ServiceRecord], string, error) {
					workloads, err := search.services.ListServices(
						ctx,
						env.ID,
						keyvalue.PageRequest{Limit: 100, Cursor: cursor},
					)
					return workloads.Items, workloads.NextCursor, err
				},
				func(workload keyvalue.Versioned[services.ServiceRecord]) error {
					record := workload.Record
					if record.EnvironmentID != env.ID ||
						!matchesLabel(input.Service, record.Desired.Name, record.Desired.ID) {
						return nil
					}
					return visit(serviceMatch{
						Tenant: tenant.Slug, Project: project.Slug, Environment: env.Name,
						Service: record.Desired.Name, ServiceID: record.Desired.ID, environmentID: env.ID,
					})
				},
			)
		})
	})
}

func scanDiagnosisPages[T any](budget *int, fetch func(string) ([]T, string, error), visit func(T) error) error {
	cursor := ""
	for *budget > 0 {
		*budget--
		items, next, err := fetch(cursor)
		if err != nil {
			return err
		}
		for _, item := range items {
			if err := visit(item); err != nil {
				return err
			}
		}
		if next == "" {
			return nil
		}
		cursor = next
	}
	return errDiagnosisLimit
}
