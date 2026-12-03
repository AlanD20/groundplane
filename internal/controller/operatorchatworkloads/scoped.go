package operatorchatworkloads

import (
	"context"
	"encoding/json"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/environment"
	"github.com/AlanD20/groundplane/internal/controller/hierarchy"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type projectLookup interface {
	GetProject(context.Context, string) (hierarchy.Versioned[core.Project], error)
}

type environmentLookup interface {
	Get(context.Context, environment.GetInput) (environment.Environment, error)
}

type ResourceScope struct {
	Hierarchy    projectLookup
	Environments environmentLookup
	Services     ServiceReader
}

// Service protects tools that accept a Service ID and build a native operation
// or diagnostic. Ancestry is checked before planning and again before dispatch.
func (scope ResourceScope) Service(tool operatorchat.Tool) operatorchat.Tool {
	return scope.guard(tool, ids.KindService, "service_id")
}

func (scope ResourceScope) guard(tool operatorchat.Tool, kind ids.Kind, field string) operatorchat.Tool {
	plan, execute := tool.Plan, tool.Execute
	tool.TenantSafe = true
	tool.Plan = func(ctx context.Context, actor operatorchat.Authority, raw json.RawMessage) (operatorchat.Action, error) {
		var input struct {
			ScopeID   string `json:"scope_id"`
			ServiceID string `json:"service_id"`
		}
		if json.Unmarshal(raw, &input) != nil {
			return operatorchat.Action{}, errs.New(errs.KindMalformedRequest, "a stable resource ID is required")
		}
		id := input.ScopeID
		if field == "service_id" {
			id = input.ServiceID
		}
		if err := scope.authorize(ctx, actor, kind, id); err != nil {
			return operatorchat.Action{}, err
		}
		action, err := plan(ctx, actor, raw)
		action.ResourceID = id
		return action, err
	}
	tool.Execute = func(
		ctx context.Context, actor operatorchat.Authority, action operatorchat.Action, key string,
	) (operatorchat.Outcome, error) {
		if err := scope.authorize(ctx, actor, kind, action.ResourceID); err != nil {
			return operatorchat.Outcome{}, err
		}
		return execute(ctx, actor, action, key)
	}
	return tool
}

func (scope ResourceScope) authorize(
	ctx context.Context,
	actor operatorchat.Authority,
	kind ids.Kind,
	id string,
) error {
	if ids.Validate(kind, id) != nil {
		return resourceDenied()
	}
	if actor.GlobalResources() {
		return nil
	}
	tenantID, err := scope.tenantFor(ctx, kind, id)
	if err != nil {
		// Treat missing records and incomplete ancestry like out-of-scope
		// records so tools cannot confirm existence outside the grant.
		return resourceDenied()
	}
	return actor.RequireTenant(tenantID)
}

func (scope ResourceScope) tenantFor(ctx context.Context, kind ids.Kind, id string) (string, error) {
	switch kind {
	case ids.KindTenant:
		return id, nil
	case ids.KindProject:
		project, err := scope.Hierarchy.GetProject(ctx, id)
		if err != nil || project.Record.ID != id || project.Record.Kind != core.ProjectKindTenant {
			return "", resourceDenied()
		}
		return project.Record.TenantID, nil
	case ids.KindEnvironment:
		env, err := scope.Environments.Get(ctx, environment.GetInput{ID: id})
		if err != nil || env.ID != id || ids.Validate(ids.KindProject, env.ProjectID) != nil {
			return "", resourceDenied()
		}
		return scope.tenantFor(ctx, ids.KindProject, env.ProjectID)
	case ids.KindService:
		service, err := scope.Services.GetService(ctx, id)
		if err != nil || service.Record.Desired.ID != id ||
			ids.Validate(ids.KindEnvironment, service.Record.EnvironmentID) != nil {
			return "", resourceDenied()
		}
		return scope.tenantFor(ctx, ids.KindEnvironment, service.Record.EnvironmentID)
	default:
		return "", resourceDenied()
	}
}

func resourceDenied() error {
	return errs.New(errs.KindRequestForbidden, "resource is outside the operator's Tenant grant")
}

func listTenants(
	ctx context.Context,
	reader *hierarchy.Service,
	actor operatorchat.Authority,
	input pageInput,
) (page[hierarchyEntry], error) {
	project := func(row hierarchy.Versioned[core.Tenant]) hierarchyEntry {
		return projectHierarchy(row.Record.ID, row.Record.Name, row.Record.Slug, row.Record.DeletionTaskID)
	}
	if actor.GlobalResources() {
		stored, err := reader.ListTenants(ctx, hierarchy.PageRequest{Limit: pageSize, Cursor: input.Cursor})
		return projectPage(stored.Items, stored.NextCursor, project), err
	}
	granted := slices.Clone(actor.TenantIDs)
	slices.Sort(granted)
	if input.Cursor != "" {
		index := slices.Index(granted, input.Cursor)
		if index < 0 {
			return page[hierarchyEntry]{}, resourceDenied()
		}
		granted = granted[index+1:]
	}
	result := page[hierarchyEntry]{Items: make([]hierarchyEntry, 0, pageSize)}
	for _, id := range granted {
		if len(result.Items) == pageSize {
			result.NextCursor = result.Items[len(result.Items)-1].ID
			break
		}
		row, err := reader.GetTenant(ctx, id)
		if kind, _ := errs.KindOf(err); kind == errs.KindRequestNotFound {
			continue
		}
		if err != nil {
			return page[hierarchyEntry]{}, err
		}
		result.Items = append(result.Items, project(row))
	}
	return result, nil
}
