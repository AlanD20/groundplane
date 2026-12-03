// Package operatorchatworkloads projects native Groundplane workload reads into
// bounded tool results for the operator chat.
package operatorchatworkloads

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"time"
	"unicode"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/internal/controller/environment"
	"github.com/AlanD20/groundplane/internal/controller/hierarchy"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/internal/core"
	domainrelease "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	pageSize       = 10
	maxCursorBytes = 2048
	maxOutputBytes = 12_000
)

type ServiceReader interface {
	GetService(context.Context, string) (keyvalue.Versioned[services.ServiceRecord], error)
	ListServices(context.Context, string, keyvalue.PageRequest) (keyvalue.Page[services.ServiceRecord], error)
}

type ServiceObserver interface {
	ObserveServices(context.Context, []keyvalue.Versioned[services.ServiceRecord]) []api.ServiceObservation
}

type ReleaseReader interface {
	List(context.Context, releasequeries.ReleasePageRequest) (releasequeries.ReleasePage, error)
	ResolveServing(context.Context, string, string, int64) (releasequeries.ServingRelease, error)
}

type pageInput struct {
	Cursor string `json:"cursor,omitempty"`
}

type scopedPageInput struct {
	ID string `json:"scope_id"`
	pageInput
}

type serviceInput struct {
	ID string `json:"service_id"`
}

type page[T any] struct {
	Items      []T    `json:"items"`
	NextCursor string `json:"next_cursor,omitempty"`
}

type hierarchyEntry struct {
	ID             string `json:"id"`
	Name           string `json:"name"`
	Slug           string `json:"slug,omitempty"`
	DeletionTaskID string `json:"deletion_task_id,omitempty"`
}

type environmentEntry struct {
	hierarchyEntry
	ProjectID         string                        `json:"project_id"`
	ProvisioningState environment.ProvisioningState `json:"provisioning_state"`
}

type serviceEntry struct {
	ID              string                    `json:"id"`
	EnvironmentID   string                    `json:"environment_id"`
	Name            string                    `json:"name"`
	Image           string                    `json:"configured_image"`
	DesiredReplicas int                       `json:"desired_replicas"`
	RuntimeIntent   core.ServiceRuntimeIntent `json:"runtime_intent"`
}

type serviceHealth struct {
	serviceEntry
	State            api.ServiceObservationState `json:"state"`
	ObservedAt       *time.Time                  `json:"observed_at,omitempty"`
	ExpiresAt        *time.Time                  `json:"expires_at,omitempty"`
	ServingReleaseID *string                     `json:"serving_release_id,omitempty"`
	ExpectedReplicas *uint32                     `json:"expected_replicas,omitempty"`
	Replicas         *api.ServiceReplicaCounts   `json:"replicas,omitempty"`
}

type releaseEntry struct {
	ID            string     `json:"id"`
	ServiceID     string     `json:"service_id"`
	Image         string     `json:"image"`
	Tag           string     `json:"tag,omitempty"`
	Strategy      string     `json:"strategy"`
	State         string     `json:"state"`
	Serving       bool       `json:"serving"`
	ImageRetained bool       `json:"image_retained"`
	TaskID        string     `json:"task_id,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
	CompletedAt   *time.Time `json:"completed_at,omitempty"`
}

const pageSchema = `{"type":"object","properties":{"cursor":{"type":"string","maxLength":2048}},"additionalProperties":false}`

const scopeSchema = `{"type":"object","properties":{"scope_id":{"type":"string","maxLength":30},"cursor":{"type":"string","maxLength":2048}},"required":["scope_id"],"additionalProperties":false}`

const serviceSchema = `{"type":"object","properties":{"service_id":{"type":"string","maxLength":30}},"required":["service_id"],"additionalProperties":false}`

func Tools(
	hierarchyReader *hierarchy.Service,
	environments *environment.Reader,
	serviceReader ServiceReader,
	observer ServiceObserver,
	releases ReleaseReader,
) []operatorchat.Tool {
	scope := ResourceScope{Hierarchy: hierarchyReader, Environments: environments, Services: serviceReader}
	tenants := readTool("list_tenants", "List Tenants. Use the returned next_cursor to continue this listing.",
		"Tenants", pageSchema, func(input pageInput) bool { return validCursor(input.Cursor) },
		func(ctx context.Context, actor operatorchat.Authority, input pageInput) (page[hierarchyEntry], error) {
			return listTenants(ctx, hierarchyReader, actor, input)
		})
	tenants.TenantSafe = true
	return []operatorchat.Tool{
		serviceDiagnosisTool(hierarchyReader, environments, serviceReader, observer, releases),
		tenants,
		scope.guard(readTool(
			"list_projects",
			"List application Projects under the Tenant identified by scope_id. Use the returned next_cursor to continue.",
			"Tenant Projects",
			scopeSchema,
			validateScope(ids.KindTenant),
			func(ctx context.Context, _ operatorchat.Authority, input scopedPageInput) (page[hierarchyEntry], error) {
				stored, err := hierarchyReader.ListProjects(
					ctx,
					input.ID,
					hierarchy.PageRequest{Limit: pageSize, Cursor: input.Cursor},
				)
				return projectPage(
					stored.Items,
					stored.NextCursor,
					func(row hierarchy.Versioned[core.Project]) hierarchyEntry {
						return projectHierarchy(
							row.Record.ID,
							row.Record.Name,
							row.Record.Slug,
							row.Record.DeletionTaskID,
						)
					},
				), err
			},
		), ids.KindTenant, "scope_id"),
		scope.guard(readTool(
			"list_environments",
			"List Environments under the Project identified by scope_id. Use the returned next_cursor to continue.",
			"Project Environments",
			scopeSchema,
			validateScope(ids.KindProject),
			func(ctx context.Context, _ operatorchat.Authority, input scopedPageInput) (page[environmentEntry], error) {
				stored, err := environments.List(
					ctx,
					environment.ListInput{ProjectID: input.ID, Limit: pageSize, Cursor: input.Cursor},
				)
				return projectPage(stored.Items, stored.NextCursor, func(row environment.Environment) environmentEntry {
					return environmentEntry{
						hierarchyEntry: projectHierarchy(row.ID, row.Name, "", row.DeletionTaskID),
						ProjectID:      row.ProjectID, ProvisioningState: row.ProvisioningState,
					}
				}), err
			},
		), ids.KindProject, "scope_id"),
		scope.guard(readTool(
			"list_services",
			"List Services in the Environment identified by scope_id. Use the returned next_cursor to continue.",
			"Environment Services",
			scopeSchema,
			validateScope(ids.KindEnvironment),
			func(ctx context.Context, _ operatorchat.Authority, input scopedPageInput) (page[serviceEntry], error) {
				stored, err := serviceReader.ListServices(
					ctx,
					input.ID,
					keyvalue.PageRequest{Limit: pageSize, Cursor: input.Cursor},
				)
				return projectPage(
					stored.Items,
					stored.NextCursor,
					func(row keyvalue.Versioned[services.ServiceRecord]) serviceEntry {
						return projectService(row.Record)
					},
				), err
			},
		), ids.KindEnvironment, "scope_id"),
		scope.Service(readTool(
			"inspect_service_health",
			"Inspect the current health, desired replica count, observed replica counts and serving Release of the Service.",
			"Service health",
			serviceSchema,
			func(input serviceInput) bool { return ids.Validate(ids.KindService, input.ID) == nil },
			func(ctx context.Context, _ operatorchat.Authority, input serviceInput) (serviceHealth, error) {
				stored, err := serviceReader.GetService(ctx, input.ID)
				if err != nil {
					return serviceHealth{}, err
				}
				return observeService(ctx, observer, stored), ctx.Err()
			},
		)),
		scope.guard(readTool(
			"list_service_releases",
			"List Release history for the Service identified by scope_id, with serving status and related Task IDs. Use the returned next_cursor to continue.",
			"Service Release history",
			scopeSchema,
			validateScope(ids.KindService),
			func(ctx context.Context, _ operatorchat.Authority, input scopedPageInput) (page[releaseEntry], error) {
				stored, err := serviceReader.GetService(ctx, input.ID)
				if err != nil {
					return page[releaseEntry]{}, err
				}
				history, err := releases.List(ctx, releasequeries.ReleasePageRequest{
					EnvironmentID: stored.Record.EnvironmentID, ServiceID: input.ID, Limit: pageSize, Cursor: input.Cursor,
				})
				return projectPage(history.Items, history.NextCursor, projectRelease), err
			},
		), ids.KindService, "scope_id"),
	}
}

func observeService(
	ctx context.Context,
	observer ServiceObserver,
	stored keyvalue.Versioned[services.ServiceRecord],
) serviceHealth {
	current := serviceHealth{
		serviceEntry: projectService(stored.Record),
		State:        api.ServiceObservationUnavailable,
	}
	if reports := observer.ObserveServices(ctx, []keyvalue.Versioned[services.ServiceRecord]{stored}); len(
		reports,
	) == 1 {
		report := reports[0]
		current.State, current.ObservedAt, current.ExpiresAt = report.State, report.ObservedAt, report.ExpiresAt
		current.ServingReleaseID, current.ExpectedReplicas, current.Replicas = report.ServingReleaseID, report.ExpectedReplicas, report.Replicas
	}
	return current
}

func readTool[I, O any](
	name, description, target, schema string,
	validate func(I) bool,
	read func(context.Context, operatorchat.Authority, I) (O, error),
) operatorchat.Tool {
	return operatorchat.Tool{
		Tool: operatorchatmodel.Tool{Name: name, Description: description, Schema: json.RawMessage(schema)},
		Plan: func(_ context.Context, _ operatorchat.Authority, raw json.RawMessage) (operatorchat.Action, error) {
			var input I
			if err := decodeInput(raw, &input); err != nil {
				return operatorchat.Action{}, err
			}
			if !validate(input) {
				return operatorchat.Action{}, errs.New(errs.KindMalformedRequest, "Invalid workload tool input")
			}
			encoded, err := json.Marshal(input)
			if err != nil {
				return operatorchat.Action{}, errs.Wrap(errs.KindInternal, err)
			}
			return operatorchat.Action{Target: target, Input: encoded}, nil
		},
		Execute: func(ctx context.Context, actor operatorchat.Authority, action operatorchat.Action, _ string) (operatorchat.Outcome, error) {
			var input I
			if err := json.Unmarshal(action.Input, &input); err != nil {
				return operatorchat.Outcome{}, errs.Wrap(errs.KindInternal, err)
			}
			result, err := read(ctx, actor, input)
			if err != nil {
				return operatorchat.Outcome{}, err
			}
			return outcome(result)
		},
	}
}

func decodeInput[T any](raw []byte, target *T) error {
	if !bytes.HasPrefix(bytes.TrimSpace(raw), []byte("{")) {
		return errs.New(errs.KindMalformedRequest, "Invalid workload tool input")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return errs.New(errs.KindMalformedRequest, "Invalid workload tool input")
	}
	return nil
}

func outcome(value any) (operatorchat.Outcome, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return operatorchat.Outcome{}, errs.Wrap(errs.KindInternal, err)
	}
	if len(raw) > maxOutputBytes {
		return operatorchat.Outcome{}, errs.New(errs.KindRequestTooLarge, "Workload tool output exceeds the size limit")
	}
	return operatorchat.Outcome{Text: string(raw)}, nil
}

func validateScope(kind ids.Kind) func(scopedPageInput) bool {
	return func(input scopedPageInput) bool {
		return ids.Validate(kind, input.ID) == nil && validCursor(input.Cursor)
	}
}

func validCursor(cursor string) bool {
	if len(cursor) > maxCursorBytes {
		return false
	}
	for _, character := range cursor {
		if unicode.IsSpace(character) || unicode.IsControl(character) {
			return false
		}
	}
	return true
}

func projectPage[I, O any](items []I, cursor string, project func(I) O) page[O] {
	result := page[O]{Items: make([]O, 0, len(items)), NextCursor: cursor}
	for _, row := range items {
		result.Items = append(result.Items, project(row))
	}
	return result
}

func projectHierarchy(id, name, slug string, deletionTaskID *string) hierarchyEntry {
	item := hierarchyEntry{ID: id, Name: name, Slug: slug}
	if deletionTaskID != nil {
		item.DeletionTaskID = *deletionTaskID
	}
	return item
}

func projectService(record services.ServiceRecord) serviceEntry {
	return serviceEntry{
		ID: record.Desired.ID, EnvironmentID: record.EnvironmentID, Name: record.Desired.Name,
		Image: record.Desired.Image, DesiredReplicas: max(1, record.Desired.Replicas), RuntimeIntent: record.Runtime.RuntimeIntent,
	}
}

func projectRelease(view releasequeries.ReleaseView) releaseEntry {
	result := releaseEntry{
		ID: view.Intent.ID, ServiceID: view.Intent.ServiceID, Image: view.Intent.CandidateWorkload.RequestedReference,
		Tag: view.Intent.Tag, Strategy: string(view.Intent.Strategy), State: string(view.Checkpoint.State),
		Serving: view.Projection.ServingReleaseID == view.Intent.ID, TaskID: view.Intent.OriginatingTaskID, CreatedAt: view.Intent.CreatedAt,
	}
	if view.Terminal != nil {
		result.CompletedAt = &view.Terminal.CompletedAt
	}
	result.ImageRetained = view.Retention != nil && view.Retention.Status == domainrelease.RetentionAvailable
	return result
}
