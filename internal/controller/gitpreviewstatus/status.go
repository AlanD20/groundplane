// Package gitpreviewstatus projects retained preview authority and native receipts.
package gitpreviewstatus

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/gitpreview"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type CleanupRetryReader func(context.Context, gitpreview.Snapshot, int64) (*api.ProjectPreviewCleanupAvailability, error)

type Service struct {
	store        keyvalue.Store
	previews     *gitpreview.Repository
	tasks        *workqueue.Repository
	ingress      *publicingress.Repository
	releases     *releasequeries.Reader
	delivery     DeliveryReader
	cleanupRetry CleanupRetryReader
}

func New(store keyvalue.Store, queue *workqueue.Repository) (*Service, error) {
	previews, err := gitpreview.NewRepository(store)
	if err != nil {
		return nil, err
	}
	if queue == nil {
		return nil, errs.New(errs.KindInternal, "PR preview status requires native Task storage")
	}
	return &Service{
		store: store, previews: previews, tasks: queue, ingress: publicingress.NewRepository(store),
		releases: releasequeries.NewReader(store),
	}, nil
}

// ConfigureCleanupRetry is called once during Controller assembly.
func (service *Service) ConfigureCleanupRetry(reader CleanupRetryReader) {
	service.cleanupRetry = reader
}

func (service *Service) ProjectPreviewStatus(
	ctx context.Context, projectID string, selector api.ProjectPreviewSelector,
) (api.ProjectPreviewStatus, error) {
	var empty api.ProjectPreviewStatus
	identity, revision, _, err := service.ResolveProjectPreviewIdentity(ctx, projectID, selector)
	if err != nil {
		return empty, err
	}
	basis, err := service.previews.ReadAt(ctx, identity, revision)
	if err != nil {
		return empty, err
	}
	state, found := basis.State()
	if !found {
		return empty, errs.New(
			errs.KindRequestNotFound,
			"No PR preview was observed for this Project and source",
		)
	}
	status := api.ProjectPreviewStatus{
		PullRequestNumber: identity.Number, RepositoryID: identity.RepositoryID,
		Phase: string(state.Phase), Generation: state.Generation, HeadSHA: state.HeadSHA,
		EnvironmentID: state.EnvironmentID, ZoneID: state.ZoneID, ServiceID: state.ServiceID, RouteID: state.RouteID,
		Tasks: make([]api.ProjectPreviewTask, 0, 3),
	}
	status.Stage, status.StageStatus = stageOf(state)
	if service.cleanupRetry != nil && state.Phase == gitpreview.PhaseCleanupFailed {
		status.CleanupRetry, err = service.cleanupRetry(ctx, basis, revision)
		if err != nil {
			return empty, err
		}
	}

	if err := service.attachReceipts(ctx, &status, state, revision); err != nil {
		return empty, err
	}
	if err := service.attachCleanupFailure(ctx, &status, state, revision); err != nil {
		return empty, err
	}
	if err := service.attachDelivery(ctx, &status, state, revision); err != nil {
		return empty, err
	}
	return status, nil
}

func (service *Service) ResolveProjectPreviewIdentity(
	ctx context.Context, projectID string, selector api.ProjectPreviewSelector,
) (gitpreview.Identity, int64, []keyvalue.Condition, error) {
	var empty gitpreview.Identity
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return empty, 0, nil, err
	}
	if ids.Validate(ids.KindProject, projectID) != nil ||
		ids.Validate(githubconnection.IDKind, selector.ConnectionID) != nil ||
		selector.ConnectionScopeKind != "tenant" && selector.ConnectionScopeKind != "project" ||
		selector.InstallationID <= 0 || selector.RepositoryID <= 0 || selector.PullRequestNumber <= 0 {
		return empty, 0, nil, errs.New(
			errs.KindValidationFailed,
			"Preview status requires an exact Project and GitHub source",
		)
	}

	projectEntry, revision, err := service.read(ctx, hierarchy.ProjectKey(projectID), 0)
	if err != nil {
		return empty, 0, nil, err
	}
	if projectEntry == nil {
		return empty, 0, nil, errs.New(errs.KindProjectNotFound, "Project was not found")
	}
	defer clear(projectEntry.Value)
	project, err := hierarchy.DecodeProject(projectEntry.Value)
	if err != nil || project.ID != projectID {
		return empty, 0, nil, inconsistent()
	}
	if project.Kind != hierarchy.ProjectKindTenant {
		return empty, 0, nil, errs.New(
			errs.KindProjectNotFound,
			"Preview status requires a Tenant Project",
		)
	}
	tenantEntry, _, err := service.read(ctx, hierarchy.TenantKey(project.TenantID), revision)
	if err != nil {
		return empty, 0, nil, err
	}
	if tenantEntry == nil {
		return empty, 0, nil, inconsistent()
	}
	defer clear(tenantEntry.Value)
	tenant, err := hierarchy.DecodeTenant(tenantEntry.Value)
	if err != nil || tenant.ID != project.TenantID {
		return empty, 0, nil, inconsistent()
	}
	connection := githubconnection.Scope{Kind: ids.KindProject, ID: project.ID}
	if selector.ConnectionScopeKind == "tenant" {
		connection = githubconnection.Scope{Kind: ids.KindTenant, ID: tenant.ID}
	}
	return gitpreview.Identity{
			TenantID: tenant.ID, ProjectID: project.ID, Connection: connection, ConnectionID: selector.ConnectionID,
			InstallationID: selector.InstallationID, RepositoryID: selector.RepositoryID, Number: selector.PullRequestNumber,
		}, revision, []keyvalue.Condition{
			{Key: projectEntry.Key, ModRevision: projectEntry.ModRevision},
			{Key: tenantEntry.Key, ModRevision: tenantEntry.ModRevision},
		}, nil
}

func (service *Service) read(
	ctx context.Context,
	key string,
	revision int64,
) (*keyvalue.KeyValue, int64, error) {
	read, err := service.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision},
	)
	if err != nil {
		return nil, 0, err
	}
	if read == nil || len(read.Values) != 1 || read.ReadRevision <= 0 ||
		revision > 0 && read.ReadRevision != revision {
		return nil, 0, inconsistent()
	}
	entry := read.Values[0]
	if entry != nil &&
		(entry.Key != key || entry.ModRevision <= 0 || entry.ModRevision > read.ReadRevision) {
		clear(entry.Value)
		return nil, 0, inconsistent()
	}
	return entry, read.ReadRevision, nil
}

const (
	stagePending   = "pending"
	stageCompleted = "completed"
	stageFailed    = "failed"
)

func stageOf(state gitpreview.State) (string, string) {
	switch {
	case state.Phase == gitpreview.PhaseRetired:
		return string(gitpreview.StageRetired), stageCompleted
	case state.Phase == gitpreview.PhaseCleanupFailed:
		return string(gitpreview.StageCleanupFailed), stageFailed
	case state.Phase == gitpreview.PhaseClosing:
		return string(gitpreview.StageWithdrawHostname), stagePending
	case state.EnvironmentID == "":
		return string(gitpreview.StageEnvironment), stagePending
	case state.ZoneID == "":
		return string(gitpreview.StageZone), stagePending
	case state.ServiceID == "":
		return string(gitpreview.StageService), stagePending
	case state.RouteID == "":
		return string(gitpreview.StageRoute), stagePending
	default:
		return string(gitpreview.StageRelease), stagePending
	}
}

func inconsistent() error {
	return errs.New(errs.KindInternal, "PR preview status evidence is inconsistent")
}
