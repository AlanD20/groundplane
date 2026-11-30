package gitpreviewstatus

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/gitpreview"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestHistoricalPreviewUsesExactProjectAncestryAfterPolicyDisable(t *testing.T) {
	store := &statusStore{t: t, entries: make(map[string][]byte)}
	projectID, tenantID := store.hierarchy()
	otherProject, _ := store.hierarchy()
	identity := gitpreview.Identity{
		ProjectID: projectID, TenantID: tenantID, ConnectionID: ids.New(githubconnection.IDKind),
		Connection:     githubconnection.Scope{Kind: ids.KindTenant, ID: tenantID},
		InstallationID: 8, RepositoryID: 39, Number: 10,
	}
	historic := gitpreview.State{Identity: identity, Generation: 2, HeadRevision: 4, HeadSHA: strings.Repeat("a", 40),
		ConnectionGeneration: 3, PolicyRevision: 18, Phase: gitpreview.PhaseRetired, CleanupAttempt: 1}
	body, err := recordcodec.Encode("git-preview-state", historic)
	if err != nil {
		t.Fatal(err)
	}
	store.entries["/v1/git-previews/states/"+identity.PreviewID()] = body
	store.entries["/v1/git-previews/observations/"+identity.PreviewID()] = []byte{1}
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	service, err := New(store, queue)
	if err != nil {
		t.Fatal(err)
	}
	selector := api.ProjectPreviewSelector{ConnectionScopeKind: "tenant", ConnectionID: identity.ConnectionID,
		InstallationID: identity.InstallationID, RepositoryID: identity.RepositoryID, PullRequestNumber: identity.Number}
	read, err := service.ProjectPreviewStatus(t.Context(), projectID, selector)
	if err != nil {
		t.Fatal(err)
	}
	if read.Phase != "retired" || read.Stage != "retired" || read.StageStatus != "completed" ||
		read.Generation != 2 || read.URL != "" || read.Tasks == nil || len(read.Tasks) != 0 {
		t.Fatalf("historical preview status changed: %+v", read)
	}
	_, err = service.ProjectPreviewStatus(t.Context(), otherProject, selector)
	if kind, _ := errs.KindOf(err); kind != errs.KindRequestNotFound {
		t.Fatalf("another Project resolved a historical preview: %v", err)
	}
	selector.ConnectionScopeKind = "project"
	_, err = service.ProjectPreviewStatus(t.Context(), projectID, selector)
	if kind, _ := errs.KindOf(err); kind != errs.KindRequestNotFound {
		t.Fatalf("alternate connection scope resolved a historical preview: %v", err)
	}
}

const statusFixtureRevision = 35

type statusStore struct {
	keyvalue.Store
	t       *testing.T
	entries map[string][]byte
}

func (store *statusStore) GetMany(_ context.Context, request keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error) {
	store.t.Helper()
	isInitialProject := len(request.Keys) == 1 && strings.HasPrefix(request.Keys[0], hierarchy.ProjectKey(""))
	if request.Revision != statusFixtureRevision && !(request.Revision == 0 && isInitialProject) {
		store.t.Fatalf("preview status read escaped captured Project snapshot: %+v", request)
	}
	values := make([]*keyvalue.KeyValue, len(request.Keys))
	for index, key := range request.Keys {
		if value, found := store.entries[key]; found {
			values[index] = &keyvalue.KeyValue{Key: key, Value: bytes.Clone(value), ModRevision: statusFixtureRevision}
		}
	}
	return &keyvalue.GetManyResult{Values: values, ReadRevision: statusFixtureRevision}, nil
}

func (store *statusStore) hierarchy() (projectID, tenantID string) {
	store.t.Helper()
	tenantID, projectID = ids.New(ids.KindTenant), ids.New(ids.KindProject)
	project, err := hierarchy.EncodeProject(hierarchy.ProjectRecord{
		ID: projectID, TenantID: tenantID, Slug: "test-project", Name: "Test project", Kind: hierarchy.ProjectKindTenant,
	})
	if err != nil {
		store.t.Fatal(err)
	}
	tenant, err := hierarchy.EncodeTenant(
		hierarchy.TenantRecord{ID: tenantID, Slug: "test-tenant", Name: "Test tenant"},
	)
	if err != nil {
		store.t.Fatal(err)
	}
	store.entries[hierarchy.ProjectKey(projectID)], store.entries[hierarchy.TenantKey(tenantID)] = project, tenant
	return projectID, tenantID
}
