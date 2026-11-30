package etcd

import (
	"bytes"
	"strings"
	"testing"

	preset "github.com/AlanD20/groundplane/internal/common/gitpreviewpreset"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitpreviewpreset"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestReviewedPreviewPresetIsImmutableAndProjectScoped(t *testing.T) {
	fixture := newPresetCatalogFixture(t)
	ctx := t.Context()
	first := fixture.prepare(t, fixture.value)
	racing := fixture.prepare(t, fixture.value)
	firstRevision := fixture.commit(t, first, true)
	fixture.commit(t, racing, false)
	replay := fixture.prepare(t, fixture.value)
	if replay.ID != first.ID || len(replay.Mutations) != 0 {
		t.Fatalf("repeated review replaced an immutable preset: %#v", replay)
	}
	replacement := fixture.value
	replacement.Port++
	next := fixture.prepare(t, replacement)
	if next.ID == first.ID {
		t.Fatal("changing native payload did not produce a different digest")
	}
	fixture.commit(t, next, true)
	got, authority, err := fixture.repo.ReadReviewedPreset(ctx, fixture.tenantID, fixture.projectID, first.ID)
	if err != nil || got != fixture.value || len(authority) != 1 || authority[0].ModRevision != firstRevision {
		t.Fatalf("original preset lost its exact content or native compare: %#v %#v %v", got, authority, err)
	}
	if _, err := fixture.repo.Lookup(ctx, fixture.tenantID, fixture.siblingID, first.ID, 0); !isKind(
		err,
		errs.KindRequestNotFound,
	) {
		t.Fatalf("one Project resolved a sibling preset without review: %v", err)
	}
	saved, err := fixture.store.Get(ctx, authority[0].Key)
	if err != nil || saved.Entry == nil {
		t.Fatalf("load fixture preset row: %v", err)
	}
	substituted := bytes.Replace(saved.Entry.Value, []byte(`"port":8080`), []byte(`"port":8081`), 1)
	if bytes.Equal(substituted, saved.Entry.Value) {
		t.Fatal("fixture did not substitute the exact stored payload")
	}
	if _, err := fixture.store.Put(ctx, authority[0].Key, substituted); err != nil {
		t.Fatal(err)
	}
	if _, _, err := fixture.repo.ReadReviewedPreset(ctx, fixture.tenantID, fixture.projectID, first.ID); err == nil {
		t.Fatal("substituted data resolved under a previously reviewed digest")
	}
}

func TestPreviewPresetReviewFencesProjectDeletion(t *testing.T) {
	fixture := newPresetCatalogFixture(t)
	ctx := t.Context()
	review := fixture.prepare(t, fixture.value)
	key := deletions.TombstoneKey(string(deletions.DeletionTargetProject), fixture.projectID)
	if _, err := fixture.store.Put(ctx, key, []byte("deletion authority")); err != nil {
		t.Fatal(err)
	}
	fixture.commit(t, review, false)
	if _, err := fixture.repo.PrepareReview(ctx, fixture.tenantID, fixture.projectID, fixture.value, 0); err == nil {
		t.Fatal("a deleting Project issued another reviewed preset")
	}
	if _, err := fixture.repo.Lookup(ctx, fixture.tenantID, fixture.projectID, review.ID, 0); !isKind(
		err,
		errs.KindRequestNotFound,
	) {
		t.Fatalf("contended review left durable catalog data: %v", err)
	}
}

type presetCatalogFixture struct {
	store                          *releaseLogMemoryStore
	repo                           *gitpreviewpreset.Repository
	tenantID, projectID, siblingID string
	value                          preset.Preset
}

func newPresetCatalogFixture(t *testing.T) presetCatalogFixture {
	t.Helper()
	ctx := t.Context()
	store := &releaseLogMemoryStore{memoryHierarchyStore: newMemoryHierarchyStore()}
	owners, err := newHierarchyRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	tenant := hierarchy.TenantRecord{ID: ids.New(ids.KindTenant), Slug: "preset-owner", Name: "Preset owner"}
	if _, err := owners.CreateTenant(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	projectID, siblingID := ids.New(ids.KindProject), ids.New(ids.KindProject)
	for _, record := range []hierarchy.ProjectRecord{
		{ID: projectID, TenantID: tenant.ID, Slug: "preview", Name: "Preview", Kind: hierarchy.ProjectKindTenant},
		{ID: siblingID, TenantID: tenant.ID, Slug: "sibling", Name: "Sibling", Kind: hierarchy.ProjectKindTenant},
	} {
		if _, err := owners.CreateProject(ctx, record); err != nil {
			t.Fatal(err)
		}
	}
	repo, err := gitpreviewpreset.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	return presetCatalogFixture{
		store: store, repo: repo, tenantID: tenant.ID, projectID: projectID, siblingID: siblingID,
		value: preset.Preset{
			Image: "registry.example.com/seed@sha256:" + strings.Repeat("c", 64),
			Port:  8080, HealthPath: "/ready", CPUMillicore: 200, MemoryMiB: 128,
		},
	}
}

func (fixture presetCatalogFixture) prepare(t *testing.T, value preset.Preset) gitpreviewpreset.PreparedReview {
	t.Helper()
	review, err := fixture.repo.PrepareReview(t.Context(), fixture.tenantID, fixture.projectID, value, 0)
	if err != nil {
		t.Fatal(err)
	}
	return review
}

func (fixture presetCatalogFixture) commit(t *testing.T, review gitpreviewpreset.PreparedReview, want bool) int64 {
	t.Helper()
	result, err := fixture.store.Transact(t.Context(), review.Conditions, review.Mutations)
	if err != nil || result.Succeeded != want {
		t.Fatalf("preset review transaction = %#v %v, want applied %t", result, err, want)
	}
	return result.Revision
}
