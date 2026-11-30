package etcd

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitgroupauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchydeletion"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestGitGroupAuthorityTracksScopedConnectionAndHierarchyChanges(t *testing.T) {
	ctx := t.Context()
	store := &releaseLogMemoryStore{memoryHierarchyStore: newMemoryHierarchyStore()}
	owners, err := newHierarchyRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	tenant := hierarchy.TenantRecord{ID: ids.New(ids.KindTenant), Slug: "owner", Name: "Owner"}
	other := hierarchy.TenantRecord{ID: ids.New(ids.KindTenant), Slug: "other", Name: "Other"}
	for _, record := range []hierarchy.TenantRecord{tenant, other} {
		if _, err := owners.CreateTenant(ctx, record); err != nil {
			t.Fatal(err)
		}
	}
	project := hierarchy.ProjectRecord{
		ID: ids.New(
			ids.KindProject,
		), TenantID: tenant.ID, Slug: "scoped", Name: "Scoped", Kind: hierarchy.ProjectKindTenant,
	}
	if _, err := owners.CreateProject(ctx, project); err != nil {
		t.Fatal(err)
	}
	environmentID := ids.New(ids.KindEnvironment)
	environment := hierarchy.EnvironmentRecord{
		ID: environmentID, ProjectID: project.ID, Name: "staging",
		NetworkPool: "10.8.0.0/24", VolumeDir: "/var/lib/groundplane/vol/" + tenant.ID + "/" + project.ID + "/" + environmentID,
		ProvisioningState: hierarchy.EnvironmentProvisioningReady, CreateTaskID: ids.New(ids.KindTask), CreatedAt: now,
	}
	if _, err := owners.CreateEnvironment(ctx, environment); err != nil {
		t.Fatal(err)
	}
	connections, err := githubconnection.NewRepository(store, groupConnectionWriterCipher{})
	if err != nil {
		t.Fatal(err)
	}
	scope := githubconnection.Scope{Kind: ids.KindEnvironment, ID: environment.ID}
	created, err := connections.Create(ctx, githubconnection.CreateInput{
		Scope: scope, Name: "GitHub App", AppID: 1, InstallationID: 2,
		PrivateKeyPEM: []byte("fixture only"), CreatedAt: now,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ownerEpoch, otherEpoch := gitgroupauthority.Tenant(tenant.ID), gitgroupauthority.Tenant(other.ID)
	guard := requireGitGroupConnectionEpoch(t, store, ownerEpoch, created.Revision)

	replacement := githubconnection.Credentials{PrivateKeyPEM: []byte("second fixture")}
	rotated, err := connections.Rotate(
		ctx,
		scope,
		created.Record.ID,
		created.Revision,
		1,
		replacement,
		now.Add(time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	assertGitGroupConnectionGuardStale(t, store, guard)
	guard = requireGitGroupConnectionEpoch(t, store, ownerEpoch, rotated.Revision)

	deletions, err := newHierarchyDeletionRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	begin := hierarchyDeletionCreationTestBegin(
		now.Add(2*time.Second),
		hierarchydeletion.HierarchyDeletionTargetEnvironment,
		environment.ID,
		hierarchydeletion.HierarchyDeletionOperationEnvironment,
		"a",
	)
	if _, err := captureHierarchyDeletionFixture(ctx, deletions, begin); err != nil {
		t.Fatal(err)
	}
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	task, _, err := queue.ReadTask(ctx, begin.TaskID, 0)
	if err != nil {
		t.Fatal(err)
	}
	assertGitGroupConnectionGuardStale(t, store, guard)
	deletionGuard := requireGitGroupConnectionEpoch(t, store, ownerEpoch, task.Revision)
	if _, err := connections.Rotate(ctx, scope, created.Record.ID, rotated.Revision, 2, replacement,
		now.Add(3*time.Second)); err == nil {
		t.Fatal("credential rotation was accepted during scope deletion")
	}
	requireGitGroupConnectionEpoch(t, store, ownerEpoch, task.Revision)
	revoked, err := connections.Revoke(ctx, scope, created.Record.ID, rotated.Revision, 2, now.Add(3*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	assertGitGroupConnectionGuardStale(t, store, deletionGuard)
	guard = requireGitGroupConnectionEpoch(t, store, ownerEpoch, revoked.Revision)

	rejection, _, err := deletions.PrepareHierarchyPlanningRejection(ctx, task, revoked.Revision,
		hierarchydeletion.PlanningDependencyConflict, now.Add(4*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(rejection.Mutations)
	result, err := store.Transact(ctx, rejection.Conditions, rejection.Mutations)
	if err != nil || !result.Succeeded {
		t.Fatalf("scope planning rejection was not atomic: %#v %v", result, err)
	}
	assertGitGroupConnectionGuardStale(t, store, guard)
	requireGitGroupConnectionEpoch(t, store, ownerEpoch, result.Revision)
	otherGuard, err := gitgroupauthority.ReadAt(ctx, store, result.Revision, otherEpoch)
	if err != nil || len(otherGuard) != 1 || otherGuard[0].ModRevision != 0 {
		t.Fatalf("an unrelated tenant's revision advanced: %#v %v", otherGuard, err)
	}
}

func requireGitGroupConnectionEpoch(t *testing.T, store *releaseLogMemoryStore, scope gitgroupauthority.Scope,
	revision int64,
) []keyvalue.Condition {
	t.Helper()
	guard, err := gitgroupauthority.ReadAt(t.Context(), store, revision, scope)
	if err != nil || len(guard) != 1 || guard[0].ModRevision != revision {
		t.Fatalf(
			"authority marker not written with the native transaction: %#v %v, want revision %d",
			guard,
			err,
			revision,
		)
	}
	return guard
}

func assertGitGroupConnectionGuardStale(t *testing.T, store *releaseLogMemoryStore, guard []keyvalue.Condition) {
	t.Helper()
	result, err := store.Transact(t.Context(), guard, nil)
	if err != nil || result.Succeeded {
		t.Fatalf("stale Git Group proof was accepted: %#v %v", result, err)
	}
}

type groupConnectionWriterCipher struct{}

func (groupConnectionWriterCipher) Seal(_ context.Context, value []byte) ([]byte, error) {
	return bytes.Clone(value), nil
}

func (groupConnectionWriterCipher) Open(_ context.Context, value []byte) ([]byte, error) {
	return bytes.Clone(value), nil
}
