package etcd

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/gitpreviewbuild"
	policy "github.com/AlanD20/groundplane/internal/common/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestPreviewPolicySourceIndexAndEffectsChangeAtomically(t *testing.T) {
	fixture := newPreviewPolicyFixture(t)
	ctx := t.Context()
	left := fixture.prepare(t, fixture.policy, 0)
	second := fixture.policy
	second.ProjectID = fixture.second
	right := fixture.prepare(t, second, 0)

	firstRevision := fixture.commit(t, left, true)
	fixture.commit(t, right, false)
	fixture.commit(t, fixture.prepare(t, second, 0), true)
	index, err := fixture.repo.Find(ctx, fixture.policy.Source, 0)
	if err != nil || len(index.Policies) != 2 || index.Condition.ModRevision <= firstRevision {
		t.Fatalf("source membership was lost across concurrent writes: %#v %v", index, err)
	}
	original, err := fixture.repo.Lookup(ctx, fixture.policy.ProjectID, index.ReadRevision)
	if err != nil {
		t.Fatal(err)
	}
	guards, err := fixture.repo.Conditions(ctx, original)
	if err != nil {
		t.Fatal(err)
	}
	forged := original
	forged.Policy.BaseRef = "unreviewed"
	if _, err := fixture.repo.Conditions(ctx, forged); err == nil {
		t.Fatal("a forged policy with the real revision authorized effects")
	}
	retargeted := original.Policy
	retargeted.BaseRef = "release/stable"
	retargetedRevision := fixture.commit(t, fixture.prepare(t, retargeted, original.Revision), true)
	fixture.commit(t, gitpreviewpolicy.Change{Conditions: guards}, false)
	fixture.commit(t, gitpreviewpolicy.Change{Conditions: []keyvalue.Condition{index.Condition}}, false)
	current, err := fixture.repo.Lookup(ctx, retargeted.ProjectID, retargetedRevision)
	if err != nil || current.Policy != retargeted || current.Revision != retargetedRevision {
		t.Fatalf("retargeted policy is unavailable: %#v %v", current, err)
	}
	reassigned := retargeted
	reassigned.Source.RepositoryID++
	fixture.commit(t, fixture.prepare(t, reassigned, retargetedRevision), true)
	oldIndex, err := fixture.repo.Find(ctx, retargeted.Source, 0)
	if err != nil || len(oldIndex.Policies) != 1 || oldIndex.Policies[0].Policy.ProjectID != second.ProjectID {
		t.Fatalf("replaced source retained the wrong project: %#v %v", oldIndex, err)
	}
	newIndex, err := fixture.repo.Find(ctx, reassigned.Source, oldIndex.ReadRevision)
	if err != nil || len(newIndex.Policies) != 1 || newIndex.Policies[0].Policy != reassigned {
		t.Fatalf("new source did not acquire the exact project: %#v %v", newIndex, err)
	}
}

func TestPreviewPolicyScopeAndConnectionFenceEffectsButNotWithdrawal(t *testing.T) {
	fixture := newPreviewPolicyFixture(t)
	ctx := t.Context()
	wrongInstallation := fixture.policy
	wrongInstallation.Source.InstallationID++
	if _, err := fixture.repo.PrepareSave(ctx, wrongInstallation, 0); err == nil {
		t.Fatal("a different GitHub installation was authorized")
	}
	revision := fixture.commit(t, fixture.prepare(t, fixture.policy, 0), true)
	snapshot, err := fixture.repo.Lookup(ctx, fixture.policy.ProjectID, revision)
	if err != nil {
		t.Fatal(err)
	}
	guards, err := fixture.repo.Conditions(ctx, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	tombstone := deletions.TombstoneKey(string(deletions.DeletionTargetProject), fixture.policy.ProjectID)
	if _, err := fixture.store.Put(ctx, tombstone, []byte("pending deletion")); err != nil {
		t.Fatal(err)
	}
	fixture.commit(t, gitpreviewpolicy.Change{Conditions: guards}, false)
	if _, err := fixture.store.Delete(ctx, tombstone); err != nil {
		t.Fatal(err)
	}
	revoked, err := fixture.connections.Revoke(
		ctx,
		fixture.connection.Record.Scope,
		fixture.connection.Record.ID,
		fixture.connection.Revision,
		fixture.connection.Record.Generation,
		fixture.connection.Record.CreatedAt.Add(time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	fixture.commit(t, gitpreviewpolicy.Change{Conditions: guards}, false)
	current, err := fixture.repo.Lookup(ctx, fixture.policy.ProjectID, revoked.Revision)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.repo.Conditions(ctx, current); err == nil {
		t.Fatal("a revoked GitHub App connection authorized new effects")
	}
	remove, err := fixture.repo.PrepareRemove(ctx, fixture.policy.ProjectID, revision)
	if err != nil {
		t.Fatal(err)
	}
	fixture.commit(t, remove, true)
	index, err := fixture.repo.Find(ctx, fixture.policy.Source, 0)
	if err != nil || len(index.Policies) != 0 || index.Condition.ModRevision != 0 {
		t.Fatalf("withdrawal left a positive source discovery root: %#v %v", index, err)
	}
}

type previewPolicyFixture struct {
	store       *releaseLogMemoryStore
	repo        *gitpreviewpolicy.Repository
	connections *githubconnection.Repository
	connection  keyvalue.Versioned[githubconnection.Connection]
	policy      policy.Policy
	second      string
}

func newPreviewPolicyFixture(t *testing.T) previewPolicyFixture {
	t.Helper()
	ctx := t.Context()
	store := &releaseLogMemoryStore{memoryHierarchyStore: newMemoryHierarchyStore()}
	tenantID, projectID, second := ids.New(ids.KindTenant), ids.New(ids.KindProject), ids.New(ids.KindProject)
	encoded, err := hierarchy.EncodeTenant(
		hierarchy.TenantRecord{ID: tenantID, Slug: "preview-tenant", Name: "Preview tenant"},
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(ctx, hierarchy.TenantKey(tenantID), encoded); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{projectID, second} {
		encoded, err := hierarchy.EncodeProject(hierarchy.ProjectRecord{
			ID: id, TenantID: tenantID, Slug: "preview-project", Name: "Preview project", Kind: hierarchy.ProjectKindTenant,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.Put(ctx, hierarchy.ProjectKey(id), encoded); err != nil {
			t.Fatal(err)
		}
	}
	connections, err := githubconnection.NewRepository(store, previewPolicyFixtureCipher{})
	if err != nil {
		t.Fatal(err)
	}
	connection, err := connections.Create(ctx, githubconnection.CreateInput{
		Scope: githubconnection.Scope{Kind: ids.KindTenant, ID: tenantID}, Name: "Preview App",
		AppID: 1, InstallationID: 2, CreatedAt: time.Now().UTC(), PrivateKeyPEM: []byte("test only"),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	repository, err := gitpreviewpolicy.NewRepository(store, connections)
	if err != nil {
		t.Fatal(err)
	}
	decision := policy.Policy{
		TenantID: tenantID, ProjectID: projectID, BaseRef: "main", HostnameSuffix: "preview.example.com",
		PresetID: "sha256:" + strings.Repeat("a", 64), CIDRPool: "10.5.0.0/24", Quota: 8,
		Delivery: gitpreviewbuild.Config{
			WorkflowID: 9, WorkflowRef: "trusted-workflows", WorkflowCommit: strings.Repeat("b", 40),
			Dockerfile: "Dockerfile", BuildContext: ".", RunnerLabel: "project-runner",
		},
		Source: policy.Source{
			ScopeKind: connection.Record.Scope.Kind, ScopeID: connection.Record.Scope.ID,
			ConnectionID: connection.Record.ID, Generation: connection.Record.Generation,
			InstallationID: connection.Record.InstallationID, RepositoryID: 3,
		},
	}
	return previewPolicyFixture{
		store: store, repo: repository, connections: connections, connection: connection, policy: decision, second: second,
	}
}

func (fixture previewPolicyFixture) prepare(
	t *testing.T,
	decision policy.Policy,
	revision int64,
) gitpreviewpolicy.Change {
	t.Helper()
	change, err := fixture.repo.PrepareSave(t.Context(), decision, revision)
	if err != nil {
		t.Fatal(err)
	}
	return change
}

func (fixture previewPolicyFixture) commit(t *testing.T, change gitpreviewpolicy.Change, want bool) int64 {
	t.Helper()
	result, err := fixture.store.Transact(t.Context(), change.Conditions, change.Mutations)
	if err != nil || result.Succeeded != want {
		t.Fatalf("policy transaction = %+v, %v; want applied %t", result, err, want)
	}
	return result.Revision
}

type previewPolicyFixtureCipher struct{}

func (previewPolicyFixtureCipher) Seal(_ context.Context, public []byte) ([]byte, error) {
	return bytes.Clone(public), nil
}
func (previewPolicyFixtureCipher) Open(_ context.Context, sealed []byte) ([]byte, error) {
	return bytes.Clone(sealed), nil
}
