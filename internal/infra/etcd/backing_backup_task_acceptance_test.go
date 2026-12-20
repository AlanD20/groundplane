package etcd

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/internal/infra/etcd/taskjournal"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestBackingBackupAcceptanceCapturesAncestryBeforePreparation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := newMemoryHierarchyStore()
	backing := seedReadyBackingBackupOwner(t, store, 1120, "instance-capture")
	repository, err := newBackupRuntimeRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	result, err := store.Transact(ctx, nil, []keyvalue.Mutation{
		{Type: keyvalue.MutationDelete, Key: services.ServiceRuntimeKey(backing.ServiceID)},
		{Type: keyvalue.MutationDelete, Key: blueprints.EnvironmentBlueprintHeadKey(backing.EnvironmentID)},
	})
	if err != nil || !result.Succeeded {
		t.Fatalf("remove execution fixture inputs: %#v, %v", result, err)
	}
	accepted, err := repository.ReadBackingBackupTaskAcceptance(ctx, backing.ProjectID)
	if err != nil || accepted.Owner != (taskjournal.TaskOwner{
		WorkspaceType: taskjournal.TaskWorkspacePlatform, ProjectID: backing.ProjectID, EnvironmentID: backing.EnvironmentID,
	}) {
		t.Fatalf("read pending Backing ownership before preparation: %#v, %v", accepted, err)
	}
	if _, err := repository.ReadBackupTaskAcceptance(ctx, backing.EnvironmentID); !isKind(
		err,
		errs.KindValidationFailed,
	) {
		t.Fatalf("consumer Environment route accepted a Backing Service: %v", err)
	}
	tenantID := hierarchyTestID(ids.KindTenant, 1130)
	tenantProjectID := hierarchyTestID(ids.KindProject, 1131)
	projects, err := newHierarchyRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := projects.CreateTenant(ctx, hierarchy.TenantRecord{ID: tenantID, Slug: "tenant-capture-test", Name: "Tenant"}); err != nil {
		t.Fatal(err)
	}
	if _, err := projects.CreateProject(ctx, hierarchy.ProjectRecord{
		ID: tenantProjectID, TenantID: tenantID, Slug: "tenant-project", Name: "Tenant Project", Kind: hierarchy.ProjectKindTenant,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := repository.ReadBackingBackupTaskAcceptance(ctx, tenantProjectID); !isKind(
		err,
		errs.KindBackingServiceNotFound,
	) {
		t.Fatalf("Backing route accepted a consumer Project: %v", err)
	}
	result, err = store.Transact(ctx, nil, []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: deletions.TombstoneKey(deletions.BackingServiceTombstoneKind, backing.ProjectID),
		Value: []byte("pending deletion"),
	}})
	if err != nil || !result.Succeeded {
		t.Fatalf("publish Backing deletion fence: %#v, %v", result, err)
	}
	key := "/test/backing-capture/admitted"
	result, err = store.Transact(ctx, accepted.Guards, []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: key, Value: []byte("admitted")},
	})
	if err != nil || result.Succeeded {
		t.Fatalf("deletion race allowed stale capture admission: %#v, %v", result, err)
	}
	if _, err := repository.ReadBackingBackupTaskAcceptance(ctx, backing.ProjectID); !isKind(
		err,
		errs.KindResourceInUse,
	) {
		t.Fatalf("Backing route admitted a deleting Project: %v", err)
	}
}
