package etcd

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchydeletion"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchydeletionplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestHierarchyPlanPublishesBindingsForOriginalTaskWorkIDs(t *testing.T) {
	ctx := t.Context()
	store := newMemoryHierarchyStore()
	owners, err := newHierarchyRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	tenantID := hierarchyTestID(ids.KindTenant, 361)
	if _, err := owners.CreateTenant(ctx, hierarchy.TenantRecord{ID: tenantID, Slug: "retire", Name: "Retire"}); err != nil {
		t.Fatal(err)
	}
	repository, err := newHierarchyDeletionRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	acceptedAt := time.Date(2026, 8, 28, 17, 30, 0, 0, time.UTC)
	begin := hierarchyDeletionCreationTestBegin(acceptedAt, hierarchydeletion.HierarchyDeletionTargetTenant,
		tenantID, hierarchydeletion.HierarchyDeletionOperationTenant, "b")
	begin.CreatedAt = acceptedAt.Add(10 * time.Millisecond)
	capture, err := captureHierarchyDeletionFixture(ctx, repository, begin)
	if err != nil {
		t.Fatal(err)
	}
	operation := capture.Operation
	membership, err := repository.FreezeMembership(ctx, operation)
	if err != nil {
		t.Fatal(err)
	}
	actions, err := repository.BindActions(ctx, operation, []hierarchydeletionplanning.HierarchyDeletionPlannedAction{{
		ID: "tenant-finalizer", NodeID: "tenant:" + tenantID + ":finalize", ParentOperationID: begin.OperationID,
		ActionKind: hierarchydeletion.HierarchyDeletionTenantFinalize, TargetKind: membership.RootTargetKind,
		TargetID: tenantID, TargetRevision: membership.RootRevision,
		ProcedureInput: hierarchydeletionplanning.HierarchyDeletionProcedureInput{
			Kind: hierarchydeletion.HierarchyDeletionProcedureController, ControllerFinalizer: &membership.RootProcedureInput,
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.AppendActions(ctx, operation, actions, 0, true); err != nil {
		t.Fatal(err)
	}
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	task, revision, err := queue.ReadTask(ctx, begin.TaskID, 0)
	if err != nil {
		t.Fatal(err)
	}
	graph, _, err := repository.LoadWorkGraph(ctx, task, revision)
	if err != nil || len(graph) != 1 {
		t.Fatalf("load published removal graph: %v", err)
	}
	stored, err := store.Get(ctx, hierarchydeletion.WorkBindingKey(graph[0].ID))
	if err != nil || stored.Entry == nil {
		t.Fatalf("published Work %s has no action binding: %v", graph[0].ID, err)
	}
	binding, err := hierarchydeletion.DecodeWorkBinding(stored.Entry.Value)
	if err != nil || binding.TaskID != begin.TaskID || binding.OperationID != begin.OperationID ||
		binding.Ordinal != 0 {
		t.Fatalf("Work binding is outside its published graph: %#v, %v", binding, err)
	}
}
