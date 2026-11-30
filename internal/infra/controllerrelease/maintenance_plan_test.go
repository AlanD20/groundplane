package controllerrelease

import (
	"os"
	"testing"
	"time"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestMaintenancePlanSealsOneConcurrentPublication(t *testing.T) {
	store, original := maintenancePlanFixture(t)
	changed := original
	changed.RepairRelease = upgrade.Hash([]byte("different repair"))
	type publication struct {
		plan upgrade.MaintenanceJournal
		err  error
	}
	results := make(chan publication, 2)
	for _, plan := range []upgrade.MaintenanceJournal{original, changed} {
		go func() { results <- publication{plan: plan, err: store.StageMaintenancePlan(t.Context(), plan)} }()
	}
	first, second := <-results, <-results
	if first.err != nil {
		first, second = second, first
	}
	if first.err != nil || second.err == nil {
		t.Fatalf("conflicting plan publications = %v and %v", first.err, second.err)
	}
	if err := store.StageMaintenancePlan(t.Context(), first.plan); err != nil {
		t.Fatalf("exact plan replay failed: %v", err)
	}
	reopened, err := os.OpenRoot(store.root.Name())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	store = &Store{root: reopened, uid: store.uid, bootID: "22222222-2222-4222-8222-222222222222"}
	saved, err := store.LoadMaintenancePlan(t.Context(), original.OperationID)
	if err != nil || !saved.SameOperation(first.plan) || saved.Phase != upgrade.MaintenanceArmed {
		t.Fatalf("reopened plan differs from the published plan: %v", err)
	}
}

func TestMaintenancePlanRejectsUnsafeSelection(t *testing.T) {
	store, original := maintenancePlanFixture(t)
	ctx := t.Context()
	invalid := original
	invalid.Phase = upgrade.MaintenanceRepairing
	if err := store.StageMaintenancePlan(ctx, invalid); err == nil {
		t.Fatal("non-Armed plan was staged")
	}
	if err := store.StageMaintenancePlan(ctx, original); err != nil {
		t.Fatal(err)
	}
	wrongID := ids.New(ids.KindOperation)
	leaf := maintenancePlanLeaf(original.OperationID)
	wrongLeaf := maintenancePlanLeaf(wrongID)
	if err := store.root.Symlink(leaf, wrongLeaf); err != nil {
		t.Fatal(err)
	}
	if _, err := store.LoadMaintenancePlan(ctx, wrongID); err == nil {
		t.Fatal("symlinked plan was loaded")
	}
	other := original
	other.OperationID = wrongID
	if err := store.StageMaintenancePlan(ctx, other); err == nil {
		t.Fatal("staging replaced a symlink")
	}
	if err := store.root.Remove(wrongLeaf); err != nil {
		t.Fatal(err)
	}
	if err := store.root.Rename(leaf, wrongLeaf); err != nil {
		t.Fatal(err)
	}
	if _, err := store.LoadMaintenancePlan(ctx, wrongID); err == nil {
		t.Fatal("plan loaded with an operation ID that differs from its leaf")
	}
}

func maintenancePlanFixture(t *testing.T) (*Store, upgrade.MaintenanceJournal) {
	t.Helper()
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	const bootID = "11111111-1111-4111-8111-111111111111"
	at := time.Date(2026, time.November, 1, 1, 1, 0, 0, time.UTC)
	digest := upgrade.Hash([]byte("sealed authority"))
	return &Store{root: root, uid: uint32(os.Geteuid()), bootID: bootID}, upgrade.MaintenanceJournal{
		Schema: 1, OperationID: ids.New(ids.KindOperation), Phase: upgrade.MaintenanceArmed,
		BootID: bootID, StartedAt: at, Deadline: at.Add(time.Minute),
		Predecessor: digest, NativeJournal: digest, RepairRelease: digest, ReadRevision: 42,
		ExpiredAssignment: workexecution.Attempt{
			ID: ids.New(ids.KindAttempt), TaskID: ids.New(ids.KindTask), WorkItemID: ids.New(ids.KindWorkItem),
			Number: 2, Direction: workexecution.Recovery, AssignedAt: at.Add(-time.Minute), Deadline: at,
			Executor: workexecution.Identity{Executor: workexecution.Agent, HostID: ids.New(ids.KindHost),
				AgentID: ids.New(ids.KindAgent), Generation: 3},
			Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: string(digest)[7:]},
		},
	}
}
