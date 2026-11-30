package controllerrelease

import (
	"testing"
	"time"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/ids"
)

func TestMaintenanceWorkerRequiresLivePinnedRepair(t *testing.T) {
	ctx := t.Context()
	store, native, plan, _ := qualifiedMaintenanceFixture(t)
	manifest, err := store.Inspect(ctx, plan.RepairRelease)
	if err != nil {
		t.Fatal(err)
	}
	executing := manifest.ControllerSHA256
	if err := store.FenceMaintenance(ctx, plan.OperationID); err != nil {
		t.Fatal(err)
	}
	if err := store.ArmMaintenance(ctx, plan); err != nil {
		t.Fatal(err)
	}
	isolated, err := store.AdvanceMaintenance(ctx, plan, upgrade.MaintenanceIsolated)
	if err != nil {
		t.Fatal(err)
	}
	repairing, err := store.AdvanceMaintenance(ctx, isolated, upgrade.MaintenanceRepairing)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.AuthorizeMaintenanceWorker(ctx, plan.OperationID, executing); err == nil {
		t.Fatal("worker ran without an immutable plan")
	}
	if err := store.StageMaintenancePlan(ctx, plan); err != nil {
		t.Fatal(err)
	}
	current, err := store.AuthorizeMaintenanceWorker(ctx, plan.OperationID, executing)
	if err != nil || !current.SameOperation(repairing) || current.Phase != upgrade.MaintenanceRepairing {
		t.Fatalf("worker did not receive the active repair selection: %v", err)
	}
	if _, err := store.AuthorizeMaintenanceWorker(ctx, plan.OperationID, plan.Predecessor); err == nil {
		t.Fatal("different executable authorized")
	}
	bootID := store.bootID
	store.bootID = "22222222-2222-4222-8222-222222222222"
	if _, err := store.AuthorizeMaintenanceWorker(ctx, plan.OperationID, executing); err == nil {
		t.Fatal("worker was authorized after reboot")
	}
	store.bootID = bootID
	checks := 0
	store.now = func() time.Time {
		checks++
		if checks == 1 {
			return plan.StartedAt
		}
		return plan.Deadline
	}
	if _, err := store.AuthorizeMaintenanceWorker(ctx, plan.OperationID, executing); err == nil {
		t.Fatal("worker was authorized after verification crossed the deadline")
	}
	store.now = func() time.Time { return plan.StartedAt }
	changed := native
	changed.TaskID = ids.New(ids.KindTask)
	if err := store.writeJournal(ctx, changed); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AuthorizeMaintenanceWorker(ctx, plan.OperationID, executing); err == nil {
		t.Fatal("worker ran against changed native journal bytes")
	}
	if err := store.writeJournal(ctx, native); err != nil {
		t.Fatal(err)
	}
	if err := store.root.Remove(upgrade.MaintenanceFenceLeaf); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AuthorizeMaintenanceWorker(ctx, plan.OperationID, executing); err == nil {
		t.Fatal("worker ran without the owned startup fence")
	}
}
