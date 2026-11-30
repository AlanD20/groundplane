package controllerrelease

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"
	"time"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestMaintenanceSurvivesReopenAndOnlyRestoresAfterReboot(t *testing.T) {
	ctx := t.Context()
	store, native, maintenance, installed := qualifiedMaintenanceFixture(t)
	now := maintenance.StartedAt
	if err := store.ArmMaintenance(ctx, maintenance); err == nil {
		t.Fatal("maintenance armed without a durable startup fence")
	}
	if err := store.FenceMaintenance(ctx, maintenance.OperationID); err != nil {
		t.Fatal(err)
	}
	if err := store.Guard(ctx, now); !errors.Is(err, errs.New(errs.KindResourceInUse, "")) {
		t.Fatalf("startup crossed the fence before arming: %v", err)
	}
	if err := store.ArmMaintenance(ctx, maintenance); err != nil {
		t.Fatal(err)
	}
	if err := store.ArmMaintenance(ctx, maintenance); err != nil {
		t.Fatalf("exact arm replay failed: %v", err)
	}
	if err := store.Guard(ctx, now); !errors.Is(err, errs.New(errs.KindResourceInUse, "")) {
		t.Fatalf("normal startup crossed the maintenance fence: %v", err)
	}
	update := native
	update.Phase = upgrade.PhasePrepared
	update.TaskID = ids.New(ids.KindTask)
	if err := store.Prepare(ctx, update); !errors.Is(err, errs.New(errs.KindResourceInUse, "")) {
		t.Fatalf("ordinary update crossed the maintenance fence: %v", err)
	}
	other := maintenance
	other.OperationID = ids.New(ids.KindOperation)
	if err := store.FenceMaintenance(ctx, other.OperationID); !errors.Is(err, errs.New(errs.KindResourceInUse, "")) {
		t.Fatalf("concurrent maintenance replaced the active operation: %v", err)
	}
	isolated, err := store.AdvanceMaintenance(ctx, maintenance, upgrade.MaintenanceIsolated)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.ArmMaintenance(ctx, maintenance); err == nil {
		t.Fatal("stale arm replay could begin the maintenance stop again")
	}
	reopened, err := openStore(ctx, store.root.Name(), store.uid)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := reopened.Close(); err != nil {
			t.Error(err)
		}
	})
	reopened.bootID = "22222222-2222-4222-8222-222222222222"
	if reopened.bootID == maintenance.BootID {
		t.Fatal("fixture did not simulate a new boot")
	}
	newBinaryRoot, err := openDirectory(ctx, store.binaries, ".")
	if err != nil {
		t.Fatal(err)
	}
	reopened.binaries = newBinaryRoot
	saved, found, err := reopened.Maintenance(ctx)
	if err != nil || !found || !saved.SameOperation(isolated) || saved.Phase != isolated.Phase {
		t.Fatalf("maintenance state did not survive reopening: %+v, %v", saved, err)
	}
	if _, err := reopened.AdvanceMaintenance(ctx, saved, upgrade.MaintenanceRepairing); err == nil {
		t.Fatal("a different boot resumed repair instead of restoring the predecessor")
	}
	restoring, err := reopened.AdvanceMaintenance(ctx, saved, upgrade.MaintenanceRestoring)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reopened.AdvanceMaintenance(ctx, restoring, upgrade.MaintenanceRestored); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Guard(ctx, now); !errors.Is(err, errs.New(errs.KindResourceInUse, "")) {
		t.Fatalf("restoration cleared the startup fence before its owner released it: %v", err)
	}
	if err := reopened.ReleaseMaintenanceFence(ctx, maintenance.OperationID); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Guard(ctx, now); err != nil {
		t.Fatalf("confirmed restoration left normal startup blocked: %v", err)
	}
	nativeBytes, err := reopened.read(ctx, reopened.root, "journal.json", maximumJournalBytes)
	if err != nil || upgrade.Hash(nativeBytes) != maintenance.NativeJournal {
		t.Fatalf("maintenance replaced the native activation journal: %v", err)
	}
	assertInstalled(t, reopened, installed)
	if err := reopened.FenceMaintenance(ctx, other.OperationID); err != nil {
		t.Fatal(err)
	}
	if err := reopened.ReleaseMaintenanceFence(ctx, maintenance.OperationID); err == nil {
		t.Fatal("stale supervisor released another operation's startup fence")
	}
}

func TestMaintenanceRequiresExactPredecessorBeforeRestored(t *testing.T) {
	ctx := t.Context()
	store, _, maintenance, _ := qualifiedMaintenanceFixture(t)
	if err := store.FenceMaintenance(ctx, maintenance.OperationID); err != nil {
		t.Fatal(err)
	}
	foreign := maintenance
	foreign.NativeJournal = upgrade.Hash([]byte("different native operation"))
	if err := store.ArmMaintenance(ctx, foreign); err == nil {
		t.Fatal("maintenance armed against a changed native activation journal")
	}
	if err := store.ArmMaintenance(ctx, maintenance); err != nil {
		t.Fatal(err)
	}
	store.now = func() time.Time { return maintenance.Deadline }
	if _, err := store.AdvanceMaintenance(ctx, maintenance, upgrade.MaintenanceIsolated); err == nil {
		t.Fatal("a timed out maintenance operation entered its repair phase")
	}
	restoring, err := store.AdvanceMaintenance(ctx, maintenance, upgrade.MaintenanceRestoring)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.binaries.Remove("controller"); err != nil {
		t.Fatal(err)
	}
	if err := store.binaries.WriteFile("controller", []byte("unexpected executable"), 0o500); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AdvanceMaintenance(ctx, restoring, upgrade.MaintenanceRestored); err == nil {
		t.Fatal("maintenance treated the wrong installed executable as restored")
	}
	saved, found, err := store.Maintenance(ctx)
	if err != nil || !found || saved.Phase != upgrade.MaintenanceRestoring {
		t.Fatalf("failed restoration lost the durable maintenance fence: %+v, %v", saved, err)
	}
}

func TestMaintenanceRejectsChangedRepairArtifactAfterArming(t *testing.T) {
	ctx := t.Context()
	store, _, maintenance, _ := qualifiedMaintenanceFixture(t)
	if err := store.FenceMaintenance(ctx, maintenance.OperationID); err != nil {
		t.Fatal(err)
	}
	if err := store.ArmMaintenance(ctx, maintenance); err != nil {
		t.Fatal(err)
	}
	isolated, err := store.AdvanceMaintenance(ctx, maintenance, upgrade.MaintenanceIsolated)
	if err != nil {
		t.Fatal(err)
	}
	staged, err := store.releaseDirectory(ctx, maintenance.RepairRelease)
	if err != nil {
		t.Fatal(err)
	}
	defer staged.Close()
	if err := staged.Remove("controller"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AdvanceMaintenance(ctx, isolated, upgrade.MaintenanceRepairing); err == nil {
		t.Fatal("repair started with a missing pinned executable")
	}
	if _, err := store.AdvanceMaintenance(ctx, isolated, upgrade.MaintenanceRestoring); err != nil {
		t.Fatalf("loss of the staged repair prevented predecessor restoration: %v", err)
	}
}

func TestMaintenanceRechecksDeadlineAfterArtifactVerification(t *testing.T) {
	ctx := t.Context()
	store, _, maintenance, _ := qualifiedMaintenanceFixture(t)
	if err := store.FenceMaintenance(ctx, maintenance.OperationID); err != nil {
		t.Fatal(err)
	}
	checks := 0
	store.now = func() time.Time {
		checks++
		if checks == 1 {
			return maintenance.StartedAt
		}
		return maintenance.Deadline
	}
	if err := store.ArmMaintenance(ctx, maintenance); err == nil {
		t.Fatal("maintenance armed after its verification exhausted the repair window")
	}
	if _, found, err := store.Maintenance(ctx); err != nil || found {
		t.Fatalf("expired preflight armed the maintenance journal: %t, %v", found, err)
	}
	if err := store.ReleaseMaintenanceFence(ctx, maintenance.OperationID); err != nil {
		t.Fatalf("failed preflight retained ownership of the startup fence: %v", err)
	}
}

func qualifiedMaintenanceFixture(t *testing.T) (*Store, upgrade.Journal, upgrade.MaintenanceJournal, []byte) {
	t.Helper()
	ctx := t.Context()
	store, native, _, installed := activationStore(t)
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := store.Prepare(ctx, native); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Advance(ctx, native.TaskID, upgrade.PhasePrepared, upgrade.PhaseActivating); err != nil {
		t.Fatal(err)
	}
	if err := store.Activate(ctx, native.TaskID); err != nil {
		t.Fatal(err)
	}
	if err := store.Guard(ctx, native.StartedAt.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	native, err := store.Advance(ctx, native.TaskID, upgrade.PhaseStarting, upgrade.PhaseHealthy)
	if err != nil {
		t.Fatal(err)
	}
	nativeBytes, err := store.read(ctx, store.root, "journal.json", maximumJournalBytes)
	if err != nil {
		t.Fatal(err)
	}
	binary := []byte("verified maintenance Controller")
	build, err := upgrade.DescribeBuild(upgrade.Hash(binary), "0.2.0", native.Manifest.ControllerSource)
	if err != nil {
		t.Fatal(err)
	}
	metadata, err := json.Marshal(build)
	if err != nil {
		t.Fatal(err)
	}
	repair, err := store.Stage(ctx, metadata, bytes.NewReader(binary), native.Manifest.AgentImage)
	if err != nil {
		t.Fatal(err)
	}
	now := native.StartedAt.Add(time.Hour)
	store.now = func() time.Time { return now }
	maintenance := upgrade.MaintenanceJournal{
		Schema: 1, OperationID: ids.New(ids.KindOperation), Phase: upgrade.MaintenanceArmed, BootID: store.bootID,
		StartedAt: now, Deadline: now.Add(time.Minute), Predecessor: native.Manifest.ControllerSHA256,
		NativeJournal: upgrade.Hash(nativeBytes), RepairRelease: repair.Release, ReadRevision: 42,
		ExpiredAssignment: workexecution.Attempt{
			ID: ids.New(ids.KindAttempt), TaskID: ids.New(ids.KindTask), WorkItemID: ids.New(ids.KindWorkItem),
			Number: 2, Direction: workexecution.Recovery, AssignedAt: now.Add(-time.Minute),
			Deadline: now.Add(-time.Second),
			Executor: workexecution.Identity{Executor: workexecution.Agent, HostID: ids.New(ids.KindHost),
				AgentID: ids.New(ids.KindAgent), Generation: 3},
			Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: string(upgrade.Hash(binary))[7:]},
		},
	}
	return store, native, maintenance, installed
}
