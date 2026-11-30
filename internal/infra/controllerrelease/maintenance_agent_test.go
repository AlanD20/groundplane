package controllerrelease

import (
	"strings"
	"testing"
	"time"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
)

// A crash between Docker Start and its response leaves the recorded identity
// as the sole authority for the next supervisor to stop that container.
func TestMaintenanceAgentStartAuthoritySurvivesCrash(t *testing.T) {
	ctx := t.Context()
	store, _, plan, _ := qualifiedMaintenanceFixture(t)
	selection, err := store.SelectMaintenance(ctx, plan.RepairRelease, plan.ExpiredAssignment, plan.ReadRevision)
	if err != nil || selection.Predecessor != plan.Predecessor || selection.NativeJournal != plan.NativeJournal ||
		selection.RepairRelease != plan.RepairRelease || selection.ExpiredAssignment != plan.ExpiredAssignment {
		t.Fatalf("did not capture immutable installed release and Work: %v", err)
	}
	plan = selection
	manifest, err := store.Inspect(ctx, plan.RepairRelease)
	if err != nil {
		t.Fatal(err)
	}
	assigned := upgrade.MaintenanceAgent{
		ContainerID: strings.Repeat("a", 64), ImageID: string(upgrade.Hash([]byte("agent-image"))),
		Image:   manifest.AgentImage,
		AgentID: plan.ExpiredAssignment.Executor.AgentID, CredentialGeneration: 21,
		VolumeRoot: environmentpath.DefaultVolumeRoot,
	}
	executing := manifest.ControllerSHA256
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(store.StageMaintenancePlan(ctx, plan))
	must(store.FenceMaintenance(ctx, plan.OperationID))
	must(store.ArmMaintenance(ctx, plan))
	if err := store.RecordMaintenanceAgent(ctx, plan.OperationID, executing, assigned); err == nil {
		t.Fatal("Agent startup authorized before isolation")
	}
	isolated, err := store.AdvanceMaintenance(ctx, plan, upgrade.MaintenanceIsolated)
	must(err)
	repairing, err := store.AdvanceMaintenance(ctx, isolated, upgrade.MaintenanceRepairing)
	must(err)
	if _, found, err := store.LoadMaintenanceAgent(ctx, plan.OperationID); err != nil || found {
		t.Fatalf("no Docker Start was authorized but a receipt exists: %v", err)
	}
	other := assigned
	other.AgentID = ids.New(ids.KindAgent)
	if err := store.RecordMaintenanceAgent(ctx, plan.OperationID, executing, other); err == nil {
		t.Fatal("Agent from another assignment authorized")
	}
	must(store.RecordMaintenanceAgent(ctx, plan.OperationID, executing, assigned))
	if err := store.RecordMaintenanceAgent(ctx, plan.OperationID, executing, assigned); err == nil {
		t.Fatal("same receipt authorized a second Docker Start")
	}
	other = assigned
	other.ContainerID = strings.Repeat("b", 64)
	if err := store.RecordMaintenanceAgent(ctx, plan.OperationID, executing, other); err == nil {
		t.Fatal("a second container replaced the recorded stop authority")
	}
	store.bootID = "22222222-2222-4222-8222-222222222222"
	store.now = func() time.Time { return plan.Deadline.Add(time.Minute) }
	_, err = store.AdvanceMaintenance(ctx, repairing, upgrade.MaintenanceRestoring)
	must(err)
	saved, found, err := store.LoadMaintenanceAgent(ctx, plan.OperationID)
	must(err)
	if !found || saved != assigned {
		t.Fatal("the independent restorer could not recover the exact container identity")
	}
}
