package controllerupgrade

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestMaintenanceSupervisorRestoresBeforeReleasingTheFence(t *testing.T) {
	for _, failure := range []string{"", "fence", "isolate", "repair"} {
		t.Run(failure, func(t *testing.T) {
			plan := supervisorPlan()
			fixture := &maintenanceSupervisorFixture{failure: failure}
			supervisor, err := NewMaintenanceSupervisor(fixture, fixture, maintenanceTestRepair{fixture})
			if err != nil {
				t.Fatal(err)
			}
			err = supervisor.Run(t.Context(), plan)
			if (err != nil) != (failure != "") {
				t.Fatalf("failure point %q produced %v", failure, err)
			}
			expected := []string{
				"verify", "bootstrap", "stage-plan", "install-restore", "install", "reload", "condition",
				"verify-restore", "queue-restore", "fence",
			}
			if failure != "fence" {
				expected = append(expected, "stop-controller", "isolate")
			}
			if failure == "isolate" || failure == "fence" {
				expected = append(expected, "recover-unarmed")
			} else {
				expected = append(expected, "arm", "isolated", "repairing", "repair", "restoring", "stop-repair", "restored")
			}
			expected = append(expected, "verify", "bootstrap", "release", "start-controller", "running-predecessor")
			if !slices.Equal(fixture.steps, expected) || fixture.owner != "" ||
				fixture.current.Phase != upgrade.MaintenanceRestored {
				t.Fatalf("unexpected maintenance transition: %v", fixture.steps)
			}
		})
	}
}

func TestMaintenanceStaysFencedUntilRecoveryIsQueued(t *testing.T) {
	fixture := &maintenanceSupervisorFixture{failure: "queue-restore"}
	supervisor, err := NewMaintenanceSupervisor(fixture, fixture, maintenanceTestRepair{fixture})
	if err != nil {
		t.Fatal(err)
	}
	if err := supervisor.Run(t.Context(), supervisorPlan()); err == nil || fixture.owner != "" ||
		slices.Contains(fixture.steps, "fence") || slices.Contains(fixture.steps, "stop-controller") {
		t.Fatalf("controller was touched without independent recovery: %v %v", err, fixture.steps)
	}
}

func TestMaintenanceSupervisorDoesNotReplayRepairAfterInterruptions(t *testing.T) {
	plan := supervisorPlan()
	fixture := &maintenanceSupervisorFixture{owner: plan.OperationID, current: plan, failure: "stop-repair"}
	fixture.current.Phase = upgrade.MaintenanceRepairing
	supervisor, err := NewMaintenanceSupervisor(fixture, fixture, maintenanceTestRepair{fixture})
	if err != nil {
		t.Fatal(err)
	}
	if err := supervisor.Recover(t.Context(), plan); err == nil || fixture.owner != plan.OperationID ||
		fixture.current.Phase != upgrade.MaintenanceRestoring {
		t.Fatalf("failed stop did not hold the Controller fence: %v", err)
	}
	fixture.failure = "start-controller"
	if err := supervisor.Recover(t.Context(), plan); err == nil || fixture.owner != "" ||
		fixture.current.Phase != upgrade.MaintenanceRestored {
		t.Fatalf("lost Controller start did not retain replay evidence: %v", err)
	}
	fixture.failure = ""
	if err := supervisor.Recover(t.Context(), plan); err != nil || fixture.steps[len(fixture.steps)-1] != "disarm" {
		t.Fatalf("independent restoration did not disarm after predecessor proof: %v %v", err, fixture.steps)
	}
	if slices.Contains(fixture.steps, "repair") {
		t.Fatal("a restarted supervisor replayed the repair")
	}
	if err := supervisor.Run(t.Context(), plan); err == nil {
		t.Fatal("the completed plan authorized a second maintenance run")
	}
	fixture.owner = ids.New(ids.KindOperation)
	if err := supervisor.Recover(t.Context(), plan); err == nil {
		t.Fatal("stale supervisor recovered while another operation owned startup")
	}
}

type maintenanceSupervisorFixture struct {
	current upgrade.MaintenanceJournal
	owner   string
	failure string
	steps   []string
}

func (fixture *maintenanceSupervisorFixture) step(name string) error {
	fixture.steps = append(fixture.steps, name)
	if fixture.failure == name {
		return errors.New("injected failure")
	}
	return nil
}
func (*maintenanceSupervisorFixture) LockMaintenanceSupervisor(context.Context) (func(), error) {
	return func() {}, nil
}
func (fixture *maintenanceSupervisorFixture) StageMaintenancePlan(context.Context, upgrade.MaintenanceJournal) error {
	return fixture.step("stage-plan")
}
func (fixture *maintenanceSupervisorFixture) InstallMaintenanceRestoreUnit(
	context.Context, upgrade.MaintenanceJournal,
) error {
	return fixture.step("install-restore")
}
func (fixture *maintenanceSupervisorFixture) VerifyMaintenanceRestoreUnit(
	context.Context, upgrade.MaintenanceJournal,
) error {
	return fixture.step("verify-restore")
}
func (fixture *maintenanceSupervisorFixture) DisarmMaintenanceRestoreUnit(
	context.Context, upgrade.MaintenanceJournal,
) error {
	return fixture.step("disarm")
}
func (fixture *maintenanceSupervisorFixture) InstallMaintenanceDropIn(context.Context) error {
	return fixture.step("install")
}
func (fixture *maintenanceSupervisorFixture) MaintenanceFenceOwner(context.Context) (string, error) {
	return fixture.owner, nil
}
func (fixture *maintenanceSupervisorFixture) FenceMaintenance(_ context.Context, owner string) error {
	fixture.owner = owner
	return fixture.step("fence")
}
func (fixture *maintenanceSupervisorFixture) ReleaseMaintenanceFence(context.Context, string) error {
	fixture.owner = ""
	return fixture.step("release")
}
func (fixture *maintenanceSupervisorFixture) Maintenance(context.Context) (upgrade.MaintenanceJournal, bool, error) {
	return fixture.current, fixture.current.OperationID != "", nil
}
func (fixture *maintenanceSupervisorFixture) ArmMaintenance(_ context.Context, plan upgrade.MaintenanceJournal) error {
	fixture.current = plan
	return fixture.step("arm")
}
func (fixture *maintenanceSupervisorFixture) AdvanceMaintenance(_ context.Context, plan upgrade.MaintenanceJournal,
	next upgrade.MaintenancePhase,
) (upgrade.MaintenanceJournal, error) {
	plan.Phase = next
	fixture.current = plan
	return plan, fixture.step(string(next))
}
func (fixture *maintenanceSupervisorFixture) RecordUnarmedMaintenanceRestoration(_ context.Context,
	plan upgrade.MaintenanceJournal,
) error {
	plan.Phase = upgrade.MaintenanceRestored
	fixture.current = plan
	return fixture.step("recover-unarmed")
}

func (fixture *maintenanceSupervisorFixture) VerifyMaintenancePredecessor(
	context.Context,
	upgrade.MaintenanceJournal,
) error {
	return fixture.step("verify")
}
func (fixture *maintenanceSupervisorFixture) VerifyMaintenanceSelection(
	context.Context, upgrade.MaintenanceJournal,
) error {
	return fixture.step("verify")
}
func (fixture *maintenanceSupervisorFixture) ReloadMaintenanceDropIn(context.Context) error {
	return fixture.step("reload")
}
func (fixture *maintenanceSupervisorFixture) VerifyBootstrap(context.Context) error {
	return fixture.step("bootstrap")
}
func (fixture *maintenanceSupervisorFixture) VerifyMaintenanceStartupCondition(context.Context) error {
	return fixture.step("condition")
}
func (fixture *maintenanceSupervisorFixture) RequireMaintenanceIsolation(context.Context) error {
	return fixture.step("isolate")
}
func (fixture *maintenanceSupervisorFixture) QueueMaintenanceRestore(
	context.Context, upgrade.MaintenanceJournal,
) error {
	return fixture.step("queue-restore")
}
func (fixture *maintenanceSupervisorFixture) RequireRunningPredecessor(context.Context, upgrade.Digest) error {
	return fixture.step("running-predecessor")
}
func (fixture *maintenanceSupervisorFixture) Stop(context.Context) error {
	return fixture.step("stop-controller")
}
func (fixture *maintenanceSupervisorFixture) Start(context.Context) error {
	return fixture.step("start-controller")
}

type maintenanceTestRepair struct{ fixture *maintenanceSupervisorFixture }

func (repair maintenanceTestRepair) Run(context.Context, upgrade.MaintenanceJournal) error {
	return repair.fixture.step("repair")
}
func (repair maintenanceTestRepair) Stop(context.Context, string) error {
	return repair.fixture.step("stop-repair")
}

func supervisorPlan() upgrade.MaintenanceJournal {
	now := time.Now().UTC()
	return upgrade.MaintenanceJournal{
		Schema: 1, OperationID: ids.New(ids.KindOperation), Phase: upgrade.MaintenanceArmed,
		BootID: "11111111-1111-4111-8111-111111111111", StartedAt: now, Deadline: now.Add(time.Minute),
		Predecessor: upgrade.Hash([]byte("predecessor")), NativeJournal: upgrade.Hash([]byte("native")),
		RepairRelease: upgrade.Hash([]byte("repair")), ReadRevision: 42,
		ExpiredAssignment: workexecution.Attempt{
			ID: ids.New(ids.KindAttempt), TaskID: ids.New(ids.KindTask), WorkItemID: ids.New(ids.KindWorkItem),
			Number: 2, Direction: workexecution.Recovery, AssignedAt: now.Add(-time.Minute), Deadline: now,
			Executor: workexecution.Identity{Executor: workexecution.Agent, HostID: ids.New(ids.KindHost),
				AgentID: ids.New(ids.KindAgent), Generation: 3},
			Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: string(upgrade.Hash([]byte("input")))[7:]},
		},
	}
}
