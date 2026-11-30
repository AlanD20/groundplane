package hostcommands

import (
	"context"
	"errors"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/controller/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/infra/controllerrelease"
	"github.com/AlanD20/groundplane/internal/infra/docker/agentcontainer"
	"github.com/AlanD20/groundplane/internal/infra/systemd"
)

type maintenanceRepair struct {
	controllerupgrade.MaintenanceRepair
	loadAgent func(context.Context, string) (upgrade.MaintenanceAgent, bool, error)
	stopAgent func(context.Context, upgrade.MaintenanceAgent) error
}

func newMaintenanceSupervisor(
	store *controllerrelease.Store, control *systemd.ControllerUpgrade,
) (*controllerupgrade.MaintenanceSupervisor, error) {
	return controllerupgrade.NewMaintenanceSupervisor(store, control, maintenanceRepair{
		MaintenanceRepair: control.MaintenanceRepair(),
		loadAgent:         store.LoadMaintenanceAgent,
		stopAgent:         stopRecordedMaintenanceAgent,
	})
}

func (repair maintenanceRepair) Stop(ctx context.Context, operationID string) error {
	// After the unit has exited, a missing receipt means that Store never
	// allowed this worker to issue a Docker Start request.
	if err := repair.MaintenanceRepair.Stop(ctx, operationID); err != nil {
		return err
	}
	agent, found, err := repair.loadAgent(ctx, operationID)
	if err != nil || !found {
		return err
	}
	return repair.stopAgent(ctx, agent)
}

func stopRecordedMaintenanceAgent(ctx context.Context, agent upgrade.MaintenanceAgent) error {
	container, err := agentcontainer.NewMaintenance(ctx, agent.VolumeRoot)
	if err != nil {
		return err
	}
	return errors.Join(container.StopRecorded(ctx, agent), container.Close())
}
