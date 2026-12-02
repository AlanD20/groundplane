package controllerrelease

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/config"
	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// GuardRemoteAgentSetup serializes first-time enrollment admission with
// native activation and storage maintenance. Release the journal lock before
// touching the Controller unit, since the startup guard also needs it.
func (store *Store) GuardRemoteAgentSetup(ctx context.Context, reserve func() error) error {
	unlock, err := store.lock(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	if err := store.requireNoMaintenance(ctx); err != nil {
		return err
	}
	journal, found, err := store.Current(ctx)
	if err != nil {
		return err
	}
	if found && !journal.Phase.Settled() {
		return errs.New(
			errs.KindResourceInUse,
			"Wait for the Controller software update to settle before enabling registration",
		)
	}
	if reserve != nil {
		return reserve()
	}
	return nil
}

func requireNoRemoteAgentSetup() error {
	active, err := config.RemoteAgentSetupActive(upgrade.ControllerConfigFile)
	if err != nil {
		return err
	}
	if active {
		return errs.New(errs.KindResourceInUse, "Remote Agent setup is restarting the Controller")
	}
	return nil
}
