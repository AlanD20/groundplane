package controllerrelease

import (
	"context"
	"time"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// SelectMaintenance reads the exact installed release and creates a bounded
// plan. The caller must verify the captured Work before sealing the plan.
func (store *Store) SelectMaintenance(ctx context.Context, release upgrade.Digest,
	attempt workexecution.Attempt, revision int64,
) (upgrade.MaintenanceJournal, error) {
	unlock, err := store.lock(ctx)
	if err != nil {
		return upgrade.MaintenanceJournal{}, err
	}
	defer unlock()
	if err := store.requireNoMaintenance(ctx); err != nil {
		return upgrade.MaintenanceJournal{}, err
	}
	raw, err := store.read(ctx, store.root, "journal.json", maximumJournalBytes)
	if err != nil {
		return upgrade.MaintenanceJournal{}, err
	}
	predecessor, err := store.Installed(ctx)
	if err != nil {
		return upgrade.MaintenanceJournal{}, err
	}
	now := store.now().UTC()
	plan := upgrade.MaintenanceJournal{
		Schema: 1, OperationID: ids.New(ids.KindOperation), Phase: upgrade.MaintenanceArmed,
		BootID: store.bootID, StartedAt: now, Deadline: now.Add(upgrade.TaskTimeoutSeconds * time.Second),
		Predecessor: predecessor, NativeJournal: upgrade.Hash(raw), RepairRelease: release,
		ReadRevision: revision, ExpiredAssignment: attempt,
	}
	if err := plan.Validate(); err != nil {
		return upgrade.MaintenanceJournal{}, err
	}
	if err := store.requireMaintenancePredecessor(ctx, plan); err != nil {
		return upgrade.MaintenanceJournal{}, err
	}
	if err := store.requireMaintenanceCandidate(ctx, plan); err != nil {
		return upgrade.MaintenanceJournal{}, err
	}
	return plan, nil
}
