package hostcommands

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/infra/controllerrelease"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func prepareMaintenance(ctx context.Context, releaseStore *controllerrelease.Store,
	taskID, workID, attemptID string, release upgrade.Digest,
) (result error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cfg, err := readMaintenanceConfig(ctx)
	if err != nil {
		return err
	}
	storage, err := openMaintenanceStorage(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, storage.close()) }()
	addressed, err := storage.queue.ReadJournalAttempt(ctx, attemptID)
	if err != nil {
		return err
	}
	attempt := addressed.Attempt
	if attempt.TaskID != taskID || attempt.WorkItemID != workID {
		return errs.New(errs.KindStateConflict, "maintenance attempt does not belong to the specified Task and Work")
	}
	view, err := storage.queue.ReadResume(ctx, taskID, workID, attemptID, attempt.Executor)
	if err != nil {
		return err
	}
	plan, err := releaseStore.SelectMaintenance(ctx, release, view.Attempt.Attempt, view.Work.ReadRevision)
	if err != nil {
		return err
	}
	if _, err := storage.work.MaintenanceCatalogue(ctx, plan); err != nil {
		return err
	}
	if err := releaseStore.StageMaintenancePlan(ctx, plan); err != nil {
		return err
	}
	_, err = fmt.Fprintln(os.Stdout, plan.OperationID)
	return err
}
