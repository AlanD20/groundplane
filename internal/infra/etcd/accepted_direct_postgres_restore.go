package etcd

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/acceptedactions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type acceptedDirectPostgresRestoreResponse struct {
	TaskID string `json:"task_id"`
}

type DirectPostgresRestoreAcceptance struct {
	task workexecution.Task
}

func PrepareDirectPostgresRestoreAcceptance(task workexecution.Task, body backingchange.RestoreInstanceApplyRequest,
	plan backingchange.Plan, format backupobject.SourceFormat,
) (DirectPostgresRestoreAcceptance, error) {
	approval, err := plan.Reference()
	validating := task
	validating.AcceptedIntent = &approval
	if err != nil || approval != body.Approval || format != backupobject.SourceFormatPostgresInstance ||
		plan.Mode != backingchange.Direct || plan.Operation != backingchange.RestoreInstance ||
		plan.RecoveryPoint != body.RecoveryPointID || plan.BackingProject != body.BackingProjectID ||
		task.Actor != workexecution.OperatorActor || task.Action != workexecution.ActionRestore || task.TargetID != plan.BackingProject ||
		task.Scope != (workexecution.Scope{ProjectID: plan.BackingProject, EnvironmentID: plan.Environment}) ||
		task.AcceptedIntent != nil || !slices.Equal(task.After, body.After) || !validating.PendingPreparation() || validating.Validate() != nil {
		return DirectPostgresRestoreAcceptance{}, invalidDirectPostgresRestoreAcceptance()
	}
	task.After = slices.Clone(task.After)
	return DirectPostgresRestoreAcceptance{task: task}, nil
}

type acceptedDirectPostgresRestoreTransactions interface {
	transactAcceptedDirectPostgresRestore(
		context.Context,
		[]keyvalue.Condition,
		[]keyvalue.Mutation,
	) (keyvalue.TransactionResult, error)
}

// PublishAcceptedDirectPostgresRestore keeps pure intent, its exact native Task
// and the protected replay marker in the same commit, with the original
// idempotency conflict classifier and same-transaction losing-arm evidence.
func (repository *IdempotencyRepository) PublishAcceptedDirectPostgresRestore(ctx context.Context,
	marker idempotency.IdempotencyMarker, authority DirectPostgresRestoreAcceptance, changes ...workqueue.Change,
) (IdempotencyTransactionResult, error) {
	storage, ok := repository.store.(acceptedDirectPostgresRestoreTransactions)
	if !ok {
		return IdempotencyTransactionResult{}, errs.New(
			errs.KindInternal,
			"Direct PostgreSQL restore acceptance storage is unavailable",
		)
	}
	if err := authority.validatePublication(marker, changes); err != nil {
		return IdempotencyTransactionResult{}, err
	}
	return repository.publishAcceptedAction(ctx, marker, storage.transactAcceptedDirectPostgresRestore, changes...)
}

func (authority DirectPostgresRestoreAcceptance) validatePublication(
	marker idempotency.IdempotencyMarker,
	changes []workqueue.Change,
) error {
	expected := authority.task
	locator := marker.Locator
	if expected.ID == "" || marker.TaskID != expected.ID || marker.ReplayTarget != nil ||
		locator.Method != http.MethodPost || locator.Route != backingchange.RestoreInstanceRoute ||
		locator.ScopeKind != idempotency.IdempotencyScopeProject || locator.ScopeID != expected.TargetID ||
		marker.Kind != idempotency.IdempotencyMarkerTask || marker.State != idempotency.IdempotencyMarkerPending ||
		!marker.CreatedAt.Equal(expected.CreatedAt) || !marker.UpdatedAt.Equal(expected.CreatedAt) ||
		marker.Response.Status != http.StatusAccepted || marker.Response.ContentKind != "application/json" {
		return invalidDirectPostgresRestoreAcceptance()
	}
	response, err := json.Marshal(acceptedDirectPostgresRestoreResponse{TaskID: expected.ID})
	if err != nil || !bytes.Equal(response, marker.Response.Body) {
		return invalidDirectPostgresRestoreAcceptance()
	}
	var actual, manifest []byte
	for _, change := range changes {
		for _, mutation := range change.Mutations {
			if mutation.Type != keyvalue.MutationPut {
				continue
			}
			switch mutation.Key {
			case workqueue.TaskKey(expected.ID):
				actual = mutation.Value
			case acceptedactions.Key(expected.ID):
				manifest = mutation.Value
			}
		}
	}
	task, err := workqueue.DecodeTask(actual)
	if err != nil || !task.PendingPreparation() || task.AcceptedIntent == nil ||
		!acceptedactions.MatchesSealedPublication(
			manifest,
			expected.ID,
			workqueue.BackingInstanceRestorePreparationKind,
			*task.AcceptedIntent,
		) {
		return invalidDirectPostgresRestoreAcceptance()
	}
	expected.AcceptedIntent = task.AcceptedIntent
	encoded, err := workqueue.EncodeTask(expected)
	if err != nil || !bytes.Equal(encoded, actual) {
		return invalidDirectPostgresRestoreAcceptance()
	}
	return nil
}

func invalidDirectPostgresRestoreAcceptance() error {
	return errs.New(
		errs.KindStateConflict,
		"Direct PostgreSQL restore acceptance differs from its reviewed operator intent",
	)
}

func (s *store) transactAcceptedDirectPostgresRestore(ctx context.Context, conditions []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return keyvalue.TransactionResult{}, err
	}
	compares := len(keyvalue.ImageSelectionConditions(ctx, conditions))
	if err := validateDirectPostgresRestoreOperationArms(compares, len(mutations), compares); err != nil {
		return keyvalue.TransactionResult{}, err
	}
	return s.transactWithFailureReads(ctx, conditions, mutations, inlineFailureReads)
}
