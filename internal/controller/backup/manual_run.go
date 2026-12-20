package backup

import (
	"context"
	"net/http"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (service *BackupRunService) RunBackup(ctx context.Context, environmentID, key string,
	input api.TaskRunAfterRequest, fixedRevision ...int64,
) (idempotency.IdempotencyResponse, error) {
	if len(fixedRevision) > 1 {
		return idempotency.IdempotencyResponse{}, errs.New(errs.KindInternal, "Backup acceptance is not configured")
	}
	// The manual API accepts an action, not a captured MVCC view. A caller may
	// request a fixed read only when it is compiled, never silently refresh it.
	request := acceptedBackupRun{After: append([]string(nil), input.After...)}
	if len(fixedRevision) == 1 {
		request.FixedRevision = fixedRevision[0]
	}
	return service.acceptManualBackup(ctx, environmentID, key, request)
}

const BackingBackupRunRoute = "/backing-services/{project_id}/backups"

// RunBackingBackup accepts capture intent against the stable Backing Project.
// The compiler will resolve the current policy and live primary after admission.
func (service *BackupRunService) RunBackingBackup(ctx context.Context, projectID, key string,
	input api.TaskRunAfterRequest,
) (idempotency.IdempotencyResponse, error) {
	if ids.Validate(ids.KindProject, projectID) != nil {
		return idempotency.IdempotencyResponse{}, errs.New(errs.KindValidationFailed, "Backing Service id is invalid")
	}
	return service.acceptManualBackup(ctx, projectID, key, acceptedBackupRun{
		After: append([]string(nil), input.After...), BackingProjectID: projectID,
	})
}

func (service *BackupRunService) acceptManualBackup(
	ctx context.Context,
	targetID, key string,
	request acceptedBackupRun,
) (idempotency.IdempotencyResponse, error) {
	if service == nil || service.repository == nil || service.idempotency == nil || service.accepted == nil ||
		service.coordinator == nil {
		return idempotency.IdempotencyResponse{}, errs.New(errs.KindInternal, "Backup acceptance is not configured")
	}
	readOwner := service.repository.ReadBackupTaskAcceptance
	pathName, route, scopeKind := "id", backupRunRoute, requestidempotency.ScopeEnvironment
	if request.BackingProjectID != "" {
		readOwner = service.repository.ReadBackingBackupTaskAcceptance
		pathName, route, scopeKind = "project_id", BackingBackupRunRoute, requestidempotency.ScopeProject
	}
	version, digest, err := requestidempotency.Canonicalize(ctx, requestidempotency.CanonicalIntentV1{
		Method: http.MethodPost, Route: route,
		Scope: requestidempotency.Scope{Kind: scopeKind, ID: targetID},
		Path:  []requestidempotency.PathBinding{{Name: pathName, Value: targetID}}, Query: requestidempotency.Object(),
		Body: requestidempotency.JSONBody(requestidempotency.Object(
			requestidempotency.Field{Name: "after", Value: acceptedaction.AfterValue(request.After)},
			requestidempotency.Field{
				Name:  "fixed_revision",
				Value: requestidempotency.Integer(request.FixedRevision),
			},
		))})
	if err != nil {
		return idempotency.IdempotencyResponse{}, err
	}
	defer digest.Destroy()
	evidence, err := service.coordinator.ProtectIntent(ctx, version, digest)
	if err != nil {
		return idempotency.IdempotencyResponse{}, err
	}
	defer evidence.Destroy()
	locator := idempotency.IdempotencyLocator{Method: http.MethodPost, Route: route, Key: key,
		ScopeKind: idempotency.IdempotencyScopeKind(scopeKind), ScopeID: targetID}
	resolution, exists, err := service.idempotency.ResolveExisting(ctx, locator, backupRunEvidence{candidate: evidence})
	if err != nil || exists {
		return resolution.Response, err
	}
	owner, err := readOwner(ctx, targetID)
	if err != nil {
		return idempotency.IdempotencyResponse{}, err
	}
	if request.BackingProjectID != "" {
		if owner.Owner.TenantID != "" || owner.Owner.ProjectID != targetID {
			return idempotency.IdempotencyResponse{}, errs.New(
				errs.KindStateConflict,
				"Backup owner no longer matches the Backing Service",
			)
		}
	} else if owner.Owner.TenantID == "" || owner.Owner.EnvironmentID != targetID {
		return idempotency.IdempotencyResponse{}, errs.New(errs.KindStateConflict, "Backup owner no longer matches the Environment")
	}
	intent, err := evidence.DurableRecord()
	if err != nil {
		return idempotency.IdempotencyResponse{}, err
	}
	defer clear(intent.Ciphertext)
	at := service.now().UTC()
	task := workexecution.Task{ID: ids.New(ids.KindTask), Actor: workexecution.OperatorActor,
		Action: workexecution.ActionBackup, TargetID: owner.Owner.EnvironmentID, TargetName: owner.Name,
		Scope: workexecution.Scope{
			TenantID:      owner.Owner.TenantID,
			ProjectID:     owner.Owner.ProjectID,
			EnvironmentID: owner.Owner.EnvironmentID,
		},
		After: request.After, CreatedAt: at, UpdatedAt: at, Deadline: at.Add(acceptedaction.QueueTimeout)}
	return acceptedaction.Submit(ctx, service.accepted, acceptedaction.Submission{Task: task, Kind: "backup-run",
		Locator: locator, Intent: intent, Evidence: evidence, Guards: owner.Guards}, request)
}

type acceptedBackupRun struct {
	After            []string `json:"after,omitempty"`
	FixedRevision    int64    `json:"fixed_revision,omitempty"`
	BackingProjectID string   `json:"backing_project_id,omitempty"`
}

func (service *BackupRunService) AcceptedPreparations() []taskdependencies.Registration {
	return []taskdependencies.Registration{acceptedaction.Registration(service.accepted, "backup-run",
		workexecution.ActionBackup, ids.KindEnvironment, service.prepareAcceptedRun)}
}

func (service *BackupRunService) prepareAcceptedRun(ctx context.Context, snapshot workqueue.TaskSnapshot,
	_ int64, at time.Time, input acceptedBackupRun,
) (taskdependencies.Prepared, error) {
	task := snapshot.Task
	if task.TargetID != task.Scope.EnvironmentID || (task.Scope.TenantID == "") != (input.BackingProjectID != "") ||
		input.BackingProjectID != "" && input.BackingProjectID != task.Scope.ProjectID {
		return taskdependencies.Prepared{}, errs.New(
			errs.KindStateConflict,
			"Backup intent does not match the accepted owner",
		)
	}
	planID := ids.DeriveAt(ids.KindPlan, task.CreatedAt, task.ID, "backup-input")
	prepared, err := service.repository.PrepareBackupRun(ctx, BackupRunPrepareInput{
		EnvironmentID: task.Scope.EnvironmentID, BackingProjectID: input.BackingProjectID, TaskID: task.ID,
		OperationID: ids.DeriveAt(ids.KindOperation, task.CreatedAt, task.ID, "backup-operation"),
		PlanID:      planID, FixedRevision: input.FixedRevision, CreatedAt: at,
		Initiator: backupruntime.BackupRunInitiatorOperator})
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	defer prepared.Publication.Clear()
	capturedTask, item, inputBytes, err := buildBackupRunWork(prepared, planID)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	if capturedTask.Scope != task.Scope {
		return taskdependencies.Prepared{}, errs.New(
			errs.KindStateConflict,
			"Backup Environment ownership changed while waiting",
		)
	}
	task.Intent, task.ExpectedItems, task.UpdatedAt = capturedTask.Intent, 1, at
	item.ID = ids.DeriveAt(ids.KindWorkItem, task.CreatedAt, task.ID, "backup-work")
	item.Deadline = acceptedaction.ExecutionDeadline(task, at, 6*time.Hour)
	authority, err := prepared.Publication.PrepareWorkAuthority(ctx, task, item, inputBytes)
	return taskdependencies.Prepared{Task: task, Graph: []workexecution.Item{item}, Authority: authority}, err
}
