package backupruntime

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/agentownership"
	"github.com/AlanD20/groundplane/internal/infra/backupstage"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func recoverCapture(ctx context.Context, assignment *agentpb.BackupRecoveryAssignment,
	attempt workexecution.Attempt, source executionplan.BackupWorkRecovery,
	ownership *agentownership.Lease, staging *Staging,
) (executionplan.BackupRecoveryReport, error) {
	var zero executionplan.BackupRecoveryReport
	if staging == nil || ownership == nil || attempt.StartedAt == nil ||
		assignment.GetInput().GetOperation() != agentpb.BackupWorkOperation_BACKUP_WORK_OPERATION_CAPTURE {
		return zero, errs.New(errs.KindStateConflict, "Backup cleanup requires captured sources and staging ownership")
	}
	if err := ownership.CheckRecovery(source.Forward, attempt); err != nil {
		return zero, err
	}
	report := executionplan.BackupRecoveryReport{AttemptID: attempt.ID, ForwardID: source.Forward.ID,
		Failure: source.Evidence, ExecutorStopped: true, Operation: workexecution.Backup}
	for ordinal, step := range assignment.Input.Steps {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		if step.GetCapture().GetInstance() != nil {
			if err := recoverInstanceCapture(ctx, assignment, ordinal, source.Forward); err != nil {
				return zero, err
			}
		} else {
			if err := retireSettledSourceHelpers(ctx, assignment.Input, step, false); err != nil {
				return zero, err
			}
		}
		ids := backupstage.IDs{Task: attempt.TaskID, Step: step.ExecutionId, Point: step.GetCapture().GetPointId()}
		if err := staging.cleanupCapturedSource(ctx, ids); err != nil {
			return zero, err
		}
		report.Sources = append(report.Sources, executionplan.BackupSourceRecoveryProof{
			Ordinal: uint32(ordinal), PointID: ids.Point, StagingAbsent: true, HelperRetired: true,
		})
	}
	if err := ownership.CheckRecovery(source.Forward, attempt); err != nil {
		return zero, err
	}
	report.ObservedAt = time.Now().UTC()
	if err := report.ValidateInput(assignment.Input); err != nil {
		return zero, err
	}
	return report, report.Validate(attempt, source)
}

func recoverInstanceCapture(ctx context.Context, assignment *agentpb.BackupRecoveryAssignment,
	ordinal int, forward workexecution.Attempt,
) error {
	authority, spec, resume, err := instanceCaptureRecoverySource(assignment, ordinal, forward)
	if err != nil {
		return err
	}
	manager, err := instancestage.New()
	if err != nil {
		return err
	}
	// The failed forward executor is excluded. Without an acknowledged launch,
	// only an attested deterministic helper that never started may be retired.
	retireErr := retireInstanceCapture(ctx, manager, spec, authority, resume)
	if closeErr := manager.Close(); closeErr != nil {
		return errs.WrapJoined(errs.KindStorageUnavailable, retireErr, closeErr)
	}
	return retireErr
}

func instanceCaptureRecoverySource(
	assignment *agentpb.BackupRecoveryAssignment,
	ordinal int,
	forward workexecution.Attempt,
) (instanceCaptureAuthority, instancestage.Spec, *agentpb.BackupCaptureResume, error) {
	input := assignment.GetInput()
	if ordinal != 0 || len(input.GetSteps()) != 1 || len(input.GetServices()) != 1 || len(input.GetArtifacts()) != 1 ||
		len(assignment.GetSources()) != 1 {
		return instanceCaptureAuthority{}, instancestage.Spec{}, nil, invalidDatabaseStaging()
	}
	step, source := input.Steps[0], assignment.Sources[0]
	resume := source.GetCapture()
	if resume == nil || source.GetStepId() != step.GetStepId() || source.GetExecutionId() != step.GetExecutionId() {
		return instanceCaptureAuthority{}, instancestage.Spec{}, nil, invalidDatabaseStaging()
	}
	authority, err := selectInstanceCaptureAuthority(step.GetCapture(), input.Services[0], input.Artifacts[0],
		input.GetProjectId(), input.GetEnvironmentId())
	if err != nil {
		return instanceCaptureAuthority{}, instancestage.Spec{}, nil, err
	}
	spec := instanceStageSpec(forward.TaskID, forward.ID, authority)
	if err := spec.Validate(); err != nil {
		return instanceCaptureAuthority{}, instancestage.Spec{}, nil, err
	}
	observed := resume.GetInstanceObserved()
	if observed != nil {
		if err := validateRetainedInstanceRuntime(authority, observed); err != nil {
			return instanceCaptureAuthority{}, instancestage.Spec{}, nil, err
		}
	}
	if start := resume.GetInstanceStart(); start != nil &&
		(observed == nil || start.GetPointId() != authority.capture.GetPointId() ||
			start.GetDockerStagingVolumeName() != spec.VolumeName()) {
		return instanceCaptureAuthority{}, instancestage.Spec{}, nil, invalidDatabaseStaging()
	}
	return authority, spec, resume, nil
}

// Restore apply evidence may be retired only after acknowledged completion.
// Capture and pre-mutation Restore cleanup must reject any apply in the namespace.
func retireSettledSourceHelpers(
	ctx context.Context,
	input *agentpb.BackupWorkInput,
	step *agentpb.BackupStepAuthority,
	completedRestore bool,
) error {
	capture := step.GetCapture()
	restore := step.GetRestore()
	if capture == nil && restore == nil {
		return invalidDatabaseStaging()
	}
	if capture.GetInstance() != nil {
		return invalidDatabaseStaging()
	}
	serviceID := capture.GetPostgres().GetDatabaseServiceId()
	if serviceID == "" {
		serviceID = capture.GetMysql().GetDatabaseServiceId()
	}
	if serviceID == "" {
		serviceID = restore.GetPostgres().GetDatabaseServiceId()
	}
	if serviceID == "" {
		serviceID = restore.GetMysql().GetDatabaseServiceId()
	}
	if serviceID == "" {
		return nil // Config and Volume capture have no detached database helper.
	}
	guard := &agentpb.BackupDatabaseStagingGuard{Step: step, TerminalCleanup: true}
	for _, service := range input.Services {
		if service.ServiceId == serviceID {
			if guard.DatabaseService != nil {
				return invalidDatabaseStaging()
			}
			guard.DatabaseService = service
		}
	}
	if guard.DatabaseService == nil {
		return invalidDatabaseStaging()
	}
	workloadID := serviceID
	if primary := executionplan.BackupManagedPostgresPrimary(step); primary != nil {
		workloadID = primary.ServiceId
	}
	for _, artifact := range input.Artifacts {
		for _, candidate := range artifact.GetServices() {
			if candidate.GetServiceId() != workloadID ||
				candidate.GetComposeName() != guard.DatabaseService.CurrentName {
				continue
			}
			if guard.DatabaseArtifact != nil {
				return invalidDatabaseStaging()
			}
			guard.DatabaseArtifact = artifact
		}
	}
	if guard.DatabaseArtifact == nil {
		return invalidDatabaseStaging()
	}
	return inspectDatabaseStaging(ctx, &agentpb.BackupStagingDisposition{DatabaseGuard: guard}, completedRestore)
}
