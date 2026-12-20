package agent

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupconfiguration"
	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelpercontainer"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type backingChangeSession struct {
	native       *nativeExchange
	volumeRoot   string
	compose      *composehelpercontainer.Executor
	rollback     runner.Runner
	materializer backingChangeMaterializer
}

type backingChangeMaterializer interface {
	backupconfiguration.ConfigFileMaterializer
	StopManagedPostgresProvisionFiles(
		context.Context,
		workexecution.Attempt,
		backingprovision.ManagedPostgresProvision,
		backingprovision.ManagedPostgresRecovery,
	) error
}

type localBackingChangeAssignment struct {
	attempt         workexecution.Attempt
	restore         executionplan.BoundBackingChange
	postgresChange  *executionplan.PostgresRuntimeChangeAssignment
	rollback        *executionplan.PostgresRollbackAssignment
	managedRollback *executionplan.ManagedPostgresRollbackAssignment
}

// SetBackingChangeExecutors borrows the pinned helpers until Run
// has joined all execution workers. This does not advertise readiness.
func (c *Client) SetBackingChangeExecutors(
	executor *composehelpercontainer.Executor,
	materializer backingChangeMaterializer,
) error {
	if c == nil || executor == nil || materializer == nil {
		return errs.New(
			errs.KindValidationFailed,
			"Agent Backing Service change Compose executor and materializer are required",
		)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started || c.backingChangeCompose != nil {
		return errs.New(
			errs.KindStateConflict,
			"Agent Backing Service change executor cannot change after configuration",
		)
	}
	c.backingChangeCompose = executor
	c.backingChangeMaterializer = materializer
	return nil
}

func (workers *executionWorkers) submitBackingChange(delivery *agentpb.BackingChangeAssignment, available int,
	staging *backupruntime.Staging,
) error {
	session := workers.backingChanges
	if session == nil || staging == nil {
		return errs.New(
			errs.KindStateConflict,
			"Backing Service change requires its local Compose and reconciled staging owners",
		)
	}
	bound, err := openLocalBackingChangeAssignment(delivery, workers.identity)
	if err != nil {
		return err
	}
	if bound.rollback != nil && session.rollback == nil {
		return errs.New(errs.KindStateConflict, "Direct PostgreSQL rollback requires its local Docker executor")
	}
	if bound.managedRollback != nil && session.rollback == nil {
		return invalidNativeManagedPostgresRollback()
	}
	if bound.postgresChange != nil && (session.rollback == nil || bound.postgresChange.Cutover.Pending != nil ||
		bound.postgresChange.Plan.Mode == backingchange.Managed && session.materializer == nil ||
		len(bound.postgresChange.Cutover.Receipts) != 0) {
		return invalidNativePostgresCutover()
	}
	if bound.restore.Plan.Mode == backingchange.Managed &&
		(session.rollback == nil || session.compose == nil || session.materializer == nil) {
		return invalidManagedPostgresRecovery()
	}
	attempt := bound.attempt
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if workers.closed || workers.ctx.Err() != nil {
		return errs.New(errs.KindStateConflict, "Backing Service change worker session is closed")
	}
	if active, exists := workers.active[attempt.WorkItemID]; exists {
		if !proto.Equal(active.backingChange, delivery) {
			return errs.New(errs.KindStateConflict, "Backing Service already has a different active assignment")
		}
		return nil
	}
	if available <= 0 || !workers.canAdmit(attempt.TaskID) {
		return errs.New(errs.KindStateConflict, "Agent execution capacity is exhausted")
	}
	execution, err := workers.ownership.Begin(attempt)
	if err != nil {
		return err
	}
	owned := proto.CloneOf(delivery)
	workers.active[attempt.WorkItemID] = activeExecution{attempt: attempt, backingChange: owned}
	workers.wait.Add(1)
	go func() {
		defer workers.wait.Done()
		ctx := workers.executionContext(attempt)
		output := executionOutput{attempt: attempt}
		switch {
		case bound.postgresChange != nil:
			approved := *bound.postgresChange
			approved.RuntimeInput = owned.GetPostgresRuntimeChange().GetRuntimeInput()
			confirm := func(ctx context.Context, current workexecution.Attempt) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				if !workexecution.SameAssignment(attempt, current) {
					return invalidNativePostgresCutover()
				}
				return workers.ownership.Check()
			}
			terminal, err := session.native.runFreshPostgresRuntimeChange(
				ctx,
				session.rollback,
				attempt,
				approved,
				session.volumeRoot,
				session.materializer,
				confirm,
			)
			output.backingChange, output.err = &terminal, err
		case bound.managedRollback != nil:
			terminal, err := session.runManagedPostgresRollback(ctx, attempt, *bound.managedRollback)
			output.backingChange, output.err = &terminal, err
		case bound.rollback != nil:
			terminal, err := session.runRollback(ctx, attempt, *bound.rollback)
			output.backingChange, output.err = &terminal, err
		case bound.restore.Plan.Mode == backingchange.Managed:
			terminal, err := session.runManagedPostgres(ctx, owned, bound.restore, staging)
			output.backingChange, output.err = &terminal, err
		default:
			terminal, err := session.run(ctx, owned, bound.restore, staging)
			output.backingChange, output.err = &terminal, err
		}
		output.err = errors.Join(output.err, execution.Close())
		select {
		case workers.outputs <- output:
		case <-workers.ctx.Done():
		}
	}()
	return nil
}

func openLocalBackingChangeAssignment(
	delivery *agentpb.BackingChangeAssignment,
	identity workexecution.Identity,
) (localBackingChangeAssignment, error) {
	if delivery.GetPostgresRuntimeChange() != nil {
		attempt, snapshot, err := executionplan.OpenPostgresRuntimeChangeAssignment(delivery, identity)
		if err != nil {
			return localBackingChangeAssignment{}, err
		}
		return localBackingChangeAssignment{attempt: attempt, postgresChange: &snapshot}, nil
	}
	if len(delivery.GetManagedPostgresRollback()) != 0 {
		attempt, snapshot, err := executionplan.OpenManagedPostgresRollbackAssignment(delivery, identity)
		if err != nil {
			return localBackingChangeAssignment{}, err
		}
		return localBackingChangeAssignment{attempt: attempt, managedRollback: &snapshot}, nil
	}
	if len(delivery.GetPostgresRollback()) != 0 {
		attempt, snapshot, err := executionplan.OpenPostgresRollbackAssignment(delivery, identity)
		if err != nil {
			return localBackingChangeAssignment{}, err
		}
		return localBackingChangeAssignment{attempt: attempt, rollback: &snapshot}, nil
	}
	bound, err := executionplan.OpenBackingChangeAssignment(delivery, identity)
	if err != nil {
		return localBackingChangeAssignment{}, err
	}
	switch {
	case executionplan.ValidatePostgresBackingRestoreArtifact(bound.Plan, bound.Artifact) == nil:
		if bound.Runtime.GetMysqlRestoreTool() != nil {
			return localBackingChangeAssignment{}, invalidDirectMySQLCandidate()
		}
	case bound.Plan.Operation == backingchange.RestoreInstance &&
		bound.Artifact.GetArchive().GetFormat() == agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1:
		if bound.Plan.Mode != backingchange.Direct || bound.Runtime.GetMysqlRestoreTool() == nil {
			return localBackingChangeAssignment{}, invalidDirectMySQLCandidate()
		}
	default:
		return localBackingChangeAssignment{}, errs.New(
			errs.KindStateConflict,
			"Backing Service restore does not have a supported database artifact",
		)
	}
	if bound.Plan.Mode == backingchange.Managed {
		if err := validateManagedPostgresCandidateAssignment(bound); err != nil {
			return localBackingChangeAssignment{}, err
		}
	}
	return localBackingChangeAssignment{attempt: bound.Attempt, restore: bound}, nil
}

func (session *backingChangeSession) run(ctx context.Context, assignment *agentpb.BackingChangeAssignment,
	bound executionplan.BoundBackingChange, staging *backupruntime.Staging,
) (workexecution.Attempt, error) {
	attempt, err := session.startBackingChange(ctx, bound)
	if err != nil {
		return workexecution.Attempt{}, err
	}

	// A fully acknowledged cutover can still report its exact result when the
	// effect window has elapsed.
	if receipts := bound.Cutover.Receipts; len(receipts) != 0 &&
		receipts[len(receipts)-1].Effect.Step == backingchange.VerifyServing {
		return session.native.CompleteBackingChange(ctx, attempt, receipts[len(receipts)-1])
	}
	effectContext, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	var receipt backingchange.Receipt
	if bound.Runtime.GetMysqlRestoreTool() != nil {
		receipt, err = session.native.runDirectMySQLCutover(
			effectContext,
			assignment,
			bound,
			attempt,
			session.volumeRoot,
			staging,
			session.compose,
		)
	} else {
		receipt, err = session.native.RunDirectPostgresCutover(effectContext, assignment, attempt, session.volumeRoot, staging, session.compose)
	}
	if err != nil {
		return workexecution.Attempt{}, err
	}
	return session.native.CompleteBackingChange(ctx, attempt, receipt)
}

func (session *backingChangeSession) startBackingChange(
	ctx context.Context,
	bound executionplan.BoundBackingChange,
) (workexecution.Attempt, error) {
	attempt := bound.Attempt
	ack, err := session.native.StartAttempt(ctx, attempt)
	if err != nil {
		return workexecution.Attempt{}, err
	}
	started, err := backingChangeStart(ack, bound)
	if err != nil {
		return workexecution.Attempt{}, err
	}
	attempt.StartedAt = &started
	if err := session.native.journal.BeginBackingChange(ctx, attempt); err != nil {
		return workexecution.Attempt{}, err
	}
	return attempt, nil
}

func backingChangeStart(ack *agentpb.WorkStartAck, bound executionplan.BoundBackingChange) (time.Time, error) {
	started, reconcile, err := workexecution.DecodeAgentStartAck(ack, bound.Attempt)
	if err != nil {
		return time.Time{}, err
	}
	sequence := 2 * uint64(len(bound.Cutover.Receipts))
	if bound.Cutover.Pending != nil {
		sequence++
	}
	if sequence != ack.GetCheckpointSequence() || sequence != 0 && !reconcile {
		return time.Time{}, errs.New(
			errs.KindStateConflict,
			"Backing Service Start changed after the captured cutover assignment",
		)
	}
	return started, nil
}

func (workers *executionWorkers) finishBackingChange(output executionOutput, active activeExecution) (bool, error) {
	if active.managedPostgresAdoption != nil {
		workers.retireLocalExecution(output.attempt.WorkItemID)
		return true, nil
	}
	if active.backingChange == nil {
		if output.backingChange != nil {
			return true, errs.New(errs.KindStateConflict, "Backing Service change result belongs to another operation")
		}
		return false, nil
	}
	if output.err == nil {
		terminal := output.backingChange
		if terminal == nil || terminal.Validate() != nil || terminal.Outcome != workexecution.Succeeded ||
			terminal.FinishedAt == nil || terminal.Result == nil || !workexecution.SameAssignment(*terminal, output.attempt) {
			return true, errs.New(
				errs.KindStateConflict,
				"Backing Service change requires its saved successful terminal acknowledgement",
			)
		}
		if err := workers.backingChanges.native.journal.SettleTerminalDelivery(workers.ctx, terminal.ID); err != nil {
			return true, err
		}
	}
	workers.retireLocalExecution(output.attempt.WorkItemID)
	return true, nil
}
