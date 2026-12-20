package agent

import (
	"errors"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (workers *executionWorkers) submitBacking(delivery *agentpb.BackingProvisionAssignment, available int) error {
	var input backingprovision.Assignment
	var plan backingprovision.ManagedPostgresProvision
	var recovery backingprovision.ManagedPostgresRecovery
	var attempt workexecution.Attempt
	var err error
	if delivery.GetManagedPostgres() != nil {
		session := workers.backingChanges
		if session == nil || session.native == nil || session.rollback == nil || session.materializer == nil {
			return errs.New(
				errs.KindStateConflict,
				"Managed PostgreSQL provisioning requires the local Docker executor and materializer",
			)
		}
		if len(delivery.RecoverySource) != 0 {
			attempt, plan, recovery, err = backingprovision.DecodeManagedPostgresRecoveryAssignment(
				delivery,
				workers.identity,
			)
		} else {
			attempt, plan, err = backingprovision.DecodeManagedPostgresAssignment(delivery, workers.identity)
		}
	} else {
		input, err = backingprovision.DecodeAssignment(delivery, workers.identity)
		attempt = input.Attempt
	}
	if err != nil {
		return err
	}
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if workers.closed || workers.ctx.Err() != nil {
		return errs.New(errs.KindStateConflict, "backing creation worker session is closed")
	}
	if active, exists := workers.active[attempt.WorkItemID]; exists {
		if active.backing == nil || !proto.Equal(active.backing, delivery) {
			return errs.New(errs.KindStateConflict, "backing creation already has a different active assignment")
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
	workers.active[attempt.WorkItemID] = activeExecution{attempt: attempt, backing: owned}
	workers.wait.Add(1)
	go func() {
		defer workers.wait.Done()
		ctx := workers.executionContext(attempt)
		var terminal workexecution.Attempt
		var err error
		if owned.ManagedPostgres != nil && attempt.Direction == workexecution.Recovery {
			terminal, err = workers.backingChanges.runManagedPostgresProvisionRecovery(
				ctx,
				attempt,
				plan,
				owned.ManagedPostgres.Plan,
				recovery,
			)
		} else if owned.ManagedPostgres != nil {
			terminal, err = workers.backingChanges.runManagedPostgresProvision(ctx, attempt, plan, owned.ManagedPostgres)
		} else {
			terminal, err = workers.backings.Run(ctx, input, workers.exchange)
		}
		err = errors.Join(err, execution.Close())
		select {
		case workers.outputs <- executionOutput{attempt: attempt, backing: &terminal, err: err}:
		case <-workers.ctx.Done():
		}
	}()
	return nil
}

func (workers *executionWorkers) finishBacking(output executionOutput, active activeExecution) (bool, error) {
	if active.backing == nil {
		if output.backing != nil {
			return true, errs.New(errs.KindStateConflict, "backing creation result belongs to another active operation")
		}
		return false, nil
	}
	if output.err == nil {
		if output.backing == nil || output.backing.Validate() != nil || output.backing.FinishedAt == nil ||
			output.backing.Result == nil || !workexecution.SameAssignment(*output.backing, output.attempt) {
			return true, errs.New(
				errs.KindStateConflict,
				"backing creation requires its saved terminal acknowledgement",
			)
		}
		var err error
		if active.backing.GetManagedPostgres() != nil {
			err = workers.backingChanges.native.journal.SettleTerminalDelivery(workers.ctx, output.backing.ID)
		} else {
			err = workers.backings.Retire(workers.ctx, *output.backing)
		}
		if err != nil {
			return true, err
		}
	}
	workers.retireLocalExecution(output.attempt.WorkItemID)
	return true, nil
}
