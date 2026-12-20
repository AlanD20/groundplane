package agent

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const managedPostgresRestartTimeout = 2 * time.Minute

func (session *backingChangeSession) completeManagedPostgresRestore(ctx context.Context, attempt workexecution.Attempt,
	serving backingchange.Receipt,
) (workexecution.Attempt, error) {
	var zero workexecution.Attempt
	bounded, cancel := context.WithTimeout(ctx, managedPostgresRestartTimeout)
	defer cancel()
	delivery, err := session.native.requestManagedPostgresRestartDelivery(bounded, attempt)
	if err != nil {
		return zero, err
	}
	defer executionplan.ClearManagedPostgresRestartDelivery(delivery)
	scope, assignment, err := executionplan.OpenManagedPostgresRestartDelivery(delivery, attempt.Executor)
	if err != nil || !sameManagedPostgresRestartAttempt(scope.Forward, attempt) ||
		scope.Basis.ServingProof != serving.Proof {
		return zero, invalidNativeManagedEndpoint()
	}
	bound, err := executionplan.OpenManagedPostgresRestartAssignment(scope, attempt.Executor, assignment)
	if err != nil || bound.Cutover.Receipts[5] != serving {
		return zero, invalidNativeManagedEndpoint()
	}
	if err := session.runManagedPostgresRestartPolicy(bounded, delivery.GetScope(), scope, assignment, bound); err != nil {
		return zero, err
	}
	return session.native.CompleteBackingChange(ctx, attempt, serving)
}

func (session *backingChangeSession) runManagedPostgresRestartPolicy(
	ctx context.Context,
	wire *agentpb.BackingChangeManagedPostgresRestartScope,
	scope executionplan.ManagedPostgresRestartScope,
	assignment *agentpb.BackingChangeAssignment,
	bound executionplan.BoundBackingChange,
) error {
	if scope.ReceiptRevision != 0 {
		return nil // The authenticated delivery reopened the exact durable policy receipt.
	}
	native := session.native
	lookup, err := native.requestManagedPostgresRestartAction(ctx, wire, nil)
	if err != nil {
		return err
	}
	input := composehelper.ManagedPostgresRestartPolicyInput{Health: composehelper.ManagedPostgresRestoreHealthInput{
		Bound: bound, Attempt: scope.Forward, RuntimeInput: assignment.GetRuntimeInput(), VolumeRoot: session.volumeRoot,
	}, Serving: scope.Basis.Serving, Switch: scope.Switch, SwitchRevision: scope.SwitchRevision, ApprovedPolicy: scope.Basis.Policy}
	readback, err := composehelper.RestoreManagedPostgresCandidateRestartPolicy(
		ctx,
		session.rollback,
		input,
		func(ctx context.Context, before composehelper.ManagedPostgresRestartPolicyObservation, policy backingchange.RestartPolicy,
		) (composehelper.ManagedPostgresRestartPolicyGrant, error) {
			if !before.Endpoint.Converged(scope.Basis.EndpointEpoch) {
				return composehelper.ManagedPostgresRestartPolicyGrant{}, invalidNativeManagedEndpoint()
			}
			if lookup.Replay {
				return managedRestartDockerGrant(scope, lookup, policy)
			}
			if !lookup.Absent || before.Policy != (backingchange.RestartPolicy{Name: "no"}) {
				return composehelper.ManagedPostgresRestartPolicyGrant{}, invalidNativeManagedEndpoint()
			}
			observation := managedPostgresRestartPolicyObservation(before)
			grant, err := native.requestManagedPostgresRestartAction(ctx, wire, &observation)
			if err != nil {
				return composehelper.ManagedPostgresRestartPolicyGrant{}, err
			}
			return managedRestartDockerGrant(scope, grant, policy)
		},
	)
	if err != nil {
		return err
	}
	if !readback.Endpoint.Converged(scope.Basis.EndpointEpoch) {
		return invalidNativeManagedEndpoint()
	}
	return native.reportManagedPostgresRestart(ctx, wire, executionplan.ManagedPostgresRestartReport{Basis: scope.Basis,
		ActionRevision: readback.GrantRevision, Observed: managedPostgresRestartPolicyObservation(readback.ManagedPostgresRestartPolicyObservation)})
}

func (workers *executionWorkers) submitInterruptedManagedPostgresRestart(
	wire *agentpb.BackingChangeManagedPostgresRestartDelivery,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.rollback == nil {
		return invalidNativeManagedEndpoint()
	}
	scope, _, err := executionplan.OpenManagedPostgresRestartDelivery(wire, workers.identity)
	if err != nil || scope.Forward.Executor == workers.identity {
		return invalidNativeManagedEndpoint()
	}
	forward := scope.Forward
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if workers.closed || workers.ctx.Err() != nil {
		return invalidNativeManagedEndpoint()
	}
	if active, exists := workers.active[forward.WorkItemID]; exists {
		if proto.Equal(wire.GetScope(), active.interruptedManagedRestart) {
			return nil
		}
		serving := active.interruptedPostgresServing
		if active.interruptedManagedRestart == nil && serving != nil &&
			sameManagedPostgresRestartAttempt(forward, active.attempt) &&
			scope.Basis.ServingRevision > serving.scope.GetGrantRevision() &&
			proto.Equal(wire.GetScope().GetBasis().GetAccepted().GetCandidate(), serving.scope.GetCandidate()) {
			// An existing final verification worker can only accept this
			// continuation through the matching serving acknowledgement.
			return nil
		}
		return invalidNativeManagedEndpoint()
	}
	if available <= 0 || !workers.canAdmit(forward.TaskID) {
		return errs.New(errs.KindStateConflict, "Agent execution capacity is exhausted")
	}
	execution, err := workers.ownership.Begin(forward)
	if err != nil {
		return err
	}
	owned := proto.CloneOf(wire)
	workers.active[forward.WorkItemID] = activeExecution{attempt: forward, interruptedManagedRestart: owned.GetScope()}
	workers.wait.Add(1)
	go func() {
		defer workers.wait.Done()
		defer executionplan.ClearManagedPostgresRestartDelivery(owned)
		ctx, cancel := context.WithTimeout(workers.executionContext(forward), managedPostgresRestartTimeout)
		defer cancel()
		bound, err := executionplan.OpenManagedPostgresRestartAssignment(scope, workers.identity, owned.GetAssignment())
		if err == nil {
			err = session.runManagedPostgresRestartPolicy(ctx, owned.GetScope(), scope, owned.GetAssignment(), bound)
		}
		if err := errors.Join(err, execution.Close()); err != nil && workers.ctx.Err() == nil && logger != nil {
			logger.WarnContext(ctx, "interrupted Managed PostgreSQL restart policy still requires reconciliation",
				"task", forward.TaskID, "attempt", forward.ID, "error", err)
		}
		select {
		case workers.outputs <- executionOutput{attempt: forward}:
		case <-workers.ctx.Done():
		}
	}()
	return nil
}

func (workers *executionWorkers) continueManagedPostgresRestart(session *backingChangeSession,
	previous executionplan.InterruptedPostgresServingScope, previousBound executionplan.BoundBackingChange,
	observed executionplan.PostgresServingObservation, job *interruptedPostgresServingExecution,
) error {
	delivery := job.managedRestart
	if delivery == nil {
		return nil // An already-settled or Direct serving ACK carries no continuation.
	}
	scope, assignment, err := executionplan.OpenManagedPostgresRestartDelivery(delivery, workers.identity)
	if err != nil || !matchesManagedPostgresRestartContinuation(previous, previousBound, observed, job, scope) {
		return invalidNativeManagedEndpoint()
	}
	bound, err := executionplan.OpenManagedPostgresRestartAssignment(scope, workers.identity, assignment)
	if err != nil || bound.StartedPostgresDispatchRevision != previous.DispatchRevision ||
		!sameInterruptedManagedPostgresStartPrior(previousBound, bound) {
		return invalidNativeManagedEndpoint()
	}
	workers.mu.Lock()
	active := workers.active[scope.Forward.WorkItemID]
	active.interruptedManagedRestart = proto.CloneOf(delivery.GetScope())
	workers.active[scope.Forward.WorkItemID] = active
	workers.mu.Unlock()
	// The consumer probe's expiry applies only to its credentials. The
	// policy grant has its own bounds and keeps the original local claim.
	ctx, cancel := context.WithTimeout(workers.executionContext(scope.Forward), managedPostgresRestartTimeout)
	defer cancel()
	return session.runManagedPostgresRestartPolicy(ctx, delivery.GetScope(), scope, assignment, bound)
}

func matchesManagedPostgresRestartContinuation(previous executionplan.InterruptedPostgresServingScope,
	bound executionplan.BoundBackingChange, observed executionplan.PostgresServingObservation,
	job *interruptedPostgresServingExecution, scope executionplan.ManagedPostgresRestartScope,
) bool {
	return bound.ManagedEndpoint != nil && len(bound.Cutover.Receipts) == 5 &&
		sameManagedPostgresRestartAttempt(scope.Forward, previous.Forward) && scope.Actor == previous.Replacement &&
		scope.Basis.ServingRevision == job.servingRevision && scope.Basis.ServingProof == job.servingProof &&
		scope.Basis.SwitchProof == bound.Cutover.Receipts[4].Proof && scope.Basis.EndpointInput == bound.ManagedEndpointInput &&
		scope.Basis.Serving == observed && scope.Basis.Serving.Candidate == previous.Candidate
}

func sameManagedPostgresRestartAttempt(left, right workexecution.Attempt) bool {
	return workexecution.SameAssignment(left, right) && left.StartedAt != nil && right.StartedAt != nil &&
		left.StartedAt.Equal(*right.StartedAt)
}
