package agent

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const interruptedPostgresOriginalRecoveryTimeout = 2 * time.Minute

type interruptedPostgresOriginalRecoveryExecution struct {
	scope      *agentpb.BackingChangePostgresOriginalRecoveryScope
	boundScope executionplan.InterruptedPostgresOriginalRecoveryScope
	original   executionplan.PostgresOriginalRecoveryFence
	candidate  executionplan.DormantBackingCandidate
	bound      executionplan.BoundBackingChange
	ack        chan struct{}
	retiredAck chan struct{}

	// Written under workers.mu. The execution reads the retirement grant
	// only before reporting or after the inspection acknowledgement closes.
	observed             executionplan.InterruptedPostgresOriginalRecoveryObservation
	inspectionRevision   int64
	retirement           *executionplan.InterruptedPostgresOriginalRetirementGrant
	awaitingAck          bool
	awaitingRetiredAck   bool
	retiredCandidate     executionplan.DormantPostgresRetirementReadback
	retiredRevision      int64
	restart              *executionplan.InterruptedPostgresOriginalRestartDelivery
	restartRequest       *agentpb.BackingChangePostgresOriginalRestartRequest
	restartGrant         chan executionplan.InterruptedPostgresOriginalRestartGrant
	receivedRestartGrant *executionplan.InterruptedPostgresOriginalRestartGrant
	startRevision        int64
	awaitingRunningAck   bool
	runningAck           chan struct{}
	runningRevision      int64
	runningObservedAt    time.Time
	runningRecordedAt    time.Time
	policy               *interruptedPostgresOriginalPolicyExecution
}

func (workers *executionWorkers) submitInterruptedPostgresOriginalRecovery(
	wire *agentpb.BackingChangePostgresOriginalRecoveryDelivery,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.compose == nil || session.rollback == nil ||
		session.volumeRoot == "" {
		return invalidInterruptedPostgresOriginalRecovery()
	}
	scope, bound, original, err := executionplan.OpenInterruptedPostgresOriginalRecoveryDelivery(wire, workers.identity)
	if err != nil {
		return err
	}
	var retirement *executionplan.InterruptedPostgresOriginalRetirementGrant
	if wireGrant := wire.GetRetirement(); wireGrant != nil {
		grant, err := executionplan.OpenInterruptedPostgresOriginalRetirementGrant(wireGrant, scope)
		if err != nil {
			return err
		}
		if grant.Dispatch {
			return invalidInterruptedPostgresOriginalRecovery()
		}
		retirement = &grant
	}
	var restart *executionplan.InterruptedPostgresOriginalRestartDelivery
	if wireRestart := wire.GetRestart(); wireRestart != nil {
		if retirement != nil {
			return invalidInterruptedPostgresOriginalRecovery()
		}
		opened, err := executionplan.OpenInterruptedPostgresOriginalRestartDelivery(
			wireRestart,
			wire.GetScope(),
			bound,
			original,
			workers.identity,
		)
		if err != nil {
			return err
		}
		restart = &opened
	}
	forward := scope.Forward
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if workers.closed || workers.ctx.Err() != nil {
		return invalidInterruptedPostgresOriginalRecovery()
	}
	if active, exists := workers.active[forward.WorkItemID]; exists {
		job := active.originalRecovery
		if job == nil || !proto.Equal(wire.GetScope(), job.scope) || job.original != original ||
			job.candidate != *bound.VerifiedPostgresCandidate {
			return invalidInterruptedPostgresOriginalRecovery()
		}
		if retirement != nil && job.retirement != nil &&
			!sameInterruptedPostgresOriginalRetirement(*retirement, *job.retirement) {
			return invalidInterruptedPostgresOriginalRecovery()
		}
		if restart != nil && job.restart != nil && (restart.RetiredRevision != job.restart.RetiredRevision ||
			restart.Retired != job.restart.Retired) {
			return invalidInterruptedPostgresOriginalRecovery()
		}
		return nil
	}
	if available <= 0 || !workers.canAdmit(forward.TaskID) {
		return errs.New(errs.KindStateConflict, "Agent execution capacity is exhausted")
	}
	execution, err := workers.ownership.Begin(forward)
	if err != nil {
		return err
	}
	ownedAssignment := proto.CloneOf(wire.GetAssignment())
	input := composehelper.PostgresConsumedEnableInspectionInput{
		Plan: bound.Plan, VolumeRoot: session.volumeRoot, HostID: scope.Replacement.HostID,
		RuntimeInput: ownedAssignment.GetRuntimeInput(), PriorRuntime: ownedAssignment.GetPriorRuntimeInput(),
		Candidate: *bound.VerifiedPostgresCandidate, Original: original,
	}
	job := &interruptedPostgresOriginalRecoveryExecution{scope: proto.CloneOf(wire.GetScope()), boundScope: scope,
		bound: executionplan.BoundBackingChange{
			Attempt:                   bound.Attempt,
			Prior:                     bound.Prior,
			VerifiedPostgresCandidate: bound.VerifiedPostgresCandidate,
			Cutover:                   bound.Cutover,
		},
		original: original, candidate: input.Candidate, retirement: retirement, restart: restart,
		ack: make(chan struct{}), retiredAck: make(chan struct{}), runningAck: make(chan struct{}),
		restartGrant: make(chan executionplan.InterruptedPostgresOriginalRestartGrant, 1)}
	if isActivePostgresOriginalPolicy(bound.Prior.Target.RestartPolicy.Name) {
		job.policy = newInterruptedPostgresOriginalPolicyExecution()
	}
	if restart != nil {
		restart.OriginalArtifact = slices.Clone(restart.OriginalArtifact)
	}
	workers.active[forward.WorkItemID] = activeExecution{attempt: forward, originalRecovery: job}
	workers.wait.Add(1)
	go func() {
		defer workers.wait.Done()
		defer executionplan.ClearInterruptedPostgresOriginalRecoveryDelivery(
			&agentpb.BackingChangePostgresOriginalRecoveryDelivery{Assignment: ownedAssignment},
		)
		defer func() {
			workers.mu.Lock()
			defer workers.mu.Unlock()
			if job.restart != nil {
				clear(job.restart.OriginalArtifact)
			}
		}()
		ctx, cancel := context.WithTimeout(
			workers.executionContext(forward),
			interruptedPostgresOriginalRecoveryTimeout,
		)
		defer cancel()
		err := workers.runInterruptedPostgresOriginalRecovery(ctx, session, input, job)
		if err := errors.Join(err, execution.Close()); err != nil && workers.ctx.Err() == nil && logger != nil {
			logger.WarnContext(ctx, "interrupted PostgreSQL original recovery requires reconciliation",
				"task", forward.TaskID, "attempt", forward.ID, "error", err)
		}
		// The Controller still owns the original forward attempt and its
		// terminal outcome. Local completion releases only this process slot.
		select {
		case workers.outputs <- executionOutput{attempt: forward}:
		case <-workers.ctx.Done():
		}
	}()
	return nil
}

func (workers *executionWorkers) runInterruptedPostgresOriginalRecovery(
	ctx context.Context,
	session *backingChangeSession,
	input composehelper.PostgresConsumedEnableInspectionInput,
	job *interruptedPostgresOriginalRecoveryExecution,
) error {
	if job.restart != nil {
		return workers.reportInterruptedPostgresOriginalRunning(ctx, session, input, job, *job.restart)
	}
	if job.retirement == nil {
		if err := workers.reportInterruptedPostgresOriginalInspection(ctx, session, input, job); err != nil {
			return err
		}
	}
	grant := job.retirement
	if grant == nil {
		return nil
	}
	if err := workers.reportInterruptedPostgresOriginalRetirement(ctx, session, input, job, *grant); err != nil {
		return err
	}
	if job.restart == nil {
		return nil
	}
	return workers.reportInterruptedPostgresOriginalRunning(ctx, session, input, job, *job.restart)
}

func (workers *executionWorkers) reportInterruptedPostgresOriginalInspection(
	ctx context.Context,
	session *backingChangeSession,
	input composehelper.PostgresConsumedEnableInspectionInput,
	job *interruptedPostgresOriginalRecoveryExecution,
) error {
	observed, err := composehelper.ObservePostgresConsumedEnable(ctx, session.rollback, input)
	if err != nil {
		if input.Plan.Operation == backingchange.ReplaceWithDatabase && ctx.Err() == nil {
			return workers.reportInterruptedDirectPostgresStart(ctx, session, input, job)
		}
		return err
	}
	report, err := executionplan.EncodeInterruptedPostgresOriginalRecoveryReport(job.scope, observed)
	if err != nil {
		return err
	}
	workers.mu.Lock()
	job.observed = observed
	job.awaitingAck = true
	workers.mu.Unlock()
	select {
	case session.native.outgoing <- &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresOriginalRecoveryReport{
		BackingChangePostgresOriginalRecoveryReport: report}}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-job.ack:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (workers *executionWorkers) acceptInterruptedPostgresOriginalRecoveryAck(
	ack *agentpb.BackingChangePostgresOriginalRecoveryAck,
) error {
	workID := ack.GetScope().GetForward().GetWorkItemId()
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[workID].originalRecovery
	if job == nil {
		_, err := executionplan.OpenInterruptedPostgresOriginalRecoveryAck(ack, ack.GetScope(), workers.identity)
		return err
	}
	revision, err := executionplan.OpenInterruptedPostgresOriginalRecoveryAck(ack, job.scope, workers.identity)
	if err != nil {
		return err
	}
	var retirement *executionplan.InterruptedPostgresOriginalRetirementGrant
	if wireGrant := ack.GetRetirement(); wireGrant != nil {
		grant, err := executionplan.OpenInterruptedPostgresOriginalRetirementGrant(wireGrant, job.boundScope)
		if err != nil {
			return err
		}
		if grant.InspectionRevision != revision ||
			grant.CandidateRestartPolicy != job.observed.CandidateRestartPolicy ||
			!grant.ObservedAt.Equal(job.observed.ObservedAt) {
			return invalidInterruptedPostgresOriginalRecovery()
		}
		retirement = &grant
	}
	if !job.awaitingAck {
		select {
		case <-job.ack:
			if job.inspectionRevision == revision &&
				(retirement == nil || job.retirement != nil && sameInterruptedPostgresOriginalRetirement(*retirement, *job.retirement)) {
				return nil
			}
		default:
		}
		return invalidInterruptedPostgresOriginalRecovery()
	}
	job.inspectionRevision = revision
	job.retirement = retirement
	job.awaitingAck = false
	close(job.ack)
	return nil
}

func sameInterruptedPostgresOriginalRetirement(a, b executionplan.InterruptedPostgresOriginalRetirementGrant) bool {
	return a.InspectionRevision == b.InspectionRevision && a.RetirementRevision == b.RetirementRevision &&
		a.CandidateRestartPolicy == b.CandidateRestartPolicy && a.ObservedAt.Equal(b.ObservedAt) && a.GrantedAt.Equal(b.GrantedAt)
}

func invalidInterruptedPostgresOriginalRecovery() error {
	return errs.New(
		errs.KindStateConflict,
		"interrupted PostgreSQL original recovery requires the current Agent and exact consumed candidate start",
	)
}
