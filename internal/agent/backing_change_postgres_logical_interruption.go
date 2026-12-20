package agent

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type interruptedLogicalPostgresExecution struct {
	scope           *agentpb.BackingChangePostgresLogicalInterruptionScope
	launch          *agentpb.BackingChangeCandidateLaunch
	ack             chan struct{}
	awaitingAck     bool
	cleanupRequest  *agentpb.BackingChangePostgresLogicalCleanupRequest
	cleanupGrant    chan *agentpb.BackingChangePostgresLogicalCleanupGrant
	cleanupRevision int64
}

func (workers *executionWorkers) submitInterruptedLogicalPostgres(
	wire *agentpb.BackingChangePostgresLogicalInterruptionDelivery,
	staging *backupruntime.Staging,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.rollback == nil || session.native == nil || staging == nil {
		return invalidInterruptedPostgresCleanup()
	}
	input, err := executionplan.OpenInterruptedPostgresLogicalCandidateDelivery(wire, workers.identity)
	if err != nil {
		return err
	}
	forward := input.Forward
	if time.Now().Before(forward.Deadline) {
		return invalidInterruptedPostgresCleanup()
	}
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if workers.closed || workers.ctx.Err() != nil {
		return invalidInterruptedPostgresCleanup()
	}
	if active, exists := workers.active[forward.WorkItemID]; exists {
		job := active.interruptedLogicalPostgres
		if job == nil || !proto.Equal(wire.GetScope(), job.scope) || !proto.Equal(input.Launch, job.launch) {
			return invalidInterruptedPostgresCleanup()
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
	input.RestoreArtifact, input.RuntimeInput = slices.Clone(input.RestoreArtifact), slices.Clone(input.RuntimeInput)
	input.PriorRuntime = slices.Clone(input.PriorRuntime)
	input.Launch = proto.CloneOf(input.Launch)
	job := &interruptedLogicalPostgresExecution{
		scope:  proto.CloneOf(wire.GetScope()),
		launch: input.Launch,
		ack:    make(chan struct{}),
	}
	if input.CleanupObservationRevision != 0 {
		job.cleanupRequest = &agentpb.BackingChangePostgresLogicalCleanupRequest{Scope: job.scope,
			ObservationRevision: input.CleanupObservationRevision}
		job.cleanupGrant = make(chan *agentpb.BackingChangePostgresLogicalCleanupGrant, 1)
	}
	workers.active[forward.WorkItemID] = activeExecution{attempt: forward, interruptedLogicalPostgres: job}
	workers.wait.Add(1)
	go func() {
		defer workers.wait.Done()
		defer clear(input.RestoreArtifact)
		defer clear(input.RuntimeInput)
		defer clear(input.PriorRuntime)
		ctx, cancel := context.WithTimeout(workers.executionContext(forward), interruptedPostgresCleanupTimeout)
		defer cancel()
		err := workers.runInterruptedLogicalPostgres(ctx, session, input, staging, job)
		if err := errors.Join(err, execution.Close()); err != nil && workers.ctx.Err() == nil && logger != nil {
			logger.WarnContext(ctx, "interrupted logical PostgreSQL candidate could not be observed",
				"task", forward.TaskID, "attempt", forward.ID, "error", err)
		}
		select {
		case workers.outputs <- executionOutput{attempt: forward}:
		case <-workers.ctx.Done():
		}
	}()
	return nil
}

func (workers *executionWorkers) runInterruptedLogicalPostgres(
	ctx context.Context,
	session *backingChangeSession,
	input executionplan.InterruptedPostgresLogicalCandidateDelivery,
	staging *backupruntime.Staging,
	job *interruptedLogicalPostgresExecution,
) (resultErr error) {
	services := input.Runtime.GetCompose().GetServices()
	if len(services) != 1 {
		return invalidInterruptedPostgresCleanup()
	}
	postgres, err := pginstancebackup.NewRestoreExecutor(session.rollback, services[0].GetPostgresToolsImage())
	if err != nil {
		return err
	}
	stages, err := instancestage.New()
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, stages.Close()) }()
	authority := backupruntime.InterruptedPostgresLogicalCandidateAuthority{
		Forward: input.Forward, Replacement: input.Replacement, Plan: input.Plan, CandidateGrant: input.CandidateGrant,
		CandidateGrantRevision: input.CandidateGrantRevision, Launch: input.Launch, LaunchRevision: input.LaunchRevision,
		Import: input.Import, ImportRevision: input.ImportRevision, RestoreArtifact: input.RestoreArtifact, RuntimeInput: input.RuntimeInput,
		ManagedEndpoint: input.ManagedEndpoint, ManagedEndpointInput: input.ManagedEndpointInput,
	}
	var report *agentpb.BackingChangePostgresLogicalInterruptionReport
	if job.cleanupRequest != nil {
		report, err = workers.runInterruptedLogicalCleanup(
			ctx,
			session,
			authority,
			input,
			staging,
			stages,
			postgres,
			job,
		)
	} else {
		var observed executionplan.InterruptedPostgresLogicalCandidateObservation
		observed, err = backupruntime.ObserveInterruptedPostgresLogicalCandidate(ctx, authority, session.volumeRoot, stages, postgres)
		if err == nil {
			report, err = executionplan.EncodeInterruptedPostgresLogicalCandidateReport(job.scope, observed)
		}
	}
	if err != nil {
		return err
	}
	workers.mu.Lock()
	job.awaitingAck = true
	workers.mu.Unlock()
	message := &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresLogicalInterruptionReport{
		BackingChangePostgresLogicalInterruptionReport: report,
	}}
	select {
	case session.native.outgoing <- message:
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

func (workers *executionWorkers) acceptInterruptedLogicalPostgresAck(
	ack *agentpb.BackingChangePostgresLogicalInterruptionAck,
) error {
	scope := ack.GetScope()
	forward, err := executionplan.OpenInterruptedPostgresLogicalCandidateScope(scope, workers.identity)
	if err != nil || executionplan.RejectUnknown(ack) != nil ||
		ack.GetObservationRevision() <= max(scope.GetLaunchRevision(), scope.GetImportRevision()) {
		return invalidInterruptedPostgresCleanup()
	}
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[forward.WorkItemID].interruptedLogicalPostgres
	if job == nil || !job.awaitingAck || ack.GetCleanupGrantRevision() != job.cleanupRevision ||
		job.cleanupRevision != 0 &&
			ack.GetObservationRevision() <= job.cleanupRevision || !proto.Equal(job.scope, scope) {
		return invalidInterruptedPostgresCleanup()
	}
	job.awaitingAck = false
	close(job.ack)
	return nil
}
