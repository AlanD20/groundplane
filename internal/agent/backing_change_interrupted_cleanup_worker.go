package agent

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const interruptedPostgresCleanupTimeout = 2 * time.Minute

type interruptedPostgresCleanupExecution struct {
	scope              *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope
	launch             *agentpb.BackingChangeCandidateLaunch
	launchRevision     int64
	recordedAt         time.Time
	managedInput       workexecution.Input
	adopted            *executionplan.InterruptedAdoptedPostgresCleanupDelivery
	stopped            *executionplan.InterruptedPostgresStoppedCleanupDelivery
	adoption           *executionplan.InterruptedPostgresAdoptedObservation // protected by workers.mu
	retirement         *interruptedPostgresRetirement                       // protected by workers.mu
	retirementRevision int64                                                // protected by workers.mu
	retire             chan *interruptedPostgresRetirement
	ack                chan struct{}
	awaitingAck        bool // protected by workers.mu
}

func (workers *executionWorkers) submitInterruptedPostgresCleanup(
	wire *agentpb.BackingChangePostgresInterruptedCandidateCleanupDelivery,
	staging *backupruntime.Staging,
	available int,
	logger *slog.Logger,
) error {
	input, err := executionplan.OpenInterruptedPostgresCandidateCleanupDelivery(wire, workers.identity)
	if err != nil {
		return err
	}
	return workers.submitPostgresCleanup(wire.GetScope(), input, nil, nil, staging, available, logger)
}

func (workers *executionWorkers) submitInterruptedAdoptedPostgresCleanup(
	wire *agentpb.BackingChangePostgresInterruptedAdoptedCleanupDelivery,
	staging *backupruntime.Staging,
	available int,
	logger *slog.Logger,
) error {
	input, err := executionplan.OpenInterruptedAdoptedPostgresCleanupDelivery(wire, workers.identity)
	if err != nil {
		return err
	}
	return workers.submitPostgresCleanup(
		wire.GetCleanup().GetScope(),
		input.InterruptedPostgresCandidateCleanupDelivery,
		&input,
		nil,
		staging,
		available,
		logger,
	)
}

func (workers *executionWorkers) submitInterruptedStoppedPostgresCleanup(
	wire *agentpb.BackingChangePostgresInterruptedStoppedCleanupDelivery,
	staging *backupruntime.Staging,
	available int,
	logger *slog.Logger,
) error {
	input, err := executionplan.OpenInterruptedPostgresStoppedCleanupDelivery(wire, workers.identity)
	if err != nil {
		return err
	}
	return workers.submitPostgresCleanup(
		wire.GetCleanup().GetScope(),
		input.InterruptedPostgresCandidateCleanupDelivery,
		nil,
		&input,
		staging,
		available,
		logger,
	)
}

func (workers *executionWorkers) submitPostgresCleanup(
	scope *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope,
	input executionplan.InterruptedPostgresCandidateCleanupDelivery,
	adopted *executionplan.InterruptedAdoptedPostgresCleanupDelivery,
	stopped *executionplan.InterruptedPostgresStoppedCleanupDelivery,
	staging *backupruntime.Staging,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.rollback == nil || staging == nil {
		return invalidInterruptedPostgresCleanup()
	}
	forward := input.Forward
	if input.RecordedAt.After(time.Now()) {
		return invalidInterruptedPostgresCleanup()
	}
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if workers.closed || workers.ctx.Err() != nil {
		return invalidInterruptedPostgresCleanup()
	}
	if active, exists := workers.active[forward.WorkItemID]; exists {
		job := active.interruptedPostgresCleanup
		if job != nil && stopped != nil && stopped.Observation != nil && !proto.Equal(scope, job.scope) {
			return job.acceptRetirement(scope, *stopped)
		}
		if job == nil || !proto.Equal(scope, job.scope) || job.launchRevision != input.LaunchRevision ||
			job.managedInput != input.ManagedEndpointInput ||
			!job.recordedAt.Equal(
				input.RecordedAt,
			) ||
			!proto.Equal(input.Launch, job.launch) ||
			!sameAdoptedPostgresCleanup(job.adopted, adopted) ||
			!sameStoppedPostgresCleanup(job.stopped, stopped) {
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
	input = executionplan.CloneInterruptedPostgresCandidateCleanupInput(input)
	if adopted != nil {
		adopted.InterruptedPostgresCandidateCleanupDelivery = input
		adopted.PriorRuntime = slices.Clone(adopted.PriorRuntime)
		adopted.PriorAbsence = slices.Clone(adopted.PriorAbsence)
	}
	if stopped != nil {
		stopped.InterruptedPostgresCandidateCleanupDelivery = input
		stopped.PriorRuntime = slices.Clone(stopped.PriorRuntime)
		stopped.PriorAbsence = slices.Clone(stopped.PriorAbsence)
	}
	job := &interruptedPostgresCleanupExecution{
		scope:          proto.CloneOf(scope),
		launch:         input.Launch,
		launchRevision: input.LaunchRevision,
		recordedAt:     input.RecordedAt,
		managedInput:   input.ManagedEndpointInput,
		adopted:        adopted,
		stopped:        stopped,
		ack:            make(chan struct{}),
		retire:         make(chan *interruptedPostgresRetirement, 1),
	}
	workers.active[forward.WorkItemID] = activeExecution{attempt: forward, interruptedPostgresCleanup: job}
	workers.wait.Add(1)
	go func() {
		defer workers.wait.Done()
		ctx, cancel := context.WithTimeout(workers.executionContext(forward), interruptedPostgresCleanupTimeout)
		defer cancel()
		err := workers.runInterruptedPostgresCleanup(ctx, session, staging, input, job)
		if err := errors.Join(err, execution.Close()); err != nil && workers.ctx.Err() == nil && logger != nil {
			logger.WarnContext(ctx, "interrupted PostgreSQL candidate cleanup requires reconciliation",
				"task", forward.TaskID, "attempt", forward.ID, "error", err)
		}
		// A refused or uncertain cleanup keeps the Controller's ownership. It
		// must not stop unrelated Agent work or manufacture a terminal result.
		select {
		case workers.outputs <- executionOutput{attempt: forward}:
		case <-workers.ctx.Done():
		}
	}()
	return nil
}

func sameStoppedPostgresCleanup(current, provided *executionplan.InterruptedPostgresStoppedCleanupDelivery) bool {
	if current == nil || provided == nil {
		return current == provided
	}
	sameDormant := current.Dormant == nil && provided.Dormant == nil ||
		current.Dormant != nil && provided.Dormant != nil && *current.Dormant == *provided.Dormant
	return current.ShutdownRevision == provided.ShutdownRevision &&
		current.TransferRevision == provided.TransferRevision &&
		current.PlacementRevision == provided.PlacementRevision &&
		current.PlacementAdmittedAt.Equal(provided.PlacementAdmittedAt) &&
		current.DormantRevision == provided.DormantRevision &&
		sameDormant &&
		current.Shutdown == provided.Shutdown &&
		current.InspectAdoption == provided.InspectAdoption &&
		current.ObservationRevision == provided.ObservationRevision &&
		sameInterruptedPostgresAdoption(current.Observation, provided.Observation)
}

func sameAdoptedPostgresCleanup(current, provided *executionplan.InterruptedAdoptedPostgresCleanupDelivery) bool {
	if current == nil || provided == nil {
		return current == provided
	}
	return current.VerifiedRevision == provided.VerifiedRevision && current.Verified == provided.Verified &&
		current.Dormant == provided.Dormant && current.Shutdown == provided.Shutdown && current.ManagedInput == provided.ManagedInput
}

func (workers *executionWorkers) runInterruptedPostgresCleanup(
	ctx context.Context,
	session *backingChangeSession,
	staging *backupruntime.Staging,
	input executionplan.InterruptedPostgresCandidateCleanupDelivery,
	job *interruptedPostgresCleanupExecution,
) error {
	defer clear(input.RestoreArtifact)
	defer clear(input.RuntimeInput)
	if job.adopted != nil {
		defer clear(job.adopted.PriorRuntime)
		defer clear(job.adopted.PriorAbsence)
	}
	if job.stopped != nil {
		defer clear(job.stopped.PriorRuntime)
		defer clear(job.stopped.PriorAbsence)
	}
	defer workers.clearPostgresRetirement(job)
	message, err := workers.cleanInterruptedPostgresCandidate(ctx, session, staging, input, job)
	if err != nil {
		return err
	}
	workers.mu.Lock()
	job.awaitingAck = true
	workers.mu.Unlock()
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

func interruptedPostgresCleanupReport(scope *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope,
	result executionplan.InterruptedAdoptedPostgresReadback, adopted bool,
) (*agentpb.AgentMessage, error) {
	if adopted {
		report, err := executionplan.EncodeInterruptedAdoptedPostgresCleanupReport(scope, result)
		return &agentpb.AgentMessage{
			Payload: &agentpb.AgentMessage_BackingChangePostgresInterruptedAdoptedCleanupReport{
				BackingChangePostgresInterruptedAdoptedCleanupReport: report},
		}, err
	}
	report, err := executionplan.EncodeInterruptedPostgresCandidateCleanupReport(
		scope,
		result.InterruptedPostgresCandidateReadback,
	)
	return &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresInterruptedCandidateCleanupReport{
		BackingChangePostgresInterruptedCandidateCleanupReport: report}}, err
}

func (workers *executionWorkers) cleanInterruptedPostgresCandidate(
	ctx context.Context,
	session *backingChangeSession,
	staging *backupruntime.Staging,
	input executionplan.InterruptedPostgresCandidateCleanupDelivery,
	job *interruptedPostgresCleanupExecution,
) (_ *agentpb.AgentMessage, resultErr error) {
	runtime, err := interruptedPostgresCleanupRuntime(input, job.adopted)
	if err != nil {
		return nil, err
	}
	postgres, err := pginstancebackup.NewRestoreExecutor(
		session.rollback,
		runtime.GetCompose().GetServices()[0].GetPostgresToolsImage(),
	)
	if err != nil {
		return nil, err
	}
	stages, err := instancestage.New()
	if err != nil {
		return nil, err
	}
	defer func() {
		if err := stages.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	authority := backupruntime.InterruptedPostgresCandidateAuthority{
		Forward: input.Forward, Replacement: input.Replacement, Plan: input.Plan, CandidateGrant: input.CandidateGrant,
		CandidateGrantRevision: input.CandidateGrantRevision, CleanupGrantRevision: input.CleanupGrantRevision,
		Launch: input.Launch, RestoreArtifact: input.RestoreArtifact, RuntimeInput: input.RuntimeInput,
		ManagedEndpoint: input.ManagedEndpoint, ManagedEndpointInput: input.ManagedEndpointInput,
	}
	if stopped := job.stopped; stopped != nil {
		return workers.cleanStoppedPostgresCandidate(ctx, session, staging, stages, postgres, job)
	}
	if adopted := job.adopted; adopted != nil {
		if adopted.ManagedEndpoint != nil {
			return workers.cleanManagedDormantPostgresCandidate(ctx, session, staging, stages, postgres, job)
		}
		result, err := backupruntime.RetireInterruptedAdoptedPostgresCandidate(
			ctx,
			backupruntime.InterruptedAdoptedPostgresAuthority{
				InterruptedPostgresCandidateAuthority: authority,
				Verified:                              adopted.Verified, VerifiedRevision: adopted.VerifiedRevision, Dormant: adopted.Dormant,
				Shutdown: adopted.Shutdown, PriorRuntime: adopted.PriorRuntime, PriorAbsence: adopted.PriorAbsence,
			},
			session.volumeRoot,
			session.rollback,
			staging,
			stages,
			postgres,
		)
		if err != nil {
			return nil, err
		}
		return interruptedPostgresCleanupReport(job.scope, result, true)
	}
	if input.Plan.Operation == backingchange.ReplaceWithDatabase {
		return workers.cleanUnacknowledgedLogicalPostgresCandidate(
			ctx,
			session,
			staging,
			stages,
			postgres,
			input,
			job.scope,
		)
	}
	proof, err := backupruntime.RetireInterruptedPostgresCandidate(
		ctx,
		authority,
		session.volumeRoot,
		staging,
		stages,
		postgres,
	)
	if err != nil {
		return nil, err
	}
	return interruptedPostgresCleanupReport(
		job.scope,
		executionplan.InterruptedAdoptedPostgresReadback{InterruptedPostgresCandidateReadback: proof},
		false,
	)
}

func interruptedPostgresCleanupRuntime(input executionplan.InterruptedPostgresCandidateCleanupDelivery,
	adopted *executionplan.InterruptedAdoptedPostgresCleanupDelivery,
) (*agentpb.BackingInstanceRuntime, error) {
	if adopted != nil && adopted.ManagedEndpoint != nil {
		return adopted.Bound.Runtime, nil
	}
	if input.Plan.Mode == backingchange.Managed {
		if input.ManagedEndpoint == nil {
			return nil, invalidInterruptedPostgresCleanup()
		}
		return executionplan.OpenManagedPostgresPreparation(
			input.Plan,
			*input.ManagedEndpoint,
			input.ManagedEndpointInput,
			input.Forward.Executor.HostID,
			input.RuntimeInput,
		)
	}
	if input.ManagedEndpoint != nil || input.ManagedEndpointInput != (workexecution.Input{}) {
		return nil, invalidInterruptedPostgresCleanup()
	}
	return executionplan.OpenBackingInstanceRuntime(input.RuntimeInput, input.Plan)
}

func (workers *executionWorkers) cleanManagedDormantPostgresCandidate(
	ctx context.Context,
	session *backingChangeSession,
	staging *backupruntime.Staging,
	stages *instancestage.Manager,
	postgres *pginstancebackup.RestoreExecutor,
	job *interruptedPostgresCleanupExecution,
) (*agentpb.AgentMessage, error) {
	adopted := *job.adopted
	grant := composehelper.ManagedPostgresDormantCleanupGrant{
		VerifiedRevision: adopted.VerifiedRevision, Revision: adopted.CleanupGrantRevision,
		AdmittedAt: adopted.RecordedAt, ExpiresAt: adopted.RecordedAt.Add(executionplan.ManagedPostgresDormantCleanupWindow),
		Replay: adopted.ManagedReplay,
	}
	retire := func(ctx context.Context, input composehelper.ManagedPostgresDormantCleanupInput) (composehelper.ManagedPostgresDormantCleanupReadback, error) {
		return composehelper.RemoveManagedPostgresDormantCandidate(
			ctx,
			session.rollback,
			input,
			func(ctx context.Context, _ composehelper.ManagedPostgresDormantCleanupObservation) (composehelper.ManagedPostgresDormantCleanupGrant, error) {
				return grant, ctx.Err()
			},
		)
	}
	result, err := backupruntime.RetireInterruptedManagedPostgresDormant(
		ctx,
		adopted,
		session.volumeRoot,
		staging,
		stages,
		postgres,
		retire,
	)
	if err != nil {
		return nil, err
	}
	return interruptedPostgresCleanupReport(job.scope, result, true)
}

type postgresCleanupAckKind uint8

const (
	candidateCleanupAck postgresCleanupAckKind = iota
	adoptedCleanupAck
	stoppedCleanupAck
)

func (workers *executionWorkers) acceptInterruptedPostgresCleanupAck(
	ack *agentpb.BackingChangePostgresInterruptedCandidateCleanupAck,
) error {
	return workers.acceptPostgresCleanupAck(
		ack.GetScope(),
		0,
		0,
		0,
		0,
		candidateCleanupAck,
		func(scope *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope, _, _, _, _ int64) error {
			_, err := executionplan.OpenInterruptedPostgresCandidateCleanupAck(ack, scope)
			return err
		},
	)
}

func (workers *executionWorkers) acceptInterruptedAdoptedPostgresCleanupAck(
	ack *agentpb.BackingChangePostgresInterruptedAdoptedCleanupAck,
) error {
	return workers.acceptPostgresCleanupAck(
		ack.GetCleanup().GetScope(),
		ack.GetVerifiedRevision(),
		0,
		0,
		0,
		adoptedCleanupAck,
		func(scope *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope, verified, _, _, _ int64) error {
			_, err := executionplan.OpenInterruptedAdoptedPostgresCleanupAck(ack, scope, verified)
			return err
		},
	)
}

func (workers *executionWorkers) acceptInterruptedStoppedPostgresCleanupAck(
	ack *agentpb.BackingChangePostgresInterruptedStoppedCleanupAck,
) error {
	return workers.acceptPostgresCleanupAck(
		ack.GetCleanup().GetScope(),
		ack.GetShutdownRevision(),
		ack.GetTransferRevision(),
		ack.GetPlacementRevision(),
		ack.GetRetirementRevision(),
		stoppedCleanupAck,
		func(scope *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope, shutdown, transfer, placement, retirement int64) error {
			_, err := executionplan.OpenInterruptedPostgresStoppedCleanupAck(
				ack,
				scope,
				shutdown,
				transfer,
				placement,
				retirement,
			)
			return err
		},
	)
}

func (workers *executionWorkers) acceptPostgresCleanupAck(
	scope *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope,
	checkpoint, transfer, placement, retirement int64,
	kind postgresCleanupAckKind,
	open func(*agentpb.BackingChangePostgresInterruptedCandidateCleanupScope, int64, int64, int64, int64) error,
) error {
	workID := scope.GetForward().GetWorkItemId()
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[workID].interruptedPostgresCleanup
	if job == nil {
		// A receipt can arrive after this worker's bounded wait, when local
		// cleanup has already returned. It grants no effects or local result.
		if scope.GetReplacementHostId() != workers.identity.HostID ||
			scope.GetReplacementAgentId() != workers.identity.AgentID ||
			scope.GetReplacementGeneration() != workers.identity.Generation {
			return invalidInterruptedPostgresCleanup()
		}
		return open(scope, checkpoint, transfer, placement, retirement)
	}
	expectedKind, expectedScope := candidateCleanupAck, job.scope
	if job.adopted != nil {
		expectedKind, checkpoint = adoptedCleanupAck, job.adopted.VerifiedRevision
	}
	if job.stopped != nil {
		expectedKind, checkpoint = stoppedCleanupAck, job.stopped.ShutdownRevision
		transfer = job.stopped.TransferRevision
		placement = job.stopped.PlacementRevision
		if job.stopped.Observation != nil {
			expectedKind, checkpoint = adoptedCleanupAck, job.stopped.ObservationRevision
		}
	}
	if job.retirement != nil {
		expectedKind, checkpoint, expectedScope = adoptedCleanupAck, job.retirement.input.ObservationRevision, job.retirement.scope
	}
	if kind != expectedKind {
		return invalidInterruptedPostgresCleanup()
	}
	if err := open(expectedScope, checkpoint, transfer, placement, job.retirementRevision); err != nil {
		return err
	}
	if !job.awaitingAck {
		select {
		case <-job.ack:
			return nil
		default:
			return invalidInterruptedPostgresCleanup()
		}
	}
	job.awaitingAck = false
	close(job.ack)
	return nil
}

func invalidInterruptedPostgresCleanup() error {
	return errs.New(
		errs.KindStateConflict,
		"interrupted PostgreSQL cleanup requires its current Agent staging, ownership and grant",
	)
}
