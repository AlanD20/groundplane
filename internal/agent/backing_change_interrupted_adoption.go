package agent

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type interruptedPostgresRetirement struct {
	scope *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope
	input executionplan.InterruptedPostgresStoppedCleanupDelivery
}

func sameInterruptedPostgresAdoption(a, b *executionplan.InterruptedPostgresAdoptedObservation) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// acceptRetirement upgrades only this worker's acknowledged storage readback.
// The session holds workers.mu, and a buffered channel never blocks it.
func (job *interruptedPostgresCleanupExecution) acceptRetirement(
	scope *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope,
	input executionplan.InterruptedPostgresStoppedCleanupDelivery,
) error {
	original := job.stopped
	if job.retire == nil || original == nil || !original.InspectAdoption || input.InspectAdoption ||
		job.adoption == nil || !sameInterruptedPostgresAdoption(job.adoption, input.Observation) ||
		input.ObservationRevision <= original.CleanupGrantRevision || input.CleanupGrantRevision <= input.ObservationRevision ||
		input.Shutdown != original.Shutdown || input.ShutdownRevision != original.ShutdownRevision ||
		input.TransferRevision != original.TransferRevision || input.PlacementRevision != original.PlacementRevision ||
		!input.PlacementAdmittedAt.Equal(original.PlacementAdmittedAt) ||
		input.CandidateGrant != original.CandidateGrant || input.LaunchRevision != original.LaunchRevision ||
		!proto.Equal(input.Launch, original.Launch) ||
		input.Forward.StartedAt == nil || original.Forward.StartedAt == nil || !input.Forward.StartedAt.Equal(*original.Forward.StartedAt) {
		return invalidInterruptedPostgresCleanup()
	}
	expected := proto.CloneOf(job.scope)
	expected.CleanupGrantRevision = input.CleanupGrantRevision
	if !proto.Equal(expected, scope) {
		return invalidInterruptedPostgresCleanup()
	}
	if existing := job.retirement; existing != nil {
		if !proto.Equal(existing.scope, scope) || !sameStoppedPostgresCleanup(&existing.input, &input) ||
			!existing.input.RecordedAt.Equal(input.RecordedAt) {
			return invalidInterruptedPostgresCleanup()
		}
		return nil
	}
	input.InterruptedPostgresCandidateCleanupDelivery = executionplan.CloneInterruptedPostgresCandidateCleanupInput(
		input.InterruptedPostgresCandidateCleanupDelivery,
	)
	input.PriorRuntime, input.PriorAbsence = slices.Clone(input.PriorRuntime), slices.Clone(input.PriorAbsence)
	retirement := &interruptedPostgresRetirement{scope: proto.CloneOf(scope), input: input}
	job.retirement = retirement
	job.retire <- retirement
	return nil
}

func (workers *executionWorkers) clearPostgresRetirement(job *interruptedPostgresCleanupExecution) {
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if retirement := job.retirement; retirement != nil {
		clear(retirement.input.RestoreArtifact)
		clear(retirement.input.RuntimeInput)
		clear(retirement.input.PriorRuntime)
		clear(retirement.input.PriorAbsence)
	}
}

func (workers *executionWorkers) cleanStoppedPostgresCandidate(ctx context.Context, session *backingChangeSession,
	staging *backupruntime.Staging, stages *instancestage.Manager, postgres *pginstancebackup.RestoreExecutor,
	job *interruptedPostgresCleanupExecution,
) (*agentpb.AgentMessage, error) {
	input, scope := *job.stopped, job.scope
	if input.Plan.Mode == backingchange.Managed &&
		(input.InspectAdoption || input.Observation != nil || input.ObservationRevision != 0) {
		return nil, invalidInterruptedPostgresCleanup()
	}
	if input.InspectAdoption {
		observed, err := backupruntime.ObserveInterruptedAdoptedPostgresCandidate(
			ctx,
			stoppedPostgresAuthority(input),
			session.volumeRoot,
			session.rollback,
			staging,
			stages,
			postgres,
			func(ctx context.Context, bound executionplan.BoundBackingChange) error {
				return verifyDirectPostgresGeneratedFile(ctx, bound, session.volumeRoot)
			},
		)
		if err != nil {
			return nil, err
		}
		if !observed.Unadopted {
			observed := executionplan.InterruptedPostgresAdoptedObservation{ShutdownRevision: input.ShutdownRevision,
				InspectionGrantRevision: input.CleanupGrantRevision, Dormant: observed.Dormant,
				PriorReference: observed.PriorReference, PriorData: observed.PriorData, ObservedAt: observed.ObservedAt}
			retirement, err := workers.reportAndAwaitPostgresRetirement(ctx, session.native, job, observed)
			if err != nil {
				return nil, err
			}
			input, scope = retirement.input, retirement.scope
		}
	}
	if observed := input.Observation; observed != nil {
		result, err := backupruntime.RetireInterruptedObservedPostgresCandidate(
			ctx,
			backupruntime.InterruptedObservedPostgresAuthority{
				InterruptedStoppedPostgresAuthority: stoppedPostgresAuthority(
					input,
				), Observation: *observed, ObservationRevision: input.ObservationRevision,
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
		return interruptedPostgresCleanupReport(scope, result, true)
	}
	var custody backupruntime.ManagedPostgresStorageCustody
	if input.Plan.Mode == backingchange.Managed && input.TransferRevision > 0 {
		custody = func(ctx context.Context, storage backingchange.PostgresStorageIdentity, observedAt time.Time) (int64, backingchange.PostgresStorageIdentity, error) {
			return session.native.requireManagedPostgresStorageCustody(
				ctx,
				scope,
				input.ShutdownRevision,
				input.TransferRevision,
				input.PlacementRevision,
				storage,
				observedAt,
			)
		}
	}
	result, err := backupruntime.RetireInterruptedStoppedPostgresCandidate(
		ctx,
		stoppedPostgresAuthority(input),
		session.volumeRoot,
		session.rollback,
		staging,
		stages,
		postgres,
		custody,
	)
	if err != nil {
		return nil, err
	}
	report, err := executionplan.EncodeInterruptedPostgresStoppedCleanupReport(scope, result)
	if err != nil {
		return nil, err
	}
	workers.mu.Lock()
	job.retirementRevision = result.RetirementRevision
	workers.mu.Unlock()
	return &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresInterruptedStoppedCleanupReport{
		BackingChangePostgresInterruptedStoppedCleanupReport: report,
	}}, nil
}

func stoppedPostgresAuthority(
	input executionplan.InterruptedPostgresStoppedCleanupDelivery,
) backupruntime.InterruptedStoppedPostgresAuthority {
	return backupruntime.InterruptedStoppedPostgresAuthority{
		InterruptedPostgresCandidateAuthority: backupruntime.InterruptedPostgresCandidateAuthority{
			Forward: input.Forward, Replacement: input.Replacement, Plan: input.Plan, CandidateGrant: input.CandidateGrant,
			CandidateGrantRevision: input.CandidateGrantRevision, CleanupGrantRevision: input.CleanupGrantRevision,
			Launch: input.Launch, RestoreArtifact: input.RestoreArtifact, RuntimeInput: input.RuntimeInput,
			ManagedEndpoint: input.ManagedEndpoint, ManagedEndpointInput: input.ManagedEndpointInput,
		},
		Shutdown:            input.Shutdown,
		ShutdownRevision:    input.ShutdownRevision,
		TransferRevision:    input.TransferRevision,
		PlacementRevision:   input.PlacementRevision,
		PlacementAdmittedAt: input.PlacementAdmittedAt,
		DormantRevision:     input.DormantRevision,
		Dormant:             input.Dormant,
		PriorRuntime:        input.PriorRuntime,
		PriorAbsence:        input.PriorAbsence,
	}
}

func (workers *executionWorkers) reportAndAwaitPostgresRetirement(ctx context.Context, exchange *nativeExchange,
	job *interruptedPostgresCleanupExecution, observed executionplan.InterruptedPostgresAdoptedObservation,
) (*interruptedPostgresRetirement, error) {
	report, err := executionplan.EncodeInterruptedPostgresAdoptedObservation(job.scope, observed)
	if err != nil {
		return nil, err
	}
	workers.mu.Lock()
	job.adoption = &observed
	workers.mu.Unlock()
	select {
	case exchange.outgoing <- &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresInterruptedAdoptedObservation{
		BackingChangePostgresInterruptedAdoptedObservation: report,
	}}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case retirement := <-job.retire:
		return retirement, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
