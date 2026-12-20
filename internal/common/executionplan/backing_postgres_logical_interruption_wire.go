package executionplan

import (
	"bytes"
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type InterruptedPostgresLogicalCandidateDelivery struct {
	Forward                    workexecution.Attempt
	Replacement                workexecution.Identity
	Plan                       backingchange.Plan
	CandidateGrant             backingchange.Effect
	CandidateGrantRevision     int64
	Launch                     *agentpb.BackingChangeCandidateLaunch
	LaunchRevision             int64
	Import                     *PostgresRecoveryObservation
	ImportRevision             int64
	RestoreArtifact            []byte
	RuntimeInput               []byte
	Runtime                    *agentpb.BackingInstanceRuntime
	CleanupObservation         InterruptedPostgresLogicalCandidateObservation
	CleanupObservationRevision int64
	PriorRuntime               []byte
	ManagedEndpoint            *backingchange.ManagedEndpointAuthority
	ManagedEndpointInput       workexecution.Input
}

func EncodeInterruptedPostgresLogicalCandidateDelivery(input InterruptedPostgresLogicalCandidateDelivery,
) (*agentpb.BackingChangePostgresLogicalInterruptionDelivery, error) {
	if input.Forward.StartedAt == nil || !postgresRollbackWireInstant(*input.Forward.StartedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	forward, err := workexecution.EncodeAgentAttempt(input.Forward)
	if err != nil {
		return nil, err
	}
	raw, ref, err := CaptureBackingChangePlan(input.Plan)
	if err != nil || ref != input.Forward.Input {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresLogicalInterruptionDelivery{
		Scope: &agentpb.BackingChangePostgresLogicalInterruptionScope{
			Forward: forward, ForwardStartedAtUnixNano: input.Forward.StartedAt.UnixNano(),
			ReplacementHostId: input.Replacement.HostID, ReplacementAgentId: input.Replacement.AgentID,
			ReplacementGeneration: input.Replacement.Generation, CandidateGrantRevision: input.CandidateGrantRevision,
			LaunchRevision: input.LaunchRevision, ImportRevision: input.ImportRevision,
		},
		Plan: raw, RestoreArtifact: input.RestoreArtifact, CandidateRuntime: input.RuntimeInput, Launch: input.Launch,
	}
	if input.Import != nil {
		wire.Imported = EncodePostgresRecoveryObservation(*input.Import)
	}
	if input.CleanupObservationRevision != 0 {
		observation, err := EncodeInterruptedPostgresLogicalCandidateReport(wire.GetScope(), input.CleanupObservation)
		if err != nil {
			return nil, err
		}
		wire.Cleanup = &agentpb.BackingChangePostgresLogicalCleanupInput{
			ObservationRevision: input.CleanupObservationRevision, Observation: observation, PriorRuntime: input.PriorRuntime,
		}
	}
	if input.ManagedEndpoint != nil {
		authority, reference, err := CaptureManagedEndpointAuthority(input.Plan, *input.ManagedEndpoint)
		if err != nil || managedEndpointInput(reference) != input.ManagedEndpointInput {
			return nil, invalidBackingChangeDelivery()
		}
		wire.ManagedEndpointAuthority, wire.ManagedEndpointInput = authority, reference
	} else if input.ManagedEndpointInput != (workexecution.Input{}) {
		return nil, invalidBackingChangeDelivery()
	}
	opened, err := OpenInterruptedPostgresLogicalCandidateDelivery(wire, input.Replacement)
	if err != nil || opened.CandidateGrant != input.CandidateGrant {
		return nil, invalidBackingChangeDelivery()
	}
	return proto.CloneOf(wire), nil
}

func OpenInterruptedPostgresLogicalCandidateDelivery(wire *agentpb.BackingChangePostgresLogicalInterruptionDelivery,
	actor workexecution.Identity,
) (InterruptedPostgresLogicalCandidateDelivery, error) {
	var zero InterruptedPostgresLogicalCandidateDelivery
	if wire == nil || RejectUnknown(wire) != nil || len(wire.GetPlan()) == 0 ||
		len(wire.GetPlan()) > maximumBackingChangePlanBytes ||
		len(wire.GetRestoreArtifact()) > maximumInstanceRestoreArtifactBytes ||
		len(wire.GetCandidateRuntime()) > MaximumPlanBytes {
		return zero, invalidBackingChangeDelivery()
	}
	scope := wire.GetScope()
	forward, err := OpenInterruptedPostgresLogicalCandidateScope(scope, actor)
	if err != nil || (scope.GetImportRevision() == 0) != (wire.GetImported() == nil) {
		return zero, invalidBackingChangeDelivery()
	}
	var plan backingchange.Plan
	if json.Unmarshal(wire.GetPlan(), &plan) != nil || plan.Operation != backingchange.ReplaceWithDatabase ||
		plan.PriorRuntime == nil {
		return zero, invalidBackingChangeDelivery()
	}
	canonical, ref, err := CaptureBackingChangePlan(plan)
	if err != nil || ref != forward.Input || !bytes.Equal(canonical, wire.GetPlan()) {
		return zero, invalidBackingChangeDelivery()
	}
	cutover, err := (backingchange.Cutover{Plan: forward.Input}).Begin(plan)
	if err != nil || cutover.Pending == nil {
		return zero, invalidBackingChangeDelivery()
	}
	artifact, err := OpenBackingInstanceRestoreCandidateArtifact(
		forward,
		plan,
		*cutover.Pending,
		wire.GetRestoreArtifact(),
	)
	if err != nil {
		return zero, err
	}
	request := &agentpb.BackingChangeLaunchRequest{
		Attempt:        scope.GetForward(),
		EffectSequence: 1,
		GrantRevision:  scope.GetCandidateGrantRevision(),
		Action:         &agentpb.BackingChangeLaunchRequest_Record{Record: wire.GetLaunch()},
	}
	if err := ValidateBackingChangeLogicalLaunch(request, forward, plan, artifact); err != nil {
		return zero, err
	}
	input := InterruptedPostgresLogicalCandidateDelivery{
		Forward: forward, Replacement: actor, Plan: plan, CandidateGrant: *cutover.Pending, CandidateGrantRevision: scope.GetCandidateGrantRevision(),
		Launch: wire.GetLaunch(), LaunchRevision: scope.GetLaunchRevision(), ImportRevision: scope.GetImportRevision(),
		RestoreArtifact: wire.GetRestoreArtifact(), RuntimeInput: wire.GetCandidateRuntime(),
	}
	runtime, err := openInterruptedPostgresLogicalCandidateRuntime(wire, &input)
	if err != nil {
		return zero, err
	}
	input.Runtime = runtime
	if wire.GetImported() != nil {
		imported, err := DecodePostgresRecoveryObservation(wire.GetImported())
		if err != nil ||
			ValidatePostgresLogicalRecoveryObservation(
				imported,
				input.Launch,
				forward,
				runtime,
				forward.Deadline,
			) != nil {
			return zero, invalidBackingChangeDelivery()
		}
		input.Import = &imported
	}
	if cleanup := wire.GetCleanup(); cleanup != nil {
		if cleanup.GetObservationRevision() <= max(input.LaunchRevision, input.ImportRevision) ||
			len(cleanup.GetPriorRuntime()) == 0 || len(cleanup.GetPriorRuntime()) > MaximumPlanBytes ||
			!proto.Equal(
				cleanup.GetObservation().GetScope(),
				scope,
			) || cleanup.GetObservation().GetCleanupGrantRevision() != 0 ||
			len(cleanup.GetObservation().GetSourceRecoveryKeySha256()) != 0 {
			return zero, invalidBackingChangeDelivery()
		}
		_, observed, err := OpenInterruptedPostgresLogicalCandidateReport(cleanup.GetObservation(), actor)
		if err != nil || observed.Validate(forward, input.Launch, input.LaunchRevision, actor) != nil ||
			input.Import != nil && observed.State != InterruptedPostgresLogicalCandidateAbsent &&
				!observed.StartedAt.Equal(input.Import.StartedAt) {
			return zero, invalidBackingChangeDelivery()
		}
		input.CleanupObservation, input.CleanupObservationRevision = observed, cleanup.GetObservationRevision()
		input.PriorRuntime = cleanup.GetPriorRuntime()
	}
	return input, nil
}

func openInterruptedPostgresLogicalCandidateRuntime(wire *agentpb.BackingChangePostgresLogicalInterruptionDelivery,
	input *InterruptedPostgresLogicalCandidateDelivery,
) (*agentpb.BackingInstanceRuntime, error) {
	if input.Plan.Mode == backingchange.Managed {
		authority, reference, err := OpenManagedEndpointAuthority(input.Plan, input.Replacement.HostID,
			wire.GetManagedEndpointAuthority(), wire.GetManagedEndpointInput())
		if err != nil {
			return nil, err
		}
		input.ManagedEndpoint, input.ManagedEndpointInput = &authority, reference
		return OpenManagedPostgresPreparation(
			input.Plan,
			authority,
			reference,
			input.Replacement.HostID,
			input.RuntimeInput,
		)
	}
	if input.Plan.Mode != backingchange.Direct || len(wire.GetManagedEndpointAuthority()) != 0 ||
		wire.GetManagedEndpointInput() != nil {
		return nil, invalidBackingChangeDelivery()
	}
	return OpenBackingInstanceRuntime(input.RuntimeInput, input.Plan)
}

func ClearInterruptedPostgresLogicalCandidateDelivery(wire *agentpb.BackingChangePostgresLogicalInterruptionDelivery) {
	clear(wire.GetRestoreArtifact())
	clear(wire.GetCandidateRuntime())
	clear(wire.GetCleanup().GetPriorRuntime())
}
