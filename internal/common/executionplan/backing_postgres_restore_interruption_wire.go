package executionplan

import (
	"bytes"
	"encoding/json"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type InterruptedPostgresCandidateCleanupDelivery struct {
	Forward                workexecution.Attempt
	Replacement            workexecution.Identity
	Plan                   backingchange.Plan
	CandidateGrant         backingchange.Effect
	CandidateGrantRevision int64
	CleanupGrantRevision   int64
	Launch                 *agentpb.BackingChangeCandidateLaunch
	LaunchRevision         int64
	RestoreArtifact        []byte
	RuntimeInput           []byte
	RecordedAt             time.Time
	ManagedEndpoint        *backingchange.ManagedEndpointAuthority
	ManagedEndpointInput   workexecution.Input
}

func EncodeInterruptedPostgresCandidateCleanupDelivery(input InterruptedPostgresCandidateCleanupDelivery) (
	*agentpb.BackingChangePostgresInterruptedCandidateCleanupDelivery, error,
) {
	if input.ManagedEndpoint == nil {
		if input.ManagedEndpointInput != (workexecution.Input{}) {
			return nil, invalidBackingChangeDelivery()
		}
		return encodeInterruptedPostgresCandidateCleanupDelivery(input, nil, nil)
	}
	authority, reference, err := CaptureManagedEndpointAuthority(input.Plan, *input.ManagedEndpoint)
	if err != nil || managedEndpointInput(reference) != input.ManagedEndpointInput {
		return nil, invalidBackingChangeDelivery()
	}
	wire, err := encodeInterruptedPostgresCandidateCleanupDelivery(input, authority, reference)
	if err != nil {
		return nil, err
	}
	wire.ManagedEndpointAuthority, wire.ManagedEndpointInput = authority, reference
	return wire, nil
}

func encodeInterruptedPostgresCandidateCleanupDelivery(input InterruptedPostgresCandidateCleanupDelivery,
	managedRaw []byte, managedInput *agentpb.WorkInputReference,
) (
	*agentpb.BackingChangePostgresInterruptedCandidateCleanupDelivery, error,
) {
	scope, err := interruptedPostgresCleanupScope(
		input.Forward,
		input.Replacement,
		input.CandidateGrantRevision,
		input.CleanupGrantRevision,
	)
	if err != nil {
		return nil, err
	}
	if input.Forward.StartedAt == nil || !postgresRollbackWireInstant(*input.Forward.StartedAt) ||
		!postgresRollbackWireInstant(input.RecordedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	plan, ref, err := CaptureBackingChangePlan(input.Plan)
	if err != nil || ref != input.Forward.Input {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresInterruptedCandidateCleanupDelivery{
		Scope: scope, ForwardStartedAtUnixNano: input.Forward.StartedAt.UnixNano(),
		CleanupRecordedAtUnixNano: input.RecordedAt.UnixNano(), Plan: plan, Launch: input.Launch, LaunchRevision: input.LaunchRevision,
		RestoreArtifact: input.RestoreArtifact, CandidateRuntime: input.RuntimeInput,
	}
	opened, _, err := openInterruptedPostgresCandidateCleanupDelivery(wire, input.Replacement, managedRaw, managedInput)
	if err != nil || opened.CandidateGrant != input.CandidateGrant {
		return nil, invalidBackingChangeDelivery()
	}
	// Open borrows the caller's input. The published delivery owns its copies.
	return proto.CloneOf(wire), nil
}

func OpenInterruptedPostgresCandidateCleanupDelivery(
	wire *agentpb.BackingChangePostgresInterruptedCandidateCleanupDelivery,
	authenticated workexecution.Identity,
) (InterruptedPostgresCandidateCleanupDelivery, error) {
	input, _, err := openInterruptedPostgresCandidateCleanupDelivery(wire, authenticated, nil, nil)
	return input, err
}

func openInterruptedPostgresCandidateCleanupDelivery(
	wire *agentpb.BackingChangePostgresInterruptedCandidateCleanupDelivery,
	authenticated workexecution.Identity,
	managedRaw []byte,
	managedInput *agentpb.WorkInputReference,
) (InterruptedPostgresCandidateCleanupDelivery, BoundBackingChange, error) {
	var zero InterruptedPostgresCandidateCleanupDelivery
	var unbound BoundBackingChange
	if wire == nil || len(wire.GetPlan()) == 0 || len(wire.GetPlan()) > maximumBackingChangePlanBytes ||
		len(
			wire.GetRestoreArtifact(),
		) > maximumInstanceRestoreArtifactBytes || len(wire.GetCandidateRuntime()) > MaximumPlanBytes ||
		RejectUnknown(wire) != nil {
		return zero, unbound, invalidBackingChangeDelivery()
	}
	if len(wire.GetManagedEndpointAuthority()) != 0 || wire.GetManagedEndpointInput() != nil {
		if len(managedRaw) != 0 || managedInput != nil {
			return zero, unbound, invalidBackingChangeDelivery()
		}
		managedRaw, managedInput = wire.GetManagedEndpointAuthority(), wire.GetManagedEndpointInput()
	}
	scope := wire.GetScope()
	forward, err := openInterruptedPostgresCleanupScope(scope, authenticated)
	if err != nil {
		return zero, unbound, err
	}
	startedAt, recordedAt := time.Unix(0, wire.GetForwardStartedAtUnixNano()).
		UTC(),
		time.Unix(0, wire.GetCleanupRecordedAtUnixNano()).
			UTC()
	forward.StartedAt = &startedAt
	if forward.Validate() != nil || !postgresRollbackWireInstant(startedAt) ||
		!postgresRollbackWireInstant(recordedAt) ||
		recordedAt.Before(startedAt) {
		return zero, unbound, invalidBackingChangeDelivery()
	}
	var plan backingchange.Plan
	if json.Unmarshal(wire.GetPlan(), &plan) != nil ||
		(plan.Operation != backingchange.RestoreInstance && plan.Operation != backingchange.ReplaceWithDatabase) {
		return zero, unbound, invalidBackingChangeDelivery()
	}
	launch, launchRevision := wire.GetLaunch(), wire.GetLaunchRevision()
	if plan.Operation == backingchange.ReplaceWithDatabase &&
		(launch != nil || launchRevision != 0 || recordedAt.Before(forward.Deadline)) {
		return zero, unbound, invalidBackingChangeDelivery()
	}
	canonical, ref, err := CaptureBackingChangePlan(plan)
	if err != nil || ref != forward.Input || !bytes.Equal(canonical, wire.GetPlan()) {
		return zero, unbound, invalidBackingChangeDelivery()
	}
	cutover, err := (backingchange.Cutover{Plan: forward.Input}).Begin(plan)
	if err != nil {
		return zero, unbound, err
	}
	artifact, err := OpenBackingInstanceRestoreCandidateArtifact(
		forward,
		plan,
		*cutover.Pending,
		wire.GetRestoreArtifact(),
	)
	if err != nil {
		return zero, unbound, err
	}
	format := artifact.GetArchive().GetFormat()
	bound := BoundBackingChange{Attempt: forward, Plan: plan, Artifact: artifact, Cutover: cutover}
	if plan.Mode == backingchange.Managed {
		authority, reference, openErr := OpenManagedEndpointAuthority(
			plan,
			authenticated.HostID,
			managedRaw,
			managedInput,
		)
		if openErr != nil {
			return zero, unbound, openErr
		}
		bound.ManagedEndpoint, bound.ManagedEndpointInput = &authority, reference
		bound.Runtime, err = OpenManagedPostgresPreparation(
			plan,
			authority,
			reference,
			authenticated.HostID,
			wire.GetCandidateRuntime(),
		)
	} else {
		if plan.Mode != backingchange.Direct || len(managedRaw) != 0 || managedInput != nil {
			return zero, unbound, invalidBackingChangeDelivery()
		}
		bound.Runtime, err = OpenBackingInstanceRuntime(wire.GetCandidateRuntime(), plan)
	}
	if err != nil || !backingcatalog.ValidImage("postgres", "16", bound.Runtime.GetImageReference()) ||
		ValidatePostgresBackingRestoreArtifact(plan, artifact) != nil {
		return zero, unbound, invalidBackingChangeDelivery()
	}
	if launch == nil && launchRevision != 0 || launch != nil &&
		(launchRevision <= scope.GetCandidateGrantRevision() || launchRevision >= scope.GetCleanupGrantRevision() ||
			ValidateBackingChangeLaunch(&agentpb.BackingChangeLaunchRequest{Attempt: scope.GetForward(), EffectSequence: 1,
				GrantRevision: scope.GetCandidateGrantRevision(), Action: &agentpb.BackingChangeLaunchRequest_Record{Record: launch}},
				forward, format) != nil) {
		return zero, unbound, invalidBackingChangeDelivery()
	}
	return InterruptedPostgresCandidateCleanupDelivery{Forward: forward, Replacement: authenticated, Plan: plan,
		CandidateGrant: *cutover.Pending, CandidateGrantRevision: scope.GetCandidateGrantRevision(), CleanupGrantRevision: scope.GetCleanupGrantRevision(),
		Launch: launch, LaunchRevision: launchRevision, RestoreArtifact: wire.GetRestoreArtifact(), RuntimeInput: wire.GetCandidateRuntime(), RecordedAt: recordedAt,
		ManagedEndpoint: bound.ManagedEndpoint, ManagedEndpointInput: bound.ManagedEndpointInput}, bound, nil
}

func ClearInterruptedPostgresCandidateCleanupDelivery(
	delivery *agentpb.BackingChangePostgresInterruptedCandidateCleanupDelivery,
) {
	clear(delivery.GetRestoreArtifact())
	clear(delivery.GetCandidateRuntime())
}

// CloneInterruptedPostgresCandidateCleanupInput gives the local worker its own
// short-lived material without retaining the incoming stream envelope.
func CloneInterruptedPostgresCandidateCleanupInput(
	input InterruptedPostgresCandidateCleanupDelivery,
) InterruptedPostgresCandidateCleanupDelivery {
	input.RestoreArtifact, input.RuntimeInput = slices.Clone(input.RestoreArtifact), slices.Clone(input.RuntimeInput)
	input.Launch = proto.CloneOf(input.Launch)
	return input
}
