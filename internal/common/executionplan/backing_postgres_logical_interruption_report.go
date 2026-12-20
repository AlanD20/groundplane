package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func OpenInterruptedPostgresLogicalCandidateScope(scope *agentpb.BackingChangePostgresLogicalInterruptionScope,
	actor workexecution.Identity,
) (workexecution.Attempt, error) {
	var zero workexecution.Attempt
	expected := workexecution.Identity{Executor: workexecution.Agent, HostID: scope.GetReplacementHostId(),
		AgentID: scope.GetReplacementAgentId(), Generation: scope.GetReplacementGeneration()}
	if scope == nil || actor.Validate() != nil || actor != expected || scope.GetCandidateGrantRevision() <= 0 ||
		scope.GetLaunchRevision() <= scope.GetCandidateGrantRevision() ||
		scope.GetImportRevision() != 0 && scope.GetImportRevision() <= scope.GetLaunchRevision() ||
		scope.GetForwardStartedAtUnixNano() <= 0 {
		return zero, invalidBackingChangeDelivery()
	}
	forward, err := workexecution.DecodeAgentAttempt(scope.GetForward(), rollbackEchoIdentity(scope.GetForward()))
	if err != nil || forward.Direction != workexecution.Forward || forward.Executor.HostID != actor.HostID ||
		forward.Executor.Generation >= actor.Generation {
		return zero, invalidBackingChangeDelivery()
	}
	started := time.Unix(0, scope.GetForwardStartedAtUnixNano()).UTC()
	forward.StartedAt = &started
	if forward.Validate() != nil {
		return zero, invalidBackingChangeDelivery()
	}
	return forward, nil
}

var logicalCandidateWireState = [...]InterruptedPostgresLogicalCandidateState{
	agentpb.BackingChangePostgresLogicalCandidateState_BACKING_CHANGE_POSTGRES_LOGICAL_CANDIDATE_STATE_CREATED: InterruptedPostgresLogicalCandidateCreated,
	agentpb.BackingChangePostgresLogicalCandidateState_BACKING_CHANGE_POSTGRES_LOGICAL_CANDIDATE_STATE_RUNNING: InterruptedPostgresLogicalCandidateRunning,
	agentpb.BackingChangePostgresLogicalCandidateState_BACKING_CHANGE_POSTGRES_LOGICAL_CANDIDATE_STATE_EXITED:  InterruptedPostgresLogicalCandidateExited,
	agentpb.BackingChangePostgresLogicalCandidateState_BACKING_CHANGE_POSTGRES_LOGICAL_CANDIDATE_STATE_ABSENT:  InterruptedPostgresLogicalCandidateAbsent,
}

func EncodeInterruptedPostgresLogicalCandidateReport(scope *agentpb.BackingChangePostgresLogicalInterruptionScope,
	observed InterruptedPostgresLogicalCandidateObservation,
) (*agentpb.BackingChangePostgresLogicalInterruptionReport, error) {
	if observed.LaunchRevision != scope.GetLaunchRevision() || !postgresRollbackWireInstant(observed.ObservedAt) ||
		!observed.StartedAt.IsZero() && !postgresRollbackWireInstant(observed.StartedAt) ||
		!observed.ExitedAt.IsZero() && !postgresRollbackWireInstant(observed.ExitedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresLogicalInterruptionReport{
		Scope: proto.CloneOf(scope), RetainedContainerId: observed.ContainerID, PayloadDevice: observed.Payload.Device,
		PayloadInode: observed.Payload.Inode, StagePresent: observed.StagePresent, ObservedAtUnixNano: observed.ObservedAt.UnixNano(),
	}
	for value, state := range logicalCandidateWireState {
		if state == observed.State {
			wire.State = agentpb.BackingChangePostgresLogicalCandidateState(value)
			break
		}
	}
	if !observed.StartedAt.IsZero() {
		wire.CandidateStartedAtUnixNano = observed.StartedAt.UnixNano()
	}
	if !observed.ExitedAt.IsZero() {
		wire.CandidateExitedAtUnixNano = observed.ExitedAt.UnixNano()
	}
	if _, _, err := OpenInterruptedPostgresLogicalCandidateReport(wire, observed.Actor); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenInterruptedPostgresLogicalCandidateReport(wire *agentpb.BackingChangePostgresLogicalInterruptionReport,
	actor workexecution.Identity,
) (workexecution.Attempt, InterruptedPostgresLogicalCandidateObservation, error) {
	var zero InterruptedPostgresLogicalCandidateObservation
	forward, err := OpenInterruptedPostgresLogicalCandidateScope(wire.GetScope(), actor)
	state := int(wire.GetState())
	if err != nil || RejectUnknown(wire) != nil || state <= 0 || state >= len(logicalCandidateWireState) ||
		wire.GetObservedAtUnixNano() <= 0 || wire.GetCandidateStartedAtUnixNano() < 0 || wire.GetCandidateExitedAtUnixNano() < 0 {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	observed := InterruptedPostgresLogicalCandidateObservation{
		LaunchRevision: wire.GetScope().GetLaunchRevision(), Actor: actor, ContainerID: wire.GetRetainedContainerId(),
		Payload: backingchange.PostgresStorageIdentity{Device: wire.GetPayloadDevice(), Inode: wire.GetPayloadInode()},
		State:   logicalCandidateWireState[state], StagePresent: wire.GetStagePresent(), ObservedAt: time.Unix(0, wire.GetObservedAtUnixNano()).UTC(),
	}
	if wire.GetCandidateStartedAtUnixNano() != 0 {
		observed.StartedAt = time.Unix(0, wire.GetCandidateStartedAtUnixNano()).UTC()
	}
	if wire.GetCandidateExitedAtUnixNano() != 0 {
		observed.ExitedAt = time.Unix(0, wire.GetCandidateExitedAtUnixNano()).UTC()
	}
	if !backupCheckpointHexID(observed.ContainerID) || !observed.Payload.Valid() ||
		observed.ObservedAt.Before(forward.Deadline) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return forward, observed, nil
}
