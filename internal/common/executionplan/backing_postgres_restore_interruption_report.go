package executionplan

import (
	"bytes"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func EncodeInterruptedPostgresCandidateCleanupReport(
	scope *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope,
	readback InterruptedPostgresCandidateReadback,
) (*agentpb.BackingChangePostgresInterruptedCandidateCleanupReport, error) {
	if scope.GetForward().GetAttemptId() != readback.ForwardAttemptID ||
		scope.GetCandidateGrantRevision() != readback.CandidateGrantRevision || scope.GetCleanupGrantRevision() != readback.CleanupGrantRevision ||
		!postgresRollbackWireInstant(readback.ObservedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	report := &agentpb.BackingChangePostgresInterruptedCandidateCleanupReport{Scope: proto.CloneOf(scope),
		RecoveryPointId: readback.RecoveryPointID, RetainedContainerId: readback.RetainedContainerID, CandidateStageVolume: readback.CandidateStageVolume,
		SourceRecoveryKeySha256: slices.Clone(
			readback.SourceRecoveryKey[:],
		), ObservedAtUnixNano: readback.ObservedAt.UnixNano()}
	if _, _, err := OpenInterruptedPostgresCandidateCleanupReport(report, interruptedPostgresCleanupReplacement(scope)); err != nil {
		return nil, err
	}
	return report, nil
}

func OpenInterruptedPostgresCandidateCleanupReport(
	report *agentpb.BackingChangePostgresInterruptedCandidateCleanupReport,
	authenticated workexecution.Identity,
) (workexecution.Attempt, InterruptedPostgresCandidateReadback, error) {
	var zero InterruptedPostgresCandidateReadback
	if report == nil || RejectUnknown(report) != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	scope := report.GetScope()
	forward, err := openInterruptedPostgresCleanupScope(scope, authenticated)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	point, retained, volume := report.GetRecoveryPointId(), report.GetRetainedContainerId(), report.GetCandidateStageVolume()
	_, key, err := BackingInstanceRestoreStagingIdentity(forward.TaskID, forward.ID, point)
	at := time.Unix(0, report.GetObservedAtUnixNano()).UTC()
	if err != nil || len(key) != len(zero.SourceRecoveryKey) ||
		!bytes.Equal(key, report.GetSourceRecoveryKeySha256()) ||
		volume != "gp-pg-instance-"+strings.ToLower(forward.ID) ||
		retained != "" && !validPostgresRollbackDigest(retained) ||
		!postgresRollbackWireInstant(at) ||
		at.Before(forward.AssignedAt) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return forward, InterruptedPostgresCandidateReadback{ForwardAttemptID: forward.ID, RecoveryPointID: point,
		CandidateGrantRevision: scope.GetCandidateGrantRevision(), CleanupGrantRevision: scope.GetCleanupGrantRevision(),
		RetainedContainerID: retained, CandidateStageVolume: volume, SourceRecoveryKey: [32]byte(key), ObservedAt: at}, nil
}

func EncodeInterruptedPostgresCandidateCleanupAck(
	report *agentpb.BackingChangePostgresInterruptedCandidateCleanupReport,
	revision int64,
) (*agentpb.BackingChangePostgresInterruptedCandidateCleanupAck, error) {
	scope := report.GetScope()
	if _, _, err := OpenInterruptedPostgresCandidateCleanupReport(report, interruptedPostgresCleanupReplacement(scope)); err != nil ||
		revision <= scope.GetCleanupGrantRevision() {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangePostgresInterruptedCandidateCleanupAck{
		Scope:           proto.CloneOf(scope),
		ReceiptRevision: revision,
	}, nil
}

func OpenInterruptedPostgresCandidateCleanupAck(ack *agentpb.BackingChangePostgresInterruptedCandidateCleanupAck,
	expected *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope,
) (int64, error) {
	if _, err := openInterruptedPostgresCleanupScope(expected, interruptedPostgresCleanupReplacement(expected)); err != nil ||
		ack == nil ||
		RejectUnknown(ack) != nil ||
		!proto.Equal(ack.GetScope(), expected) ||
		ack.GetReceiptRevision() <= expected.GetCleanupGrantRevision() {
		return 0, invalidBackingChangeDelivery()
	}
	return ack.GetReceiptRevision(), nil
}

func interruptedPostgresCleanupScope(forward workexecution.Attempt, replacement workexecution.Identity,
	candidateRevision, cleanupRevision int64,
) (*agentpb.BackingChangePostgresInterruptedCandidateCleanupScope, error) {
	identity, err := workexecution.EncodeAgentAttempt(forward)
	if err != nil {
		return nil, err
	}
	scope := &agentpb.BackingChangePostgresInterruptedCandidateCleanupScope{
		Forward:                identity,
		ReplacementHostId:      replacement.HostID,
		ReplacementAgentId:     replacement.AgentID,
		ReplacementGeneration:  replacement.Generation,
		CandidateGrantRevision: candidateRevision,
		CleanupGrantRevision:   cleanupRevision,
	}
	if _, err := openInterruptedPostgresCleanupScope(scope, replacement); err != nil {
		return nil, err
	}
	return scope, nil
}

func interruptedPostgresCleanupReplacement(
	scope *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope,
) workexecution.Identity {
	return workexecution.Identity{Executor: workexecution.Agent, HostID: scope.GetReplacementHostId(),
		AgentID: scope.GetReplacementAgentId(), Generation: scope.GetReplacementGeneration()}
}

func openInterruptedPostgresCleanupScope(scope *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope,
	authenticated workexecution.Identity,
) (workexecution.Attempt, error) {
	if scope == nil || authenticated.Validate() != nil ||
		authenticated != interruptedPostgresCleanupReplacement(scope) ||
		scope.GetCandidateGrantRevision() <= 0 ||
		scope.GetCleanupGrantRevision() <= scope.GetCandidateGrantRevision() {
		return workexecution.Attempt{}, invalidBackingChangeDelivery()
	}
	forward, err := workexecution.DecodeAgentAttempt(scope.GetForward(), rollbackEchoIdentity(scope.GetForward()))
	if err != nil || forward.Direction != workexecution.Forward || forward.Executor.HostID != authenticated.HostID ||
		forward.Executor.Generation >= authenticated.Generation {
		return workexecution.Attempt{}, invalidBackingChangeDelivery()
	}
	return forward, nil
}
