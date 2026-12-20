package executionplan

import (
	"bytes"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/composekey"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const maximumManagedPostgresAdoptionFenceWire = 16 << 10

func EncodeManagedPostgresAdoptionFenceAction(attempt workexecution.Attempt, action ManagedPostgresAdoptionFenceAction,
) (*agentpb.ManagedPostgresAdoptionFenceRequest, error) {
	wire, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil || !validManagedAdoptionFenceAction(attempt, action) {
		return nil, invalidManagedPostgresAdoptionPlan()
	}
	raw, err := json.Marshal(action)
	if err != nil {
		return nil, err
	}
	return &agentpb.ManagedPostgresAdoptionFenceRequest{Attempt: wire, Action: raw}, nil
}

func OpenManagedPostgresAdoptionFenceAction(
	wire *agentpb.ManagedPostgresAdoptionFenceRequest,
	actor workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresAdoptionFenceAction, error) {
	var zero ManagedPostgresAdoptionFenceAction
	attempt, err := openManagedAdoptionFenceAttempt(wire, actor)
	if err != nil || len(wire.GetReport()) != 0 {
		return workexecution.Attempt{}, zero, invalidManagedPostgresAdoptionPlan()
	}
	var action ManagedPostgresAdoptionFenceAction
	if !decodeManagedAdoptionFenceValue(wire.GetAction(), &action) ||
		!validManagedAdoptionFenceAction(attempt, action) {
		return workexecution.Attempt{}, zero, invalidManagedPostgresAdoptionPlan()
	}
	return attempt, action, nil
}

func EncodeManagedPostgresAdoptionFenceReport(attempt workexecution.Attempt, report ManagedPostgresAdoptionFenceReport,
) (*agentpb.ManagedPostgresAdoptionFenceRequest, error) {
	wire, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil || !validManagedAdoptionFenceReport(attempt, report) {
		return nil, invalidManagedPostgresAdoptionPlan()
	}
	raw, err := json.Marshal(report)
	if err != nil {
		return nil, err
	}
	return &agentpb.ManagedPostgresAdoptionFenceRequest{Attempt: wire, Report: raw}, nil
}

func OpenManagedPostgresAdoptionFenceReport(
	wire *agentpb.ManagedPostgresAdoptionFenceRequest,
	actor workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresAdoptionFenceReport, error) {
	var zero ManagedPostgresAdoptionFenceReport
	attempt, err := openManagedAdoptionFenceAttempt(wire, actor)
	if err != nil || len(wire.GetAction()) != 0 {
		return workexecution.Attempt{}, zero, invalidManagedPostgresAdoptionPlan()
	}
	var report ManagedPostgresAdoptionFenceReport
	if !decodeManagedAdoptionFenceValue(wire.GetReport(), &report) ||
		!validManagedAdoptionFenceReport(attempt, report) {
		return workexecution.Attempt{}, zero, invalidManagedPostgresAdoptionPlan()
	}
	return attempt, report, nil
}

func EncodeManagedPostgresAdoptionFenceGrant(
	request *agentpb.ManagedPostgresAdoptionFenceRequest,
	grant ManagedPostgresAdoptionFenceGrant,
) (*agentpb.ManagedPostgresAdoptionFenceReply, error) {
	attempt, action, err := OpenManagedPostgresAdoptionFenceAction(
		request,
		managedAdoptionWireIdentity(request.GetAttempt()),
	)
	if err != nil || !validManagedAdoptionFenceGrant(attempt, grant, action) {
		return nil, invalidManagedPostgresAdoptionPlan()
	}
	raw, err := json.Marshal(grant)
	if err != nil {
		return nil, err
	}
	return &agentpb.ManagedPostgresAdoptionFenceReply{
		Accepted: proto.CloneOf(request),
		Grant:    raw,
		Revision: grant.Revision,
	}, nil
}

func OpenManagedPostgresAdoptionFenceGrant(
	wire *agentpb.ManagedPostgresAdoptionFenceReply,
	request *agentpb.ManagedPostgresAdoptionFenceRequest,
) (ManagedPostgresAdoptionFenceGrant, error) {
	var zero ManagedPostgresAdoptionFenceGrant
	attempt, action, err := OpenManagedPostgresAdoptionFenceAction(
		request,
		managedAdoptionWireIdentity(request.GetAttempt()),
	)
	if err != nil || !matchesManagedAdoptionFenceReply(wire, request) || wire.GetEvidence() != nil {
		return zero, invalidManagedPostgresAdoptionPlan()
	}
	var grant ManagedPostgresAdoptionFenceGrant
	if !decodeManagedAdoptionFenceValue(wire.GetGrant(), &grant) || grant.Revision != wire.GetRevision() ||
		!validManagedAdoptionFenceGrant(attempt, grant, action) {
		return zero, invalidManagedPostgresAdoptionPlan()
	}
	return grant, nil
}

func EncodeManagedPostgresAdoptionFenceReceipt(request *agentpb.ManagedPostgresAdoptionFenceRequest,
	evidence workexecution.Input, revision int64,
) (*agentpb.ManagedPostgresAdoptionFenceReply, error) {
	attempt, report, err := OpenManagedPostgresAdoptionFenceReport(
		request,
		managedAdoptionWireIdentity(request.GetAttempt()),
	)
	if err != nil || evidence.ID != attempt.Input.ID || evidence.Validate() != nil ||
		revision <= report.ShutdownRevision {
		return nil, invalidManagedPostgresAdoptionPlan()
	}
	return &agentpb.ManagedPostgresAdoptionFenceReply{
		Accepted: proto.CloneOf(request), Evidence: encodeManagedAdoptionInput(evidence), Revision: revision,
	}, nil
}

func OpenManagedPostgresAdoptionFenceReceipt(wire *agentpb.ManagedPostgresAdoptionFenceReply,
	request *agentpb.ManagedPostgresAdoptionFenceRequest,
) (workexecution.Input, int64, error) {
	attempt, report, err := OpenManagedPostgresAdoptionFenceReport(
		request,
		managedAdoptionWireIdentity(request.GetAttempt()),
	)
	evidence := decodeManagedAdoptionInput(wire.GetEvidence())
	if err != nil || !matchesManagedAdoptionFenceReply(wire, request) || len(wire.GetGrant()) != 0 ||
		evidence.Validate() != nil || evidence.ID != attempt.Input.ID || wire.GetRevision() <= report.ShutdownRevision {
		return workexecution.Input{}, 0, invalidManagedPostgresAdoptionPlan()
	}
	return evidence, wire.GetRevision(), nil
}

func openManagedAdoptionFenceAttempt(wire *agentpb.ManagedPostgresAdoptionFenceRequest, actor workexecution.Identity,
) (workexecution.Attempt, error) {
	if wire == nil || proto.Size(wire) > maximumManagedPostgresAdoptionFenceWire || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, invalidManagedPostgresAdoptionPlan()
	}
	return workexecution.DecodeAgentAttempt(wire.GetAttempt(), actor)
}

func matchesManagedAdoptionFenceReply(wire *agentpb.ManagedPostgresAdoptionFenceReply,
	request *agentpb.ManagedPostgresAdoptionFenceRequest,
) bool {
	return wire != nil && proto.Size(wire) <= 2*maximumManagedPostgresAdoptionFenceWire &&
		RejectUnknown(wire) == nil && proto.Equal(wire.GetAccepted(), request)
}

func decodeManagedAdoptionFenceValue[T any](raw []byte, target *T) bool {
	return decodeManagedAdoptionCanonicalValue(raw, target, maximumManagedPostgresAdoptionFenceWire)
}

func decodeManagedAdoptionCanonicalValue[T any](raw []byte, target *T, maximum int) bool {
	if len(raw) == 0 || len(raw) > maximum || json.Unmarshal(raw, target) != nil {
		return false
	}
	canonical, err := json.Marshal(target)
	defer clear(canonical)
	return err == nil && bytes.Equal(canonical, raw)
}

func validManagedAdoptionFenceAction(attempt workexecution.Attempt, action ManagedPostgresAdoptionFenceAction) bool {
	return validManagedAdoptionFenceIdentity(attempt, action.AttemptID, action.WorkInput, action.Approved) &&
		action.Target.Engine == backingchange.Postgres && action.Target.Validate() == nil && action.Storage.Valid() &&
		backupCheckpointHexID(action.ConsumerDockerID) && backupCheckpointHexID(action.EndpointID) &&
		action.ConsumerDockerID != action.EndpointID &&
		(action.Action == ManagedPostgresAdoptionDisableRestart && action.PreviousRevision == 0 ||
			action.Action == ManagedPostgresAdoptionRequestShutdown && action.PreviousRevision > 0)
}

func validManagedAdoptionFenceReport(attempt workexecution.Attempt, report ManagedPostgresAdoptionFenceReport) bool {
	return validManagedAdoptionFenceIdentity(attempt, report.AttemptID, report.WorkInput, report.Approved) &&
		report.DisableRevision > 0 && report.ShutdownRevision > report.DisableRevision &&
		backupCheckpointHexID(report.ContainerID) && report.Storage.Valid() &&
		ids.Validate(ids.KindVolume, report.VolumeID) == nil && composekey.Validate(report.VolumeKey) == nil &&
		backupCheckpointHexID(report.ConsumerDockerID) && backupCheckpointHexID(report.EndpointID) &&
		report.ConsumerDockerID != report.EndpointID &&
		managedAdoptionFenceInstant(report.StartedAt) && managedAdoptionFenceInstant(report.FinishedAt) &&
		managedAdoptionFenceInstant(report.ObservedAt) && report.FinishedAt.After(report.StartedAt) &&
		!report.ObservedAt.Before(report.FinishedAt) && report.ObservedAt.Before(attempt.Deadline) &&
		report.Exited && report.RestartDisabled && report.ExitCode == 0 && report.AliasVacant
}

func validManagedAdoptionFenceGrant(attempt workexecution.Attempt, grant ManagedPostgresAdoptionFenceGrant,
	want ManagedPostgresAdoptionFenceAction,
) bool {
	return grant.Action == want && grant.Revision > want.PreviousRevision &&
		managedAdoptionFenceInstant(grant.AdmittedAt) && managedAdoptionFenceInstant(grant.ExpiresAt) &&
		!grant.AdmittedAt.Before(attempt.AssignedAt) && grant.ExpiresAt.After(grant.AdmittedAt) &&
		grant.ExpiresAt.Sub(grant.AdmittedAt) <= 2*time.Minute && !grant.ExpiresAt.After(attempt.Deadline)
}

func validManagedAdoptionFenceIdentity(
	attempt workexecution.Attempt,
	attemptID string,
	work, approved workexecution.Input,
) bool {
	return attempt.Direction == workexecution.Forward && attemptID == attempt.ID && work == attempt.Input &&
		approved.ID == work.ID && approved.Validate() == nil
}

func managedAdoptionFenceInstant(at time.Time) bool {
	return postgresRollbackWireInstant(at) && at.Location() == time.UTC
}
