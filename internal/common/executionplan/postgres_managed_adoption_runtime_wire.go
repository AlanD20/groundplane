package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func EncodeManagedPostgresAdoptionRuntimeAction(
	attempt workexecution.Attempt,
	action ManagedPostgresAdoptionRuntimeAction,
) (*agentpb.ManagedPostgresAdoptionRuntimeRequest, error) {
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(action)
	if err != nil {
		return nil, err
	}
	return &agentpb.ManagedPostgresAdoptionRuntimeRequest{Attempt: identity,
		Payload: &agentpb.ManagedPostgresAdoptionRuntimeRequest_Action{Action: raw}}, nil
}

func EncodeManagedPostgresAdoptionRuntimeReport(
	attempt workexecution.Attempt,
	report ManagedPostgresAdoptionRuntimeReport,
) (*agentpb.ManagedPostgresAdoptionRuntimeRequest, error) {
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(report)
	if err != nil {
		return nil, err
	}
	return &agentpb.ManagedPostgresAdoptionRuntimeRequest{Attempt: identity,
		Payload: &agentpb.ManagedPostgresAdoptionRuntimeRequest_Report{Report: raw}}, nil
}

func OpenManagedPostgresAdoptionRuntimeRequest(
	wire *agentpb.ManagedPostgresAdoptionRuntimeRequest,
	actor workexecution.Identity,
) (workexecution.Attempt, *ManagedPostgresAdoptionRuntimeAction, *ManagedPostgresAdoptionRuntimeReport, error) {
	if wire == nil || proto.Size(wire) > maximumManagedPostgresAdoptionFenceWire || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, nil, nil, invalidManagedPostgresAdoptionPlan()
	}
	attempt, err := workexecution.DecodeAgentAttempt(wire.GetAttempt(), actor)
	if err != nil {
		return workexecution.Attempt{}, nil, nil, err
	}
	switch payload := wire.GetPayload().(type) {
	case *agentpb.ManagedPostgresAdoptionRuntimeRequest_Action:
		var action ManagedPostgresAdoptionRuntimeAction
		if decodeManagedAdoptionFenceValue(payload.Action, &action) && validManagedAdoptionRuntimeAction(attempt, action) {
			return attempt, &action, nil, nil
		}
	case *agentpb.ManagedPostgresAdoptionRuntimeRequest_Report:
		var report ManagedPostgresAdoptionRuntimeReport
		if decodeManagedAdoptionFenceValue(payload.Report, &report) && validManagedAdoptionRuntimeAction(attempt, report.Action) &&
			report.GrantRevision > report.Action.PreviousRevision && managedAdoptionFenceInstant(report.ObservedAt) {
			return attempt, nil, &report, nil
		}
	}
	return workexecution.Attempt{}, nil, nil, invalidManagedPostgresAdoptionPlan()
}

func validManagedAdoptionRuntimeAction(
	attempt workexecution.Attempt,
	action ManagedPostgresAdoptionRuntimeAction,
) bool {
	return validManagedAdoptionFenceIdentity(attempt, action.AttemptID, action.WorkInput, action.Approved) &&
		action.FenceRevision > 0 && action.PreviousRevision >= action.FenceRevision &&
		action.FenceEvidence.Validate() == nil && action.PreviousEvidence.Validate() == nil &&
		action.FenceEvidence.ID == attempt.Input.ID && action.PreviousEvidence.ID == attempt.Input.ID
}

func EncodeManagedPostgresAdoptionRuntimeGrant(request *agentpb.ManagedPostgresAdoptionRuntimeRequest,
	grant ManagedPostgresAdoptionRuntimeGrant,
) (*agentpb.ManagedPostgresAdoptionRuntimeReply, error) {
	raw, err := json.Marshal(grant)
	if err != nil {
		return nil, err
	}
	return &agentpb.ManagedPostgresAdoptionRuntimeReply{Accepted: proto.CloneOf(request), Grant: raw}, nil
}

func OpenManagedPostgresAdoptionRuntimeGrant(wire *agentpb.ManagedPostgresAdoptionRuntimeReply,
	request *agentpb.ManagedPostgresAdoptionRuntimeRequest,
) (ManagedPostgresAdoptionRuntimeGrant, error) {
	attempt, action, _, err := OpenManagedPostgresAdoptionRuntimeRequest(
		request,
		managedAdoptionWireIdentity(request.GetAttempt()),
	)
	var grant ManagedPostgresAdoptionRuntimeGrant
	if err != nil || action == nil || !matchesManagedAdoptionRuntimeReply(wire, request) || wire.GetEvidence() != nil ||
		wire.GetRevision() != 0 || !decodeManagedAdoptionFenceValue(wire.GetGrant(), &grant) || grant.Action != *action ||
		grant.Revision <= action.PreviousRevision || !managedAdoptionFenceInstant(grant.AdmittedAt) ||
		!managedAdoptionFenceInstant(grant.ExpiresAt) || grant.AdmittedAt.Before(attempt.AssignedAt) ||
		!grant.ExpiresAt.After(grant.AdmittedAt) || grant.ExpiresAt.After(attempt.Deadline) ||
		(grant.Saved != nil && (grant.Fresh || grant.Saved.Action != *action || grant.Saved.GrantRevision != grant.Revision)) {
		return ManagedPostgresAdoptionRuntimeGrant{}, invalidManagedPostgresAdoptionPlan()
	}
	return grant, nil
}

func EncodeManagedPostgresAdoptionRuntimeReceipt(request *agentpb.ManagedPostgresAdoptionRuntimeRequest,
	evidence workexecution.Input, revision int64,
) *agentpb.ManagedPostgresAdoptionRuntimeReply {
	return &agentpb.ManagedPostgresAdoptionRuntimeReply{Accepted: proto.CloneOf(request),
		Evidence: encodeManagedAdoptionInput(evidence), Revision: revision}
}

func OpenManagedPostgresAdoptionRuntimeReceipt(wire *agentpb.ManagedPostgresAdoptionRuntimeReply,
	request *agentpb.ManagedPostgresAdoptionRuntimeRequest,
) (workexecution.Input, int64, error) {
	attempt, _, report, err := OpenManagedPostgresAdoptionRuntimeRequest(
		request,
		managedAdoptionWireIdentity(request.GetAttempt()),
	)
	evidence := decodeManagedAdoptionInput(wire.GetEvidence())
	if err != nil || report == nil || !matchesManagedAdoptionRuntimeReply(wire, request) || len(wire.GetGrant()) != 0 ||
		evidence.Validate() != nil || evidence.ID != attempt.Input.ID || wire.GetRevision() <= report.GrantRevision {
		return workexecution.Input{}, 0, invalidManagedPostgresAdoptionPlan()
	}
	return evidence, wire.GetRevision(), nil
}

func matchesManagedAdoptionRuntimeReply(wire *agentpb.ManagedPostgresAdoptionRuntimeReply,
	request *agentpb.ManagedPostgresAdoptionRuntimeRequest,
) bool {
	return wire != nil && proto.Size(wire) <= 2*maximumManagedPostgresAdoptionFenceWire &&
		RejectUnknown(wire) == nil && proto.Equal(wire.GetAccepted(), request)
}
