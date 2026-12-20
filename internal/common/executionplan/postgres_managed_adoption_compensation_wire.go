package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func EncodeManagedPostgresAdoptionCompensationRequest(input ManagedPostgresAdoptionCompensationRequest,
) (*agentpb.ManagedPostgresAdoptionRuntimeRequest, error) {
	attempt := input.Attempt
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil || attempt.Direction != workexecution.Recovery {
		return nil, invalidManagedPostgresAdoptionPlan()
	}
	request := &agentpb.ManagedPostgresAdoptionRuntimeRequest{Attempt: identity}
	var raw []byte
	switch {
	case input.Action != nil && input.Report == nil && input.Completed == nil:
		raw, err = json.Marshal(*input.Action)
		request.Payload = &agentpb.ManagedPostgresAdoptionRuntimeRequest_CompensationAction{CompensationAction: raw}
	case input.Report != nil && input.Action == nil && input.Completed == nil:
		raw, err = json.Marshal(*input.Report)
		request.Payload = &agentpb.ManagedPostgresAdoptionRuntimeRequest_CompensationReport{CompensationReport: raw}
	case input.Completed != nil && input.Action == nil && input.Report == nil:
		raw, err = json.Marshal(*input.Completed)
		request.Payload = &agentpb.ManagedPostgresAdoptionRuntimeRequest_Compensated{Compensated: raw}
	default:
		return nil, invalidManagedPostgresAdoptionPlan()
	}
	if err != nil || len(raw) >= maximumManagedPostgresAdoptionFenceWire-1024 {
		return nil, invalidManagedPostgresAdoptionPlan()
	}
	return request, nil
}

type ManagedPostgresAdoptionCompensationRequest struct {
	Attempt   workexecution.Attempt
	Action    *ManagedPostgresAdoptionCompensationAction
	Report    *ManagedPostgresAdoptionCompensationReport
	Completed *ManagedPostgresAdoptionCompensated
}

func OpenManagedPostgresAdoptionCompensationRequest(
	wire *agentpb.ManagedPostgresAdoptionRuntimeRequest,
	actor workexecution.Identity,
) (ManagedPostgresAdoptionCompensationRequest, error) {
	var zero ManagedPostgresAdoptionCompensationRequest
	if wire == nil || proto.Size(wire) > maximumManagedPostgresAdoptionFenceWire || RejectUnknown(wire) != nil {
		return zero, invalidManagedPostgresAdoptionPlan()
	}
	attempt, err := workexecution.DecodeAgentAttempt(wire.GetAttempt(), actor)
	if err != nil || attempt.Direction != workexecution.Recovery {
		return zero, invalidManagedPostgresAdoptionPlan()
	}
	result := ManagedPostgresAdoptionCompensationRequest{Attempt: attempt}
	switch payload := wire.GetPayload().(type) {
	case *agentpb.ManagedPostgresAdoptionRuntimeRequest_CompensationAction:
		var action ManagedPostgresAdoptionCompensationAction
		if decodeManagedAdoptionFenceValue(payload.CompensationAction, &action) && action.AttemptID == attempt.ID &&
			validAdoptionCompensationWireAction(attempt, action) {
			result.Action = &action
			return result, nil
		}
	case *agentpb.ManagedPostgresAdoptionRuntimeRequest_CompensationReport:
		var report ManagedPostgresAdoptionCompensationReport
		if decodeManagedAdoptionFenceValue(payload.CompensationReport, &report) &&
			validAdoptionCompensationWireAction(attempt, report.Action) && report.GrantRevision > report.Action.PreviousRevision &&
			managedAdoptionFenceInstant(report.ObservedAt) {
			result.Report = &report
			return result, nil
		}
	case *agentpb.ManagedPostgresAdoptionRuntimeRequest_Compensated:
		var completed ManagedPostgresAdoptionCompensated
		if decodeManagedAdoptionFenceValue(payload.Compensated, &completed) && completed.Evidence.ID == attempt.Input.ID &&
			completed.Evidence.Validate() == nil && completed.Revision > 0 && managedAdoptionFenceInstant(completed.ObservedAt) &&
			managedAdoptionFenceInstant(completed.StartedAt) && completed.Primary.Validate() == nil && completed.ConsumerIP.Is4() {
			result.Completed = &completed
			return result, nil
		}
	}
	return zero, invalidManagedPostgresAdoptionPlan()
}

func validAdoptionCompensationWireAction(
	attempt workexecution.Attempt,
	action ManagedPostgresAdoptionCompensationAction,
) bool {
	return ids.Validate(ids.KindAttempt, action.AttemptID) == nil &&
		ids.Validate(ids.KindAttempt, action.ForwardAttemptID) == nil &&
		action.ForwardAttemptID != action.AttemptID &&
		action.ForwardAttemptID != attempt.ID &&
		action.WorkInput == attempt.Input &&
		action.Approved.ID == attempt.Input.ID &&
		action.Approved.Validate() == nil &&
		action.BoundaryRevision > 0 &&
		action.PreviousRevision >= action.BoundaryRevision &&
		action.BoundaryEvidence.ID == attempt.Input.ID &&
		action.BoundaryEvidence.Validate() == nil &&
		action.PreviousEvidence.ID == attempt.Input.ID &&
		action.PreviousEvidence.Validate() == nil
}

func EncodeManagedPostgresAdoptionCompensationGrant(request *agentpb.ManagedPostgresAdoptionRuntimeRequest,
	grant ManagedPostgresAdoptionCompensationGrant,
) (*agentpb.ManagedPostgresAdoptionRuntimeReply, error) {
	raw, err := json.Marshal(grant)
	if err != nil {
		return nil, err
	}
	return &agentpb.ManagedPostgresAdoptionRuntimeReply{Accepted: proto.CloneOf(request), Grant: raw}, nil
}

func OpenManagedPostgresAdoptionCompensationGrant(wire *agentpb.ManagedPostgresAdoptionRuntimeReply,
	request *agentpb.ManagedPostgresAdoptionRuntimeRequest,
) (ManagedPostgresAdoptionCompensationGrant, error) {
	input, err := OpenManagedPostgresAdoptionCompensationRequest(
		request,
		managedAdoptionWireIdentity(request.GetAttempt()),
	)
	var grant ManagedPostgresAdoptionCompensationGrant
	if err != nil || input.Action == nil || !matchesManagedAdoptionRuntimeReply(wire, request) ||
		wire.GetEvidence() != nil ||
		wire.GetRevision() != 0 ||
		!decodeManagedAdoptionFenceValue(wire.GetGrant(), &grant) ||
		grant.Action != *input.Action ||
		grant.Revision <= input.Action.PreviousRevision ||
		!managedAdoptionFenceInstant(grant.AdmittedAt) ||
		!managedAdoptionFenceInstant(grant.ExpiresAt) ||
		grant.AdmittedAt.Before(input.Attempt.AssignedAt) ||
		!grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.After(input.Attempt.Deadline) ||
		(grant.Saved != nil && (grant.Fresh || grant.Saved.Action != *input.Action || grant.Saved.GrantRevision != grant.Revision)) {
		return ManagedPostgresAdoptionCompensationGrant{}, invalidManagedPostgresAdoptionPlan()
	}
	return grant, nil
}

func OpenManagedPostgresAdoptionCompensationReceipt(wire *agentpb.ManagedPostgresAdoptionRuntimeReply,
	request *agentpb.ManagedPostgresAdoptionRuntimeRequest,
) (workexecution.Input, int64, error) {
	input, err := OpenManagedPostgresAdoptionCompensationRequest(
		request,
		managedAdoptionWireIdentity(request.GetAttempt()),
	)
	if err != nil || !matchesManagedAdoptionRuntimeReply(wire, request) || len(wire.GetGrant()) != 0 {
		return workexecution.Input{}, 0, invalidManagedPostgresAdoptionPlan()
	}
	var previous int64
	if input.Report != nil {
		previous = input.Report.GrantRevision
	} else if input.Completed != nil {
		previous = input.Completed.Revision
	} else {
		return workexecution.Input{}, 0, invalidManagedPostgresAdoptionPlan()
	}
	evidence := decodeManagedAdoptionInput(wire.GetEvidence())
	if evidence.Validate() != nil || evidence.ID != input.Attempt.Input.ID || wire.GetRevision() <= previous {
		return workexecution.Input{}, 0, invalidManagedPostgresAdoptionPlan()
	}
	return evidence, wire.GetRevision(), nil
}
