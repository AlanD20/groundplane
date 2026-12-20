package executionplan

import (
	"bytes"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresRollbackEnableRequest struct {
	VerifyRevision int64
	Observation    PostgresRollbackOriginalReport
}

func EncodePostgresRollbackEnableRequest(attempt workexecution.Attempt, request PostgresRollbackEnableRequest) (
	*agentpb.BackingChangePostgresRollbackEnableRequest, error,
) {
	if !validPostgresRollbackAckRevision(request.Observation.FenceRevision, request.VerifyRevision) ||
		attempt.StartedAt == nil || request.Observation.ObservedAt.Before(*attempt.StartedAt) ||
		!request.Observation.ObservedAt.Before(attempt.Deadline) {
		return nil, invalidBackingChangeDelivery()
	}
	observation, err := EncodePostgresRollbackOriginalReport(attempt, request.Observation)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangePostgresRollbackEnableRequest{
		Observed:       observation,
		VerifyRevision: request.VerifyRevision,
	}, nil
}

func DecodePostgresRollbackEnableRequest(
	wire *agentpb.BackingChangePostgresRollbackEnableRequest,
	identity workexecution.Identity,
) (
	workexecution.Attempt, PostgresRollbackEnableRequest, error,
) {
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, PostgresRollbackEnableRequest{}, invalidBackingChangeDelivery()
	}
	attempt, observation, err := DecodePostgresRollbackOriginalReport(wire.GetObserved(), identity)
	if err != nil {
		return workexecution.Attempt{}, PostgresRollbackEnableRequest{}, err
	}
	if !validPostgresRollbackAckRevision(observation.FenceRevision, wire.GetVerifyRevision()) ||
		observation.ObservedAt.Before(attempt.AssignedAt) || !observation.ObservedAt.Before(attempt.Deadline) {
		return workexecution.Attempt{}, PostgresRollbackEnableRequest{}, invalidBackingChangeDelivery()
	}
	return attempt, PostgresRollbackEnableRequest{
		VerifyRevision: wire.GetVerifyRevision(),
		Observation:    observation,
	}, nil
}

func EncodePostgresRollbackEnableGrant(request *agentpb.BackingChangePostgresRollbackEnableRequest,
	effect backingchange.RollbackEffect, revision int64, admittedAt time.Time, replay bool,
) (*agentpb.BackingChangePostgresRollbackEnableGrant, error) {
	raw, err := canonicalPostgresRollbackEnableEffect(request, effect, revision, admittedAt)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangePostgresRollbackEnableGrant{Accepted: proto.CloneOf(request), Effect: raw,
		GrantRevision: revision, AdmittedAtUnixNano: admittedAt.UnixNano(), Replay: replay}, nil
}

func OpenPostgresRollbackEnableGrant(grant *agentpb.BackingChangePostgresRollbackEnableGrant,
	request *agentpb.BackingChangePostgresRollbackEnableRequest, expected backingchange.RollbackEffect,
) (int64, time.Time, bool, error) {
	if grant == nil || RejectUnknown(grant) != nil || !proto.Equal(grant.GetAccepted(), request) {
		return 0, time.Time{}, false, invalidBackingChangeDelivery()
	}
	admittedAt := time.Unix(0, grant.GetAdmittedAtUnixNano()).UTC()
	raw, err := canonicalPostgresRollbackEnableEffect(request, expected, grant.GetGrantRevision(), admittedAt)
	if err != nil || !bytes.Equal(raw, grant.GetEffect()) {
		return 0, time.Time{}, false, invalidBackingChangeDelivery()
	}
	return grant.GetGrantRevision(), admittedAt, grant.GetReplay(), nil
}

// ValidatePostgresRollbackEnableGrantEcho validates framing before routing the
// response. The recipient still compares its original request and effect.
func ValidatePostgresRollbackEnableGrantEcho(grant *agentpb.BackingChangePostgresRollbackEnableGrant) error {
	raw := grant.GetEffect()
	var effect backingchange.RollbackEffect
	if len(raw) == 0 || len(raw) > MaximumPlanBytes || json.Unmarshal(raw, &effect) != nil {
		return invalidBackingChangeDelivery()
	}
	_, _, _, err := OpenPostgresRollbackEnableGrant(grant, grant.GetAccepted(), effect)
	return err
}

func canonicalPostgresRollbackEnableEffect(wire *agentpb.BackingChangePostgresRollbackEnableRequest,
	effect backingchange.RollbackEffect, revision int64, admittedAt time.Time,
) ([]byte, error) {
	identity := rollbackEchoIdentity(wire.GetObserved().GetAttempt())
	attempt, request, err := DecodePostgresRollbackEnableRequest(wire, identity)
	if err != nil || !validPostgresRollbackAckRevision(request.VerifyRevision, revision) ||
		!postgresRollbackWireInstant(admittedAt) || admittedAt.Before(request.Observation.ObservedAt) ||
		!admittedAt.Before(attempt.Deadline) || effect.Target.Runtime.Validate() != nil ||
		ids.Validate(ids.KindVolume, effect.Target.VolumeID) != nil || effect.After.Validate() != nil ||
		effect.After.ID != attempt.Input.ID ||
		effect != (backingchange.RollbackEffect{Plan: attempt.Input, Sequence: 3, Step: backingchange.EnableOriginal,
			Target: effect.Target, After: effect.After}) {
		return nil, invalidBackingChangeDelivery()
	}
	return json.Marshal(effect)
}

// rollbackEchoIdentity only checks the structure of requests echoed in
// responses. Inbound requests use a separately authenticated identity.
func rollbackEchoIdentity(wire *agentpb.WorkAttemptIdentity) workexecution.Identity {
	return workexecution.Identity{Executor: workexecution.Agent, HostID: wire.GetHostId(),
		AgentID: wire.GetAgentId(), Generation: wire.GetExecutorGeneration()}
}
