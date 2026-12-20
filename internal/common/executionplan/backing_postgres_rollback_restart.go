package executionplan

import (
	"math"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// Keep retry counts exact when the pre-fence policy is hashed into the
// retained predecessor's RFC 8785 JSON. Validate before narrowing to int.
const maximumRollbackRestartRetryCount = 1<<53 - 1

type PostgresRollbackRestartAction struct {
	ServingRevision int64                          `json:"serving_revision"`
	Original        PostgresRollbackStartedRuntime `json:"original"`
	Candidate       PostgresRollbackFencedRuntime  `json:"candidate"`
	Policy          backingchange.RestartPolicy    `json:"policy"`
}

type PostgresRollbackRestartAdmission struct {
	ActionRevision int64
	AdmittedAt     time.Time
	Replay         bool
}

type PostgresRollbackRestartReport struct {
	ActionRevision int64                         `json:"action_revision"`
	Action         PostgresRollbackRestartAction `json:"action"`
	ObservedAt     time.Time                     `json:"observed_at"`
}

func EncodePostgresRollbackRestartRequest(attempt workexecution.Attempt, action PostgresRollbackRestartAction) (
	*agentpb.BackingChangePostgresRollbackRestartRequest, error,
) {
	if attempt.StartedAt == nil || !action.valid(*attempt.StartedAt, attempt.Deadline) {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := encodePostgresRollbackAttempt(attempt)
	if err != nil {
		return nil, err
	}
	original := action.Original
	return &agentpb.BackingChangePostgresRollbackRestartRequest{
		Attempt: identity, ServingRevision: action.ServingRevision,
		Original: &agentpb.BackingChangePostgresRollbackStartedRuntime{
			ContainerId: original.ContainerID, LocalImageId: original.LocalImageID, ArtifactSha256: original.ArtifactSHA256,
			NetworkId: original.NetworkID, EndpointId: original.EndpointID, Address: original.Address,
			StartedAtUnixNano: original.StartedAt.UnixNano(), DataDevice: original.Storage.Device, DataInode: original.Storage.Inode,
		},
		Candidate: encodePostgresRollbackFence(action.Candidate), Policy: action.Policy.Name,
		MaximumRetryCount: uint64(action.Policy.MaximumRetryCount),
	}, nil
}

func DecodePostgresRollbackRestartRequest(
	wire *agentpb.BackingChangePostgresRollbackRestartRequest,
	identity workexecution.Identity,
) (
	workexecution.Attempt, PostgresRollbackRestartAction, error,
) {
	var zero PostgresRollbackRestartAction
	attempt, err := decodePostgresRollbackAttempt(wire, wire.GetAttempt(), identity)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	candidate, err := decodePostgresRollbackFence(wire.GetCandidate())
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	maxRetries := wire.GetMaximumRetryCount()
	if maxRetries > maximumRollbackRestartRetryCount || maxRetries > uint64(math.MaxInt) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	original := wire.GetOriginal()
	action := PostgresRollbackRestartAction{
		ServingRevision: wire.GetServingRevision(), Candidate: candidate,
		Policy: backingchange.RestartPolicy{Name: wire.GetPolicy(), MaximumRetryCount: int(maxRetries)},
		Original: PostgresRollbackStartedRuntime{
			ContainerID: original.GetContainerId(), LocalImageID: original.GetLocalImageId(), ArtifactSHA256: original.GetArtifactSha256(),
			NetworkID: original.GetNetworkId(), EndpointID: original.GetEndpointId(), Address: original.GetAddress(),
			StartedAt: time.Unix(0, original.GetStartedAtUnixNano()).UTC(),
			Storage: backingchange.PostgresStorageIdentity{
				Device: original.GetDataDevice(),
				Inode:  original.GetDataInode(),
			},
		},
	}
	if !action.valid(attempt.AssignedAt, attempt.Deadline) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, action, nil
}

func (action PostgresRollbackRestartAction) valid(earliest, deadline time.Time) bool {
	if action.Policy.MaximumRetryCount < 0 ||
		uint64(action.Policy.MaximumRetryCount) > maximumRollbackRestartRetryCount {
		return false
	}
	switch action.Policy.Name {
	case "always", "unless-stopped":
		if action.Policy.MaximumRetryCount != 0 {
			return false
		}
	case "on-failure":
	default:
		return false
	}
	// No new observation is implied by a request. Validate the existing
	// started/fenced pair using the bound original start as its time boundary.
	pair := PostgresRollbackStartedReport{
		GrantRevision: action.ServingRevision,
		Original:      action.Original,
		Candidate:     action.Candidate,
		ObservedAt:    action.Original.StartedAt,
	}
	return pair.valid(earliest, deadline)
}

func EncodePostgresRollbackRestartGrant(request *agentpb.BackingChangePostgresRollbackRestartRequest,
	revision int64, admittedAt time.Time, replay bool,
) (*agentpb.BackingChangePostgresRollbackRestartGrant, error) {
	if !validPostgresRollbackRestartGrant(request, revision, admittedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangePostgresRollbackRestartGrant{
		Admitted:           proto.CloneOf(request),
		ActionRevision:     revision,
		AdmittedAtUnixNano: admittedAt.UnixNano(),
		Replay:             replay,
	}, nil
}

func OpenPostgresRollbackRestartGrant(grant *agentpb.BackingChangePostgresRollbackRestartGrant,
	request *agentpb.BackingChangePostgresRollbackRestartRequest,
) (PostgresRollbackRestartAdmission, error) {
	admittedAt := time.Unix(0, grant.GetAdmittedAtUnixNano()).UTC()
	if grant == nil || RejectUnknown(grant) != nil || !proto.Equal(grant.GetAdmitted(), request) ||
		!validPostgresRollbackRestartGrant(request, grant.GetActionRevision(), admittedAt) {
		return PostgresRollbackRestartAdmission{}, invalidBackingChangeDelivery()
	}
	return PostgresRollbackRestartAdmission{
		ActionRevision: grant.GetActionRevision(),
		AdmittedAt:     admittedAt,
		Replay:         grant.GetReplay(),
	}, nil
}

func validPostgresRollbackRestartGrant(
	request *agentpb.BackingChangePostgresRollbackRestartRequest,
	revision int64,
	at time.Time,
) bool {
	// The echo supplies encoding context only. The Controller separately
	// authenticates the Agent before authorizing a request.
	attempt, action, err := DecodePostgresRollbackRestartRequest(request, rollbackEchoIdentity(request.GetAttempt()))
	return err == nil && validPostgresRollbackAckRevision(action.ServingRevision, revision) &&
		validPostgresRollbackRestartTime(attempt, action, at)
}

func EncodePostgresRollbackRestartReport(request *agentpb.BackingChangePostgresRollbackRestartRequest,
	actionRevision int64, observedAt time.Time,
) (*agentpb.BackingChangePostgresRollbackRestartReport, error) {
	if !validPostgresRollbackRestartGrant(request, actionRevision, observedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangePostgresRollbackRestartReport{
		Observed:           proto.CloneOf(request),
		ActionRevision:     actionRevision,
		ObservedAtUnixNano: observedAt.UnixNano(),
	}, nil
}

func DecodePostgresRollbackRestartReport(
	wire *agentpb.BackingChangePostgresRollbackRestartReport,
	identity workexecution.Identity,
) (
	workexecution.Attempt, PostgresRollbackRestartReport, error,
) {
	var zero PostgresRollbackRestartReport
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	attempt, action, err := DecodePostgresRollbackRestartRequest(wire.GetObserved(), identity)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	observedAt := time.Unix(0, wire.GetObservedAtUnixNano()).UTC()
	if !validPostgresRollbackAckRevision(action.ServingRevision, wire.GetActionRevision()) ||
		!validPostgresRollbackRestartTime(attempt, action, observedAt) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, PostgresRollbackRestartReport{
		ActionRevision: wire.GetActionRevision(),
		Action:         action,
		ObservedAt:     observedAt,
	}, nil
}

func EncodePostgresRollbackRestartAck(request *agentpb.BackingChangePostgresRollbackRestartReport, revision int64) (
	*agentpb.BackingChangePostgresRollbackRestartAck, error,
) {
	if !validPostgresRollbackRestartAck(request, revision) {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangePostgresRollbackRestartAck{
		Accepted:        proto.CloneOf(request),
		ReceiptRevision: revision,
	}, nil
}

func OpenPostgresRollbackRestartAck(ack *agentpb.BackingChangePostgresRollbackRestartAck,
	request *agentpb.BackingChangePostgresRollbackRestartReport,
) (int64, error) {
	if ack == nil || RejectUnknown(ack) != nil || !proto.Equal(ack.GetAccepted(), request) ||
		!validPostgresRollbackRestartAck(request, ack.GetReceiptRevision()) {
		return 0, invalidBackingChangeDelivery()
	}
	return ack.GetReceiptRevision(), nil
}

func validPostgresRollbackRestartAck(request *agentpb.BackingChangePostgresRollbackRestartReport, revision int64) bool {
	_, report, err := DecodePostgresRollbackRestartReport(
		request,
		rollbackEchoIdentity(request.GetObserved().GetAttempt()),
	)
	return err == nil && validPostgresRollbackAckRevision(report.ActionRevision, revision)
}

func validPostgresRollbackRestartTime(
	attempt workexecution.Attempt,
	action PostgresRollbackRestartAction,
	at time.Time,
) bool {
	return postgresRollbackWireInstant(at) && !at.Before(action.Original.StartedAt) && at.Before(attempt.Deadline)
}
