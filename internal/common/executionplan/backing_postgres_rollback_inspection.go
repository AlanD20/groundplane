package executionplan

import (
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func EncodePostgresRollbackInspectionRequest(attempt workexecution.Attempt, fenceRevision int64, original bool) (
	*agentpb.BackingChangePostgresRollbackInspectionRequest, error,
) {
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	request := &agentpb.BackingChangePostgresRollbackInspectionRequest{
		Attempt:          identity,
		FenceRevision:    fenceRevision,
		OriginalArtifact: original,
	}
	if _, err := DecodePostgresRollbackInspectionRequest(request, attempt.Executor); err != nil {
		return nil, err
	}
	return request, nil
}

func DecodePostgresRollbackInspectionRequest(request *agentpb.BackingChangePostgresRollbackInspectionRequest,
	identity workexecution.Identity,
) (workexecution.Attempt, error) {
	if request == nil || request.GetFenceRevision() < 0 ||
		request.GetOriginalArtifact() && request.GetFenceRevision() == 0 ||
		RejectUnknown(request) != nil {
		return workexecution.Attempt{}, invalidBackingChangeDelivery()
	}
	attempt, err := workexecution.DecodeAgentAttempt(request.GetAttempt(), identity)
	if err != nil {
		return workexecution.Attempt{}, err
	}
	if attempt.Direction != workexecution.Forward {
		return workexecution.Attempt{}, invalidBackingChangeDelivery()
	}
	return attempt, nil
}

// ValidatePostgresRollbackInspectionDelivery checks the exact request echo
// before the Agent opens the private forms against its sealed assignment.
func ValidatePostgresRollbackInspectionDelivery(delivery *agentpb.BackingChangePostgresRollbackInspectionDelivery,
	request *agentpb.BackingChangePostgresRollbackInspectionRequest,
) error {
	if delivery == nil || request == nil || !proto.Equal(delivery.GetAccepted(), request) ||
		RejectUnknown(delivery) != nil ||
		request.GetFenceRevision() < 0 {
		return invalidBackingChangeDelivery()
	}
	candidate, prior, original := len(
		delivery.GetCandidateRuntime(),
	), len(
		delivery.GetPriorRuntime(),
	), len(
		delivery.GetOriginalArtifact(),
	)
	if request.GetOriginalArtifact() {
		if request.GetFenceRevision() == 0 || original == 0 || original > MaximumPlanBytes || candidate != 0 ||
			prior != 0 {
			return invalidBackingChangeDelivery()
		}
	} else if candidate == 0 || candidate > MaximumPlanBytes || prior == 0 || prior > maximumBackingPredecessorBytes || original != 0 {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func ClearPostgresRollbackInspectionDelivery(delivery *agentpb.BackingChangePostgresRollbackInspectionDelivery) {
	if delivery == nil {
		return
	}
	clear(delivery.CandidateRuntime)
	clear(delivery.PriorRuntime)
	clear(delivery.OriginalArtifact)
	delivery.CandidateRuntime, delivery.PriorRuntime, delivery.OriginalArtifact = nil, nil, nil
}
