package executionplan

import (
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// StartedPostgresAssignmentReceipt selects the committed EnableCandidate
// receipt that authorizes observing an already-started candidate.
func StartedPostgresAssignmentReceipt(
	plan backingchange.Plan,
	cutover backingchange.Cutover,
) (backingchange.Receipt, bool) {
	const enableIndex = 3
	if !plan.Operation.ReplacesFromRecoveryPoint() ||
		(plan.Mode != backingchange.Direct && plan.Mode != backingchange.Managed) || len(cutover.Receipts) <= enableIndex {
		return backingchange.Receipt{}, false
	}
	receipt := cutover.Receipts[enableIndex]
	return receipt, receipt.Effect.Step == backingchange.EnableCandidate && receipt.Effect.Sequence == enableIndex+1
}

func openStartedPostgresAssignmentCandidate(
	wire *agentpb.BackingChangeStartedPostgresCandidate,
	dispatchRevision, pendingRevision int64,
	plan backingchange.Plan,
	attempt workexecution.Attempt,
	prior BackingInstancePriorProof,
	managed *backingchange.ManagedEndpointAuthority,
	cutover backingchange.Cutover,
	verified *DormantBackingCandidate,
) (*StartedBackingPostgresCandidate, error) {
	enabled, committed := StartedPostgresAssignmentReceipt(plan, cutover)
	if !committed || verified == nil {
		if wire != nil || dispatchRevision != 0 {
			return nil, invalidBackingChangeDelivery()
		}
		return nil, nil
	}
	started, err := DecodeStartedBackingPostgresCandidate(wire)
	if err != nil {
		return nil, err
	}
	generation, err := verified.Generation()
	// WorkAttemptIdentity carries the immutable assignment window only.
	// Where a caller has reopened the separately committed Start, it can
	// additionally compare this observation with that exact timestamp.
	earliest := attempt.AssignedAt
	if attempt.StartedAt != nil {
		earliest = *attempt.StartedAt
	}
	if err != nil || dispatchRevision <= 0 || pendingRevision != 0 && dispatchRevision >= pendingRevision ||
		started.Prepared != *verified || enabled.Observed != generation || enabled.Effect.Target != generation ||
		earliest.IsZero() || started.StartedAt.Before(earliest) || !started.StartedAt.Before(attempt.Deadline) {
		return nil, invalidBackingChangeDelivery()
	}
	if managed != nil {
		if err := ValidateManagedPostgresCandidateNetwork(started, *managed); err != nil {
			return nil, err
		}
		return &started, nil
	}
	var networkID, dockerID string
	if prior.Runtime != nil {
		networkID = prior.Runtime.ConsumerNetworkID
	} else if prior.Absence != nil {
		networkID, dockerID = prior.Absence.ConsumerNetworkID, prior.Absence.ConsumerDockerID
	}
	name, err := networkname.New(networkID)
	if err != nil || started.Network != name || dockerID != "" && started.NetworkID != dockerID {
		return nil, invalidBackingChangeDelivery()
	}
	return &started, nil
}
