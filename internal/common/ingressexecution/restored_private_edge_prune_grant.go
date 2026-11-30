package ingressexecution

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const maximumPruneWitnessBytes = 4096

// EncodeRestoredPrivateEdgePruneCompletionGrant is for newly committed Start
// only. Its caller compares the witness and unchanged input in the native transaction.
func EncodeRestoredPrivateEdgePruneCompletionGrant(current, witness workexecution.Attempt,
	plan RestoredPrivateEdgePrunePlan,
) (*agentpb.RestoredPrivateEdgePruneCompletionGrant, error) {
	if err := validatePruneWitness(current, witness, plan); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(witness)
	if err != nil {
		return nil, invalidTransport()
	}
	encoded, err := jcs.Canonicalize(raw)
	if err != nil || len(encoded) > maximumPruneWitnessBytes {
		return nil, invalidTransport()
	}
	return &agentpb.RestoredPrivateEdgePruneCompletionGrant{WitnessAttempt: encoded}, nil
}

func ValidateRestoredPrivateEdgePruneCompletionGrant(grant *agentpb.RestoredPrivateEdgePruneCompletionGrant,
	current workexecution.Attempt, plan RestoredPrivateEdgePrunePlan,
) error {
	raw := grant.GetWitnessAttempt()
	if len(raw) == 0 || len(raw) > maximumPruneWitnessBytes || !validMessage(grant, maximumPruneWitnessBytes+16) {
		return invalidTransport()
	}
	witness, err := jcs.Decode[workexecution.Attempt](raw)
	if err != nil {
		return err
	}
	return validatePruneWitness(current, witness, plan)
}

func validatePruneWitness(current, witness workexecution.Attempt, plan RestoredPrivateEdgePrunePlan) error {
	if err := ValidateRestoredPrivateEdgePruneAssignment(current, plan); err != nil {
		return err
	}
	if current.Direction != workexecution.Recovery || witness.Validate() != nil ||
		witness.Executor.Executor != workexecution.Agent ||
		witness.Direction != workexecution.Recovery || witness.StartedAt == nil || witness.FinishedAt == nil ||
		witness.Result == nil || witness.Outcome != workexecution.Failed ||
		witness.Number != current.Number-1 || witness.ID == current.ID ||
		witness.Input != current.Input || witness.TaskID != current.TaskID || witness.WorkItemID != current.WorkItemID ||
		witness.Executor.HostID != current.Executor.HostID ||
		current.AssignedAt.Before(*witness.FinishedAt) {
		return restoredPruneConflict()
	}
	evidence, err := ResultReference(witness, Report{Result: RestoredPrivateEdgeStaged,
		Receipt: &plan.Capture.Source, PrivateEdge: &plan.Capture.Observed})
	if err != nil || evidence != *witness.Result {
		return restoredPruneConflict()
	}
	return nil
}
