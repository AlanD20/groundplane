package executionplan

import (
	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// ValidateDormantMySQLCandidate binds the inactive serving generation to the
// approved runtime and exact durable adoption of the private restored volume.
func ValidateDormantMySQLCandidate(candidate DormantBackingCandidate, plan backingchange.Plan,
	runtime *agentpb.BackingInstanceRuntime, source *agentpb.BackingChangeMySQLShutdownIntent,
	adopted *agentpb.BackingChangeMySQLTransferred,
) (backingchange.RuntimeGeneration, error) {
	generation, err := validateDormantMySQLRuntime(candidate, plan, runtime)
	if err != nil {
		return backingchange.RuntimeGeneration{}, err
	}
	if source.GetCandidateId() == "" || source.GetCandidateId() == candidate.ContainerID ||
		source.GetLoaderId() == "" || source.GetLoaderId() == candidate.ContainerID ||
		!backupCheckpointDigest(source.GetCatalogSha256()) || !backupCheckpointDigest(adopted.GetTreeSha256()) ||
		adopted.GetServerUuid() == "" || adopted.GetDockerVolume() != candidate.DataDockerName ||
		adopted.GetTargetDevice() != candidate.DataDevice || adopted.GetTargetInode() != candidate.DataInode ||
		(source.GetSourceDevice() == candidate.DataDevice && source.GetSourceInode() == candidate.DataInode) {
		return backingchange.RuntimeGeneration{}, invalidBackingChangeDelivery()
	}
	return generation, nil
}

func ValidateVerifiedMySQLCandidate(candidate DormantBackingCandidate, plan backingchange.Plan,
	runtime *agentpb.BackingInstanceRuntime, receipt backingchange.Receipt,
) error {
	generation, err := validateDormantMySQLRuntime(candidate, plan, runtime)
	if err != nil || receipt.Effect.Step != backingchange.VerifyCandidate || receipt.Effect.Sequence != 1 ||
		receipt.Observed != generation || receipt.Proof != generation.Runtime {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func validateDormantMySQLRuntime(candidate DormantBackingCandidate, plan backingchange.Plan,
	runtime *agentpb.BackingInstanceRuntime,
) (backingchange.RuntimeGeneration, error) {
	_, toolErr := DecodeBackingInstanceMySQLTool(runtime.GetMysqlRestoreTool())
	if plan.Mode != backingchange.Direct || plan.Operation != backingchange.RestoreInstance ||
		!backingcatalog.ValidImage("mysql", "8.4", runtime.GetImageReference()) || toolErr != nil ||
		ValidateMySQLServingRootPin(runtime.GetMysqlServingRoot()) != nil {
		return backingchange.RuntimeGeneration{}, invalidBackingChangeDelivery()
	}
	return candidate.generationForRuntime(plan, runtime)
}
