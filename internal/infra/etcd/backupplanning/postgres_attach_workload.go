package backupplanning

import (
	"encoding/hex"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/backingruntimefact"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func matchesAttachPostgresWorkload(artifact *agentpb.ComposeArtifact, fact *agentpb.BackupServiceFact,
	primary *agentpb.ManagedPostgresCommandPrimary, tools string,
) bool {
	if primary == nil {
		return slices.ContainsFunc(artifact.GetServices(), func(workload *agentpb.ComposeService) bool {
			return workload.GetServiceId() == fact.GetServiceId() && workload.GetPostgresToolsImage() == tools
		})
	}
	workload, err := backingruntimefact.Workload(
		artifact,
		primary.GetServiceId(),
		primary.GetPlanId(),
		primary.GetRenderGeneration(),
	)
	if err != nil || artifact.GetOwnerId() != primary.GetEnvironmentId() ||
		workload.GetComposeName() != fact.GetCurrentName() ||
		fact.GetPriorRuntimeIntent().
			GetKind() !=
			agentpb.BackupServiceRuntimeIntent_BACKUP_SERVICE_RUNTIME_INTENT_RUNNING ||
		workload.GetPostgresToolsImage() != tools ||
		primary.GetImageId() != "sha256:"+hex.EncodeToString(fact.GetLocalImageIdSha256()) {
		return false
	}
	return slices.ContainsFunc(workload.GetExpectedLabels(), func(label *agentpb.LabelPair) bool {
		return label.GetKey() == "com.groundplane.project-id" && label.GetValue() == primary.GetProjectId()
	})
}
