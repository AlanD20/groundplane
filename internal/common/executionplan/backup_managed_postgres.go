package executionplan

import (
	"encoding/hex"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/adapterprocedure"
	"github.com/AlanD20/groundplane/internal/common/backingruntimefact"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// BackupManagedPostgresPrimary returns the physical primary from the sealed
// PostgreSQL capture or restore authority while its resource stays logical.
func BackupManagedPostgresPrimary(step *agentpb.BackupStepAuthority) *agentpb.ManagedPostgresCommandPrimary {
	if capture := step.GetCapture(); capture != nil {
		if postgres := capture.GetPostgres(); postgres != nil {
			return postgres.GetManagedPrimary()
		}
		return capture.GetInstance().GetPostgres().GetManagedPrimary()
	}
	return step.GetRestore().GetPostgres().GetManagedPrimary()
}

func backupManagedPostgresWorkload(artifact *agentpb.ComposeArtifact, service *agentpb.ComposeService,
	fact *agentpb.BackupServiceFact, primary *agentpb.ManagedPostgresCommandPrimary,
) bool {
	if primary == nil {
		return true
	}
	if !adapterprocedure.ValidManagedPostgresPrimary(primary, fact.GetServiceId()) ||
		primary.EnvironmentId != artifact.GetOwnerId() || primary.ImageId != "sha256:"+hex.EncodeToString(fact.GetLocalImageIdSha256()) {
		return false
	}
	workload, err := backingruntimefact.Workload(artifact, primary.ServiceId, primary.PlanId, primary.RenderGeneration)
	return err == nil && workload == service &&
		slices.ContainsFunc(service.GetExpectedLabels(), func(label *agentpb.LabelPair) bool {
			return label.GetKey() == labelProjectID && label.GetValue() == primary.ProjectId
		})
}
