package environmentprojection

import (
	"crypto/sha256"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/backingruntimefact"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// ManagedPostgresProvisionRuntime contains the successful installation proof.
// The compact Plan borrows the canonical Compose artifact from its owner.
type ManagedPostgresProvisionRuntime struct {
	Plan     backingprovision.ManagedPostgresProvision `json:"plan"`
	Topology backingchange.ManagedPostgresTopology     `json:"topology"`
}

func validateManagedPostgresProvisionProjection(
	projection EnvironmentComposeProjection,
) (backingprovision.ManagedPostgresProvision, error) {
	var zero backingprovision.ManagedPostgresProvision
	if projection.ManagedPostgresProvision == nil || projection.RenderGeneration != 1 ||
		len(projection.DesiredServices) != 1 || len(projection.Volumes) != 1 || len(projection.VolumeMounts) != 1 ||
		len(projection.DesiredZones) != 1 || len(projection.Components) != 0 || len(projection.DesiredRoutes) != 0 {
		return zero, invalidBackingRuntime()
	}
	plan := *projection.ManagedPostgresProvision
	service, zone, volume, mount := projection.DesiredServices[0], projection.DesiredZones[0], projection.Volumes[0], projection.VolumeMounts[0]
	if len(plan.Compose) != 0 || plan.EnvironmentID != projection.EnvironmentID ||
		plan.TaskID != projection.RevisionID ||
		service.Desired.ID != plan.ServiceID ||
		service.Desired.Adapter != "postgres" ||
		service.Desired.AdapterVersion != "16" ||
		service.BackingNetworkID != plan.ConsumerID ||
		len(service.Desired.Zones) != 1 ||
		service.Desired.Zones[0] != zone.Desired.Name ||
		zone.Desired.ID != plan.ConsumerID ||
		zone.Desired.OwnerID != plan.ProjectID ||
		zone.Desired.Subnet != plan.ConsumerSubnet.String() ||
		zone.Desired.Internal != plan.ConsumerInternal ||
		volume.ID != plan.DataVolumeID ||
		mount.ServiceID != plan.ServiceID ||
		mount.VolumeID != volume.ID ||
		mount.Target != backingchange.Postgres.DataPath() ||
		mount.ReadOnly {
		return zero, invalidBackingRuntime()
	}
	plan.Compose = projection.ComposeArtifact
	if _, _, err := backingprovision.CaptureManagedPostgresProvision(plan); err != nil {
		return zero, err
	}
	return plan, nil
}

// SelectManagedPostgresProvisionRuntime reopens the exact physical primary
// created by the original native assignment, under the logical Backing ID.
func SelectManagedPostgresProvisionRuntime(
	source BackingRuntimeReceipt,
	encodedArtifact []byte,
) (*agentpb.ComposeArtifact, *agentpb.ComposeService, error) {
	proof, attempt := source.ManagedProvision, source.Attempt
	if proof == nil || backingRuntimeKinds(source) != 1 ||
		source.Adapter != "postgres" || source.RenderGeneration != 1 || attempt.Validate() != nil ||
		attempt.Direction != workexecution.Forward || attempt.Executor.Executor != workexecution.Agent ||
		attempt.StartedAt == nil || attempt.FinishedAt == nil || attempt.Result == nil || attempt.Outcome != workexecution.Succeeded ||
		!attempt.FinishedAt.Equal(source.AcknowledgedAt) || len(proof.Plan.Compose) != 0 {
		return nil, nil, invalidBackingRuntime()
	}
	plan, topology := proof.Plan, proof.Topology
	plan.Compose = encodedArtifact
	_, approved, err := backingprovision.CaptureManagedPostgresProvision(plan)
	if err != nil || approved != attempt.Input || plan.TaskID != attempt.TaskID ||
		plan.WorkItemID != attempt.WorkItemID ||
		plan.Placement.HostID != attempt.Executor.HostID {
		return nil, nil, invalidBackingRuntime()
	}
	digest := sha256.Sum256(encodedArtifact)
	reference, err := topology.Reference(plan.PlanID)
	if err != nil || reference != *attempt.Result || plan.VerifyInstalledTopology(topology) != nil ||
		topology.ServiceID != source.ServiceID || topology.Primary.ImageID != source.LocalImageID ||
		hex.EncodeToString(digest[:]) != source.ArtifactSHA256 || topology.ObservedAt.Before(*attempt.StartedAt) ||
		topology.ObservedAt.After(*attempt.FinishedAt) || topology.Primary.StartedAt.Before(*attempt.StartedAt) ||
		topology.Proxy.StartedAt.Before(*attempt.StartedAt) {
		return nil, nil, invalidBackingRuntime()
	}
	artifact := &agentpb.ComposeArtifact{}
	if proto.Unmarshal(encodedArtifact, artifact) != nil {
		return nil, nil, invalidBackingRuntime()
	}
	workload, err := backingruntimefact.Workload(
		artifact,
		topology.Primary.ServiceID,
		plan.PlanID,
		source.RenderGeneration,
	)
	if err != nil {
		return nil, nil, err
	}
	return artifact, workload, nil
}
