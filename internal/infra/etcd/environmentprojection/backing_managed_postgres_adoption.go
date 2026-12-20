package environmentprojection

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/backingruntimefact"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// BackingManagedPostgresAdoptionRuntime seals the first Managed generation
// reached by adopting an existing Direct instance and retaining its PGDATA.
type BackingManagedPostgresAdoptionRuntime struct {
	Topology            backingchange.ManagedPostgresTopology     `json:"topology"`
	Primary             postgres16protocol.RecoveryCatalogPrimary `json:"primary"`
	StableAlias         string                                    `json:"stable_alias"`
	ProxyArtifact       workexecution.Input                       `json:"proxy_artifact"`
	FenceRevision       int64                                     `json:"fence_revision"`
	FenceEvidence       workexecution.Input                       `json:"fence_evidence"`
	RuntimeRevision     int64                                     `json:"runtime_revision"`
	RuntimeEvidence     workexecution.Input                       `json:"runtime_evidence"`
	PublicationEvidence workexecution.Input                       `json:"publication_evidence,omitzero"`
}

func (proof BackingManagedPostgresAdoptionRuntime) Reference(input workexecution.Input) (workexecution.Input, error) {
	topology := proof.Topology
	if _, err := topology.Reference(input.ID); err != nil {
		return workexecution.Input{}, err
	}
	if input.Validate() != nil || proof.Primary.Validate() != nil ||
		proof.StableAlias != backingendpoint.New(topology.ServiceID) ||
		!executionplan.ValidManagedPostgresAdoptionArtifactReference(proof.ProxyArtifact) ||
		proof.ProxyArtifact.ID == topology.PrimaryArtifactID ||
		proof.ProxyArtifact.SHA256 == topology.PrimaryArtifactSHA256 ||
		proof.FenceRevision <= topology.OwnerHeadRevision ||
		proof.RuntimeRevision <= proof.FenceRevision ||
		proof.FenceEvidence.Validate() != nil ||
		proof.RuntimeEvidence.Validate() != nil ||
		proof.FenceEvidence.ID != input.ID ||
		proof.RuntimeEvidence.ID != input.ID ||
		proof.FenceEvidence == proof.RuntimeEvidence ||
		topology.Primary.AppliedPlanID != input.ID ||
		topology.Proxy.AppliedPlanID != input.ID ||
		topology.Primary.RenderGeneration != topology.RenderGeneration ||
		topology.Proxy.RenderGeneration != topology.RenderGeneration ||
		proof.Primary.PostmasterStartedAt.Before(topology.Primary.StartedAt.Add(-2*time.Second)) ||
		proof.Primary.PostmasterStartedAt.After(topology.ObservedAt) {
		return workexecution.Input{}, invalidBackingRuntime()
	}
	proof.PublicationEvidence = workexecution.Input{}
	raw, err := json.Marshal(proof)
	if err != nil {
		return workexecution.Input{}, err
	}
	digest := sha256.Sum256(append([]byte("groundplane-managed-postgres-adoption-runtime-v1\n"), raw...))
	return workexecution.Input{ID: input.ID, SHA256: hex.EncodeToString(digest[:])}, nil
}

func NewBackingManagedPostgresAdoptionReceipt(encodedArtifact []byte, managedReleaseSHA256 string,
	terminal workexecution.Attempt, checkpoint workexecution.Checkpoint, proof BackingManagedPostgresAdoptionRuntime,
) (*BackingRuntimeReceipt, error) {
	if terminal.FinishedAt == nil {
		return nil, invalidBackingRuntime()
	}
	topology := proof.Topology
	evidence, err := proof.Reference(terminal.Input)
	if err != nil {
		return nil, err
	}
	proof.PublicationEvidence = evidence
	source := BackingRuntimeReceipt{
		ServiceID: topology.ServiceID, Adapter: "postgres", ArtifactSHA256: topology.PrimaryArtifactSHA256,
		LocalImageID: topology.Primary.ImageID, ManagedReleaseSHA256: managedReleaseSHA256, Attempt: terminal,
		Checkpoint: checkpoint, RenderGeneration: topology.RenderGeneration, AcknowledgedAt: *terminal.FinishedAt,
		ManagedAdoption: &proof,
	}
	if _, _, err := SelectBackingManagedPostgresAdoptionRuntime(source, encodedArtifact); err != nil {
		return nil, err
	}
	return CloneBackingRuntimeReceipt(&source), nil
}

func SelectBackingManagedPostgresAdoptionRuntime(source BackingRuntimeReceipt, encodedArtifact []byte) (
	*agentpb.ComposeArtifact, *agentpb.ComposeService, error,
) {
	proof, attempt, checkpoint := source.ManagedAdoption, source.Attempt, source.Checkpoint
	if proof == nil || backingRuntimeKinds(source) != 1 || source.Adapter != "postgres" ||
		!recordcodec.ValidSHA256(source.ManagedReleaseSHA256) || attempt.Validate() != nil ||
		attempt.Direction != workexecution.Forward || attempt.Executor.Executor != workexecution.Agent ||
		attempt.Outcome != workexecution.Succeeded || attempt.StartedAt == nil || attempt.FinishedAt == nil ||
		attempt.Result == nil || !attempt.FinishedAt.Equal(source.AcknowledgedAt) || checkpoint.AttemptID != attempt.ID ||
		checkpoint.Sequence == 0 || checkpoint.StageID == "" || !recordcodec.IsCanonicalUTC(checkpoint.RecordedAt) ||
		checkpoint.Evidence != proof.RuntimeEvidence ||
		checkpoint.RecordedAt.Before(*attempt.StartedAt) || checkpoint.RecordedAt.After(*attempt.FinishedAt) {
		return nil, nil, invalidBackingRuntime()
	}
	topology := proof.Topology
	reference, err := topology.Reference(attempt.Input.ID)
	evidence, evidenceErr := proof.Reference(attempt.Input)
	digest := sha256.Sum256(encodedArtifact)
	if err != nil || evidenceErr != nil || evidence != proof.PublicationEvidence || reference != *attempt.Result ||
		attempt.Executor.HostID != topology.HostID ||
		topology.ServiceID != source.ServiceID || topology.Primary.ImageID != source.LocalImageID ||
		topology.RenderGeneration != source.RenderGeneration || topology.PrimaryArtifactSHA256 != source.ArtifactSHA256 ||
		hex.EncodeToString(digest[:]) != source.ArtifactSHA256 ||
		topology.ObservedAt.After(*attempt.FinishedAt) || topology.Primary.StartedAt.Before(*attempt.StartedAt) ||
		topology.Proxy.StartedAt.Before(*attempt.StartedAt) {
		return nil, nil, invalidBackingRuntime()
	}
	artifact := &agentpb.ComposeArtifact{}
	if proto.Unmarshal(encodedArtifact, artifact) != nil || artifact.GetOwnerId() != topology.Primary.EnvironmentID ||
		artifact.GetArtifactId() != topology.PrimaryArtifactID || len(artifact.GetServices()) != 1 ||
		!slices.ContainsFunc(artifact.GetVolumes(), func(volume *agentpb.ComposeVolume) bool {
			return volume.GetVolumeId() == topology.Primary.DataVolumeID &&
				volume.GetComposeName() == topology.Primary.DataVolumeKey
		}) {
		return nil, nil, invalidBackingRuntime()
	}
	workload, err := backingruntimefact.Workload(
		artifact,
		topology.Primary.ServiceID,
		attempt.Input.ID,
		source.RenderGeneration,
	)
	if err != nil || workload.GetComposeName() != topology.Primary.ComposeName {
		return nil, nil, invalidBackingRuntime()
	}
	extras, err := executionplan.BackingPostgresAdditionalVolumes(artifact, workload, topology.Primary.DataVolumeID)
	if err != nil ||
		slices.ContainsFunc(
			extras,
			func(mount executionplan.BackingPostgresVolumeMount) bool { return !mount.ReadOnly },
		) {
		return nil, nil, invalidBackingRuntime()
	}
	return artifact, workload, nil
}
