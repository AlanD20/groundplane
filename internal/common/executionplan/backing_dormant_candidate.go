package executionplan

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// DormantBackingCandidate identifies the inactive final runtime. It is
// distinct from the private engine container that verified the restored data.
type DormantBackingCandidate struct {
	Input          workexecution.Input `json:"input"`
	ArtifactID     string              `json:"artifact_id"`
	ContainerID    string              `json:"container_id"`
	LocalImageID   string              `json:"local_image_id"`
	ConfigSHA256   [sha256.Size]byte   `json:"config_sha256"`
	DataVolumeID   string              `json:"data_volume_id"`
	DataDockerName string              `json:"data_docker_name"`
	DataDevice     uint64              `json:"data_device"`
	DataInode      uint64              `json:"data_inode"`
}

func DecodeDormantBackingCandidate(wire *agentpb.BackingChangeDormantCandidate) (DormantBackingCandidate, error) {
	if wire == nil || RejectUnknown(wire) != nil || !backupCheckpointDigest(wire.GetConfigSha256()) {
		return DormantBackingCandidate{}, invalidBackingChangeDelivery()
	}
	observed := DormantBackingCandidate{
		Input:      workexecution.Input{ID: wire.GetCandidateInputId(), SHA256: wire.GetCandidateInputSha256()},
		ArtifactID: wire.GetArtifactId(), ContainerID: wire.GetContainerId(), LocalImageID: wire.GetLocalImageId(),
		ConfigSHA256: [sha256.Size]byte(wire.GetConfigSha256()), DataVolumeID: wire.GetDataVolumeId(),
		DataDockerName: wire.GetDataDockerName(), DataDevice: wire.GetDataDevice(), DataInode: wire.GetDataInode(),
	}
	if _, err := observed.Generation(); err != nil {
		return DormantBackingCandidate{}, err
	}
	return observed, nil
}

func EncodeDormantBackingCandidate(observed DormantBackingCandidate) *agentpb.BackingChangeDormantCandidate {
	return &agentpb.BackingChangeDormantCandidate{
		CandidateInputId: observed.Input.ID, CandidateInputSha256: observed.Input.SHA256,
		ArtifactId: observed.ArtifactID, ContainerId: observed.ContainerID, LocalImageId: observed.LocalImageID,
		ConfigSha256: observed.ConfigSHA256[:], DataVolumeId: observed.DataVolumeID,
		DataDockerName: observed.DataDockerName, DataDevice: observed.DataDevice, DataInode: observed.DataInode,
	}
}

// Generation binds the precise dormant container, configuration and adopted
// inode to later effects. All later observations must use this same reference.
func (candidate DormantBackingCandidate) Generation() (backingchange.RuntimeGeneration, error) {
	created, idErr := ids.Timestamp(ids.KindConfig, candidate.ArtifactID)
	if candidate.Input.Validate() != nil || idErr != nil ||
		!backupCheckpointHexID(candidate.ContainerID) || !workloadimage.LocalIDValid(candidate.LocalImageID) ||
		candidate.ConfigSHA256 == ([sha256.Size]byte{}) || ids.Validate(ids.KindVolume, candidate.DataVolumeID) != nil ||
		candidate.DataDockerName != "gp_vol_"+strings.ToLower(
			candidate.DataVolumeID,
		) || candidate.DataDevice == 0 || candidate.DataInode == 0 {
		return backingchange.RuntimeGeneration{}, invalidBackingChangeDelivery()
	}
	encoded, err := json.Marshal(candidate)
	if err != nil {
		return backingchange.RuntimeGeneration{}, errs.Wrap(errs.KindInternal, err)
	}
	runtimeID := ids.DeriveAt(ids.KindPlan, created, candidate.ArtifactID, "dormant-backing-runtime")
	return backingchange.RuntimeGeneration{Runtime: instanceRestoreArtifactReference(runtimeID, encoded),
		VolumeID: candidate.DataVolumeID}, nil
}

func ValidateDormantPostgresCandidate(
	candidate DormantBackingCandidate,
	plan backingchange.Plan,
	runtime *agentpb.BackingInstanceRuntime,
	verified PostgresRecoveryObservation,
) (backingchange.RuntimeGeneration, error) {
	generation, err := candidate.generationForRuntime(plan, runtime)
	if err != nil {
		return backingchange.RuntimeGeneration{}, err
	}
	if candidate.ContainerID == verified.ContainerID || candidate.DataDevice != verified.PayloadDevice ||
		candidate.DataInode != verified.DataInode {
		return backingchange.RuntimeGeneration{}, invalidBackingChangeDelivery()
	}
	return generation, nil
}

func (candidate DormantBackingCandidate) generationForRuntime(
	plan backingchange.Plan,
	runtime *agentpb.BackingInstanceRuntime,
) (backingchange.RuntimeGeneration, error) {
	generation, err := candidate.Generation()
	if err != nil {
		return backingchange.RuntimeGeneration{}, err
	}
	if candidate.Input != plan.CandidateInput || candidate.ArtifactID != runtime.GetCompose().GetArtifactId() ||
		candidate.LocalImageID != "sha256:"+hex.EncodeToString(runtime.GetLocalImageIdSha256()) ||
		candidate.DataVolumeID != plan.CandidateVolume {
		return backingchange.RuntimeGeneration{}, invalidBackingChangeDelivery()
	}
	return generation, nil
}

// VerifiedPostgresAssignmentReceipt selects the committed candidate receipt
// whose exact dormant observation accompanies a reconnect assignment.
func VerifiedPostgresAssignmentReceipt(
	runtime *agentpb.BackingInstanceRuntime,
	cutover backingchange.Cutover,
) (backingchange.Receipt, bool) {
	if len(cutover.Receipts) == 0 || !backingcatalog.ValidImage("postgres", "16", runtime.GetImageReference()) {
		return backingchange.Receipt{}, false
	}
	return cutover.Receipts[0], true
}

// ValidateVerifiedPostgresAssignmentCandidate matches the complete dormant
// observation to the approved settings and the native receipt that sealed it.
func ValidateVerifiedPostgresAssignmentCandidate(candidate DormantBackingCandidate, plan backingchange.Plan,
	runtime *agentpb.BackingInstanceRuntime, receipt backingchange.Receipt,
) error {
	generation, err := candidate.generationForRuntime(plan, runtime)
	if err != nil || receipt.Effect.Step != backingchange.VerifyCandidate || receipt.Effect.Sequence != 1 ||
		receipt.Observed != generation || receipt.Proof != generation.Runtime {
		return invalidBackingChangeDelivery()
	}
	return nil
}
