package backingchange

import (
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// PostgresReplicationSeedLaunch records the exact still-created helper and
// private stage. The published slot receipt must remain pinned across the seed.
type PostgresReplicationSeedLaunch struct {
	SlotReceiptEvidence workexecution.Input     `json:"slot_receipt_evidence"`
	SlotReceiptRevision int64                   `json:"slot_receipt_revision"`
	CandidateInput      workexecution.Input     `json:"candidate_input"`
	CandidateVolume     string                  `json:"candidate_volume"`
	HelperContainerID   string                  `json:"helper_container_id"`
	HelperConfigSHA256  string                  `json:"helper_config_sha256"`
	StageVolume         string                  `json:"stage_volume"`
	StageStorage        PostgresStorageIdentity `json:"stage_storage"`
	ToolRepository      string                  `json:"tool_repository"`
	ToolImageID         string                  `json:"tool_image_id"`
	ObservedAt          time.Time               `json:"observed_at"`
	CreatedOnly         bool                    `json:"created_only"`
}

func PostgresReplicationSeedStageVolume(attemptID string) (string, error) {
	if ids.Validate(ids.KindAttempt, attemptID) != nil {
		return "", invalidPostgresReplication()
	}
	return "gp-pg-instance-" + strings.ToLower(attemptID), nil
}

func (launch PostgresReplicationSeedLaunch) Validate(attemptID string) error {
	stage, err := PostgresReplicationSeedStageVolume(attemptID)
	if err != nil || launch.SlotReceiptEvidence.Validate() != nil || launch.SlotReceiptRevision <= 0 ||
		launch.CandidateInput.Validate() != nil || ids.Validate(ids.KindVolume, launch.CandidateVolume) != nil ||
		!validFenceDigest(launch.HelperContainerID) || !validFenceDigest(launch.HelperConfigSHA256) ||
		launch.StageVolume != stage || !launch.StageStorage.Valid() || launch.ObservedAt.IsZero() || !launch.CreatedOnly {
		return invalidPostgresReplication()
	}
	return nil
}
