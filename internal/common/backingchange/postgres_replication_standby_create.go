package backingchange

import (
	"net/netip"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
)

const PostgresReplicationStandbyCreateWindow = 15 * time.Second

// PostgresReplicationStandbyPlacement contains the exact confinement checked
// before and after the one-use Create. Docker IDs are observed, never inferred
// from a reusable network, volume, or container name.
type PostgresReplicationStandbyPlacement struct {
	ImageReference string                  `json:"image_reference"`
	ImageID        string                  `json:"image_id"`
	NetworkID      string                  `json:"network_id"`
	Address        netip.Addr              `json:"address"`
	StageVolume    string                  `json:"stage_volume"`
	StageStorage   PostgresStorageIdentity `json:"stage_storage"`
	DataStorage    PostgresStorageIdentity `json:"data_storage"`
	ManifestSHA256 string                  `json:"manifest_sha256"`
	AccessVolume   string                  `json:"access_volume"`
	AccessStorage  PostgresStorageIdentity `json:"access_storage"`
	StandbyConfig  workexecution.Input     `json:"standby_config"`
}

func (placement PostgresReplicationStandbyPlacement) Validate(attemptID string) error {
	stage, err := PostgresReplicationSeedStageVolume(attemptID)
	if err != nil || !postgres16protocol.ValidDatabaseImage(placement.ImageReference) ||
		!backingcatalog.ValidPinnedImage(placement.ImageReference) ||
		!workloadimage.LocalIDValid(placement.ImageID) ||
		!validFenceDigest(placement.NetworkID) ||
		!placement.Address.Is4() ||
		!placement.Address.IsGlobalUnicast() ||
		placement.StageVolume != stage ||
		!placement.StageStorage.Valid() ||
		!placement.DataStorage.Valid() ||
		placement.StageStorage == placement.DataStorage ||
		placement.StageStorage.Device != placement.DataStorage.Device ||
		!validFenceDigest(placement.ManifestSHA256) ||
		placement.AccessVolume != "gp-pg-standby-access-"+strings.ToLower(attemptID) ||
		!placement.AccessStorage.Valid() ||
		placement.AccessStorage == placement.StageStorage ||
		placement.AccessStorage == placement.DataStorage ||
		placement.StandbyConfig.Validate() != nil {
		return invalidPostgresReplication()
	}
	return nil
}

type PostgresReplicationStandbyCreatePreflight struct {
	Placement             PostgresReplicationStandbyPlacement `json:"placement"`
	MaterialRevision      int64                               `json:"material_revision"`
	MaterialEvidence      workexecution.Input                 `json:"material_evidence"`
	SourceReceiptRevision int64                               `json:"source_receipt_revision"`
	SourceReceiptEvidence workexecution.Input                 `json:"source_receipt_evidence"`
	NameVacant            bool                                `json:"name_vacant"`
	AccessVolumeVacant    bool                                `json:"access_volume_vacant"`
	ObservedAt            time.Time                           `json:"observed_at"`
}

type PostgresReplicationStandbyCreatedObservation struct {
	Placement     PostgresReplicationStandbyPlacement `json:"placement"`
	GrantRevision int64                               `json:"grant_revision"`
	ContainerID   string                              `json:"container_id"`
	CreatedAt     time.Time                           `json:"created_at"`
	ObservedAt    time.Time                           `json:"observed_at"`
	CreatedOnly   bool                                `json:"created_only"`
}

type PostgresReplicationStandbyCreateGrant struct {
	Preflight  PostgresReplicationStandbyCreatePreflight `json:"preflight"`
	Revision   int64                                     `json:"revision"`
	AdmittedAt time.Time                                 `json:"admitted_at"`
	ExpiresAt  time.Time                                 `json:"expires_at"`
	Replay     bool                                      `json:"replay"`
}
