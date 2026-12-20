package backingchange

import (
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
)

const PostgresReplicationStandbyDispatchWindow = 15 * time.Second

// PostgresReplicationStandbyPreparation is the trusted preparation owner's
// readback of the exact private runtime and source access. ProtectedAccess is
// the reference of the installed access authority and contains no credentials.
type PostgresReplicationStandbyPreparation struct {
	Plan                workexecution.Input                    `json:"plan"`
	Seed                workexecution.Input                    `json:"seed"`
	SeedReceiptRevision int64                                  `json:"seed_receipt_revision"`
	ProtectedAccess     workexecution.Input                    `json:"protected_access"`
	Source              PostgresReplicationRuntimePin          `json:"source"`
	SourceIdentity      postgres16protocol.ReplicationIdentity `json:"source_identity"`
	ContainerID         string                                 `json:"container_id"`
	ImageReference      string                                 `json:"image_reference"`
	ImageID             string                                 `json:"image_id"`
	Network             string                                 `json:"network"`
	NetworkID           string                                 `json:"network_id"`
	SourceEndpointID    string                                 `json:"source_endpoint_id"`
	SourceAddress       netip.Addr                             `json:"source_address"`
	StandbyAddress      netip.Addr                             `json:"standby_address"`
	ObservedAt          time.Time                              `json:"observed_at"`
}

func (prepared PostgresReplicationStandbyPreparation) Validate() error {
	if prepared.Plan.Validate() != nil || prepared.Seed.Validate() != nil || prepared.SeedReceiptRevision <= 0 ||
		prepared.ProtectedAccess.Validate() != nil || prepared.ProtectedAccess.ID == prepared.Plan.ID ||
		prepared.ProtectedAccess.ID == prepared.Seed.ID || prepared.SourceIdentity.Validate() != nil ||
		!validFenceDigest(prepared.ContainerID) || prepared.ContainerID == prepared.Source.Target.ContainerID ||
		!postgres16protocol.ValidDatabaseImage(
			prepared.ImageReference,
		) || !backingcatalog.ValidPinnedImage(prepared.ImageReference) ||
		!workloadimage.LocalIDValid(
			prepared.ImageID,
		) || !validFenceDigest(prepared.NetworkID) || !validFenceDigest(prepared.SourceEndpointID) ||
		!prepared.SourceAddress.Is4() || !prepared.SourceAddress.IsGlobalUnicast() || !prepared.StandbyAddress.Is4() ||
		!prepared.StandbyAddress.IsGlobalUnicast() || prepared.SourceAddress == prepared.StandbyAddress || prepared.ObservedAt.IsZero() {
		return invalidPostgresReplication()
	}
	if _, err := networkname.New(prepared.Network); err != nil {
		return invalidPostgresReplication()
	}
	return nil
}

type PostgresReplicationStandbyLaunch struct {
	ContainerID             string     `json:"container_id"`
	ImageID                 string     `json:"image_id"`
	NetworkID               string     `json:"network_id"`
	Address                 netip.Addr `json:"address"`
	ManifestSHA256          string     `json:"manifest_sha256"`
	SeedReceiptRevision     int64      `json:"seed_receipt_revision"`
	ProtectedAccessRevision int64      `json:"protected_access_revision"`
	ObservedAt              time.Time  `json:"observed_at"`
}

// PostgresReplicationStandbyObservation records the launched candidate while
// it is still secluded and replaying the source timeline.
type PostgresReplicationStandbyObservation struct {
	LaunchRevision int64                             `json:"launch_revision"`
	StartedAt      time.Time                         `json:"started_at"`
	ObservedAt     time.Time                         `json:"observed_at"`
	NetworkID      string                            `json:"network_id"`
	EndpointID     string                            `json:"endpoint_id"`
	Address        netip.Addr                        `json:"address"`
	Replay         postgres16protocol.PhysicalReplay `json:"replay"`
}

func (observation PostgresReplicationStandbyObservation) Validate() error {
	if observation.LaunchRevision <= 0 || observation.StartedAt.IsZero() ||
		observation.ObservedAt.Before(observation.StartedAt) ||
		!validFenceDigest(observation.NetworkID) ||
		!validFenceDigest(observation.EndpointID) ||
		!observation.Address.Is4() ||
		!observation.Address.IsGlobalUnicast() {
		return invalidPostgresReplication()
	}
	lineage := observation.Replay.Before
	lineage.FlushLSN = observation.Replay.ReplayLSN
	return observation.Replay.ValidateCutoff(lineage)
}
