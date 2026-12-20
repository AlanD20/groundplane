package backingchange

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// PostgresReplicationVerifiedStandby seals the private streaming runtime for
// the replication cutoff. The logical candidate Volume remains the reviewed
// destination, while Placement names the currently mounted private seed.
type PostgresReplicationVerifiedStandby struct {
	AttemptID               string                                       `json:"attempt_id"`
	VerifyCandidateRevision int64                                        `json:"verify_candidate_revision"`
	CandidateInput          workexecution.Input                          `json:"candidate_input"`
	CandidateVolume         string                                       `json:"candidate_volume"`
	CreatedRevision         int64                                        `json:"created_revision"`
	CreatedEvidence         workexecution.Input                          `json:"created_evidence"`
	Preparation             PostgresReplicationStandbyPreparation        `json:"preparation"`
	Created                 PostgresReplicationStandbyCreatedObservation `json:"created"`
	Observation             PostgresReplicationStandbyObservation        `json:"observation"`
	ObservationEvidence     workexecution.Input                          `json:"observation_evidence"`
	Slot                    string                                       `json:"slot"`
	SourceFloor             postgres16protocol.ReplicationIdentity       `json:"source_floor"`
}

func (standby PostgresReplicationVerifiedStandby) Generation() (RuntimeGeneration, error) {
	prepared, created, observed := standby.Preparation, standby.Created, standby.Observation
	placement := created.Placement
	_, sourceErr := prepared.Source.Reference(prepared.Plan.ID)
	slot := strings.TrimPrefix(standby.Slot, "gp_r_")
	slotBytes, slotErr := hex.DecodeString(slot)
	floor, source := standby.SourceFloor, prepared.SourceIdentity
	minimum, floorErr := postgres16protocol.ParseWALLSN(floor.FlushLSN)
	current, flushErr := postgres16protocol.ParseWALLSN(source.FlushLSN)
	if prepared.Validate() != nil || sourceErr != nil || standby.CandidateInput.Validate() != nil ||
		ids.Validate(
			ids.KindVolume,
			standby.CandidateVolume,
		) != nil || standby.CandidateVolume == prepared.Source.Target.DataVolumeID ||
		standby.CandidateInput.ID != prepared.Seed.ID || standby.VerifyCandidateRevision <= 0 ||
		prepared.SeedReceiptRevision <= standby.VerifyCandidateRevision || created.GrantRevision <= prepared.SeedReceiptRevision ||
		standby.CreatedRevision <= created.GrantRevision || observed.LaunchRevision <= standby.CreatedRevision ||
		standby.CreatedEvidence.Validate() != nil || standby.CreatedEvidence.ID != prepared.Plan.ID ||
		standby.ObservationEvidence.Validate() != nil || standby.ObservationEvidence.ID != prepared.Plan.ID ||
		standby.CreatedEvidence == standby.ObservationEvidence || slot == standby.Slot || slotErr != nil ||
		len(slotBytes) != 24 || hex.EncodeToString(slotBytes) != slot || placement.Validate(standby.AttemptID) != nil ||
		!validFenceDigest(created.ContainerID) || !created.CreatedOnly || created.ContainerID != prepared.ContainerID ||
		created.CreatedAt.IsZero() || created.ObservedAt.Before(created.CreatedAt) || !created.ObservedAt.Equal(prepared.ObservedAt) ||
		placement.ImageReference != prepared.ImageReference || placement.ImageID != prepared.ImageID ||
		placement.NetworkID != prepared.NetworkID || placement.Address != prepared.StandbyAddress ||
		placement.StandbyConfig != prepared.ProtectedAccess || placement.AccessStorage == prepared.Source.Storage ||
		placement.DataStorage == prepared.Source.Storage || observed.Validate() != nil || !observed.StartedAt.After(created.ObservedAt) ||
		observed.NetworkID != placement.NetworkID || observed.Address != placement.Address ||
		observed.EndpointID == prepared.SourceEndpointID || observed.Replay.ValidateCutoff(floor) != nil ||
		source.SystemID != floor.SystemID || source.Timeline != floor.Timeline || floorErr != nil || flushErr != nil || current < minimum {
		return RuntimeGeneration{}, invalidPostgresReplication()
	}
	raw, err := json.Marshal(standby)
	if err != nil || len(raw) > maximumPostgresReplicationProofBytes {
		return RuntimeGeneration{}, invalidPostgresReplication()
	}
	digest := sha256.Sum256(append([]byte("groundplane/postgres-replication/private-standby/v1\x00"), raw...))
	return RuntimeGeneration{
		Runtime:  workexecution.Input{ID: standby.CandidateInput.ID, SHA256: hex.EncodeToString(digest[:])},
		VolumeID: standby.CandidateVolume,
	}, nil
}
