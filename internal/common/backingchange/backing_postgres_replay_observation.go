package backingchange

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// PostgresReplicationPrePromotionObservation refreshes the accepted replay
// while the candidate is still private and the original remains isolated.
type PostgresReplicationPrePromotionObservation struct {
	PriorRevision int64                             `json:"prior_revision"`
	PriorEvidence workexecution.Input               `json:"prior_evidence"`
	Replay        postgres16protocol.PhysicalReplay `json:"replay"`
	ObservedAt    time.Time                         `json:"observed_at"`
}

func (observation PostgresReplicationPrePromotionObservation) Validate(
	priorRevision int64, priorEvidence workexecution.Input, cutoff postgres16protocol.ReplicationIdentity,
) error {
	if priorRevision <= 0 || observation.PriorRevision != priorRevision || observation.PriorEvidence != priorEvidence ||
		priorEvidence.Validate() != nil || !validPostgresReplicationWriterTime(observation.ObservedAt) {
		return invalidPostgresReplication()
	}
	return observation.Replay.ValidateCutoff(cutoff)
}

// ContinuesReplay compares positions only after both certificates have been
// reopened against the original WAL cutoff.
func (observation PostgresReplicationPrePromotionObservation) ContinuesReplay(
	prior postgres16protocol.PhysicalReplay,
) bool {
	current := observation.Replay
	return current.ServerVersion == prior.ServerVersion && current.Before.SystemID == prior.After.SystemID &&
		current.Before.Timeline == prior.After.Timeline && current.ReceiverTimeline == prior.ReceiverTimeline &&
		postgresReplayPositionAtLeast(current.Before.FlushLSN, prior.After.FlushLSN) &&
		postgresReplayPositionAtLeast(current.ReceiverFlushLSN, prior.ReceiverFlushLSN) &&
		postgresReplayPositionAtLeast(current.ReplayLSN, prior.ReplayLSN)
}

func postgresReplayPositionAtLeast(current, prior string) bool {
	value, err := postgres16protocol.ParseWALLSN(current)
	floor, floorErr := postgres16protocol.ParseWALLSN(prior)
	return err == nil && floorErr == nil && value >= floor
}

// OpenPostgresReplicationReplayCandidate returns standby facts from an exact
// canonical replay certificate after validating it against its historical step.
func OpenPostgresReplicationReplayCandidate(
	plan Plan,
	stage Cutover,
	reference workexecution.Input,
	encoded, cutoff []byte,
) (PostgresReplicationCandidate, error) {
	if err := OpenPostgresReplicationReplay(plan, stage, reference, encoded, cutoff); err != nil {
		return PostgresReplicationCandidate{}, err
	}
	var proof postgresReplicationProof
	if err := json.Unmarshal(encoded, &proof); err != nil {
		return PostgresReplicationCandidate{}, invalidPostgresReplication()
	}
	return proof.Candidate, nil
}
