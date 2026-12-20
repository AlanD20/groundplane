package backingchange

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationPrivatePromotionWindow = 15 * time.Second

// PostgresReplicationPrivatePromotionIntent identifies the running private
// standby and its accepted WAL boundary. The standby has no serving custody.
type PostgresReplicationPrivatePromotionIntent struct {
	Effect            Effect                                 `json:"effect"`
	EnableRevision    int64                                  `json:"enable_revision"`
	Standby           PostgresReplicationVerifiedStandby     `json:"standby"`
	CutoffRevision    int64                                  `json:"cutoff_revision"`
	ReplayRevision    int64                                  `json:"replay_revision"`
	CutoffEvidence    workexecution.Input                    `json:"cutoff_evidence"`
	ReplayEvidence    workexecution.Input                    `json:"replay_evidence"`
	IsolationEvidence workexecution.Input                    `json:"isolation_evidence"`
	Source            postgres16protocol.ReplicationIdentity `json:"source"`
}

func (intent PostgresReplicationPrivatePromotionIntent) Validate() error {
	generation, err := intent.Standby.Generation()
	effect := intent.Effect
	source, floor := intent.Source, intent.Standby.SourceFloor
	actual, _ := postgres16protocol.ParseWALLSN(source.FlushLSN)
	minimum, _ := postgres16protocol.ParseWALLSN(floor.FlushLSN)
	if err != nil || effect.Plan != intent.Standby.Preparation.Plan || effect.Target != generation ||
		effect.Step != EnableCandidate || effect.Sequence != 4 || effect.After != intent.ReplayEvidence ||
		effect.CandidateInput != (workexecution.Input{}) || effect.FinalCommit != (workexecution.Input{}) || effect.EndpointEpoch != 0 ||
		intent.CutoffEvidence.Validate() != nil || intent.ReplayEvidence.Validate() != nil || intent.IsolationEvidence.Validate() != nil ||
		intent.CutoffEvidence.ID != effect.Plan.ID || intent.ReplayEvidence.ID != effect.Plan.ID || intent.IsolationEvidence.ID != effect.Plan.ID ||
		intent.CutoffEvidence == intent.ReplayEvidence || intent.IsolationEvidence == intent.CutoffEvidence ||
		intent.IsolationEvidence == intent.ReplayEvidence || intent.CutoffRevision <= intent.Standby.Observation.LaunchRevision ||
		intent.ReplayRevision <= intent.CutoffRevision || intent.EnableRevision <= intent.ReplayRevision ||
		source.Validate() != nil || source.SystemID != floor.SystemID || source.Timeline != floor.Timeline || actual < minimum {
		return invalidPostgresReplication()
	}
	return nil
}

type PostgresReplicationPrivatePromotionPreflight struct {
	Intent           PostgresReplicationPrivatePromotionIntent `json:"intent"`
	Replay           postgres16protocol.PhysicalReplay         `json:"replay"`
	PrivateOnly      bool                                      `json:"private_only"`
	OriginalIsolated bool                                      `json:"original_isolated"`
	ObservedAt       time.Time                                 `json:"observed_at"`
}

func (preflight PostgresReplicationPrivatePromotionPreflight) Validate() error {
	if preflight.Intent.Validate() != nil || !preflight.PrivateOnly || !preflight.OriginalIsolated ||
		!validPostgresReplicationWriterTime(preflight.ObservedAt) ||
		preflight.ObservedAt.Before(preflight.Intent.Standby.Observation.ObservedAt) {
		return invalidPostgresReplication()
	}
	return preflight.Replay.ValidateCutoff(preflight.Intent.Source)
}

type PostgresReplicationPrivatePromotionGrant struct {
	Preflight  PostgresReplicationPrivatePromotionPreflight `json:"preflight"`
	Revision   int64                                        `json:"revision"`
	AdmittedAt time.Time                                    `json:"admitted_at"`
	ExpiresAt  time.Time                                    `json:"expires_at"`
	Replay     bool                                         `json:"replay"`
}

// PostgresReplicationPrivatePromotionObservation records a new PostgreSQL
// timeline while the candidate remains isolated on its private seed and
// network. The original process must remain excluded throughout observation.
type PostgresReplicationPrivatePromotionObservation struct {
	GrantRevision    int64                                     `json:"grant_revision"`
	Intent           PostgresReplicationPrivatePromotionIntent `json:"intent"`
	Promoted         postgres16protocol.ReplicationIdentity    `json:"promoted"`
	ParentTimeline   uint32                                    `json:"parent_timeline"`
	ForkLSN          string                                    `json:"fork_lsn"`
	PrivateOnly      bool                                      `json:"private_only"`
	OriginalIsolated bool                                      `json:"original_isolated"`
	InRecovery       bool                                      `json:"in_recovery"`
	ObservedAt       time.Time                                 `json:"observed_at"`
}

func (observation PostgresReplicationPrivatePromotionObservation) Validate(
	grant PostgresReplicationPrivatePromotionGrant,
) error {
	if grant.Preflight.Validate() != nil || observation.Intent != grant.Preflight.Intent ||
		observation.GrantRevision != grant.Revision || grant.Revision <= observation.Intent.EnableRevision ||
		!validPostgresReplicationWriterTime(grant.AdmittedAt) || !validPostgresReplicationWriterTime(grant.ExpiresAt) ||
		!grant.ExpiresAt.After(
			grant.AdmittedAt,
		) || grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationPrivatePromotionWindow ||
		grant.AdmittedAt.Before(grant.Preflight.ObservedAt) || observation.ObservedAt.Before(grant.AdmittedAt) {
		return invalidPostgresReplication()
	}
	fork, _ := postgres16protocol.ParseWALLSN(observation.ForkLSN)
	replay, _ := postgres16protocol.ParseWALLSN(grant.Preflight.Replay.ReplayLSN)
	if fork < replay {
		return invalidPostgresReplication()
	}
	return observation.validateShape()
}

func (observation PostgresReplicationPrivatePromotionObservation) Reference() (workexecution.Input, error) {
	if err := observation.validateShape(); err != nil {
		return workexecution.Input{}, err
	}
	raw, err := json.Marshal(observation)
	if err != nil || len(raw) > maximumPostgresReplicationProofBytes {
		return workexecution.Input{}, invalidPostgresReplication()
	}
	return postgresReplicationReference(observation.Intent.Effect.Plan.ID, raw), nil
}

func (observation PostgresReplicationPrivatePromotionObservation) validateShape() error {
	source, promoted := observation.Intent.Source, observation.Promoted
	cutoff, _ := postgres16protocol.ParseWALLSN(source.FlushLSN)
	fork, forkErr := postgres16protocol.ParseWALLSN(observation.ForkLSN)
	flush, _ := postgres16protocol.ParseWALLSN(promoted.FlushLSN)
	if observation.Intent.Validate() != nil || observation.GrantRevision <= observation.Intent.EnableRevision ||
		!observation.PrivateOnly || !observation.OriginalIsolated || observation.InRecovery ||
		!validPostgresReplicationWriterTime(observation.ObservedAt) || promoted.Validate() != nil ||
		promoted.SystemID != source.SystemID || promoted.Timeline <= source.Timeline || observation.ParentTimeline != source.Timeline ||
		forkErr != nil || fork < cutoff || flush < fork {
		return invalidPostgresReplication()
	}
	return nil
}
