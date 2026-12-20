package executionplan

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationReplacementRestartWindow = 2 * time.Minute

// PostgresReplicationReplacementRestartGrant authorizes the standard backing
// Service restart policy after readback proves the original cannot restart.
type PostgresReplicationReplacementRestartGrant struct {
	Revision                int64                                      `json:"revision"`
	AdmittedAt              time.Time                                  `json:"admitted_at"`
	ExpiresAt               time.Time                                  `json:"expires_at"`
	Replay                  bool                                       `json:"replay"`
	OriginalGrant           PostgresReplicationOriginalRetirementGrant `json:"original_grant"`
	OriginalRetired         PostgresReplicationOriginalRetired         `json:"original_retired"`
	OriginalRetiredRevision int64                                      `json:"original_retired_revision"`
	OriginalRetiredProof    workexecution.Input                        `json:"original_retired_proof"`
	Policy                  backingchange.RestartPolicy                `json:"policy"`
}

func (grant PostgresReplicationReplacementRestartGrant) Validate() error {
	proof, err := grant.OriginalRetired.Reference(grant.OriginalGrant)
	if err != nil || !grant.OriginalGrant.Replay || proof != grant.OriginalRetiredProof ||
		grant.OriginalRetiredRevision <= grant.OriginalGrant.Revision || grant.Revision <= grant.OriginalRetiredRevision ||
		grant.Policy != (backingchange.RestartPolicy{Name: "unless-stopped"}) ||
		!canonicalPostgresRetirementTime(grant.AdmittedAt) || !canonicalPostgresRetirementTime(grant.ExpiresAt) ||
		grant.AdmittedAt.Before(grant.OriginalRetired.ObservedAt) || !grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationReplacementRestartWindow {
		return invalidBackingChangeDelivery()
	}
	return nil
}

// PostgresReplicationReplacementRestarted is readback of the same PostgreSQL
// process with the serving restart policy. It does not report a process reboot.
type PostgresReplicationReplacementRestarted struct {
	GrantRevision int64                       `json:"grant_revision"`
	Serving       PostgresServingObservation  `json:"serving"`
	Policy        backingchange.RestartPolicy `json:"policy"`
}

func (observed PostgresReplicationReplacementRestarted) Validate(
	grant PostgresReplicationReplacementRestartGrant,
) error {
	previous := grant.OriginalGrant.Basis.Serving
	if grant.Validate() != nil || observed.GrantRevision != grant.Revision || observed.Policy != grant.Policy ||
		observed.Serving.Validate() != nil || observed.Serving.Candidate != previous.Candidate ||
		observed.Serving.ServerVersion != previous.ServerVersion ||
		!observed.Serving.PostmasterStartedAt.Equal(previous.PostmasterStartedAt) ||
		!canonicalPostgresRetirementTime(observed.Serving.ObservedAt) ||
		observed.Serving.ObservedAt.Before(grant.AdmittedAt) {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func (observed PostgresReplicationReplacementRestarted) Reference(
	grant PostgresReplicationReplacementRestartGrant,
) (workexecution.Input, error) {
	if err := observed.Validate(grant); err != nil {
		return workexecution.Input{}, err
	}
	encoded, err := json.Marshal(observed)
	if err != nil || len(encoded) > maximumPostgresReplicationBridgePayload {
		return workexecution.Input{}, invalidBackingChangeDelivery()
	}
	return instanceRestoreArtifactReference(grant.OriginalGrant.Basis.ServingProof.ID, encoded), nil
}
