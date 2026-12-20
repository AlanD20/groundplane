package backingchange

import (
	"bytes"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// PostgresReplicationVerifyFinalDataRecoveryProof binds the canonical standby
// replay evidence to the exact durable WAL cutoff and replacement delivery.
type PostgresReplicationVerifyFinalDataRecoveryProof struct {
	Proof         []byte              `json:"proof"`
	Reference     workexecution.Input `json:"reference"`
	ObservedAt    time.Time           `json:"observed_at"`
	PriorRevision int64               `json:"prior_revision"`
	PriorEvidence workexecution.Input `json:"prior_evidence"`
	ScopeSHA256   string              `json:"scope_sha256"`
}

func (proof PostgresReplicationVerifyFinalDataRecoveryProof) Equal(
	other PostgresReplicationVerifyFinalDataRecoveryProof,
) bool {
	return proof.Reference == other.Reference && proof.ObservedAt.Equal(other.ObservedAt) &&
		proof.PriorRevision == other.PriorRevision && proof.PriorEvidence == other.PriorEvidence &&
		proof.ScopeSHA256 == other.ScopeSHA256 && bytes.Equal(proof.Proof, other.Proof)
}

func (proof PostgresReplicationVerifyFinalDataRecoveryProof) Validate(plan Plan, stage Cutover, cutoff []byte,
	cutoffRevision int64, cutoffReference workexecution.Input,
) error {
	if stage.Pending == nil || stage.Pending.Step != VerifyFinalData || cutoffRevision <= 0 ||
		proof.PriorRevision != cutoffRevision || proof.PriorEvidence != cutoffReference ||
		stage.Pending.FinalCommit != cutoffReference || proof.Reference == cutoffReference ||
		!validFenceDigest(proof.ScopeSHA256) || !validPostgresReplicationWriterTime(proof.ObservedAt) {
		return invalidPostgresReplication()
	}
	return OpenPostgresReplicationReplay(plan, stage, proof.Reference, proof.Proof, cutoff)
}
