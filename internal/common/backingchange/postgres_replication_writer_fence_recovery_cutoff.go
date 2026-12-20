package backingchange

import (
	"bytes"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// PostgresReplicationWriterFenceRecoveryCutoff binds the ordinary cutoff to
// the exact accepted replacement observation and authenticated delivery.
type PostgresReplicationWriterFenceRecoveryCutoff struct {
	Proof         []byte              `json:"proof"`
	Reference     workexecution.Input `json:"reference"`
	ObservedAt    time.Time           `json:"observed_at"`
	PriorRevision int64               `json:"prior_revision"`
	PriorEvidence workexecution.Input `json:"prior_evidence"`
	ScopeSHA256   string              `json:"scope_sha256"`
}

func (cutoff PostgresReplicationWriterFenceRecoveryCutoff) Equal(
	other PostgresReplicationWriterFenceRecoveryCutoff,
) bool {
	return cutoff.Reference == other.Reference && cutoff.ObservedAt.Equal(other.ObservedAt) &&
		cutoff.PriorRevision == other.PriorRevision && cutoff.PriorEvidence == other.PriorEvidence &&
		cutoff.ScopeSHA256 == other.ScopeSHA256 && bytes.Equal(cutoff.Proof, other.Proof)
}

func (cutoff PostgresReplicationWriterFenceRecoveryCutoff) Validate(
	plan Plan,
	effect Effect,
	isolation workexecution.Input,
	prior PostgresReplicationWriterFenceRecoveryObservation,
	revision int64,
	evidence workexecution.Input,
) error {
	if !prior.Drained() || effect.Step != FenceOriginal || effect.Sequence != 2 ||
		prior.IsolationRevision <= prior.GrantRevision ||
		prior.GrantRevision <= prior.FenceRevision ||
		revision <= max(prior.IsolationRevision, prior.DrainGrantRevision, prior.DrainRevision) ||
		cutoff.PriorRevision != revision ||
		cutoff.PriorEvidence != evidence ||
		evidence.Validate() != nil ||
		evidence.ID != effect.Plan.ID ||
		evidence == effect.Plan ||
		evidence == isolation ||
		!validFenceDigest(cutoff.ScopeSHA256) ||
		!validPostgresReplicationWriterTime(cutoff.ObservedAt) ||
		cutoff.ObservedAt.Before(prior.ObservedAt) {
		return invalidPostgresReplication()
	}
	_, err := OpenPostgresReplicationCutoff(plan, effect, isolation, cutoff.Reference, cutoff.Proof, prior.Source)
	return err
}
