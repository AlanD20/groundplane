package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// PostgresReplicationWriterDisconnectRetryGrant authorizes a replacement to
// disconnect the exact original attachment. It carries no restart update authority.
type PostgresReplicationWriterDisconnectRetryGrant struct {
	OriginalGrant            PostgresReplicationWriterFenceGrant         `json:"original_grant"`
	Recovery                 PostgresReplicationWriterFenceGrantRecovery `json:"recovery"`
	RestartExclusion         PostgresReplicationWriterRestartExclusion   `json:"restart_exclusion,omitzero"`
	RestartExclusionRevision int64                                       `json:"restart_exclusion_revision,omitempty"`
	RestartExclusionEvidence workexecution.Input                         `json:"restart_exclusion_evidence,omitzero"`
	Revision                 int64                                       `json:"revision"`
	AdmittedAt               time.Time                                   `json:"admitted_at"`
	ExpiresAt                time.Time                                   `json:"expires_at"`
	Replay                   bool                                        `json:"replay"`
}

func (grant PostgresReplicationWriterDisconnectRetryGrant) Valid(original workexecution.Attempt) bool {
	prior, recovered := grant.OriginalGrant, grant.Recovery
	preflight := prior.Preflight
	if original.Validate() != nil || original.StartedAt == nil || original.FinishedAt != nil ||
		original.Direction != workexecution.Forward || original.Executor.Executor != workexecution.Agent ||
		preflight.Intent.ValidateShape() != nil || preflight.Intent.Effect.Plan != original.Input || !prior.Replay ||
		!prior.validObservedWriterFenceWindow(original, grant.AdmittedAt) ||
		!validPostgresReplicationWriterTime(grant.AdmittedAt) || !validPostgresReplicationWriterTime(grant.ExpiresAt) ||
		grant.AdmittedAt.Before(original.Deadline) || grant.AdmittedAt.Before(prior.ExpiresAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) != PostgresReplicationWriterFenceWindow ||
		recovered.Actor.Validate() != nil || recovered.Actor.Executor != workexecution.Agent ||
		recovered.Actor.HostID != original.Executor.HostID || recovered.Actor.Generation <= original.Executor.Generation ||
		recovered.ExecutorRevision <= preflight.Intent.FenceRevision ||
		recovered.ObservationRevision <= max(prior.Revision, recovered.ExecutorRevision) ||
		grant.Revision <= recovered.ObservationRevision || recovered.ObservationEvidence.Validate() != nil ||
		recovered.ObservationEvidence.ID != original.Input.ID || !validFenceDigest(recovered.ScopeSHA256) {
		return false
	}
	if preflight.Intent.Original.Target.RestartPolicy == (RestartPolicy{Name: "no"}) {
		return grant.RestartExclusion == (PostgresReplicationWriterRestartExclusion{}) &&
			grant.RestartExclusionRevision == 0 && grant.RestartExclusionEvidence == (workexecution.Input{})
	}
	proof, err := grant.RestartExclusion.Reference(prior)
	return err == nil && proof == grant.RestartExclusionEvidence &&
		grant.RestartExclusionRevision > prior.Revision && grant.RestartExclusionRevision < recovered.ObservationRevision
}
