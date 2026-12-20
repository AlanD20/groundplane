package backingchange

import (
	"encoding/json"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationWriterFenceWindow = 15 * time.Second

type PostgresReplicationEndpoint struct {
	Network    string     `json:"network"`
	NetworkID  string     `json:"network_id"`
	EndpointID string     `json:"endpoint_id"`
	Address    netip.Addr `json:"address"`
}

func (endpoint PostgresReplicationEndpoint) Validate() error {
	if _, err := networkname.New(endpoint.Network); err != nil || !validFenceDigest(endpoint.NetworkID) ||
		!validFenceDigest(endpoint.EndpointID) || !endpoint.Address.Is4() || !endpoint.Address.IsGlobalUnicast() {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationWriterFenceBinding carries the serving endpoint reopened
// by the Controller from the retained installed/runtime authority.
type PostgresReplicationWriterFenceBinding struct {
	Mode      ConnectionMode              `json:"mode"`
	Serving   PostgresReplicationEndpoint `json:"serving"`
	Authority workexecution.Input         `json:"authority"`
}

type PostgresReplicationWriterFenceIntent struct {
	Effect           Effect                                `json:"effect"`
	FenceRevision    int64                                 `json:"fence_revision"`
	VerifiedRevision int64                                 `json:"verified_revision"`
	Standby          RuntimeGeneration                     `json:"standby"`
	Original         PostgresReplicationRuntimePin         `json:"original"`
	Binding          PostgresReplicationWriterFenceBinding `json:"binding"`
	Private          PostgresReplicationEndpoint           `json:"private"`
}

func NewPostgresReplicationWriterFenceIntent(
	effect Effect,
	fenceRevision int64,
	standby PostgresReplicationVerifiedStandby,
	verifiedRevision int64,
	binding PostgresReplicationWriterFenceBinding,
) (PostgresReplicationWriterFenceIntent, error) {
	generation, err := standby.Generation()
	if err != nil {
		return PostgresReplicationWriterFenceIntent{}, err
	}
	prepared := standby.Preparation
	intent := PostgresReplicationWriterFenceIntent{
		Effect:           effect,
		FenceRevision:    fenceRevision,
		VerifiedRevision: verifiedRevision,
		Standby:          generation,
		Original:         prepared.Source,
		Binding:          binding,
		Private: PostgresReplicationEndpoint{Network: prepared.Network, NetworkID: prepared.NetworkID,
			EndpointID: prepared.SourceEndpointID, Address: prepared.SourceAddress},
	}
	if err := intent.Validate(standby); err != nil {
		return PostgresReplicationWriterFenceIntent{}, err
	}
	return intent, nil
}

func (intent PostgresReplicationWriterFenceIntent) Validate(standby PostgresReplicationVerifiedStandby) error {
	generation, err := standby.Generation()
	prepared := standby.Preparation
	private := PostgresReplicationEndpoint{Network: prepared.Network, NetworkID: prepared.NetworkID,
		EndpointID: prepared.SourceEndpointID, Address: prepared.SourceAddress}
	if err != nil || intent.ValidateShape() != nil || intent.Standby != generation ||
		intent.VerifiedRevision <= standby.Observation.LaunchRevision || intent.Original != prepared.Source ||
		intent.Effect.Plan != prepared.Plan || intent.Effect.After != standby.ObservationEvidence || intent.Private != private {
		return invalidPostgresReplication()
	}
	return nil
}

func (intent PostgresReplicationWriterFenceIntent) ValidateShape() error {
	effect, serving := intent.Effect, intent.Binding.Serving
	original, err := intent.Original.Reference(effect.Target.Runtime.ID)
	if err != nil || original != effect.Target || effect.Step != FenceOriginal || effect.Sequence != 2 ||
		effect.Plan.Validate() != nil ||
		effect.After.Validate() != nil ||
		effect.CandidateInput != (workexecution.Input{}) ||
		effect.FinalCommit != (workexecution.Input{}) ||
		effect.EndpointEpoch != 0 ||
		intent.VerifiedRevision <= 0 ||
		intent.FenceRevision <= intent.VerifiedRevision ||
		intent.Standby.Runtime.Validate() != nil ||
		intent.Standby.VolumeID == "" ||
		intent.Standby.VolumeID == effect.Target.VolumeID ||
		intent.Standby.Runtime.ID == effect.Target.Runtime.ID ||
		intent.Binding.Mode != Direct && intent.Binding.Mode != Managed ||
		intent.Binding.Authority.Validate() != nil ||
		serving.Validate() != nil ||
		intent.Private.Validate() != nil ||
		serving.Network == intent.Private.Network ||
		serving.NetworkID == intent.Private.NetworkID ||
		serving.EndpointID == intent.Private.EndpointID ||
		serving.Address == intent.Private.Address {
		return invalidPostgresReplication()
	}
	return nil
}

type PostgresReplicationWriterFencePreflight struct {
	Intent                   PostgresReplicationWriterFenceIntent `json:"intent"`
	ExactlyReviewedEndpoints bool                                 `json:"exactly_reviewed_endpoints"`
	ObservedAt               time.Time                            `json:"observed_at"`
}

type PostgresReplicationWriterFenceGrant struct {
	Preflight  PostgresReplicationWriterFencePreflight     `json:"preflight"`
	Revision   int64                                       `json:"revision"`
	AdmittedAt time.Time                                   `json:"admitted_at"`
	ExpiresAt  time.Time                                   `json:"expires_at"`
	Replay     bool                                        `json:"replay"`
	Recovery   PostgresReplicationWriterFenceGrantRecovery `json:"recovery,omitzero"`
}

// PostgresReplicationWriterFenceGrantRecovery binds a replacement's physical
// grant to the reviewed attached original and the authenticated delivery.
type PostgresReplicationWriterFenceGrantRecovery struct {
	Actor               workexecution.Identity `json:"actor"`
	ExecutorRevision    int64                  `json:"executor_revision"`
	ObservationRevision int64                  `json:"observation_revision"`
	ObservationEvidence workexecution.Input    `json:"observation_evidence"`
	ScopeSHA256         string                 `json:"scope_sha256"`
}

func (grant PostgresReplicationWriterFenceGrant) ValidRecovery(original workexecution.Attempt) bool {
	recovery, preflight := grant.Recovery, grant.Preflight
	return original.Validate() == nil && original.StartedAt != nil && original.FinishedAt == nil &&
		original.Direction == workexecution.Forward && original.Executor.Executor == workexecution.Agent &&
		preflight.Intent.Effect.Plan == original.Input && preflight.ExactlyReviewedEndpoints &&
		recovery.Actor.Validate() == nil && recovery.Actor.Executor == workexecution.Agent &&
		recovery.Actor.HostID == original.Executor.HostID && recovery.Actor.Generation > original.Executor.Generation &&
		recovery.ExecutorRevision > preflight.Intent.FenceRevision &&
		recovery.ObservationRevision > recovery.ExecutorRevision && grant.Revision > recovery.ObservationRevision &&
		recovery.ObservationEvidence.Validate() == nil && recovery.ObservationEvidence.ID == original.Input.ID &&
		validFenceDigest(recovery.ScopeSHA256) && validPostgresReplicationWriterTime(preflight.ObservedAt) &&
		validPostgresReplicationWriterTime(grant.AdmittedAt) && validPostgresReplicationWriterTime(grant.ExpiresAt) &&
		!preflight.ObservedAt.Before(original.Deadline) && !grant.AdmittedAt.Before(preflight.ObservedAt) &&
		grant.ExpiresAt.Sub(grant.AdmittedAt) == PostgresReplicationWriterFenceWindow
}

// PostgresReplicationWriterFenceObservation records the serving disconnect.
// The WAL cutoff remains a separate read while this exclusion holds.
type PostgresReplicationWriterFenceObservation struct {
	Intent          PostgresReplicationWriterFenceIntent       `json:"intent"`
	GrantRevision   int64                                      `json:"grant_revision"`
	ServingAbsent   bool                                       `json:"serving_absent"`
	PrivateOnly     bool                                       `json:"private_only"`
	RestartDisabled bool                                       `json:"restart_disabled"`
	ObservedAt      time.Time                                  `json:"observed_at"`
	Recovery        PostgresReplicationWriterIsolationRecovery `json:"recovery,omitzero"`
}

// PostgresReplicationWriterIsolationRecovery pins the immutable readback that
// proved isolation after the original disconnect command window closed.
type PostgresReplicationWriterIsolationRecovery struct {
	Actor                   workexecution.Identity `json:"actor"`
	ExecutorRevision        int64                  `json:"executor_revision"`
	ObservationRevision     int64                  `json:"observation_revision"`
	ObservationEvidence     workexecution.Input    `json:"observation_evidence"`
	DisconnectRetryRevision int64                  `json:"disconnect_retry_revision,omitempty"`
}

func (observation PostgresReplicationWriterFenceObservation) Reference() (workexecution.Input, error) {
	if observation.Intent.ValidateShape() != nil || observation.GrantRevision <= observation.Intent.FenceRevision ||
		!observation.ServingAbsent || !observation.PrivateOnly || !observation.RestartDisabled || observation.ObservedAt.IsZero() {
		return workexecution.Input{}, invalidPostgresReplication()
	}
	recovery := observation.Recovery
	if recovery != (PostgresReplicationWriterIsolationRecovery{}) &&
		(recovery.Actor.Validate() != nil || recovery.Actor.Executor != workexecution.Agent ||
			recovery.ExecutorRevision <= observation.Intent.FenceRevision ||
			recovery.ObservationRevision <= max(recovery.ExecutorRevision, observation.GrantRevision) ||
			recovery.DisconnectRetryRevision != 0 && (recovery.DisconnectRetryRevision <= observation.GrantRevision ||
				recovery.DisconnectRetryRevision >= recovery.ObservationRevision) ||
			recovery.ObservationEvidence.Validate() != nil || recovery.ObservationEvidence.ID != observation.Intent.Effect.Plan.ID) {
		return workexecution.Input{}, invalidPostgresReplication()
	}
	raw, err := json.Marshal(observation)
	if err != nil || len(raw) > maximumPostgresReplicationProofBytes {
		return workexecution.Input{}, invalidPostgresReplication()
	}
	return postgresReplicationReference(observation.Intent.Effect.Plan.ID, raw), nil
}

// ValidRecoveredIsolation checks the positive chronology of a late isolation
// receipt. The Controller separately guards the exact stored evidence row.
func (observation PostgresReplicationWriterFenceObservation) ValidRecoveredIsolation(original workexecution.Attempt,
	grant PostgresReplicationWriterFenceGrant, isolationRevision int64,
) bool {
	recovery := observation.Recovery
	proof, err := observation.Reference()
	afterGrant := !observation.ObservedAt.Before(grant.ExpiresAt) && recovery.ExecutorRevision > grant.Revision
	if grant.Recovery != (PostgresReplicationWriterFenceGrantRecovery{}) {
		if !grant.ValidRecovery(original) {
			return false
		}
		afterGrant = !observation.ObservedAt.Before(grant.ExpiresAt) ||
			recovery.Actor == grant.Recovery.Actor && recovery.ExecutorRevision == grant.Recovery.ExecutorRevision &&
				!observation.ObservedAt.Before(grant.AdmittedAt)
	}
	return err == nil && recovery != (PostgresReplicationWriterIsolationRecovery{}) &&
		proof != recovery.ObservationEvidence && recovery.ObservationRevision < isolationRevision &&
		recovery.Actor.HostID == original.Executor.HostID && recovery.Actor.Generation > original.Executor.Generation &&
		grant.Replay && observation.GrantRevision == grant.Revision && observation.Intent == grant.Preflight.Intent &&
		afterGrant && !observation.ObservedAt.Before(original.Deadline)
}
