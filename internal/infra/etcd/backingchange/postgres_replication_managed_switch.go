package backingchange

import (
	"context"
	"encoding/hex"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (repository *Repository) readManagedPostgresReplicationSwitchGuards(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	authority change.ManagedEndpointAuthority,
	effect change.Effect,
	at time.Time,
) ([]keyvalue.Condition, error) {
	active, err := repository.readPostgresReplicationEnabledServing(ctx, ref, revision, loaded, at)
	if err != nil {
		return nil, err
	}
	runtime, runtimeGuards, err := repository.readPostgresReplicationRuntimeInput(ctx, ref, revision, loaded)
	if err != nil {
		return nil, err
	}
	if err := validateManagedPostgresReplicationSwitch(active, runtime, authority, effect); err != nil {
		return nil, err
	}
	return JoinPostgresCredentialReadConditions(active.Change.Conditions, runtimeGuards)
}

func validateManagedPostgresReplicationSwitch(
	active PreparedPostgresReplicationEnableCandidate,
	runtime *agentpb.BackingInstanceRuntime,
	authority change.ManagedEndpointAuthority,
	effect change.Effect,
) error {
	candidate := active.Created.Candidate
	compose := runtime.GetCompose()
	serving, err := candidate.Generation()
	if err != nil || active.ReplayRevision <= 0 ||
		active.Receipt.Effect.Step != change.EnableCandidate || active.Receipt.Effect.Plan != authority.Plan ||
		active.Receipt.Observed != serving || effect.Target != serving || effect.After != active.Receipt.Proof ||
		candidate.Input != authority.CandidateInput || candidate.DataVolumeID != authority.CandidateVolumeID ||
		candidate.ArtifactID != compose.GetArtifactId() || candidate.LocalImageID != "sha256:"+hex.EncodeToString(runtime.GetLocalImageIdSha256()) ||
		runtime.GetRenderGeneration() != authority.CandidateRenderGeneration || len(compose.GetServices()) != 1 ||
		compose.GetServices()[0].GetServiceId() != authority.CandidateServiceID ||
		compose.GetServices()[0].GetComposeName() != authority.CandidateComposeName ||
		candidate.ContainerID == authority.Proxy.ContainerID {
		return invalidManagedEndpointSwitch()
	}
	return executionplan.ValidateManagedPostgresCandidateNetwork(active.startedCandidate(), authority)
}

func (active PreparedPostgresReplicationEnableCandidate) startedCandidate() executionplan.StartedBackingPostgresCandidate {
	running := active.Started
	return executionplan.StartedBackingPostgresCandidate{
		Prepared:   active.Created.Candidate,
		StartedAt:  running.StartedAt,
		Network:    running.Network,
		NetworkID:  running.NetworkID,
		EndpointID: running.EndpointID,
		Address:    running.Address.String(),
	}
}
