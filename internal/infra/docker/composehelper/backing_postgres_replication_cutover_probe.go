package composehelper

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func (input PostgresReplicationCutoverProbe) open(step backingchange.Step) (postgresReplicationPair, error) {
	var zero postgresReplicationPair
	standby, verified := input.Standby, input.Verified
	generation, err := verified.Generation()
	network, networkErr := networkname.New(standby.Network)
	if err != nil || networkErr != nil || !standby.valid() || input.ConfirmStandby == nil ||
		input.Cutover.Validate(standby.Scope.Plan) != nil || input.Cutover.Pending == nil ||
		input.Cutover.Pending.Step != step || len(input.Cutover.Receipts) == 0 {
		return zero, invalidReplicationProbe()
	}
	receipt := input.Cutover.Receipts[0]
	if receipt.Effect != *standby.Scope.Cutover.Pending || receipt.Proof != verified.ObservationEvidence ||
		receipt.Observed != generation || receipt.Effect.CandidateInput != verified.CandidateInput ||
		!matchesVerifiedPostgresStandby(standby, verified) {
		return zero, invalidReplicationProbe()
	}
	source := standby.Scope.Source
	source.EndpointID, source.Address = standby.SourceEndpointID, standby.SourceAddress
	return postgresReplicationPair{Plan: standby.Scope.Plan, Cutover: input.Cutover, Network: network,
		NetworkID: standby.NetworkID, Slot: verified.Slot, Source: source, SourceFloor: verified.SourceFloor,
		Candidate: PostgresReplicationRuntime{Generation: generation,
			Target:     backingchange.FenceTarget{ContainerID: standby.ContainerID},
			EndpointID: verified.Observation.EndpointID, Address: verified.Observation.Address}}, nil
}

func matchesVerifiedPostgresStandby(
	standby PostgresReplicationStandbyInput,
	verified backingchange.PostgresReplicationVerifiedStandby,
) bool {
	preparation, created := verified.Preparation, verified.Created
	source, seed := standby.Scope.Source, standby.Seed
	sourcePin := backingchange.PostgresReplicationRuntimePin{Target: source.Target, ConfigHash: source.ConfigHash,
		Storage: backingchange.PostgresStorageIdentity(source.Data)}
	return verified.AttemptID == standby.Scope.Attempt.ID &&
		verified.Slot == standby.SlotReceipt.Intent.Slot && verified.SourceFloor == standby.SlotReceipt.Source &&
		preparation.Plan == standby.Scope.Attempt.Input && preparation.Source == sourcePin &&
		preparation.ProtectedAccess == standby.ProtectedAccess && preparation.SeedReceiptRevision == standby.SeedReceiptRevision &&
		verified.CreatedRevision == standby.ProtectedAccessRevision &&
		preparation.SourceEndpointID == standby.SourceEndpointID && preparation.SourceAddress == standby.SourceAddress &&
		preparation.Network == standby.Network && preparation.NetworkID == standby.NetworkID &&
		created.ContainerID == standby.ContainerID && created.Placement.ImageID == standby.ImageID &&
		created.Placement.ImageReference == standby.ImageReference && created.Placement.Address == standby.StandbyAddress &&
		created.Placement.StageVolume == seed.Launch.StageVolume && created.Placement.StageStorage == seed.Launch.StageStorage &&
		created.Placement.DataStorage == seed.Data && created.Placement.ManifestSHA256 == seed.ManifestSHA256
}

func (input PostgresReplicationCutoverProbe) attest(
	ctx context.Context,
	commands runner.Runner,
	pair postgresReplicationPair,
	inspectSource func(context.Context, backingchange.FenceTarget) (backingfence.Observation, error),
) error {
	standby, saved := input.Standby, input.Verified.Observation
	runtime, err := inspectPrivatePostgresStandby(ctx, commands, standby)
	if err != nil || !runtime.running() || !runtime.CreatedAt.Equal(input.Verified.Created.CreatedAt) ||
		!runtime.StartedAt.Equal(saved.StartedAt) ||
		runtime.Endpoint != (privatePostgresStandbyEndpoint{NetworkID: saved.NetworkID, EndpointID: saved.EndpointID, Address: saved.Address}) {
		return invalidReplicationProbe()
	}
	if err := input.ConfirmStandby(ctx, standby, input.Verified.Created.Placement); err != nil {
		return err
	}
	if err := attestPostgresSlotSourceWithSeed(ctx, commands, standby.Scope, inspectSource, standby.Seed.Launch.HelperContainerID); err != nil {
		return err
	}
	if err := inspectPostgresReplicationSourceEndpoint(ctx, commands, pair.Source, pair.Network, pair.NetworkID); err != nil {
		return err
	}
	return inspectPostgresStandbyBridge(ctx, commands, pair, false)
}
