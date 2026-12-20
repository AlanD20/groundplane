package composehelper

import (
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

type PostgresReplicationStandbyAuthority struct {
	Preparation         backingchange.PostgresReplicationStandbyPreparation
	PreparationRevision int64
	Seed                backingchange.PostgresReplicationSeedReceipt
	SeedEvidence        workexecution.Input
	SeedReceiptRevision int64
}

// OpenPostgresReplicationStandbyPreparation projects the committed private
// preparation onto the existing physical Start/Observe driver. Its caller
// must obtain the authority over the authenticated Agent stream and must
// still provide fresh local file, network and execution-claim rechecks.
func OpenPostgresReplicationStandbyPreparation(
	scope PostgresReplicationSlotInput,
	slot backingchange.PostgresReplicationSlotReceipt,
	authority PostgresReplicationStandbyAuthority,
) (PostgresReplicationStandbyInput, error) {
	var zero PostgresReplicationStandbyInput
	intent, err := scope.intent()
	private := authority.Preparation
	pin := backingchange.PostgresReplicationRuntimePin{Target: scope.Source.Target, ConfigHash: scope.Source.ConfigHash,
		Storage: backingchange.PostgresStorageIdentity(scope.Source.Data)}
	if err != nil || private.Validate() != nil || private.Plan != scope.Attempt.Input || private.Source != pin ||
		slot.Intent != intent ||
		private.Seed != authority.SeedEvidence ||
		private.SeedReceiptRevision != authority.SeedReceiptRevision ||
		authority.PreparationRevision <= authority.SeedReceiptRevision ||
		private.ObservedAt.Before(authority.Seed.ObservedAt) ||
		!private.ObservedAt.Before(scope.Attempt.Deadline) ||
		!samePostgresReplicationLineage(private.SourceIdentity, slot.Source) {
		return zero, invalidReplicationProbe()
	}
	sourceFlush, err := postgres16protocol.ParseWALLSN(slot.Source.FlushLSN)
	preparedFlush, preparedErr := postgres16protocol.ParseWALLSN(private.SourceIdentity.FlushLSN)
	if err != nil || preparedErr != nil || preparedFlush < sourceFlush {
		return zero, invalidReplicationProbe()
	}
	input := PostgresReplicationStandbyInput{
		Scope:                   scope,
		SlotReceipt:             slot,
		Seed:                    authority.Seed,
		SeedReceiptRevision:     authority.SeedReceiptRevision,
		ProtectedAccessRevision: authority.PreparationRevision,
		ProtectedAccess:         private.ProtectedAccess,
		ContainerID:             private.ContainerID,
		ImageReference:          private.ImageReference,
		ImageID:                 private.ImageID,
		Network:                 private.Network,
		NetworkID:               private.NetworkID,
		SourceEndpointID:        private.SourceEndpointID,
		SourceAddress:           private.SourceAddress,
		StandbyAddress:          private.StandbyAddress,
	}
	if !input.valid() {
		return zero, invalidReplicationProbe()
	}
	return input, nil
}
