package composehelper

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ConfirmPostgresReplicationSeedSlot freshly reopens the existing source and
// an inactive physical slot before or after a seed. It performs no SQL write
// and does not provide any new seed launch authority.
func ConfirmPostgresReplicationSeedSlot(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresReplicationSlotInput,
	receipt backingchange.PostgresReplicationSlotReceipt,
	seedWorkerID string,
) (resultErr error) {
	intent, err := input.intent()
	if err != nil || ctx == nil || taskRunner == nil || receipt.Intent != intent || receipt.GrantRevision <= 0 ||
		receipt.Source.Validate() != nil || !receipt.Inactive || receipt.SafeWALBytes <= 0 ||
		receipt.WALKeepLimit <= 0 || receipt.WALKeepLimit > intent.MaximumRetainedWALBytes {
		return invalidReplicationProbe()
	}
	ctx, cancel := context.WithDeadline(ctx, input.Attempt.Deadline)
	defer cancel()
	executor, err := backingfence.New(input.VolumeRoot)
	if err != nil {
		return err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	seen, err := observePostgresReplicationSlot(ctx, taskRunner, input.Source.Target.ContainerID, intent.Slot,
		func(ctx context.Context) error {
			return attestPostgresSlotSourceWithSeed(ctx, taskRunner, input, executor.Inspect, seedWorkerID)
		})
	if err != nil {
		return err
	}
	if !matchesPostgresReplicationSeedSlot(receipt, seen) {
		return invalidReplicationProbe()
	}
	return nil
}

func matchesPostgresReplicationSeedSlot(
	receipt backingchange.PostgresReplicationSlotReceipt,
	seen postgresReplicationSlotObservation,
) bool {
	slot := seen.Slot
	if slot == nil || slot.Name != receipt.Intent.Slot || slot.SafeWALSize <= 0 ||
		slot.WALStatus != "reserved" && slot.WALStatus != "extended" ||
		seen.WALKeepLimit != receipt.WALKeepLimit || seen.Source.Validate() != nil ||
		!samePostgresReplicationLineage(seen.Source, receipt.Source) || seen.ObservedAt.Before(receipt.ObservedAt) {
		return false
	}
	oldStart, oldErr := postgres16protocol.ParseWALLSN(receipt.RestartLSN)
	currentStart, currentErr := postgres16protocol.ParseWALLSN(slot.RestartLSN)
	oldFlush, _ := postgres16protocol.ParseWALLSN(receipt.Source.FlushLSN)
	currentFlush, _ := postgres16protocol.ParseWALLSN(seen.Source.FlushLSN)
	return oldErr == nil && currentErr == nil && currentStart >= oldStart && currentStart <= currentFlush &&
		currentFlush >= oldFlush
}
