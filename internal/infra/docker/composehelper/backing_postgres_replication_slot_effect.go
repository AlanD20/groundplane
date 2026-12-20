package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

type postgresReplicationPhysicalSlot struct {
	Name        string
	RestartLSN  string
	WALStatus   string
	SafeWALSize int64
}

type postgresReplicationSlotObservation struct {
	Source       postgres16protocol.ReplicationIdentity
	WALKeepLimit int64
	ObservedAt   time.Time
	Slot         *postgresReplicationPhysicalSlot
}

type postgresReplicationSlotEffects struct {
	inspect func(context.Context) (postgresReplicationSlotObservation, error)
	create  func(context.Context) error
}

func preparePostgresReplicationSlot(
	ctx context.Context,
	attempt workexecution.Attempt,
	intent PostgresReplicationSlotIntent,
	admit AdmitPostgresReplicationSlot,
	effects postgresReplicationSlotEffects,
) (PostgresReplicationSlotReceipt, error) {
	var zero PostgresReplicationSlotReceipt
	before, err := effects.inspect(ctx)
	if err != nil {
		return zero, err
	}
	if before.Slot != nil || !before.valid(attempt, intent) {
		return zero, invalidReplicationProbe()
	}
	preflight := PostgresReplicationSlotPreflight{
		Intent:       intent,
		Source:       before.Source,
		ObservedAt:   before.ObservedAt,
		WALKeepLimit: before.WALKeepLimit,
		SlotAbsent:   true,
	}
	grant, err := admit(ctx, preflight)
	if err != nil {
		return zero, err
	}
	if grant.Replay || grant.Preflight != preflight || !validPostgresReplicationSlotGrant(attempt, intent, grant) {
		return zero, invalidReplicationProbe()
	}
	current, err := effects.inspect(ctx)
	if err != nil {
		return zero, err
	}
	if current.Slot != nil || !current.matches(attempt, grant) {
		return zero, invalidReplicationProbe()
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	// A dispatched command may have succeeded despite a lost response. Only
	// positive native readback can settle it. Neither this path nor replay
	// issues a second create after the action is admitted.
	_ = effects.create(ctx)
	return readPostgresReplicationSlotReceipt(ctx, attempt, grant, effects)
}

func reconcilePostgresReplicationSlot(
	ctx context.Context,
	attempt workexecution.Attempt,
	intent PostgresReplicationSlotIntent,
	grant PostgresReplicationSlotGrant,
	effects postgresReplicationSlotEffects,
) (PostgresReplicationSlotReceipt, error) {
	if !grant.Replay || !validPostgresReplicationSlotGrant(attempt, intent, grant) {
		return PostgresReplicationSlotReceipt{}, invalidReplicationProbe()
	}
	return readPostgresReplicationSlotReceipt(ctx, attempt, grant, effects)
}

func readPostgresReplicationSlotReceipt(
	ctx context.Context,
	attempt workexecution.Attempt,
	grant PostgresReplicationSlotGrant,
	effects postgresReplicationSlotEffects,
) (PostgresReplicationSlotReceipt, error) {
	if err := ctx.Err(); err != nil {
		return PostgresReplicationSlotReceipt{}, err
	}
	observed, err := effects.inspect(ctx)
	if err != nil {
		return PostgresReplicationSlotReceipt{}, err
	}
	slot := observed.Slot
	if !observed.matches(attempt, grant) || slot == nil || slot.Name != grant.Preflight.Intent.Slot {
		return PostgresReplicationSlotReceipt{}, invalidReplicationProbe()
	}
	receipt := PostgresReplicationSlotReceipt{
		Intent:        grant.Preflight.Intent,
		GrantRevision: grant.Revision,
		Source:        observed.Source,
		RestartLSN:    slot.RestartLSN,
		WALKeepLimit:  observed.WALKeepLimit,
		WALStatus:     slot.WALStatus,
		SafeWALBytes:  slot.SafeWALSize,
		Inactive:      true,
		ObservedAt:    observed.ObservedAt,
	}
	if err := receipt.Validate(grant); err != nil {
		return PostgresReplicationSlotReceipt{}, err
	}
	return receipt, nil
}

func (observed postgresReplicationSlotObservation) valid(
	attempt workexecution.Attempt,
	intent PostgresReplicationSlotIntent,
) bool {
	return slotObservationTime(attempt, observed.ObservedAt) && observed.Source.Validate() == nil &&
		observed.WALKeepLimit > 0 && observed.WALKeepLimit <= intent.MaximumRetainedWALBytes
}

func (observed postgresReplicationSlotObservation) matches(
	attempt workexecution.Attempt,
	grant PostgresReplicationSlotGrant,
) bool {
	preflight := grant.Preflight
	current, _ := postgres16protocol.ParseWALLSN(observed.Source.FlushLSN)
	baseline, _ := postgres16protocol.ParseWALLSN(preflight.Source.FlushLSN)
	return observed.valid(attempt, preflight.Intent) && !observed.ObservedAt.Before(grant.AdmittedAt) &&
		samePostgresReplicationLineage(observed.Source, preflight.Source) && current >= baseline &&
		observed.WALKeepLimit == preflight.WALKeepLimit
}

func validPostgresReplicationSlotGrant(
	attempt workexecution.Attempt,
	intent PostgresReplicationSlotIntent,
	grant PostgresReplicationSlotGrant,
) bool {
	preflight := grant.Preflight
	return preflight.Intent == intent && preflight.SlotAbsent && grant.Revision > 0 &&
		preflight.Source.Validate() == nil &&
		slotObservationTime(attempt, preflight.ObservedAt) &&
		slotObservationTime(attempt, grant.AdmittedAt) &&
		!grant.AdmittedAt.Before(preflight.ObservedAt) &&
		preflight.WALKeepLimit > 0 &&
		preflight.WALKeepLimit <= intent.MaximumRetainedWALBytes
}

func slotObservationTime(attempt workexecution.Attempt, at time.Time) bool {
	return attempt.StartedAt != nil && !at.Before(*attempt.StartedAt) && at.Before(attempt.Deadline) &&
		!at.After(time.Now())
}

func samePostgresReplicationLineage(left, right postgres16protocol.ReplicationIdentity) bool {
	return left.SystemID == right.SystemID && left.Timeline == right.Timeline
}
