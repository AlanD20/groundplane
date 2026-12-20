package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresReplicationSlotRetirementInput struct {
	PostgresReplicationSlotRecoveryInput
	Observed            backingchange.PostgresReplicationSlotRecoveryObservation
	ObservationRevision int64
}

// AdmitPostgresReplicationSlotRetirement looks up a saved grant on nil input.
// A preflight request can authorize exactly one drop of the observed slot.
type AdmitPostgresReplicationSlotRetirement func(context.Context, *backingchange.PostgresReplicationSlotRetirementPreflight) (
	backingchange.PostgresReplicationSlotRetirementGrant, error,
)

// RetireInterruptedPostgresReplicationSlot drops only the admitted inactive
// slot on the original primary. It leaves the bridge and seed storage intact.
func RetireInterruptedPostgresReplicationSlot(ctx context.Context, commands runner.Runner,
	input PostgresReplicationSlotRetirementInput, admit AdmitPostgresReplicationSlotRetirement,
) (_ backingchange.PostgresReplicationSlotRetired, resultErr error) {
	var zero backingchange.PostgresReplicationSlotRetired
	if ctx == nil || admit == nil || ctx.Err() != nil {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	observe, closeProbe, err := openInterruptedPostgresReplicationSlot(
		commands,
		input.PostgresReplicationSlotRecoveryInput,
	)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := closeProbe(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	return retireInterruptedPostgresReplicationSlot(
		ctx,
		input,
		admit,
		observe,
		func(ctx context.Context, grant backingchange.PostgresReplicationSlotRetirementGrant) error {
			return dropInterruptedPostgresReplicationSlot(
				ctx,
				commands,
				input.Spec.Scope.Source.Target.ContainerID,
				grant,
			)
		},
	)
}

func retireInterruptedPostgresReplicationSlot(
	ctx context.Context,
	input PostgresReplicationSlotRetirementInput,
	admit AdmitPostgresReplicationSlotRetirement,
	observe observeInterruptedPostgresSlot,
	drop func(context.Context, backingchange.PostgresReplicationSlotRetirementGrant) error,
) (backingchange.PostgresReplicationSlotRetired, error) {
	var zero backingchange.PostgresReplicationSlotRetired
	anchor, revision := input.Observed, input.ObservationRevision
	if anchor.Absent || anchor.Validate(input.Slot, input.Spec.Scope.Attempt.Deadline) != nil ||
		revision <= anchor.GrantRevision || revision <= anchor.ReceiptRevision || anchor.ObservedAt.After(time.Now()) {
		return zero, invalidReplicationProbe()
	}
	grant, err := admit(ctx, nil)
	if err != nil {
		return zero, err
	}
	validateGrant := func(grant backingchange.PostgresReplicationSlotRetirementGrant) bool {
		return grant.Validate(anchor, revision, input.Slot, input.Spec.Scope.Attempt.Executor, input.Actor) == nil &&
			!grant.AdmittedAt.After(time.Now())
	}
	var dispatchErr error
	if grant == (backingchange.PostgresReplicationSlotRetirementGrant{}) {
		observed, err := observe(ctx)
		if err != nil {
			return zero, err
		}
		before := backingchange.PostgresReplicationSlotRetirementPreflight{
			Observed:            observed,
			ObservationRevision: revision,
		}
		if err := before.Validate(anchor, revision, input.Slot); err != nil {
			return zero, err
		}
		grant, err = admit(ctx, &before)
		if err != nil {
			return zero, err
		}
		if !validateGrant(grant) || grant.Preflight != before {
			return zero, invalidReplicationProbe()
		}
		if !grant.Replay {
			dispatchErr, err = dispatchInterruptedPostgresSlotDrop(ctx, grant, observe, drop)
			if err != nil {
				return zero, err
			}
		}
	} else if !grant.Replay || !validateGrant(grant) {
		return zero, invalidReplicationProbe()
	}
	observed, err := observe(ctx)
	if err != nil {
		return zero, errs.WrapJoined(errs.KindRequestFailed, dispatchErr, err)
	}
	retired := backingchange.PostgresReplicationSlotRetired{
		Observed:      observed,
		GrantRevision: grant.Revision,
		Actor:         input.Actor,
	}
	if err := retired.Validate(grant, input.Slot, input.Actor); err != nil {
		return zero, errs.WrapJoined(errs.KindRequestFailed, dispatchErr, err)
	}
	return retired, ctx.Err()
}

func dispatchInterruptedPostgresSlotDrop(
	ctx context.Context,
	grant backingchange.PostgresReplicationSlotRetirementGrant,
	observe observeInterruptedPostgresSlot,
	drop func(context.Context, backingchange.PostgresReplicationSlotRetirementGrant) error,
) (dispatchErr, preflightErr error) {
	dispatch, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
	defer cancel()
	current, err := observe(dispatch)
	if err != nil {
		return nil, err
	}
	before := grant.Preflight.Observed
	beforeFlush, _ := postgres16protocol.ParseWALLSN(before.Source.FlushLSN)
	currentFlush, _ := postgres16protocol.ParseWALLSN(current.Source.FlushLSN)
	observedAt := current.ObservedAt
	current.Source.FlushLSN, current.ObservedAt = before.Source.FlushLSN, before.ObservedAt
	if current != before || currentFlush < beforeFlush || observedAt.Before(grant.AdmittedAt) ||
		!observedAt.Before(grant.ExpiresAt) || dispatch.Err() != nil {
		return nil, invalidReplicationProbe()
	}
	return drop(dispatch, grant), nil
}

func dropInterruptedPostgresReplicationSlot(ctx context.Context, commands runner.Runner, containerID string,
	grant backingchange.PostgresReplicationSlotRetirementGrant,
) error {
	before := grant.Preflight.Observed
	slot := before.Intent.Slot
	startsBefore := grant.ExpiresAt.Add(-postgresReplicationSlotStatementTimeout).UTC().Truncate(time.Microsecond)
	if grant.Replay || !validReplicationSlot(slot) || !time.Now().Before(startsBefore) || before.Absent ||
		!before.Inactive {
		return invalidReplicationProbe()
	}
	switch before.WALStatus {
	case "reserved", "extended", "unreserved", "lost":
	default:
		return invalidReplicationProbe()
	}
	restart := "restart_lsn IS NULL"
	if before.RestartLSN != "" {
		if _, err := postgres16protocol.ParseWALLSN(before.RestartLSN); err != nil {
			return invalidReplicationProbe()
		}
		restart = "restart_lsn = '" + before.RestartLSN + "'::pg_lsn"
	} else if before.WALStatus != "lost" {
		return invalidReplicationProbe()
	}
	// A Docker exec accepted just before expiry can launch late. PostgreSQL's
	// clock and the materialized eligible row independently bound the drop.
	sql := `WITH eligible AS MATERIALIZED (
		SELECT slot_name FROM pg_catalog.pg_replication_slots
		WHERE slot_name = '` + slot + `' AND slot_type = 'physical' AND NOT temporary AND NOT active
		  AND wal_status = '` + before.WALStatus + `' AND ` + restart + `
		  AND pg_catalog.clock_timestamp() < '` + startsBefore.Format(time.RFC3339Nano) + `'::timestamptz
		  AND NOT pg_catalog.pg_is_in_recovery()
		  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity
		    WHERE application_name = '` + slot + `' AND pid <> pg_catalog.pg_backend_pid())
		), dropped AS MATERIALIZED (
		  SELECT pg_catalog.pg_drop_replication_slot(slot_name) FROM eligible
		)
		SELECT 'dropped' FROM dropped`
	raw, err := runNamedPostgresReplicationSQL(ctx, commands, containerID, sql, false, 2*1024, slot)
	defer clear(raw)
	if err != nil {
		return err
	}
	if string(raw) != "dropped\n" {
		return invalidReplicationProbe()
	}
	return nil
}
