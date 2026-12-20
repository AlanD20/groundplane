package composehelper

import (
	"context"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresReplicationSlotRecoveryInput struct {
	PostgresReplicationBridgeAttachRecoveryInput
	Slot backingchange.PostgresReplicationSlotRecovery
}

// ObserveInterruptedPostgresReplicationSlot classifies only the original
// task's slot after its dispatch window. It does not create, drop, or advance
// the slot, and cannot produce a forward seed receipt.
func ObserveInterruptedPostgresReplicationSlot(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationSlotRecoveryInput,
) (_ backingchange.PostgresReplicationSlotRecoveryObservation, resultErr error) {
	var zero backingchange.PostgresReplicationSlotRecoveryObservation
	if ctx == nil {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	observe, closeProbe, err := openInterruptedPostgresReplicationSlot(commands, input)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := closeProbe(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	return observe(ctx)
}

type observeInterruptedPostgresSlot func(context.Context) (backingchange.PostgresReplicationSlotRecoveryObservation, error)

func openInterruptedPostgresReplicationSlot(commands runner.Runner, input PostgresReplicationSlotRecoveryInput,
) (observeInterruptedPostgresSlot, func() error, error) {
	name, err := input.open(time.Now().UTC())
	if commands == nil || err != nil {
		return nil, nil, invalidReplicationProbe()
	}
	executor, err := backingfence.New(input.Spec.Scope.VolumeRoot)
	if err != nil {
		return nil, nil, err
	}
	// A replacement Agent may discover a new primary boot after a host restart.
	// Pin that boot and both endpoint sets across the SQL probes and dispatch.
	var pinned PostgresReplicationBridgeAttachObservation
	verify := func(ctx context.Context) error {
		current, err := observeInterruptedPostgresBridgeAttach(
			ctx,
			commands,
			input.PostgresReplicationBridgeAttachRecoveryInput,
			name,
			executor.Inspect,
		)
		if err != nil {
			return err
		}
		current.ObservedAt = time.Time{}
		if pinned != (PostgresReplicationBridgeAttachObservation{}) && pinned != current {
			return invalidReplicationProbe()
		}
		pinned = current
		return nil
	}
	return func(ctx context.Context) (backingchange.PostgresReplicationSlotRecoveryObservation, error) {
		return observeInterruptedPostgresReplicationSlot(ctx, commands, input, verify)
	}, executor.Close, nil
}

func (input PostgresReplicationSlotRecoveryInput) open(now time.Time) (string, error) {
	name, err := input.openAttachRecovery(now)
	scope := input.Spec.Scope
	intent, intentErr := scope.intent()
	grant, receipt := input.Slot.Grant, input.Slot.Receipt
	if err != nil || intentErr != nil || now.Before(scope.Attempt.Deadline) || input.AttachedReceiptRevision <= 0 ||
		input.Slot.Validate() != nil || grant.Revision <= input.AttachedReceiptRevision || !validReplicationSlot(intent.Slot) ||
		grant.Preflight.ObservedAt.Before(input.Attached.ObservedAt) ||
		!validPostgresReplicationSlotGrant(scope.Attempt, intent, grant) ||
		grant.Preflight.ObservedAt.Location() != time.UTC || grant.AdmittedAt.Location() != time.UTC ||
		input.Slot.ReceiptRevision > 0 &&
			(receipt.ObservedAt.Location() != time.UTC || !receipt.ObservedAt.Before(scope.Attempt.Deadline)) {
		return "", invalidReplicationProbe()
	}
	return name, nil
}

type interruptedPostgresPhysicalSlot struct {
	Present    bool
	RestartLSN string
	WALStatus  string
}

func observeInterruptedPostgresReplicationSlot(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationSlotRecoveryInput,
	verify func(context.Context) error,
) (backingchange.PostgresReplicationSlotRecoveryObservation, error) {
	var zero backingchange.PostgresReplicationSlotRecoveryObservation
	if err := verify(ctx); err != nil {
		return zero, err
	}
	grant, deadline := input.Slot.Grant, input.Spec.Scope.Attempt.Deadline
	id, intent := input.Spec.Scope.Source.Target.ContainerID, grant.Preflight.Intent
	query := func(ctx context.Context, id string, kind replicationQuery) ([]byte, error) {
		return runPostgresReplicationQuery(ctx, commands, id, kind)
	}
	before, err := replicationIdentity(ctx, query, id)
	if err != nil {
		return zero, err
	}
	slot, err := readInterruptedPostgresReplicationSlot(ctx, commands, id, intent.Slot)
	if err != nil {
		return zero, err
	}
	latest, err := readInterruptedPostgresReplicationSlot(ctx, commands, id, intent.Slot)
	if err != nil {
		return zero, err
	}
	if latest != slot {
		return zero, invalidReplicationProbe()
	}
	after, err := replicationIdentity(ctx, query, id)
	if err != nil {
		return zero, err
	}
	if err := verify(ctx); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	observed := backingchange.PostgresReplicationSlotRecoveryObservation{
		Intent: intent, GrantRevision: grant.Revision, ReceiptRevision: input.Slot.ReceiptRevision,
		Source: after, ObservedAt: time.Now().UTC(), Absent: !slot.Present, Inactive: slot.Present,
		RestartLSN: slot.RestartLSN, WALStatus: slot.WALStatus,
	}
	earliest := observed
	earliest.Source = before
	beforeFlush, _ := postgres16protocol.ParseWALLSN(before.FlushLSN)
	afterFlush, _ := postgres16protocol.ParseWALLSN(after.FlushLSN)
	if afterFlush < beforeFlush || earliest.Validate(input.Slot, deadline) != nil ||
		observed.Validate(input.Slot, deadline) != nil {
		return zero, invalidReplicationProbe()
	}
	return observed, nil
}

func readInterruptedPostgresReplicationSlot(ctx context.Context, commands runner.Runner, id, name string,
) (interruptedPostgresPhysicalSlot, error) {
	var zero interruptedPostgresPhysicalSlot
	if !validReplicationSlot(name) {
		return zero, invalidReplicationProbe()
	}
	// The creating session uses the approved slot as its application name.
	// Refuse any surviving session before using an absent or inactive result.
	sql := `SELECT CASE
			WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity WHERE application_name = '` + name + `') THEN 'busy'
			WHEN slot_name IS NULL THEN 'absent' ELSE 'present' END,
			slot_name, slot_type, temporary, active, restart_lsn, wal_status
		FROM (VALUES (1)) AS recovery(probe)
		LEFT JOIN pg_catalog.pg_replication_slots ON slot_name = '` + name + `'`
	raw, err := runPostgresSlotSQL(ctx, commands, id, sql, true)
	if err != nil {
		return zero, err
	}
	defer clear(raw)
	row, ok := strings.CutSuffix(string(raw), "\n")
	if !ok || strings.ContainsAny(row, "\r\n\x00") {
		return zero, invalidReplicationProbe()
	}
	fields := strings.Split(row, "|")
	if len(fields) != 7 {
		return zero, invalidReplicationProbe()
	}
	switch {
	case row == "absent||||||":
		return zero, nil
	case fields[0] == "present" && fields[1] == name && fields[2] == "physical" && fields[3] == "f" && fields[4] == "f":
		return interruptedPostgresPhysicalSlot{Present: true, RestartLSN: fields[5], WALStatus: fields[6]}, nil
	default:
		return zero, invalidReplicationProbe()
	}
}
