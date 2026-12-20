package composehelper

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestInterruptedPostgresReplicationSlotDropsOnlyWithFreshAuthority(t *testing.T) {
	for _, tt := range []struct {
		name        string
		replay      bool
		remains     bool
		changed     bool
		drift       bool
		newerActor  bool
		wantEffects int
		wantSuccess bool
	}{
		{name: "lost drop reply with confirmed absence", wantEffects: 1, wantSuccess: true},
		{name: "lost drop reply without confirmed absence", remains: true, wantEffects: 1},
		{name: "slot status changed after grant", changed: true},
		{name: "substituted grant preflight", drift: true},
		{name: "replay observes absence only", replay: true, wantSuccess: true},
		{name: "newer Agent reobserves expired grant", replay: true, newerActor: true, wantSuccess: true},
		{name: "replay never removes present slot", replay: true, remains: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			recovery := postgresReplicationSlotRecoveryFixture(t)
			slot := recovery.Slot
			anchor := backingchange.PostgresReplicationSlotRecoveryObservation{
				Intent: slot.Grant.Preflight.Intent, GrantRevision: slot.Grant.Revision, ReceiptRevision: slot.ReceiptRevision,
				Source: slot.Receipt.Source, RestartLSN: slot.Receipt.RestartLSN, WALStatus: "reserved",
				ObservedAt: time.Now().UTC().Add(-5 * time.Second), Inactive: true,
			}
			input := PostgresReplicationSlotRetirementInput{
				PostgresReplicationSlotRecoveryInput: recovery,
				Observed:                             anchor,
				ObservationRevision:                  48,
			}
			if tt.newerActor {
				input.Actor.Generation++
			}
			calls, present, granted := 0, !tt.replay || tt.remains, false
			admit := func(_ context.Context, request *backingchange.PostgresReplicationSlotRetirementPreflight) (
				backingchange.PostgresReplicationSlotRetirementGrant, error,
			) {
				if !tt.replay && request == nil {
					return backingchange.PostgresReplicationSlotRetirementGrant{}, nil
				}
				now := time.Now().UTC()
				saved := backingchange.PostgresReplicationSlotRetirementPreflight{
					Observed:            anchor,
					ObservationRevision: input.ObservationRevision,
				}
				if tt.replay {
					now = anchor.ObservedAt.Add(time.Second)
				} else {
					saved = *request
				}
				if tt.drift {
					saved.Observed.WALStatus = "extended"
				}
				granted = true
				return backingchange.PostgresReplicationSlotRetirementGrant{Preflight: saved, Actor: recovery.Actor,
					Revision: 49, AdmittedAt: now, ExpiresAt: now.Add(time.Second), Replay: tt.replay}, nil
			}
			observe := func(context.Context) (backingchange.PostgresReplicationSlotRecoveryObservation, error) {
				observed := anchor
				observed.ObservedAt = time.Now().UTC()
				if granted {
					observed.Source.FlushLSN = "0/70"
				}
				if granted && tt.changed {
					observed.WALStatus = "extended"
				}
				if !present {
					observed.Absent, observed.Inactive = true, false
					observed.RestartLSN, observed.WALStatus = "", ""
				}
				return observed, nil
			}
			result, err := retireInterruptedPostgresReplicationSlot(t.Context(), input, admit, observe,
				func(_ context.Context, grant backingchange.PostgresReplicationSlotRetirementGrant) error {
					if !granted || grant.Replay {
						t.Fatal("drop ran without fresh durable authority")
					}
					calls++
					present = tt.remains
					return errors.New("Docker reply was lost")
				})
			if (err == nil) != tt.wantSuccess || calls != tt.wantEffects ||
				tt.wantSuccess &&
					(!result.Observed.Absent || result.GrantRevision != 49 || result.Actor != input.Actor) {
				t.Fatalf("unexpected slot retirement: calls=%d result=%+v err=%v", calls, result, err)
			}
		})
	}
}

func TestInterruptedPostgresReplicationSlotDropUsesExactSQL(t *testing.T) {
	input := postgresReplicationSlotRecoveryFixture(t)
	target, slot := input.Spec.Scope.Source.Target.ContainerID, input.Slot.Receipt.Intent.Slot
	grant := backingchange.PostgresReplicationSlotRetirementGrant{ExpiresAt: time.Now().UTC().Add(10 * time.Second),
		Preflight: backingchange.PostgresReplicationSlotRetirementPreflight{
			Observed: backingchange.PostgresReplicationSlotRecoveryObservation{
				Intent: input.Slot.Receipt.Intent, Inactive: true, WALStatus: "lost",
			},
		}}
	calls := 0
	commands := runner.NewFake()
	commands.RunFunc = func(_ context.Context, call runner.RunCmdOpts) (runner.Result, error) {
		calls++
		query := call.Args[len(call.Args)-1]
		if !slices.Contains(call.Args, target) || !slices.Contains(call.Args, "--env=PGAPPNAME="+slot) {
			t.Fatalf("drop did not use the exact source identity: %v", call.Args)
		}
		cutoff := grant.ExpiresAt.Add(-postgresReplicationSlotStatementTimeout).
			Truncate(time.Microsecond).
			Format(time.RFC3339Nano)
		for _, required := range []string{"WITH eligible AS MATERIALIZED", "slot_name = '" + slot + "'", "'physical' AND NOT temporary AND NOT active",
			"wal_status = 'lost' AND restart_lsn IS NULL", "clock_timestamp() < '" + cutoff + "'::timestamptz", "NOT pg_catalog.pg_is_in_recovery()",
			"application_name = '" + slot + "' AND pid <> pg_catalog.pg_backend_pid()", "pg_drop_replication_slot(slot_name) FROM eligible"} {
			if !strings.Contains(query, required) {
				t.Fatalf("drop missed restriction %q", required)
			}
		}
		return runner.Result{Stdout: []byte("dropped\n")}, nil
	}
	if err := dropInterruptedPostgresReplicationSlot(t.Context(), commands, target, grant); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*backingchange.PostgresReplicationSlotRetirementGrant){
		func(bad *backingchange.PostgresReplicationSlotRetirementGrant) { bad.Replay = true },
		func(bad *backingchange.PostgresReplicationSlotRetirementGrant) { bad.ExpiresAt = time.Now().UTC() },
		func(bad *backingchange.PostgresReplicationSlotRetirementGrant) {
			bad.Preflight.Observed.Intent.Slot = "gp_'unsafe"
		},
		func(bad *backingchange.PostgresReplicationSlotRetirementGrant) {
			bad.Preflight.Observed.RestartLSN = "0/60'unsafe"
		},
	} {
		bad := grant
		mutate(&bad)
		if err := dropInterruptedPostgresReplicationSlot(t.Context(), commands, target, bad); err == nil {
			t.Fatal("unsafe SQL drop was admitted")
		}
	}
	if calls != 1 {
		t.Fatal("unsafe slot retirement reached Docker")
	}
}
