package composehelper

import (
	"context"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestInterruptedPostgresReplicationSlotClassifiesOnlyExactInactiveSlot(t *testing.T) {
	input := postgresReplicationSlotRecoveryFixture(t)
	slot := input.Slot.Grant.Preflight.Intent.Slot
	const absent = "absent||||||\n"
	present := "present|" + slot + "|physical|f|f|0/60|reserved\n"
	for _, tt := range []struct {
		name        string
		row         string
		next        string
		after       string
		wantAbsent  bool
		wantStatus  string
		wantSuccess bool
	}{
		{name: "present usable", row: present, wantStatus: "reserved", wantSuccess: true},
		{name: "present unreserved", row: "present|" + slot + "|physical|f|f|0/60|unreserved\n", wantStatus: "unreserved", wantSuccess: true},
		{name: "lost clears restart LSN", row: "present|" + slot + "|physical|f|f||lost\n", wantStatus: "lost", wantSuccess: true},
		{name: "positive absence after saved receipt", row: absent, wantAbsent: true, wantSuccess: true},
		{name: "slot appears between samples", row: absent, next: present},
		{name: "in-flight create forbids absence", row: "busy||||||\n"},
		{name: "reappeared with different restart LSN", row: "present|" + slot + "|physical|f|f|0/61|reserved\n"},
		{name: "active slot", row: "present|" + slot + "|physical|f|t|0/60|reserved\n"},
		{name: "logical slot", row: "present|" + slot + "|logical|f|f|0/60|reserved\n"},
		{name: "temporary slot", row: "present|" + slot + "|physical|t|f|0/60|reserved\n"},
		{name: "foreign slot", row: "present|gp_other|physical|f|f|0/60|reserved\n"},
		{name: "ambiguous empty output"},
		{name: "source timeline changed", row: present, after: "82716354|4|0/70|\n"},
		{name: "live WAL moved backward", row: present, after: "82716354|3|0/65|\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			reads, identities, verifies := 0, 0, 0
			commands := runner.NewFake()
			commands.RunFunc = func(_ context.Context, call runner.RunCmdOpts) (runner.Result, error) {
				t.Helper()
				target := input.Spec.Scope.Source.Target.ContainerID
				if len(call.Args) < 3 || call.Args[0] != "container" || call.Args[1] != "exec" ||
					!slices.Contains(call.Args, target) ||
					!slices.ContainsFunc(
						call.Args,
						func(arg string) bool { return strings.Contains(arg, "default_transaction_read_only=on") },
					) {
					t.Fatalf("slot recovery used unscoped or writable runner arguments: %v", call.Args)
				}
				query := call.Args[len(call.Args)-1]
				if query == "IDENTIFY_SYSTEM" {
					identities++
					if identities == 2 && tt.after != "" {
						return runner.Result{Stdout: []byte(tt.after)}, nil
					}
					return runner.Result{Stdout: []byte("82716354|3|0/69|\n")}, nil
				}
				if !strings.HasPrefix(query, "SELECT CASE") ||
					!strings.Contains(query, "application_name = '"+slot+"'") ||
					!strings.Contains(query, "slot_name = '"+slot+"'") {
					t.Fatalf("slot recovery query widened the exact source slot: %s", query)
				}
				reads++
				if reads == 2 && tt.next != "" {
					return runner.Result{Stdout: []byte(tt.next)}, nil
				}
				return runner.Result{Stdout: []byte(tt.row)}, nil
			}
			observed, err := observeInterruptedPostgresReplicationSlot(
				t.Context(),
				commands,
				input,
				func(context.Context) error {
					verifies++
					return nil
				},
			)
			if (err == nil) != tt.wantSuccess || tt.wantSuccess &&
				(observed.Absent != tt.wantAbsent || observed.WALStatus != tt.wantStatus || verifies != 2 || reads != 2) {
				t.Fatalf("unexpected slot classification: %+v %v", observed, err)
			}
		})
	}
}

func TestInterruptedPostgresReplicationSlotRequiresExpiredAttachedAuthority(t *testing.T) {
	input := postgresReplicationSlotRecoveryFixture(t)
	if _, err := input.open(time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if _, err := input.open(input.Spec.Scope.Attempt.Deadline.Add(-time.Nanosecond)); err == nil {
		t.Fatal("slot was observed while the original attempt could still dispatch")
	}
	for _, mutate := range []func(*PostgresReplicationSlotRecoveryInput){
		func(bad *PostgresReplicationSlotRecoveryInput) { bad.Slot.Grant.Replay = false },
		func(bad *PostgresReplicationSlotRecoveryInput) {
			bad.Slot.Grant.Preflight.Intent.Slot = "gp_substitute"
		},
		func(bad *PostgresReplicationSlotRecoveryInput) { bad.AttachedReceiptRevision = bad.Slot.Grant.Revision },
		func(bad *PostgresReplicationSlotRecoveryInput) { bad.AttachedReceiptRevision = 0 },
		func(bad *PostgresReplicationSlotRecoveryInput) { bad.Actor.Generation-- },
	} {
		bad := input
		mutate(&bad)
		if _, err := bad.open(time.Now().UTC()); err == nil {
			t.Fatal("mismatched or uncommitted interrupted slot authority was accepted")
		}
	}
}

func postgresReplicationSlotRecoveryFixture(t *testing.T) PostgresReplicationSlotRecoveryInput {
	t.Helper()
	standby := postgresStandbyCreateFixture(t)
	spec := (PostgresReplicationPrivateBridge{Standby: standby, Subnet: netip.MustParsePrefix("10.68.33.0/24"),
		Gateway: netip.MustParseAddr("10.68.33.1")}).spec()
	at := *spec.Scope.Attempt.StartedAt
	spec.Scope.Attempt.Deadline = at.Add(45 * time.Second)
	_, bridge, err := openPostgresPrivateBridgeSpec(spec)
	if err != nil {
		t.Fatal(err)
	}
	before := PostgresReplicationPrivateBridgePreflight{Action: PostgresReplicationBridgeCreate, Scope: bridge,
		Source: spec.Scope.Source.Generation, ServingNetworksSHA256: strings.Repeat("c", 64), ObservedAt: at.Add(time.Second)}
	create := testPostgresPrivateBridgeGrant(before, 42)
	create.Replay = true
	created := PostgresReplicationCreatedPrivateBridge{
		Scope:          bridge,
		CreateRevision: create.Revision,
		NetworkID:      standby.NetworkID,
		CreatedAt: at.Add(
			2 * time.Second,
		),
		ObservedAt:            at.Add(3 * time.Second),
		ServingNetworksSHA256: before.ServingNetworksSHA256,
	}
	before.Action, before.NetworkID, before.CreateRevision = PostgresReplicationBridgeAttach, created.NetworkID, created.CreateRevision
	before.ObservedAt = at.Add(4 * time.Second)
	attach := testPostgresPrivateBridgeGrant(before, 44)
	attach.Replay = true
	attached := backingchange.PostgresReplicationAttachedPrivateBridge{
		Created:          backingchange.PostgresReplicationCreatedPrivateBridge(created),
		AttachRevision:   attach.Revision,
		SourceEndpointID: standby.SourceEndpointID,
		ObservedAt:       at.Add(5 * time.Second),
	}
	actor := spec.Scope.Attempt.Executor
	actor.Generation++
	receipt := standby.SlotReceipt
	receipt.GrantRevision, receipt.ObservedAt = 46, at.Add(8*time.Second)
	grant := backingchange.PostgresReplicationSlotGrant{Revision: 46, AdmittedAt: at.Add(7 * time.Second), Replay: true,
		Preflight: backingchange.PostgresReplicationSlotPreflight{Intent: receipt.Intent,
			Source: receipt.Source, ObservedAt: at.Add(6 * time.Second), WALKeepLimit: receipt.WALKeepLimit, SlotAbsent: true}}
	return PostgresReplicationSlotRecoveryInput{
		PostgresReplicationBridgeAttachRecoveryInput: PostgresReplicationBridgeAttachRecoveryInput{
			PostgresReplicationPrivateBridgeRetirementInput: PostgresReplicationPrivateBridgeRetirementInput{
				Spec: spec, CreateGrant: create, Created: created, CreatedReceiptRevision: 43, Actor: actor,
				ConfirmClaim: func(context.Context, workexecution.Attempt, workexecution.Identity) error { return nil },
			}, AttachGrant: attach, Attached: attached, AttachedReceiptRevision: 45,
		},
		Slot: backingchange.PostgresReplicationSlotRecovery{Grant: grant, Receipt: receipt, ReceiptRevision: 47},
	}
}
