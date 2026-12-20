package composehelper

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestPostgresReplicationBridgeRetirementRequiresFreshExactAdmission(t *testing.T) {
	now := time.Now().UTC()
	created := backingchange.PostgresReplicationCreatedPrivateBridge{
		Scope:     workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
		NetworkID: strings.Repeat("b", 64), ServingNetworksSHA256: strings.Repeat("c", 64),
		CreateRevision: 10, CreatedAt: now.Add(-time.Minute), ObservedAt: now.Add(-30 * time.Second),
	}
	for _, tt := range []struct {
		name        string
		replay      bool
		different   bool
		attached    bool
		keepNetwork bool
		wantRemove  int
		wantSuccess bool
	}{
		{name: "lost reply with confirmed removal", wantRemove: 1, wantSuccess: true},
		{name: "retained grant and bridge absent", replay: true, wantSuccess: true},
		{name: "retained grant cannot remove present bridge", replay: true, keepNetwork: true},
		{name: "mismatched grant", different: true},
		{name: "consumer acquired during admission", attached: true},
		{name: "unknown Docker reply with network still present", keepNetwork: true, wantRemove: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			preflight := func() PostgresReplicationPrivateBridgeRetirementPreflight {
				return PostgresReplicationPrivateBridgeRetirementPreflight{
					Scope:                  created.Scope,
					NetworkID:              created.NetworkID,
					CreatedReceiptRevision: 11,
					ServingNetworksSHA256:  created.ServingNetworksSHA256,
					ObservedAt:             time.Now().UTC(),
				}
			}
			makeGrant := func(before PostgresReplicationPrivateBridgeRetirementPreflight, replay bool) PostgresReplicationPrivateBridgeRetirementGrant {
				if tt.different {
					before.NetworkID = strings.Repeat("d", 64)
				}
				at := time.Now().UTC()
				return PostgresReplicationPrivateBridgeRetirementGrant{Preflight: before, Revision: 12, AdmittedAt: at,
					ExpiresAt: at.Add(time.Second), Replay: replay}
			}
			removed, admitted, calls := tt.replay && !tt.keepNetwork, false, 0
			admit := func(_ context.Context, before *PostgresReplicationPrivateBridgeRetirementPreflight) (PostgresReplicationPrivateBridgeRetirementGrant, error) {
				if before != nil {
					admitted = true
					return makeGrant(*before, false), nil
				}
				if tt.replay {
					return makeGrant(preflight(), true), nil
				}
				return PostgresReplicationPrivateBridgeRetirementGrant{}, nil
			}
			verify := func(_ context.Context, absent bool) (PostgresReplicationPrivateBridgeRetirementPreflight, error) {
				if absent != removed || tt.attached && admitted {
					return PostgresReplicationPrivateBridgeRetirementPreflight{}, errors.New("bridge custody changed")
				}
				return preflight(), nil
			}
			result, err := retirePostgresReplicationBridge(
				t.Context(),
				created,
				11,
				admit,
				verify,
				func(context.Context) error {
					if !admitted {
						t.Fatal("remove dispatched without a committed grant")
					}
					calls++
					removed = !tt.keepNetwork
					return errors.New("Docker reply was lost")
				},
			)
			if (err == nil) != tt.wantSuccess || calls != tt.wantRemove || result.Removed != tt.wantSuccess {
				t.Fatalf("unexpected bridge retirement: calls=%d result=%+v err=%v", calls, result, err)
			}
		})
	}
}

func TestAbsentPostgresReplicationBridgeRejectsRetainedIDOrReboundName(t *testing.T) {
	id, name := strings.Repeat("a", 64), "gp_net_fixture"
	for _, tt := range []struct {
		name, byName, byID string
		ok                 bool
	}{
		{name: "exact absence", ok: true},
		{name: "different bridge with same name", byName: strings.Repeat("b", 64) + " " + name},
		{name: "retained ID with different name", byID: id},
	} {
		t.Run(tt.name, func(t *testing.T) {
			commands := runner.NewFake()
			commands.RunFunc = func(_ context.Context, opts runner.RunCmdOpts) (runner.Result, error) {
				if opts.Args[4] == "id="+id {
					return runner.Result{Stdout: []byte(tt.byID)}, nil
				}
				return runner.Result{Stdout: []byte(tt.byName)}, nil
			}
			err := requireAbsentPostgresReplicationBridge(t.Context(), commands, name, id)
			if (err == nil) != tt.ok {
				t.Fatalf("wrong bridge absence result: %v", err)
			}
		})
	}
}
