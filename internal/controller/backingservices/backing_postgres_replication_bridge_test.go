package backingservices

import (
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPostgresReplicationBridgeGrantCommitKeepsSessionAndReplayFences(t *testing.T) {
	for _, test := range []struct {
		name                           string
		replay, lookup, stale, swapped bool
		want                           bool
	}{
		{name: "fresh grant", want: true},
		{name: "retired session on fresh grant", stale: true},
		{name: "read-only lookup", replay: true, lookup: true, want: true},
		{name: "identical resend", replay: true, want: true},
		{name: "retired session on replay", replay: true, lookup: true, stale: true},
		{name: "foreign source on lookup", replay: true, lookup: true, swapped: true},
		{name: "lookup never writes an admission", lookup: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			owner, store, session, transaction := postgresPrivateBridgeControllerFixture(t, test.replay, test.stale)
			now := time.Now().UTC()
			preflight := change.PostgresReplicationPrivateBridgePreflight{
				Action:     change.PostgresReplicationBridgeCreate,
				Scope:      workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
				ObservedAt: now,
				Source: change.RuntimeGeneration{
					Runtime:  workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)},
					VolumeID: ids.New(ids.KindVolume),
				},
				ServingNetworksSHA256: strings.Repeat("c", 64),
			}
			grant := change.PostgresReplicationPrivateBridgeGrant{
				Preflight:  preflight,
				AdmittedAt: now,
				ExpiresAt:  now.Add(time.Second),
				Replay:     test.replay,
			}
			if test.replay {
				grant.Revision = 42
			}
			request := executionplan.PostgresReplicationBridgeRequest{
				Action: preflight.Action,
				Mode:   executionplan.PostgresReplicationBridgePreflight,
				Scope: executionplan.PostgresReplicationBridgeScope{
					VerifyCandidateRevision: 41,
					Bridge:                  preflight.Scope,
					Source:                  preflight.Source,
				},
				Preflight: &preflight,
			}
			if test.lookup {
				request.Mode, request.Preflight = executionplan.PostgresReplicationBridgeGrantLookup, nil
			}
			if test.swapped {
				request.Scope.Source.VolumeID = ids.New(ids.KindVolume)
			}
			opened, err := owner.commitPostgresReplicationBridgeAdmission(t.Context(), session, request,
				native.PreparedPostgresReplicationPrivateBridgeGrant{Change: transaction, Grant: grant}, now)
			if (err == nil) != test.want || (store.writes == 1) != (test.want && !test.replay) ||
				test.want && (opened.Replay != test.replay || opened.Revision != 42 || opened.Preflight != preflight) {
				t.Fatalf("grant crossed session or replay fence: %+v writes=%d %v", opened, store.writes, err)
			}
		})
	}
}

func TestPostgresReplicationBridgeReceiptCommitKeepsSessionAndNoWriteLookup(t *testing.T) {
	for _, test := range []struct {
		name                  string
		replay, lookup, stale bool
		want                  bool
	}{
		{name: "first receipt", want: true},
		{name: "retired session on first receipt", stale: true},
		{name: "read-only lookup", replay: true, lookup: true, want: true},
		{name: "receipt replay", replay: true, want: true},
		{name: "retired session on lookup", replay: true, lookup: true, stale: true},
		{name: "lookup cannot publish a receipt", lookup: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			owner, store, session, transaction := postgresPrivateBridgeControllerFixture(t, test.replay, test.stale)
			prepared := native.PreparedPostgresReplicationPrivateBridgeReceipt[change.PostgresReplicationCreatedPrivateBridge]{
				Change:   transaction,
				Evidence: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
			}
			mode := executionplan.PostgresReplicationBridgeReport
			if test.lookup {
				mode = executionplan.PostgresReplicationBridgeReceiptLookup
			}
			if test.replay {
				prepared.ReplayRevision = 42
			}
			revision, err := commitPostgresReplicationBridgeReceipt(t.Context(), owner, session, mode, 41, prepared)
			if (err == nil) != test.want || (store.writes == 1) != (test.want && !test.replay) ||
				test.want && revision != 42 {
				t.Fatalf(
					"receipt crossed session or replay fence: revision=%d writes=%d %v",
					revision,
					store.writes,
					err,
				)
			}
		})
	}
	if reply, err := (&InstanceRestoreWork{}).PostgresReplicationBridge(t.Context(), agentregistration.WorkAuthorization{}, nil); err == nil ||
		reply != nil {
		t.Fatal("an absent live Work authorization reached repository reads")
	}
}

func postgresPrivateBridgeControllerFixture(t *testing.T, replay, stale bool) (
	*InstanceRestoreWork, *mysqlCandidateCheckpointStore, []keyvalue.Condition, workqueue.Change,
) {
	t.Helper()
	const sessionKey, rowKey = "/live-session", "/bridge-stage"
	store := &mysqlCandidateCheckpointStore{revision: 41, rows: map[string]int64{sessionKey: 40}}
	transaction := workqueue.Change{Conditions: []keyvalue.Condition{{Key: rowKey}}}
	if replay {
		store.revision, store.rows[rowKey], transaction.Conditions[0].ModRevision = 42, 42, 42
	} else {
		transaction.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: rowKey, Value: []byte("exact bridge checkpoint")}}
	}
	if stale {
		store.revision++
		store.rows[sessionKey] = store.revision
	}
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	changes, err := native.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := NewInstanceRestoreWork(queue, changes)
	if err != nil {
		t.Fatal(err)
	}
	return owner, store, []keyvalue.Condition{{Key: sessionKey, ModRevision: 40}}, transaction
}
