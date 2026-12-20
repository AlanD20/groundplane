package backingchange

import (
	"testing"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestUnassignedPostgresRuntimeChangeRequiresExactCapableAgent(t *testing.T) {
	record := workqueue.ExecutorRecord{
		Identity: workexecution.Identity{
			Executor:   workexecution.Agent,
			HostID:     ids.New(ids.KindHost),
			AgentID:    ids.New(ids.KindAgent),
			Generation: 3,
		},
		ProcessGeneration: [16]byte{
			1,
		}, Ready: true, Capacity: 1, MaxConcurrentTasks: 1, MaxParallelOperationsPerTask: 1,
		Operations: []workexecution.Operation{
			workexecution.BackingChange,
		}, BackingPostgresConnected: true, BackingPostgresRuntimeChange: true,
	}
	key := workqueue.ExecutorKey(record.Identity)
	for _, tt := range []struct {
		name        string
		mode        change.ConnectionMode
		changeState func(*workqueue.ExecutorRecord, *workqueue.ExecutorSnapshot)
		allowed     bool
	}{
		{name: "ready Direct Agent", mode: change.Direct, allowed: true},
		{name: "restore-only Agent", mode: change.Direct, changeState: func(live *workqueue.ExecutorRecord, _ *workqueue.ExecutorSnapshot) {
			live.BackingPostgresRuntimeChange = false
		}},
		{name: "Direct-only Agent for Managed change", mode: change.Managed},
		{name: "ready Managed Agent", mode: change.Managed, allowed: true, changeState: func(live *workqueue.ExecutorRecord, _ *workqueue.ExecutorSnapshot) {
			live.BackingPostgresManaged = true
		}},
		{name: "stale executor revision", mode: change.Direct, changeState: func(_ *workqueue.ExecutorRecord, selected *workqueue.ExecutorSnapshot) {
			selected.Revision--
		}},
		{name: "replaced Agent generation", mode: change.Direct, changeState: func(live *workqueue.ExecutorRecord, _ *workqueue.ExecutorSnapshot) {
			live.Identity.Generation++
		}},
		{name: "replaced process under same identity", mode: change.Direct, changeState: func(live *workqueue.ExecutorRecord, _ *workqueue.ExecutorSnapshot) {
			live.ProcessGeneration[0]++
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			live := record
			selected := workqueue.ExecutorSnapshot{Record: record, Revision: 12}
			if tt.changeState != nil {
				tt.changeState(&live, &selected)
			}
			raw, err := workqueue.EncodeExecutor(live)
			if err != nil {
				t.Fatal(err)
			}
			result, err := unassignedPostgresRuntimeChangeExecutor(
				&keyvalue.KeyValue{Key: key, ModRevision: 12, Value: raw},
				key,
				selected,
				record.Identity.HostID,
				tt.mode,
			)
			if (err == nil) != tt.allowed || tt.allowed && result.Identity != live.Identity {
				t.Fatalf("unexpected executor selected: %+v, %v", result.Identity, err)
			}
		})
	}
}
