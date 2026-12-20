package backingchange

import (
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestManagedPostgresRollbackFenceRejectsOutOfOrderOrSubstitutedAdmissions(t *testing.T) {
	for _, scenario := range []struct {
		name    string
		actions []PostgresFenceAction
		alter   func(*ManagedPostgresRollbackFenceActionRequest)
		valid   bool
	}{
		{name: "ordered exact admissions", actions: []PostgresFenceAction{PostgresFenceDisableRestart, PostgresFenceRequestShutdown}, valid: true},
		{name: "shutdown only", actions: []PostgresFenceAction{PostgresFenceRequestShutdown}},
		{name: "shutdown before restart exclusion", actions: []PostgresFenceAction{PostgresFenceRequestShutdown, PostgresFenceDisableRestart}},
		{name: "another target", actions: []PostgresFenceAction{PostgresFenceDisableRestart}, alter: func(request *ManagedPostgresRollbackFenceActionRequest) {
			request.Effect.Target.Runtime = testInput("b")
		}},
		{name: "another grant", actions: []PostgresFenceAction{PostgresFenceDisableRestart}, alter: func(request *ManagedPostgresRollbackFenceActionRequest) {
			request.GrantRevision--
		}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			store, repository, ref, now := nativeCutoverFixture(t)
			grant := managedPostgresRollbackFence{
				revision: store.revision,
				deadline: now.Add(time.Minute),
				record: storedManagedPostgresRollbackFenceGrant{
					Attempt: ref, RecordedAt: now, Effect: change.RollbackEffect{Step: change.FenceCurrent, Sequence: 1,
						Target: change.RuntimeGeneration{Runtime: testInput("a")}},
				},
			}
			for _, action := range scenario.actions {
				request := ManagedPostgresRollbackFenceActionRequest{
					GrantRevision: grant.revision,
					Effect:        grant.record.Effect,
					Action:        action,
				}
				if scenario.alter != nil {
					scenario.alter(&request)
				}
				raw, err := encode(
					managedPostgresRollbackFenceActionKind,
					storedManagedPostgresRollbackFenceAction{Attempt: ref, Request: request, RecordedAt: now},
				)
				if err != nil {
					t.Fatal(err)
				}
				key := managedPostgresRollbackFenceActionKey(ref.WorkID, action)
				store.commit(
					t,
					workqueue.Change{
						Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}},
					},
				)
				markFixtureFirstVersion(store, key)
			}
			observed, err := repository.readManagedPostgresRollbackFenceActions(t.Context(), ref, store.revision, grant)
			if !scenario.valid {
				if err == nil {
					t.Fatal("unsafe fence action history was accepted")
				}
				return
			}
			if err != nil || observed.DisabledRevision != grant.revision+1 ||
				observed.ShutdownRevision != grant.revision+2 {
				t.Fatalf("exact ordered fence admissions did not reopen: %+v, %v", observed, err)
			}
			// An admitted shutdown cannot be used after the prerequisite row changes,
			// even when another transaction rewrites the identical value.
			key := managedPostgresRollbackFenceActionKey(ref.WorkID, PostgresFenceDisableRestart)
			store.commit(
				t,
				workqueue.Change{
					Mutations: []keyvalue.Mutation{
						{Type: keyvalue.MutationPut, Key: key, Value: store.at(key, store.revision).Value},
					},
				},
			)
			result, err := store.Transact(t.Context(), observed.Conditions, nil)
			if err != nil || result.Succeeded {
				t.Fatalf("substituted restart exclusion still authorized shutdown: %+v, %v", result, err)
			}
		})
	}
}
