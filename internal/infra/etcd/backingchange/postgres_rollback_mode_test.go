package backingchange

import (
	"testing"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPostgresRollbackRecoveryRequiresOneLedgerAtTheWorkRevision(t *testing.T) {
	for _, initial := range []change.ConnectionMode{change.Managed, change.Direct} {
		t.Run(string(initial), func(t *testing.T) {
			store, repository, ref, _ := nativeCutoverFixture(t)
			unpublished := store.revision
			first, concurrent := managedPostgresRollbackStateKey(ref.WorkID), postgresRollbackStateKey(ref.WorkID)
			if initial == change.Direct {
				first, concurrent = concurrent, first
			}
			published := store.commit(
				t,
				workqueue.Change{
					Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: first, Value: []byte("selected")}},
				},
			)
			ambiguous := store.commit(
				t,
				workqueue.Change{
					Mutations: []keyvalue.Mutation{
						{Type: keyvalue.MutationPut, Key: concurrent, Value: []byte("conflicting")},
					},
				},
			)
			if _, err := repository.ReadPostgresRollbackMode(t.Context(), ref, unpublished); err == nil {
				t.Fatal("an absent rollback ledger selected an effect or recovery path")
			}
			if mode, err := repository.ReadPostgresRollbackMode(t.Context(), ref, published); err != nil ||
				mode != initial {
				t.Fatalf("the fixed Work revision failed to select %s: %s, %v", initial, mode, err)
			}
			if _, err := repository.ReadPostgresRollbackMode(t.Context(), ref, ambiguous); err == nil {
				t.Fatal("concurrent conflicting rollback ledgers selected an effect or recovery path")
			}
		})
	}
}
