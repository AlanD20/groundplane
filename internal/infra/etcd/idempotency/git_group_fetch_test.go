package idempotency

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitgroupauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestPruningExactGitFetchReceiptsAdvancesOnlyTheirEnvironmentEpoch(t *testing.T) {
	// GRP-05 / TASK-174: removal must prevent staged Fetch reuse while
	// keeping unrelated Environments stable and preserving the prune budget.
	backend := &retentionTransactionStore{result: keyvalue.TransactionResult{Succeeded: true, Revision: 80}}
	repository, err := NewRetentionRepository(
		backend,
		func(_ context.Context, in PruneGuardInput) (PruneGuardResult, error) {
			return PruneGuardResult{Conditions: []keyvalue.Condition{
				{Key: "/test/source/" + in.TaskID, ModRevision: 1},
				{Key: "/test/result/" + in.TaskID, ModRevision: 1},
			}}, nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	const expectedCount = 15
	owned, ordinary := ids.New(ids.KindEnvironment), ids.New(ids.KindEnvironment)
	candidates := make([]pruneCandidate, 0, maximumPruneMarkers)
	for index := range maximumPruneMarkers {
		marker := testDirectMarker()
		marker.Kind = IdempotencyMarkerTask
		marker.TaskID = ids.New(ids.KindTask)
		marker.Response.Status = http.StatusAccepted
		marker.Response.Body = []byte(`{"task_id":"` + marker.TaskID + `"}`)
		marker.Locator = IdempotencyLocator{ScopeKind: IdempotencyScopeEnvironment, ScopeID: owned,
			Method: http.MethodPost, Route: "/services/{id}/images/fetch", Key: "git.fetch." + ids.New(ids.KindOperation)}
		if index == 2 {
			marker.Locator.ScopeID = ordinary
			marker.Locator.Key = "operator.fetch." + ids.New(ids.KindOperation)
		}
		key, err := IdempotencyMarkerKey(marker.Locator)
		if err != nil {
			t.Fatal(err)
		}
		retentionKey, err := IdempotencyRetentionKey(key, marker.RetainUntil)
		if err != nil {
			t.Fatal(err)
		}
		value, err := json.Marshal(RetentionReferenceJSON{Schema: 1, MarkerKey: key})
		if err != nil {
			t.Fatal(err)
		}
		candidates = append(candidates, pruneCandidate{Marker: marker,
			MarkerModRevision: 3, RetentionKey: retentionKey, RetentionValue: value, RetentionModRevision: 3})
	}
	count, err := repository.pruneRetainedBatch(
		t.Context(),
		candidates[0].Marker.RetainUntil,
		candidates,
		pruneScan{ReadRevision: 50},
	)
	if err != nil || count != expectedCount {
		t.Fatalf("bounded receipt retirement = %d, %v", count, err)
	}
	if n := len(backend.conditions) + len(backend.mutations); n > keyvalue.MaximumOperations {
		t.Fatalf("receipt retirement exceeded storage budget: %d", n)
	}
	ownedKey, ordinaryKey := gitgroupauthority.Environment(owned).Key(), gitgroupauthority.Environment(ordinary).Key()
	writes := 0
	for _, mutation := range backend.mutations {
		if mutation.Key == ordinaryKey {
			t.Fatal("an ordinary Fetch retirement advanced its Environment epoch")
		}
		if mutation.Key == ownedKey {
			if mutation.Type != keyvalue.MutationPut {
				t.Fatal("Git Fetch receipt retirement must advance its scoped epoch")
			}
			writes++
		}
	}
	if writes != 1 {
		t.Fatalf("identical scoped revision markers were written %d times, want one", writes)
	}
}
