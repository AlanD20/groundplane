package workqueue

import (
	"errors"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestEnvironmentWriteConditionFencesPreassignmentTombstone(t *testing.T) {
	store := &assignmentStore{revision: 1, values: make(map[string]keyvalue.KeyValue)}
	request := assignmentFixture(t, store, workexecution.ServiceRemoval, nil)
	request.Task.Task.Scope = workexecution.Scope{
		ProjectID:     ids.New(ids.KindProject),
		EnvironmentID: ids.New(ids.KindEnvironment),
	}
	view := View{Task: request.Task, Item: request.Item, ReadRevision: store.revision}
	queue := &Repository{store: &readAuthorizationStore{assignmentStore: store}}
	guard, err := queue.EnvironmentWriteCondition(t.Context(), view)
	if err != nil {
		t.Fatal(err)
	}
	removal := Change{
		Conditions: []keyvalue.Condition{guard},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: "/test/service-removal-tombstone", Value: []byte("removing")},
		},
	}
	reservation := competingEnvironmentReservation(t, store, view.Task.Task.Scope, view.Task.Task.CreatedAt)
	defer keyvalue.ClearMutationValues(reservation.Mutations)
	if result, err := queue.Commit(t.Context(), reservation); err != nil || !result.Succeeded {
		t.Fatalf("reserve Environment after captured removal: %+v/%v", result, err)
	}
	if result, err := queue.Commit(t.Context(), removal); err != nil || result.Succeeded {
		t.Fatalf("stale preparation wrote the tombstone after the hold: %+v/%v", result, err)
	}
	view.ReadRevision = store.revision
	_, err = queue.EnvironmentWriteCondition(t.Context(), view)
	if !errors.Is(err, errs.New(errs.KindResourceInUse, "")) {
		t.Fatalf("read under competing hold = %v, want resource in use", err)
	}
	delete(store.values, guard.Key)
	store.revision++
	view.ReadRevision = store.revision
	guard, err = queue.EnvironmentWriteCondition(t.Context(), view)
	if err != nil {
		t.Fatal(err)
	}
	removal.Conditions[0] = guard
	if result, err := queue.Commit(t.Context(), removal); err != nil || !result.Succeeded {
		t.Fatalf("prepare removal after the hold was released: %+v/%v", result, err)
	}
}
