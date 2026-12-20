package workqueue

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/acceptedactions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestBackingRecoveryPublisherBindsPostgresRuntimeChangeAcceptedRequest(t *testing.T) {
	for _, mode := range []string{"exact", "wrong kind", "wrong route", "another Work ID", "changed marker"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			kind, route := BackingPostgresRuntimeChangePreparationKind, backingchange.PostgresRuntimeChangeApplyRoute
			if mode == "wrong kind" {
				kind = BackingInstanceRestorePreparationKind
			}
			if mode == "wrong route" {
				route = backingchange.RestoreInstanceRoute
			}
			store, accepted, markerKey := acceptedRuntimeChangePublicationFixture(t, kind, route)
			queue := &Repository{store: store}
			publisher, err := NewBackingRecoveryPublisher(store)
			if err != nil {
				t.Fatal(err)
			}
			at := accepted.Task.CreatedAt.Add(time.Second)
			task := accepted.Task
			task.Intent = workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)}
			task.ExpectedItems, task.UpdatedAt = 1, at
			serviceID := ids.New(ids.KindService)
			item := workexecution.Item{
				ID: ids.DeriveAt(
					ids.KindWorkItem,
					task.CreatedAt,
					task.ID,
					BackingPostgresRuntimeChangePreparationKind,
				),
				TaskID:     task.ID,
				TargetID:   serviceID,
				TargetName: task.TargetName,
				Operation:  workexecution.BackingChange,
				Placement:  workexecution.Placement{Executor: workexecution.Agent, HostID: ids.New(ids.KindHost)},
				Claims:     []workexecution.Claim{{ScopeID: serviceID}, {ScopeID: task.Scope.EnvironmentID}},
				Phase:      workexecution.Ready,
				Input:      &task.Intent,
				Cleanup:    workexecution.CleanupNone,
				CreatedAt:  at,
				UpdatedAt:  at,
				Deadline:   task.Deadline,
			}
			if mode == "another Work ID" {
				item.ID = ids.New(ids.KindWorkItem)
			}
			promotion, err := queue.PrepareAcceptedTaskPromotion(
				ctx,
				accepted,
				task,
				[]workexecution.Item{item},
				nil,
				false,
				at,
			)
			if err != nil {
				t.Fatal(err)
			}
			authority, err := PrepareAcceptedBackingTaskReservation(accepted, task, nil)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "changed marker" {
				store.beforeCommit = func() {
					value := store.values[markerKey].Value
					if _, err := store.Transact(ctx, nil, []keyvalue.Mutation{{
						Type: keyvalue.MutationPut, Key: markerKey, Value: value,
					}}); err != nil {
						t.Fatal(err)
					}
				}
			}
			result, err := publisher.CommitPostgresRuntimeChange(ctx, accepted, task, item, at, promotion, authority)
			taskRevision, workRevision := store.values[TaskKey(task.ID)].ModRevision, store.values[ItemKey(item.ID)].ModRevision
			reservation := TaskReservationKey(workexecution.Claim{ScopeID: task.Scope.EnvironmentID})
			if mode == "exact" {
				if err != nil || !result.Succeeded || taskRevision != result.Revision ||
					workRevision != result.Revision ||
					store.values[reservation].ModRevision != result.Revision {
					t.Fatalf(
						"runtime change and its native reservation did not publish atomically: %+v %v",
						result,
						err,
					)
				}
				return
			}
			if result.Succeeded || (err == nil) != (mode == "changed marker") || taskRevision != accepted.Revision ||
				workRevision != 0 || store.values[reservation].ModRevision != 0 {
				t.Fatalf("invalid or raced runtime change altered native state: %+v %v", result, err)
			}
		})
	}
}

func acceptedRuntimeChangePublicationFixture(
	t *testing.T,
	kind, route string,
) (*runtimeChangePublicationTestStore, TaskSnapshot, string) {
	t.Helper()
	ctx := t.Context()
	store := &runtimeChangePublicationTestStore{readAuthorizationStore: &readAuthorizationStore{
		assignmentStore: &assignmentStore{revision: 1, values: make(map[string]keyvalue.KeyValue)},
	}}
	at := time.Now().UTC()
	scope := workexecution.Scope{ProjectID: ids.New(ids.KindProject), EnvironmentID: ids.New(ids.KindEnvironment)}
	task := workexecution.Task{
		ID:         ids.New(ids.KindTask),
		Actor:      workexecution.OperatorActor,
		Action:     workexecution.ActionUpdate,
		TargetID:   scope.ProjectID,
		TargetName: "PostgreSQL",
		Scope:      scope,
		CreatedAt:  at,
		UpdatedAt:  at,
		Deadline:   at.Add(time.Hour),
	}
	inputs, err := acceptedactions.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	ciphertext := []byte("sealed input fixture")
	digest := sha256.Sum256(ciphertext)
	record, err := acceptedactions.NewRecord(
		task.ID,
		kind,
		ids.New(ids.KindPlan),
		10,
		[]acceptedactions.Part{
			{Bytes: uint32(len(ciphertext)), PlaintextBytes: 10, SHA256: hex.EncodeToString(digest[:])},
		},
		ciphertext,
	)
	if err != nil {
		t.Fatal(err)
	}
	conditions, mutations, err := inputs.Stage(ctx, record, ciphertext)
	if err != nil {
		t.Fatal(err)
	}
	task.AcceptedIntent = &record.Reference
	marker := reservationTestMarker(task)
	marker.Locator.Route, marker.Locator.ScopeKind, marker.Locator.ScopeID = route, idempotency.IdempotencyScopeProject, task.TargetID
	markerKey, err := idempotency.IdempotencyMarkerKey(marker.Locator)
	if err != nil {
		t.Fatal(err)
	}
	markerBytes, err := idempotency.EncodeIdempotencyMarker(marker)
	if err != nil {
		t.Fatal(err)
	}
	queue := &Repository{store: store}
	accepted, err := queue.PrepareAcceptedTask(ctx, task, marker)
	if err != nil {
		t.Fatal(err)
	}
	result, err := queue.Commit(
		ctx,
		accepted,
		Change{Conditions: append(conditions, keyvalue.Condition{Key: markerKey}),
			Mutations: append(
				mutations,
				keyvalue.Mutation{Type: keyvalue.MutationPut, Key: markerKey, Value: markerBytes},
			)},
	)
	if err != nil || !result.Succeeded {
		t.Fatalf("could not publish pending accepted runtime change: %+v %v", result, err)
	}
	for _, key := range []string{markerKey, replayBindingKey(task.ID)} {
		value := store.values[key]
		value.Version = 1
		store.values[key] = value
	}
	return store, TaskSnapshot{Task: task, Revision: result.Revision}, markerKey
}

type runtimeChangePublicationTestStore struct {
	*readAuthorizationStore
	beforeCommit func()
}

func (store *runtimeChangePublicationTestStore) TransactBackingRecovery(
	ctx context.Context,
	conditions []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	if store.beforeCommit != nil {
		store.beforeCommit()
	}
	return store.Transact(ctx, conditions, mutations)
}
