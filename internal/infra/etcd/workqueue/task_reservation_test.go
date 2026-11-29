package workqueue

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

func TestEnvironmentReservationRejectsDirectPublicationButAcceptsPureIntent(t *testing.T) {
	store := &assignmentStore{revision: 1, values: make(map[string]keyvalue.KeyValue)}
	request := assignmentFixture(t, store, workexecution.Release, nil)
	task, item := request.Task.Task, request.Item.Item
	delete(store.values, TaskKey(task.ID))
	delete(store.values, ItemKey(item.ID))
	delete(store.values, QueueKey(item))
	task.Scope = workexecution.Scope{
		ProjectID:     ids.New(ids.KindProject),
		EnvironmentID: ids.New(ids.KindEnvironment),
	}
	task.PublicationComplete = false
	task.Progress = workexecution.Progress{}
	marker := reservationTestMarker(task)
	publication, err := PrepareSingleTask(task, item, marker)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(publication.Mutations)
	resource := "/test/published-resource"
	publication.Mutations = append(
		publication.Mutations,
		keyvalue.Mutation{
			Type:  keyvalue.MutationPut,
			Key:   resource,
			Value: []byte("new authority"),
		},
	)
	queue := &Repository{store: store}
	reservation := competingEnvironmentReservation(t, store, task.Scope, task.CreatedAt)
	defer keyvalue.ClearMutationValues(reservation.Mutations)
	if result, err := queue.Commit(t.Context(), reservation); err != nil || !result.Succeeded {
		t.Fatalf("could not reserve Environment: %+v/%v", result, err)
	}
	if result, err := queue.Commit(t.Context(), publication); err != nil || result.Succeeded {
		t.Fatalf("direct publication admitted after reservation: %+v/%v", result, err)
	}
	for _, key := range []string{resource, TaskKey(task.ID), ItemKey(item.ID)} {
		if _, exists := store.values[key]; exists {
			t.Fatalf("rejected publication changed %s", key)
		}
	}
	intent := task.Intent
	task.AcceptedIntent, task.Intent, task.ExpectedItems = &intent, workexecution.Input{}, 0
	accepted, err := queue.PrepareAcceptedTask(t.Context(), task, marker)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(accepted.Mutations)
	if result, err := queue.Commit(t.Context(), accepted); err != nil || !result.Succeeded {
		t.Fatalf("could not accept pure intent while reserved: %+v/%v", result, err)
	}
}

func reservationTestMarker(task workexecution.Task) idempotency.IdempotencyMarker {
	ciphertext := []byte("protected task intent")
	digest := sha256.Sum256(ciphertext)
	return idempotency.IdempotencyMarker{
		Kind: idempotency.IdempotencyMarkerTask, State: idempotency.IdempotencyMarkerPending, TaskID: task.ID,
		Locator: idempotency.IdempotencyLocator{ScopeKind: idempotency.IdempotencyScopePlatform,
			ScopeID: "-", Method: http.MethodPost, Route: "/services/{id}/deploy", Key: "01ARZ3NDEKTSV4RRFFQ69G5FAV"},
		Intent: idempotency.ProtectedIntentRecord{
			EnvelopeVersion:  1,
			Cipher:           "age-x25519",
			DigestAlgorithm:  "sha256",
			CiphertextDigest: hex.EncodeToString(digest[:]),
			Ciphertext:       ciphertext,
		},
		Response: idempotency.IdempotencyResponse{
			Status:      http.StatusAccepted,
			ContentKind: "application/json",
			Body:        []byte(`{"task_id":"` + task.ID + `"}`),
		},
		CreatedAt: task.CreatedAt, UpdatedAt: task.CreatedAt,
	}
}

func TestRequiredEnvironmentReservationRejectsStaleEffect(t *testing.T) {
	store := &readAuthorizationStore{
		assignmentStore: &assignmentStore{revision: 1, values: make(map[string]keyvalue.KeyValue)},
	}
	queue, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	task := workexecution.Task{
		ID:     ids.New(ids.KindTask),
		Scope:  workexecution.Scope{EnvironmentID: ids.New(ids.KindEnvironment)},
		Intent: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
	}
	claim := workexecution.Claim{ScopeID: task.Scope.EnvironmentID}
	key := TaskReservationKey(claim)
	reservation, err := recordcodec.Encode("execution_task_reservation", TaskReservation{
		TaskID: task.ID, Intent: task.Intent, Claim: claim,
	})
	if err != nil {
		t.Fatal(err)
	}
	store.values[key] = keyvalue.KeyValue{Key: key, Value: reservation, ModRevision: store.revision}
	guard, err := queue.RequireEnvironmentReservation(t.Context(), task, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	different := task
	different.Intent.SHA256 = strings.Repeat("b", 64)
	if _, err := queue.RequireEnvironmentReservation(t.Context(), different, store.revision); err == nil {
		t.Fatal("changed Task intent obtained the old reservation")
	}
	effect := Change{Conditions: []keyvalue.Condition{guard}, Mutations: []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: "/test/effect", Value: []byte("granted")},
	}}
	if result, err := queue.Commit(t.Context(), effect); err != nil || !result.Succeeded {
		t.Fatalf("valid grant could not commit: %v, %v", result, err)
	}
	delete(store.values, key)
	store.revision++
	if result, err := queue.Commit(t.Context(), effect); err != nil || result.Succeeded {
		t.Fatalf("stale grant committed after release: %v, %v", result, err)
	}
	if _, err := queue.RequireEnvironmentReservation(t.Context(), task, store.revision); err == nil {
		t.Fatal("effect authority accepted a missing reservation")
	}
}

// Accepted actions already exist before their group graph is captured. This
// atomic-CAS model verifies promotion can reserve its environment without
// granting execution across a competing Task transition or resource owner.
func TestAcceptedTaskReservationPromotesWithoutLosingExclusion(t *testing.T) {
	for _, scenario := range []string{"promotion", "changed accepted Task", "existing reservation", "active claim"} {
		t.Run(scenario, func(t *testing.T) {
			store := &assignmentStore{revision: 1, values: make(map[string]keyvalue.KeyValue)}
			now := time.Date(2026, 11, 17, 21, 0, 0, 0, time.UTC)
			intent := workexecution.Input{
				ID:     ids.New(ids.KindPlan),
				SHA256: strings.Repeat("a", 64),
			}
			accepted := TaskSnapshot{Revision: 1, Task: workexecution.Task{
				ID: ids.New(
					ids.KindTask,
				), Actor: workexecution.OperatorActor, Action: workexecution.ActionDeploy,
				TargetID: ids.New(ids.KindReleaseGroup), TargetName: "application",
				Scope: workexecution.Scope{
					TenantID:      ids.New(ids.KindTenant),
					ProjectID:     ids.New(ids.KindProject),
					EnvironmentID: ids.New(ids.KindEnvironment),
				},
				AcceptedIntent: &intent, CreatedAt: now, UpdatedAt: now, Deadline: now.Add(time.Hour),
			}}
			raw, err := EncodeTask(accepted.Task)
			if err != nil {
				t.Fatal(err)
			}
			store.values[TaskKey(accepted.Task.ID)] = keyvalue.KeyValue{
				Key:         TaskKey(accepted.Task.ID),
				Value:       raw,
				ModRevision: 1,
			}
			prepared := accepted.Task
			prepared.Intent = workexecution.Input{
				ID:     ids.New(ids.KindPlan),
				SHA256: strings.Repeat("b", 64),
			}
			prepared.ExpectedItems = 2
			claim := workexecution.Claim{ScopeID: prepared.Scope.EnvironmentID}
			change, err := PrepareAcceptedTaskReservation(accepted, prepared, claim)
			if err != nil {
				t.Fatal(err)
			}
			defer keyvalue.ClearMutationValues(change.Mutations)
			promoted, err := EncodeTask(prepared)
			if err != nil {
				t.Fatal(err)
			}
			change.Mutations = append(
				change.Mutations,
				keyvalue.Mutation{
					Type:  keyvalue.MutationPut,
					Key:   TaskKey(prepared.ID),
					Value: promoted,
				},
			)
			switch scenario {
			case "changed accepted Task":
				store.values[TaskKey(prepared.ID)] = keyvalue.KeyValue{
					Key:         TaskKey(prepared.ID),
					Value:       raw,
					ModRevision: 2,
				}
			case "existing reservation":
				key := TaskReservationKey(claim)
				store.values[key] = keyvalue.KeyValue{
					Key:         key,
					Value:       []byte("another owner"),
					ModRevision: 1,
				}
			case "active claim":
				key := ClaimKey(claim)
				store.values[key] = keyvalue.KeyValue{
					Key:         key,
					Value:       []byte("assigned work"),
					ModRevision: 1,
				}
			}
			result, err := store.Transact(t.Context(), change.Conditions, change.Mutations)
			if err != nil {
				t.Fatal(err)
			}
			if scenario != "promotion" {
				if result.Succeeded ||
					store.values[taskReservationIndexKey(prepared.ID)].ModRevision != 0 {
					t.Fatal("competing Task or resource state allowed a partial reservation")
				}
				return
			}
			if !result.Succeeded {
				t.Fatal(
					"an accepted action could not atomically promote and reserve its environment",
				)
			}
			owner, err := recordcodec.Decode[TaskReservation](
				store.values[TaskReservationKey(claim)].Value,
				"execution_task_reservation",
			)
			if err != nil || owner.TaskID != prepared.ID || owner.Intent != prepared.Intent ||
				owner.Claim != claim {
				t.Fatalf(
					"promotion did not preserve captured reservation ownership: %+v/%v",
					owner,
					err,
				)
			}
			other := prepared
			other.ID = ids.New(ids.KindTask)
			if _, err := taskReservationConditions(other, workexecution.Item{TaskID: other.ID}, []TaskReservationSnapshot{
				{Claim: claim, Owner: &owner, Revision: result.Revision},
			}); err == nil {
				t.Fatal("another Task could enter the reserved environment")
			}
			verifyReservationBlocksPromotion(t, store, other, now)
			verifyReservationReleasesAncestors(t, store, prepared, result.Revision)
		})
	}
}

func verifyReservationReleasesAncestors(
	t *testing.T,
	store *assignmentStore,
	task workexecution.Task,
	revision int64,
) {
	t.Helper()
	for _, ancestor := range []string{task.Scope.ProjectID, task.Scope.TenantID} {
		if store.values[AncestorReservationPrefix(ancestor)+task.ID].ModRevision == 0 {
			t.Fatal("reservation did not exclude ancestor deletion")
		}
	}
	queue := &Repository{store: &readAuthorizationStore{assignmentStore: store}}
	task.PublicationComplete = true
	task.Progress.Assigned = task.ExpectedItems
	snapshot := TaskSnapshot{Task: task, Revision: revision}
	if _, err := queue.prepareTaskReservationRelease(t.Context(), snapshot); err == nil {
		t.Fatal("release admitted while work was still assigned")
	}
	snapshot.Task.Progress = workexecution.Progress{Succeeded: task.ExpectedItems}
	release, err := queue.prepareTaskReservationRelease(t.Context(), snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := queue.Commit(t.Context(), release); err != nil || !result.Succeeded {
		t.Fatalf("could not release settled reservation: %+v/%v", result, err)
	}
	for _, ancestor := range []string{task.Scope.ProjectID, task.Scope.TenantID} {
		if _, exists := store.values[AncestorReservationPrefix(ancestor)+task.ID]; exists {
			t.Fatal("settled reservation kept blocking ancestor deletion")
		}
	}
}

func verifyReservationBlocksPromotion(
	t *testing.T,
	store *assignmentStore,
	other workexecution.Task,
	at time.Time,
) {
	t.Helper()
	prepared := other
	prepared.ExpectedItems = 0
	other.Intent, other.ExpectedItems = workexecution.Input{}, 0
	key := TaskKey(other.ID)
	raw, err := EncodeTask(other)
	if err != nil {
		t.Fatal(err)
	}
	store.values[key] = keyvalue.KeyValue{Key: key, Value: raw, ModRevision: store.revision}
	queue := &Repository{store: &readAuthorizationStore{assignmentStore: store}}
	snapshot := TaskSnapshot{Task: other, Revision: store.revision}
	wait, blocked, err := queue.PrepareAcceptedReservationWait(t.Context(), snapshot, at)
	if err != nil || !blocked {
		t.Fatalf("competing preparation did not wait: %t/%v", blocked, err)
	}
	defer keyvalue.ClearMutationValues(wait.Mutations)
	if result, err := queue.Commit(t.Context(), wait); err != nil || !result.Succeeded {
		t.Fatalf("preparation wait did not settle: %+v/%v", result, err)
	}
	if status, err := queue.ReadAcceptedPreparationWait(t.Context(), other.ID, 0); err != nil ||
		status == nil ||
		status.Reason != workexecution.WaitConflict {
		t.Fatalf("preparation did not surface the reservation conflict: %+v/%v", status, err)
	}
	change, err := queue.PrepareAcceptedTaskPromotion(t.Context(), snapshot,
		prepared, nil, nil, true, at)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	authority := Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut,
		Key: "/test/desired-head", Value: []byte("replacement")}}}
	result, err := queue.Commit(t.Context(), change, authority)
	if err != nil || result.Succeeded || store.values["/test/desired-head"].ModRevision != 0 {
		t.Fatalf(
			"competing preparation wrote desired state under a reservation: %+v/%v",
			result,
			err,
		)
	}
}
