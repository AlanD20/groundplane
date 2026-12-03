package acceptedaction

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/acceptedactions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestTaskCandidateRecorderBeforeNativePublication(t *testing.T) {
	submitter, submission, store := newCandidateFixture(t, workexecution.OperatorActor)
	var sealed workexecution.Input
	ctx := WithTaskCandidateRecorder(t.Context(), submission.Locator.Key, submission.Task.Action,
		func(_ context.Context, candidate workexecution.Task) error {
			if store.published.ID != "" {
				t.Fatal("candidate recorded after native Task publication")
			}
			if candidate.ID != submission.Task.ID || candidate.Actor != workexecution.OperatorActor ||
				candidate.Action != submission.Task.Action || candidate.Scope != submission.Task.Scope ||
				candidate.TargetID != submission.Task.TargetID || candidate.AcceptedIntent == nil ||
				!candidate.PendingPreparation() {
				t.Fatalf("recorded candidate differs from the accepted Task: %+v", candidate)
			}
			sealed = *candidate.AcceptedIntent
			candidate.AcceptedIntent.ID = "cannot-change-native-task"
			return nil
		})
	response, err := Submit(ctx, submitter, submission, struct{}{})
	if err != nil || response.Status != http.StatusAccepted {
		t.Fatalf("Submit = %d, %v", response.Status, err)
	}
	if store.published.ID != submission.Task.ID || store.published.AcceptedIntent == nil ||
		*store.published.AcceptedIntent != sealed {
		t.Fatalf("published Task did not retain the exact recorded candidate: %+v", store.published)
	}
}

func TestTaskCandidateFailuresPreventNativePublication(t *testing.T) {
	saveError := errs.New(errs.KindStorageUnavailable, "candidate write failed")
	for _, mode := range []string{"wrong-key", "wrong-action", "system-actor", "nil-recorder", "save-failure", "cancelled"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			actor := workexecution.OperatorActor
			if mode == "system-actor" {
				actor = workexecution.SystemActor
			}
			submitter, submission, store := newCandidateFixture(t, actor)
			key, action := submission.Locator.Key, submission.Task.Action
			called := false
			record := func(context.Context, workexecution.Task) error {
				called = true
				switch mode {
				case "save-failure":
					return saveError
				case "cancelled":
					cancel()
				}
				return nil
			}
			switch mode {
			case "wrong-key":
				key = "different-request-key"
			case "wrong-action":
				action = workexecution.ActionRollback
			case "nil-recorder":
				record = nil
			}
			response, err := Submit(
				WithTaskCandidateRecorder(ctx, key, action, record),
				submitter,
				submission,
				struct{}{},
			)
			if response.Status != 0 || store.published.ID != "" {
				t.Fatalf("failed recorder admitted a native Task: %+v", store.published)
			}
			if called != (mode == "save-failure" || mode == "cancelled") {
				t.Fatalf("recorder invocation = %v", called)
			}
			switch mode {
			case "save-failure":
				if !errors.Is(err, saveError) {
					t.Fatalf("expected recorder error, got %v", err)
				}
			case "cancelled":
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("expected caller cancellation, got %v", err)
				}
			default:
				if kind, _ := errs.KindOf(err); kind != errs.KindStateConflict {
					t.Fatalf("expected authorization conflict, got %v", err)
				}
			}
		})
	}
}

func TestTaskSubmissionWithoutRecorderStillPublishes(t *testing.T) {
	submitter, submission, store := newCandidateFixture(t, workexecution.OperatorActor)
	response, err := Submit(t.Context(), submitter, submission, struct{}{})
	if err != nil || response.Status != http.StatusAccepted || store.published.ID != submission.Task.ID {
		t.Fatalf("ordinary submission did not publish its Task: status=%d, error=%v", response.Status, err)
	}
}

func newCandidateFixture(t *testing.T, actor workexecution.Actor) (*Submitter, Submission, *candidateStore) {
	t.Helper()
	at := time.Now().UTC()
	task := workexecution.Task{
		ID: ids.New(ids.KindTask), Actor: actor, Action: workexecution.ActionDeploy,
		Scope: workexecution.Scope{
			TenantID: ids.New(
				ids.KindTenant,
			), ProjectID: ids.New(ids.KindProject), EnvironmentID: ids.New(ids.KindEnvironment),
		},
		TargetID: ids.New(
			ids.KindService,
		), TargetName: "api", CreatedAt: at, UpdatedAt: at, Deadline: at.Add(time.Hour),
	}
	store := &candidateStore{revision: 1, taskKey: workqueue.TaskKey(task.ID)}
	protector, err := secretvalue.NewProtector(candidateCipher{}, candidateCipher{})
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := requestidempotency.NewCoordinator(protector)
	if err != nil {
		t.Fatal(err)
	}
	repository, err := acceptedactions.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	payloads, err := NewPayloads(repository, protector)
	if err != nil {
		t.Fatal(err)
	}
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := etcd.NewIdempotencyRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	submitter, err := NewSubmitter(payloads, queue, replay, coordinator)
	if err != nil {
		t.Fatal(err)
	}
	const route = "/services/{id}/deploy"
	locator := idempotency.IdempotencyLocator{
		ScopeKind: idempotency.IdempotencyScopeEnvironment, ScopeID: task.Scope.EnvironmentID,
		Method: http.MethodPost, Route: route, Key: "candidate-test-request-key",
	}
	intent, err := submitter.Begin(t.Context(), requestidempotency.CanonicalIntentV1{
		Method: http.MethodPost, Route: route,
		Scope: requestidempotency.Scope{Kind: requestidempotency.ScopeEnvironment, ID: task.Scope.EnvironmentID},
		Path:  []requestidempotency.PathBinding{{Name: "id", Value: task.TargetID}},
		Query: requestidempotency.Object(), Body: requestidempotency.NoBody(),
	}, locator)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(intent.Destroy)
	return submitter, intent.Submission(task, "service-deploy"), store
}

// This store distinguishes native Task publication from inert encrypted drafts
// staged earlier in Submit. It deliberately would record a late transaction
// even on a cancelled context, exposing a missing publication fence.
type candidateStore struct {
	keyvalue.Store
	revision  int64
	taskKey   string
	published workexecution.Task
}

func (store *candidateStore) Get(context.Context, string) (*keyvalue.GetResult, error) {
	return &keyvalue.GetResult{ReadRevision: store.revision}, nil
}

func (store *candidateStore) MeasureTransaction(_ context.Context, conditions []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionBudget, error) {
	return keyvalue.TransactionBudget{Operations: len(conditions) + len(mutations)}, nil
}

func (store *candidateStore) Transact(_ context.Context, _ []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	for _, mutation := range mutations {
		if mutation.Key == store.taskKey {
			task, err := workqueue.DecodeTask(mutation.Value)
			if err != nil {
				return keyvalue.TransactionResult{}, err
			}
			store.published = task
		}
	}
	store.revision++
	return keyvalue.TransactionResult{Succeeded: true, Revision: store.revision}, nil
}

type candidateCipher struct{}

func (candidateCipher) Seal(_ context.Context, plaintext []byte) ([]byte, error) {
	return append([]byte("sealed:"), plaintext...), nil
}

func (candidateCipher) Open(_ context.Context, ciphertext []byte) ([]byte, error) {
	return append([]byte(nil), ciphertext[len("sealed:"):]...), nil
}
