package backingservices

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestPostgresRuntimeChangeApplyReplaysExactSettingsWithoutNewReview(t *testing.T) {
	cipher := instanceRestoreApplyTestCipher{}
	protector, err := secretvalue.NewProtector(cipher, cipher)
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := requestidempotency.NewCoordinator(protector)
	if err != nil {
		t.Fatal(err)
	}
	cpus, command := 0.25, []string{}
	input := PostgresRuntimeChangeApplyRequest{BackingProjectID: ids.New(ids.KindProject),
		Approval: instanceRestoreReviewFixtureRef("e"), Maintenance: true,
		Settings: PostgresRuntimeChangeSettings{CPUs: &cpus, Command: &command}}
	version, digest, err := canonicalPostgresRuntimeChangeApply(t.Context(), input)
	if err != nil {
		t.Fatal(err)
	}
	evidence, err := coordinator.ProtectIntent(t.Context(), version, digest)
	if err != nil {
		t.Fatal(err)
	}
	defer evidence.Destroy()
	intent, err := evidence.DurableRecord()
	if err != nil {
		t.Fatal(err)
	}
	defer clear(intent.Ciphertext)
	locator := idempotency.IdempotencyLocator{Method: http.MethodPost, ScopeKind: idempotency.IdempotencyScopeProject,
		ScopeID: input.BackingProjectID, Route: change.PostgresRuntimeChangeApplyRoute, Key: "postgres-approved-runtime"}
	key, err := idempotency.IdempotencyMarkerKey(locator)
	if err != nil {
		t.Fatal(err)
	}
	at, taskID := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC), ids.New(ids.KindTask)
	response := idempotency.IdempotencyResponse{Status: http.StatusAccepted, ContentKind: "application/json",
		Body: []byte(`{"task_id":"` + taskID + `"}`)}
	marker := idempotency.IdempotencyMarker{
		Kind:      idempotency.IdempotencyMarkerTask,
		State:     idempotency.IdempotencyMarkerPending,
		Locator:   locator,
		TaskID:    taskID,
		Intent:    intent,
		Response:  response,
		CreatedAt: at,
		UpdatedAt: at,
	}
	store := &instanceRestoreApplyReplayStore{t: t, key: key}
	replay, err := etcd.NewIdempotencyRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	// No review or placement reader is available during this retry.
	service := &PostgresRuntimeChangeService{
		accepted:    &acceptedaction.Submitter{},
		replay:      replay,
		coordinator: coordinator,
	}
	store.value, err = idempotency.EncodeIdempotencyMarker(marker)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Apply(t.Context(), locator.Key, input); !errors.Is(
		err,
		errs.New(errs.KindIdempotencyInProgress, ""),
	) {
		t.Fatalf("matching pending request returned %v", err)
	}
	marker.State, marker.TerminalAt, marker.RetainUntil = idempotency.IdempotencyMarkerCompleted, at, at.Add(
		idempotency.MarkerRetention,
	)
	store.value, err = idempotency.EncodeIdempotencyMarker(marker)
	if err != nil {
		t.Fatal(err)
	}
	got, err := service.Apply(t.Context(), locator.Key, input)
	if err != nil || got.Status != response.Status || !bytes.Equal(got.Body, response.Body) {
		t.Fatalf("completed request did not replay the exact Task receipt: %v", err)
	}
	for _, mutate := range []func(*PostgresRuntimeChangeApplyRequest){
		func(request *PostgresRuntimeChangeApplyRequest) { request.Settings.Command = nil },
		func(request *PostgresRuntimeChangeApplyRequest) { changed := 0.5; request.Settings.CPUs = &changed },
		func(request *PostgresRuntimeChangeApplyRequest) { request.Maintenance = false },
		func(request *PostgresRuntimeChangeApplyRequest) { request.After = []string{ids.New(ids.KindTask)} },
	} {
		changed := input
		mutate(&changed)
		if _, err := service.Apply(t.Context(), locator.Key, changed); !errors.Is(
			err,
			errs.New(errs.KindIdempotencyMismatch, ""),
		) {
			t.Fatalf("different intent reused the original request key: %v", err)
		}
	}
}

type postgresRuntimeChangeApplyTestReview func(context.Context, PostgresRuntimeChangeReviewRequest) (PreparedPostgresRuntimeChangeReview, error)

func (review postgresRuntimeChangeApplyTestReview) Review(
	ctx context.Context,
	request PostgresRuntimeChangeReviewRequest,
) (PreparedPostgresRuntimeChangeReview, error) {
	return review(ctx, request)
}

type postgresRuntimeChangeApplyTestRepository struct {
	postgresRuntimeChangeApplyRepository
	prepared []etcd.PostgresRuntimeChangeWorkInput
}

func (repository *postgresRuntimeChangeApplyTestRepository) PreparePostgresRuntimeChangeWork(_ context.Context,
	input etcd.PostgresRuntimeChangeWorkInput,
) (etcd.PreparedPostgresRuntimeChangeWork, error) {
	repository.prepared = append(repository.prepared, input)
	return etcd.PreparedPostgresRuntimeChangeWork{
		Task: input.Accepted.Task,
		Item: workexecution.Item{TaskID: input.Accepted.Task.ID},
	}, nil
}

func TestPostgresRuntimeChangeApplyRevalidatesWhenPreparingAcceptedTask(t *testing.T) {
	project, environment := ids.New(ids.KindProject), ids.New(ids.KindEnvironment)
	operatorApproval := instanceRestoreReviewFixtureRef("e")
	nativePlan := instanceRestoreReviewFixtureRef("a")
	at := time.Now().UTC()
	snapshot := workqueue.TaskSnapshot{Revision: 7, Task: workexecution.Task{
		ID: ids.New(ids.KindTask), Actor: workexecution.OperatorActor, Action: workexecution.ActionUpdate,
		TargetID: project, Scope: workexecution.Scope{ProjectID: project, EnvironmentID: environment},
		AcceptedIntent: &operatorApproval, UpdatedAt: at, Deadline: at.Add(time.Hour),
	}}
	command := []string{"postgres", "-c", "max_connections=150"}
	input := PostgresRuntimeChangeApplyRequest{BackingProjectID: project, Approval: operatorApproval, Maintenance: true,
		Settings: PostgresRuntimeChangeSettings{Command: &command}}
	source := PreparedPostgresRuntimeChangeReview{
		approval: operatorApproval,
		ready:    true,
		work: etcd.PostgresRuntimeChangeWorkInput{
			Plan:     change.Plan{BackingProject: project, Environment: environment, Maintenance: true},
			Approval: nativePlan, Runtime: []byte("reviewed runtime"),
		},
	}
	repository := &postgresRuntimeChangeApplyTestRepository{}
	service := &PostgresRuntimeChangeService{repository: repository,
		reviews: postgresRuntimeChangeApplyTestReview(
			func(_ context.Context, request PostgresRuntimeChangeReviewRequest) (
				PreparedPostgresRuntimeChangeReview, error,
			) {
				if request.ProjectID != project || request.ReviewID != operatorApproval.ID || !request.Maintenance ||
					request.Settings.Command == nil || !slices.Equal(*request.Settings.Command, command) {
					t.Fatal("accepted Task lost the approved review inputs")
				}
				review := source
				review.work.Runtime = bytes.Clone(source.work.Runtime)
				return review, nil
			},
		)}
	prepared, err := service.prepareAccepted(t.Context(), snapshot, snapshot.Revision, at, input)
	if err != nil || len(repository.prepared) != 1 || repository.prepared[0].Approval != nativePlan ||
		!repository.prepared[0].PreparedAt.Equal(
			at,
		) || prepared.Task.ID != snapshot.Task.ID || prepared.Graph[0].TaskID != snapshot.Task.ID {
		t.Fatalf("verified input did not prepare the original accepted Task: %v", err)
	}
	source.ready = false
	if _, err := service.prepareAccepted(t.Context(), snapshot, snapshot.Revision, at, input); !errors.Is(
		err,
		errs.New(errs.KindRequestUnavailable, ""),
	) {
		t.Fatalf("accepted Task ignored lost runtime-change readiness: %v", err)
	}
	source.ready, source.approval = true, instanceRestoreReviewFixtureRef("b")
	if _, err := service.prepareAccepted(t.Context(), snapshot, snapshot.Revision, at, input); !errors.Is(
		err,
		errs.New(errs.KindStateConflict, ""),
	) ||
		len(repository.prepared) != 1 {
		t.Fatalf("changed review reached native Work publication: %v", err)
	}
}
