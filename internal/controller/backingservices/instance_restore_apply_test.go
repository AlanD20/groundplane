package backingservices

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backupsecret"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestInstanceRestoreApplyReplaysBeforeReadingCurrentAuthority(t *testing.T) {
	cipher := instanceRestoreApplyTestCipher{}
	protector, err := secretvalue.NewProtector(cipher, cipher)
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := requestidempotency.NewCoordinator(protector)
	if err != nil {
		t.Fatal(err)
	}
	input := InstanceRestoreApplyRequest{
		BackingProjectID: ids.New(ids.KindProject),
		RecoveryPointID:  ids.New(ids.KindRecoveryPoint),
		Approval:         instanceRestoreReviewFixtureRef("e"),
	}
	version, digest, err := canonicalInstanceRestoreApply(t.Context(), input)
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
		ScopeID: input.BackingProjectID, Route: "/backing-services/{project_id}/restores", Key: "approved-instance-restore"}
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
	// There is deliberately no runtime or owner available during replay.
	service := &InstanceRestoreApplyService{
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
		t.Fatalf("matching pending request = %v", err)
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
		t.Fatalf("settled matching request did not replay the original Task: %s (%v)", got.Body, err)
	}
	input.After = []string{ids.New(ids.KindTask)}
	if _, err := service.Apply(t.Context(), locator.Key, input); !errors.Is(
		err,
		errs.New(errs.KindIdempotencyMismatch, ""),
	) {
		t.Fatalf("changed dependency list did not conflict with protected intent: %v", err)
	}
}

func TestInstanceRestoreApplyPromotesOriginalTaskWithExactReviewGuards(t *testing.T) {
	fixture := newInstanceRestoreReviewFixture(t, "mysql")
	fixture.selection.Artifact.Encryption.SecretSlotId = backupsecret.CurrentAgeIdentitySlotID
	fixture.selection.Artifact.Encryption.SecretSlot = fixture.selection.Artifact.Object.Connector.Connector
	reviews, err := NewInstanceRestoreReviewService(
		instanceRestoreApplySelection{fixture},
		fixture.reviewRuntime,
		fixture.reviewMySQLTool,
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := reviews.ConfigureMySQLServingRootReview(fixture.reviewMySQLServingRoot); err != nil {
		t.Fatal(err)
	}
	request := InstanceRestoreReviewRequest{
		BackingProjectID: fixture.selection.Owner.ProjectID,
		RecoveryPointID:  fixture.selection.Point.Record.ID,
	}
	review, err := reviews.Review(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	input := InstanceRestoreApplyRequest{
		BackingProjectID: request.BackingProjectID,
		RecoveryPointID:  request.RecoveryPointID,
		Approval:         review.Approval,
		After:            []string{ids.NewAt(ids.KindTask, at, 60)},
	}
	snapshot := workqueue.TaskSnapshot{Revision: 7, Task: workexecution.Task{ID: ids.NewAt(ids.KindTask, at, 61),
		Actor: workexecution.OperatorActor, Action: workexecution.ActionRestore, TargetID: request.BackingProjectID,
		Scope: workexecution.Scope{
			ProjectID:     request.BackingProjectID,
			EnvironmentID: fixture.selection.Owner.EnvironmentID,
		}, After: slices.Clone(input.After)}}
	gate := keyvalue.Condition{Key: "/test/backing-executor", ModRevision: 4}
	repository := &instanceRestoreApplyWorkFixture{guard: fixture.selection.Conditions[0]}
	service := &InstanceRestoreApplyService{reviews: reviews, repository: repository,
		readiness: func(context.Context, PreparedInstanceRestoreReview) ([]keyvalue.Condition, error) {
			return []keyvalue.Condition{gate}, nil
		}}
	prepared, err := service.prepareAcceptedRestore(t.Context(), snapshot, 9, at, input)
	if err != nil {
		t.Fatal(err)
	}
	if prepared.Task.ID != snapshot.Task.ID || len(prepared.Graph) != 1 ||
		prepared.Graph[0].TaskID != snapshot.Task.ID ||
		prepared.Graph[0].Operation != workexecution.BackingChange ||
		len(prepared.Authority.Mutations) != 1 ||
		len(prepared.Authority.Conditions) != len(review.Conditions)+1 ||
		!slices.Contains(prepared.Authority.Conditions, gate) ||
		repository.input.Accepted.Revision != snapshot.Revision ||
		repository.input.Approval != review.Approval ||
		!bytes.Equal(repository.input.Runtime, review.Runtime) ||
		!bytes.Equal(repository.input.PriorRuntime, review.PriorRuntime) {
		t.Fatalf("proposal lost exact original Task or review authority: %#v", prepared)
	}
	for _, condition := range review.Conditions {
		if !slices.Contains(prepared.Authority.Conditions, condition) {
			t.Fatalf("publication lost reviewed condition: %#v", condition)
		}
	}
	repository.guard.ModRevision++
	if prepared, err = service.prepareAcceptedRestore(t.Context(), snapshot, 9, at, input); err == nil ||
		len(prepared.Authority.Mutations) != 0 {
		t.Fatalf("changed review guard admitted runnable work: %#v, %v", prepared, err)
	}
	fixture.profile.Service.Resources.Mem = "1g"
	if prepared, err = service.prepareAcceptedRestore(t.Context(), snapshot, 10, at, input); !errors.Is(
		err,
		errs.New(errs.KindStateConflict, ""),
	) ||
		len(prepared.Graph) != 0 ||
		repository.calls != 2 {
		t.Fatalf("stale approval reached native preparation: %#v, %v", prepared, err)
	}
}

type instanceRestoreApplySelection struct{ fixture *instanceRestoreReviewFixture }

func (selection instanceRestoreApplySelection) PrepareInstanceRestoreSelection(_ context.Context,
	input backupplanning.InstanceRestoreSelectionInput,
) (backupplanning.InstanceRestoreSelection, error) {
	selected := selection.fixture.selection
	if input.UsesOldIdentity || input.BackingProjectID != selected.Owner.ProjectID ||
		input.RecoveryPointID != selected.Point.Record.ID {
		return backupplanning.InstanceRestoreSelection{}, invalidInstanceRestoreReview()
	}
	return selected, nil
}

type instanceRestoreApplyWorkFixture struct {
	guard keyvalue.Condition
	input etcd.BackingInstanceRestoreWorkInput
	calls int
}

func (*instanceRestoreApplyWorkFixture) ReadBackingBackupTaskAcceptance(
	context.Context,
	string,
) (etcd.BackupTaskAcceptance, error) {
	panic("Task promotion must use the original accepted snapshot")
}

func (fixture *instanceRestoreApplyWorkFixture) PrepareBackingInstanceRestoreWork(_ context.Context,
	input etcd.BackingInstanceRestoreWorkInput,
) (etcd.PreparedBackingInstanceRestoreWork, error) {
	input.Runtime = bytes.Clone(input.Runtime)
	input.PriorRuntime = bytes.Clone(input.PriorRuntime)
	input.PriorAbsence = bytes.Clone(input.PriorAbsence)
	fixture.input, fixture.calls = input, fixture.calls+1
	task := input.Accepted.Task
	return etcd.PreparedBackingInstanceRestoreWork{
		Task: task,
		Item: workexecution.Item{TaskID: task.ID, Operation: workexecution.BackingChange},
		Authority: workqueue.Change{Conditions: []keyvalue.Condition{fixture.guard},
			Mutations: []keyvalue.Mutation{
				{Key: "/test/native-backing-restore", Type: keyvalue.MutationPut, Value: []byte("native work")},
			}},
	}, nil
}

type instanceRestoreApplyReplayStore struct {
	keyvalue.Store
	t     *testing.T
	key   string
	value []byte
}

func (store *instanceRestoreApplyReplayStore) Get(_ context.Context, key string) (*keyvalue.GetResult, error) {
	if key != store.key {
		store.t.Fatalf("unexpected idempotency key %q", key)
	}
	return &keyvalue.GetResult{ReadRevision: 8, Entry: &keyvalue.KeyValue{Key: key, ModRevision: 7}}, nil
}

func (store *instanceRestoreApplyReplayStore) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	if request.Revision != 8 || !slices.Equal(request.Keys, []string{store.key}) {
		store.t.Fatalf("protected replay did not use fixed evidence: %#v", request)
	}
	return &keyvalue.GetManyResult{ReadRevision: 8, Values: []*keyvalue.KeyValue{{
		Key: store.key, ModRevision: 7, Value: bytes.Clone(store.value),
	}}}, nil
}

type instanceRestoreApplyTestCipher struct{}

func (instanceRestoreApplyTestCipher) Seal(_ context.Context, plain []byte) ([]byte, error) {
	return append([]byte{1}, plain...), nil
}

func (instanceRestoreApplyTestCipher) Open(_ context.Context, ciphertext []byte) ([]byte, error) {
	return bytes.Clone(ciphertext[1:]), nil
}
