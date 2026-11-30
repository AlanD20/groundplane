package gitpreview

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

var previewTestTime = time.Date(2026, time.November, 30, 0, 0, 0, 0, time.UTC)

// TASK-147 tests the analogous authority barrier. Closing a preview stops a
// waiting Git side-effect admission and then retires only its original owner.
func TestLifecycleCloseFencesInFlightBuildAndLateEvents(t *testing.T) {
	coordinator, native, identity, admission := newLifecycleFixture(t)
	native.beforeRelease = newPause()
	build := advanceAsync(t.Context(), coordinator, identity)
	<-native.beforeRelease.arrived
	open := readPreview(t, coordinator.repository, identity)
	oldState := phase(t, open, PhaseOpen, 1, 1)
	if oldState.EnvironmentID == "" || oldState.Profile.Hostname == "" {
		t.Fatal("build reached the native boundary without sealed Environment or hostname")
	}
	closePreview(t, coordinator.repository, identity, admission)
	progress, err := coordinator.Advance(t.Context(), identity)
	requireProgress(t, progress, err, StageRetired)
	close(native.beforeRelease.resume)
	result := <-build
	requireKind(t, result.err, errs.KindStateConflict)
	if !slices.Equal(native.stages(), []Stage{StageEnvironment, StageZone, StageService, StageRoute,
		StageWithdrawHostname, StageRetireDelivery, StageDeleteEnvironment}) {
		t.Fatalf("old build was issued or cleanup ran out of order: %v", native.stages())
	}
	_, err = coordinator.repository.Observe(
		t.Context(),
		readPreview(t, coordinator.repository, identity),
		observed(identity, "b", true),
		admission,
	)
	if err != nil {
		t.Fatal(err)
	}
	_, err = coordinator.repository.ConfirmClosed(t.Context(), open, admission)
	requireKind(t, err, errs.KindStateConflict)
	progress, err = coordinator.Advance(t.Context(), identity)
	requireProgress(t, progress, err, StageReady)
	newState := phase(t, readPreview(t, coordinator.repository, identity), PhaseOpen, 2, 1)
	if newState.EnvironmentID == oldState.EnvironmentID || newState.Profile.Hostname == oldState.Profile.Hostname {
		t.Fatal("reopen reused the old Environment or hostname")
	}
}

// TASK-67 tests the analogous Route barrier. An accepted hostname publication
// with a late reply must be withdrawn and cannot report stale readiness.
func TestLifecycleCloseWithdrawsAcceptedPublicationBeforeDeletion(t *testing.T) {
	coordinator, native, identity, admission := newLifecycleFixture(t)
	native.afterHostname = newPause()
	publish := advanceAsync(t.Context(), coordinator, identity)
	<-native.afterHostname.arrived
	closePreview(t, coordinator.repository, identity, admission)
	progress, err := coordinator.Advance(t.Context(), identity)
	requireProgress(t, progress, err, StageRetired)
	close(native.afterHostname.resume)
	result := <-publish
	requireKind(t, result.err, errs.KindStateConflict)
	retired := phase(t, readPreview(t, coordinator.repository, identity), PhaseRetired, 1, 1)
	if proof := currentReady(t, coordinator, native, retired); proof.ReleaseID != "" {
		t.Fatal("late publication wrote ready proof for retired generation")
	}
	if result.progress.Stage == StageReady ||
		!slices.Equal(native.stages(), []Stage{StageEnvironment, StageZone, StageService, StageRoute,
			StageRelease, StagePublishHostname, StageWithdrawHostname, StageRetireDelivery, StageDeleteEnvironment}) {
		t.Fatalf(
			"late publication reported ready or cleanup skipped ownership: %+v, %v",
			result.progress,
			native.stages(),
		)
	}
}

func TestLifecycleHeadChangeReusesSetupAndPinsCurrentRelease(t *testing.T) {
	coordinator, native, identity, admission := newLifecycleFixture(t)
	progress, err := coordinator.Advance(t.Context(), identity)
	requireProgress(t, progress, err, StageReady)
	before := phase(t, readPreview(t, coordinator.repository, identity), PhaseOpen, 1, 1)
	first := currentReady(t, coordinator, native, before)
	if first.ReleaseID == "" || first.HeadSHA != before.HeadSHA || first.RouteID != before.RouteID {
		t.Fatalf("first head lacks exact ready proof: %+v", first)
	}
	// The original Zone preparation could have exposed a mutable desired-state
	// revision since superseded by Service and Route creation.
	_, err = native.store.Transact(t.Context(), nil, []keyvalue.Mutation{{Type: keyvalue.MutationDelete,
		Key: "/native/" + generationKey(before, StageZone, 0)}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = coordinator.repository.Observe(
		t.Context(),
		readPreview(t, coordinator.repository, identity),
		observed(identity, "c", true),
		admission,
	)
	if err != nil {
		t.Fatal(err)
	}
	newHead := phase(t, readPreview(t, coordinator.repository, identity), PhaseOpen, 1, 2)
	if proof := currentReady(t, coordinator, native, newHead); proof.ReleaseID != "" {
		t.Fatal("new head inherited previous ready proof")
	}
	progress, err = coordinator.Advance(t.Context(), identity)
	requireProgress(t, progress, err, StageReady)
	after := phase(t, readPreview(t, coordinator.repository, identity), PhaseOpen, 1, 2)
	second := currentReady(t, coordinator, native, after)
	if second.ReleaseID == "" || second.ReleaseID == first.ReleaseID || second.HeadSHA != after.HeadSHA {
		t.Fatalf("new head lacks a separate ready proof: %+v", second)
	}
	if before.EnvironmentID != after.EnvironmentID || before.Profile != after.Profile ||
		!slices.Equal(native.stages(), []Stage{
			StageEnvironment, StageZone, StageService, StageRoute, StageRelease, StagePublishHostname, StageRelease, StagePublishHostname,
		}) {
		t.Fatalf("new head replaced setup or did not receive a new native release: %v", native.stages())
	}
}

func currentReady(t *testing.T, coordinator *Coordinator, native *nativeLifecycle, state State) ReadyProof {
	t.Helper()
	at, err := native.store.GetMany(t.Context(), keyvalue.GetManyRequest{})
	if err != nil {
		t.Fatal(err)
	}
	proof, err := coordinator.repository.ReadReady(t.Context(), state, at.ReadRevision)
	if err != nil {
		t.Fatal(err)
	}
	return proof
}

// RUN-09 covers analogous host cleanup retention. Pending or failed native
// teardown cannot free capacity for another owner before a proven retry.
func TestLifecycleRequiresTerminalCleanupProofBeforeRelease(t *testing.T) {
	coordinator, native, identity, admission := newLifecycleFixture(t)
	closePreview(t, coordinator.repository, identity, admission)
	native.deleteStatus = NativePending
	progress, err := coordinator.Advance(t.Context(), identity)
	if err != nil || progress != (Progress{Stage: StageDeleteEnvironment, Status: NativePending}) {
		t.Fatalf("pending native deletion became terminal: %+v, %v", progress, err)
	}
	competing := identity
	competing.Number++
	_, err = coordinator.repository.Observe(
		t.Context(),
		readPreview(t, coordinator.repository, competing),
		observed(competing, "a", true),
		admission,
	)
	requireKind(t, err, errs.KindResourceInUse)
	native.deleteStatus = NativeFailed
	progress, err = coordinator.Advance(t.Context(), identity)
	if err != nil || progress != (Progress{Stage: StageDeleteEnvironment, Status: NativeFailed}) {
		t.Fatalf("failed native deletion lost its evidence: %+v, %v", progress, err)
	}
	failed := readPreview(t, coordinator.repository, identity)
	phase(t, failed, PhaseCleanupFailed, 1, 1)
	progress, err = coordinator.Advance(t.Context(), identity)
	if err != nil || progress.Status != NativeFailed {
		t.Fatalf("failure without native Retry freed capacity, got %+v, %v", progress, err)
	}
	native.deleteStatus = NativeCompleted
	native.cleanupTask.Revision = native.store.evidence(workqueue.TaskKey(native.cleanupTask.Task.ID)).ModRevision
	native.cleanupTask.Task.FinishedAt = nil
	progress, err = coordinator.Advance(t.Context(), identity)
	requireProgress(t, progress, err, StageRetired)
	if native.lastDeleteAttempt != 2 {
		t.Fatalf("native retry did not capture attempt two: %d", native.lastDeleteAttempt)
	}
	_, err = coordinator.repository.Observe(
		t.Context(),
		readPreview(t, coordinator.repository, competing),
		observed(competing, "a", true),
		admission,
	)
	if err != nil {
		t.Fatal(err)
	}
}

type pausedEffect struct {
	arrived chan struct{}
	resume  chan struct{}
	once    sync.Once
}

func newPause() *pausedEffect {
	return &pausedEffect{arrived: make(chan struct{}), resume: make(chan struct{})}
}

func (pause *pausedEffect) block() {
	if pause != nil {
		pause.once.Do(func() {
			close(pause.arrived)
			<-pause.resume
		})
	}
}

type advanceResult struct {
	progress Progress
	err      error
}

func advanceAsync(ctx context.Context, coordinator *Coordinator, identity Identity) <-chan advanceResult {
	results := make(chan advanceResult, 1)
	go func() {
		progress, err := coordinator.Advance(ctx, identity)
		results <- advanceResult{progress, err}
	}()
	return results
}

func closePreview(t *testing.T, repository *Repository, identity Identity, admission Admission) {
	t.Helper()
	if _, err := repository.ConfirmClosed(t.Context(), readPreview(t, repository, identity), admission); err != nil {
		t.Fatal(err)
	}
}

func requireProgress(t *testing.T, progress Progress, err error, expected Stage) {
	t.Helper()
	if err != nil || progress.Stage != expected || progress.Status != NativeCompleted {
		t.Fatalf("expected completed %s, got %+v, %v", expected, progress, err)
	}
}

type nativeLifecycle struct {
	store             *memoryStore
	policyGuard       keyvalue.Condition
	beforeRelease     *pausedEffect
	afterHostname     *pausedEffect
	deleteStatus      NativeStatus
	lastDeleteAttempt uint64
	cleanupTask       workqueue.TaskSnapshot
	mu                sync.Mutex
	trace             []Stage
}

func newLifecycleFixture(t *testing.T) (*Coordinator, *nativeLifecycle, Identity, Admission) {
	t.Helper()
	store := newMemoryStore()
	repository := &Repository{store: store}
	admission := testAdmission(store)
	native := &nativeLifecycle{store: store, policyGuard: admission.Guards[0]}
	coordinator, err := NewCoordinator(repository, native, native, native, native, native)
	if err != nil {
		t.Fatal(err)
	}
	identity := previewIdentity()
	if _, err := repository.Observe(t.Context(), readPreview(t, repository, identity), observed(identity, "a", true), admission); err != nil {
		t.Fatal(err)
	}
	return coordinator, native, identity, admission
}

func (native *nativeLifecycle) CaptureOpen(context.Context, State) (CapturedPolicy, error) {
	return CapturedPolicy{
		ConnectionGeneration: 1,
		PolicyRevision:       native.policyGuard.ModRevision,
		PresetID:             "sha256:" + strings.Repeat("e", 64),
		PreviewDomain:        "preview.example.test",
		CIDRPool:             "10.50.0.0/24",
		Conditions:           []keyvalue.Condition{native.policyGuard},
	}, nil
}

func (native *nativeLifecycle) EnsureEnvironment(
	ctx context.Context,
	operation GenerationOperation,
) (EnvironmentReceipt, error) {
	receipt, err := native.record(ctx, operation, StageEnvironment)
	return EnvironmentReceipt{
		NativeReceipt: receipt,
		EnvironmentID: ids.DeriveAt(ids.KindEnvironment, previewTestTime, operation.IdempotencyKey, "native-test"),
	}, err
}

func (native *nativeLifecycle) EnsureZone(
	ctx context.Context,
	operation GenerationOperation,
	_ string,
) (ZoneReceipt, error) {
	receipt, err := native.record(ctx, operation, StageZone)
	return ZoneReceipt{
		NativeReceipt: receipt,
		ZoneID:        ids.DeriveAt(ids.KindNetwork, previewTestTime, operation.IdempotencyKey, "native-test"),
	}, err
}

func (native *nativeLifecycle) EnsureService(
	ctx context.Context,
	operation GenerationOperation,
	_, _ string,
) (ServiceReceipt, error) {
	receipt, err := native.record(ctx, operation, StageService)
	return ServiceReceipt{
		NativeReceipt: receipt,
		ServiceID:     ids.DeriveAt(ids.KindService, previewTestTime, operation.IdempotencyKey, "native-test"),
	}, err
}

func (native *nativeLifecycle) EnsureRelease(
	ctx context.Context,
	operation HeadOperation,
	serviceID string,
) (ReleaseReceipt, error) {
	native.beforeRelease.block()
	receipt, err := native.record(ctx, operation.GenerationOperation, StageRelease)
	return ReleaseReceipt{NativeReceipt: receipt, ServiceID: serviceID, HeadSHA: operation.HeadSHA,
		DeploymentID: ids.DeriveAt(
			ids.KindDeployment,
			previewTestTime,
			operation.IdempotencyKey,
			"native-test",
		), ImageDigest: "sha256:" + strings.Repeat("a", 64)}, err
}

func (native *nativeLifecycle) EnsureRoute(
	ctx context.Context,
	operation HeadOperation,
	_ string,
) (RouteReceipt, error) {
	receipt, err := native.record(ctx, operation.GenerationOperation, StageRoute)
	return RouteReceipt{
		NativeReceipt: receipt,
		RouteID:       ids.DeriveAt(ids.KindRoute, previewTestTime, operation.IdempotencyKey, "native-test"),
	}, err
}

func (native *nativeLifecycle) PublishHostname(
	ctx context.Context,
	operation HeadOperation,
	_ ReleaseReceipt,
	_ string,
) (NativeReceipt, error) {
	receipt, err := native.record(ctx, operation.GenerationOperation, StagePublishHostname)
	native.afterHostname.block()
	return receipt, err
}

func (native *nativeLifecycle) WithdrawHostname(
	ctx context.Context,
	operation CleanupOperation,
) (NativeReceipt, error) {
	return native.record(ctx, operation.GenerationOperation, StageWithdrawHostname)
}

func (native *nativeLifecycle) RetireDelivery(ctx context.Context, operation CleanupOperation) (NativeReceipt, error) {
	return native.record(ctx, operation.GenerationOperation, StageRetireDelivery)
}

func (native *nativeLifecycle) DeleteEnvironment(
	ctx context.Context,
	operation CleanupOperation,
) (NativeReceipt, error) {
	native.lastDeleteAttempt = operation.Attempt
	if native.deleteStatus == NativePending {
		return NativeReceipt{Status: NativePending}, nil
	}
	if native.deleteStatus == NativeFailed {
		task := workexecution.Task{ID: ids.New(ids.KindTask), ExpectedItems: 1, FinishedAt: &previewTestTime,
			Outcome: workexecution.Failed}
		guard := native.store.evidence(workqueue.TaskKey(task.ID))
		native.cleanupTask = workqueue.TaskSnapshot{Task: task, Revision: guard.ModRevision}
		return NativeReceipt{Status: NativeFailed, FailureTaskID: task.ID, Conditions: []keyvalue.Condition{guard}}, nil
	}
	result, err := native.record(ctx, operation.GenerationOperation, StageDeleteEnvironment)
	if err == nil && operation.EnvironmentID != "" {
		result.ReleaseLease = fakeLeaseRelease(native.store)
	}
	return result, err
}

func (native *nativeLifecycle) ReadTask(
	_ context.Context,
	taskID string,
	_ int64,
) (workqueue.TaskSnapshot, int64, error) {
	if taskID != native.cleanupTask.Task.ID {
		return workqueue.TaskSnapshot{}, 0, errs.New(errs.KindTaskNotFound, "test cleanup Task is missing")
	}
	return native.cleanupTask, native.cleanupTask.Revision, nil
}

func (native *nativeLifecycle) record(
	ctx context.Context,
	operation GenerationOperation,
	stage Stage,
) (NativeReceipt, error) {
	key := "/native/" + operation.IdempotencyKey
	existing, err := native.store.Get(ctx, key)
	if err != nil {
		return NativeReceipt{}, err
	}
	if existing.Entry != nil {
		return nativeCompleted(key, existing.Entry.ModRevision), nil
	}
	guards := append(slices.Clone(operation.Conditions), keyvalue.Condition{Key: key})
	result, err := native.store.Transact(ctx, guards, []keyvalue.Mutation{put(key, []byte(stage))})
	if err != nil {
		return NativeReceipt{}, err
	}
	if !result.Succeeded {
		return NativeReceipt{}, stateConflict()
	}
	native.mu.Lock()
	native.trace = append(native.trace, stage)
	native.mu.Unlock()
	return nativeCompleted(key, result.Revision), nil
}

func nativeCompleted(key string, revision int64) NativeReceipt {
	return NativeReceipt{Status: NativeCompleted, Conditions: []keyvalue.Condition{{Key: key, ModRevision: revision}}}
}

func (native *nativeLifecycle) stages() []Stage {
	native.mu.Lock()
	defer native.mu.Unlock()
	return slices.Clone(native.trace)
}
