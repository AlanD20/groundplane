package controllerupgrade

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"testing/fstest"
	"testing/synctest"
	"time"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/taskprogress"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/agentchannel"
	"github.com/AlanD20/groundplane/internal/controller/localagent"
	"github.com/AlanD20/groundplane/internal/infra/consolerelease"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// Rationale: the predecessor may only commit the handoff; the candidate must
// resume the same Task, authenticate its Agent and qualify before completion.
func TestCoordinatorHandsOffThenQualifiesSameTask(t *testing.T) {
	h := newCoordinatorHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	h.unit.launch = cancel
	old := h.coordinator(t, h.input.PreviousController)
	if err := old.Restore(ctx, h.expected); err != nil {
		t.Fatal(err)
	}
	status, err := old.Execute(ctx, h.expected, true, h.progress(ctx))
	if !errors.Is(err, context.Canceled) || status.Outcome != "" ||
		h.store.current().Phase != upgrade.PhaseActivating ||
		len(h.agents.goals) != 0 {
		t.Fatalf("handoff = %s, %v, journal %s", status.Outcome, err, h.store.current().Phase)
	}
	h.store.startCandidate()
	candidate := h.coordinator(t, h.input.Manifest.ControllerSHA256)
	if err := candidate.Restore(context.Background(), h.expected); err != nil {
		t.Fatal(err)
	}
	status, err = candidate.Execute(
		context.Background(),
		h.expected,
		true,
		h.progress(context.Background()),
	)
	if err != nil || status.Outcome != workexecution.Succeeded ||
		h.store.current().Phase != upgrade.PhaseHealthy ||
		len(h.agents.goals) != 1 ||
		h.agents.goals[0] != localagent.UpdateFinish ||
		len(h.agents.preparedGoals) != 1 || h.agents.preparedGoals[0] != localagent.UpdateFinish {
		t.Fatalf("qualification = %s, %v, journal %s", status.Outcome, err, h.store.current().Phase)
	}
}

// UP-08: a Console probe must examine the running trial after Agent recovery,
// and a failed probe must remain a native rollback, never a healthy commit.
func TestCoordinatorQualifiesTrialConsoleBeforeHealthy(t *testing.T) {
	for _, outcome := range []string{"healthy", "rollback"} {
		t.Run(outcome, func(t *testing.T) {
			h := newCoordinatorHarness(t)
			h.store.prepareExpected(h.expected)
			h.store.startCandidate()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			h.unit.launch = cancel
			console, err := consolerelease.New(filepath.Join(t.TempDir(), "console"), fstest.MapFS{
				"index.html": {Data: []byte("<html>Controller Console</html>")},
			}, "console/v0.0.2")
			if err != nil {
				t.Fatal(err)
			}
			if err := console.BindAPIDocument([]byte("predecessor API")); err != nil {
				t.Fatal(err)
			}
			if outcome == "rollback" {
				if err := console.BindAPIDocument([]byte("different candidate API")); err != nil {
					t.Fatal(err)
				}
			}
			var cause error
			called := 0
			h.trialConsole = func(probeContext context.Context, journal upgrade.Journal) error {
				called++
				if journal.Phase != upgrade.PhaseStarting || journal.TrialBootID == "" ||
					!journal.SameOperation(h.expected) || h.store.current().Phase != upgrade.PhaseStarting {
					t.Fatal("Console probe did not receive the exact ongoing trial")
				}
				if h.agents.agent.Image != journal.Manifest.AgentImage ||
					h.agents.agent.Generation != h.input.Agent.Generation+1 ||
					h.agents.agent.Phase != localagent.PhaseReady {
					t.Fatal("Console probe ran before the candidate Agent was ready")
				}
				if _, bounded := probeContext.Deadline(); !bounded {
					t.Fatal("Console probe was not bounded by the trial deadline")
				}
				_, cause = console.Assets()
				return cause
			}
			candidate := h.coordinator(t, h.input.Manifest.ControllerSHA256)
			if err := candidate.Restore(ctx, h.expected); err != nil {
				t.Fatal(err)
			}
			progress := h.progress(ctx)
			result, err := candidate.Execute(ctx, h.expected, true, progress)
			if called != 1 {
				t.Fatalf("Console probe calls = %d, want 1", called)
			}
			journal := h.store.current()
			if outcome == "healthy" {
				if err != nil || result.Outcome != workexecution.Succeeded || journal.Phase != upgrade.PhaseHealthy ||
					h.unit.launches != 0 {
					t.Fatalf("Console trial success = %s, %v, journal %s", result.Outcome, err, journal.Phase)
				}
				return
			}
			if cause == nil || !errors.Is(err, context.Canceled) || result.Settled ||
				journal.Phase != upgrade.PhaseRollingBack ||
				journal.Failure == nil ||
				journal.Failure.Summary() != taskprogress.CaptureControllerFailure(cause).Summary() ||
				h.unit.launches != 1 {
				t.Fatalf("Console trial failure = %s, %v, journal %s", result.Outcome, err, journal.Phase)
			}
		})
	}
}

// UP-09: a failed post-commit Console receipt write must preserve the native
// success and its retry must run after exact Agent readiness on Healthy replay.
func TestCoordinatorQualifiedConsoleFailurePreservesHealthy(t *testing.T) {
	for _, path := range []string{"initial", "replay"} {
		t.Run(path, func(t *testing.T) {
			h := newCoordinatorHarness(t)
			h.store.prepareExpected(h.expected)
			h.store.startCandidate()
			if path == "replay" {
				h.store.journal.Phase = upgrade.PhaseHealthy
			}
			called := 0
			h.qualifiedConsole = func(_ context.Context, journal upgrade.Journal) error {
				called++
				if journal.Phase != upgrade.PhaseHealthy || !journal.SameOperation(h.expected) ||
					journal.TrialBootID == "" || h.store.current().Phase != upgrade.PhaseHealthy {
					t.Fatal("Console publication did not follow the exact Healthy journal")
				}
				if h.agents.agent.Image != journal.Manifest.AgentImage ||
					h.agents.agent.Generation != h.input.Agent.Generation+1 ||
					h.agents.agent.Phase != localagent.PhaseReady {
					t.Fatal("Console publication ran before the candidate Agent was ready")
				}
				return errors.New("receipt write unavailable")
			}
			candidate := h.coordinator(t, h.input.Manifest.ControllerSHA256)
			if err := candidate.Restore(t.Context(), h.expected); err != nil {
				t.Fatal(err)
			}
			result, err := candidate.Execute(t.Context(), h.expected, true, h.progress(t.Context()))
			if err != nil || !result.Settled || result.Outcome != workexecution.Succeeded || result.Failure != nil ||
				called != 1 || h.unit.launches != 0 || h.store.current().Phase != upgrade.PhaseHealthy {
				t.Fatalf("qualified Console retry = %s, %v, journal %s, callback calls %d", result.Outcome, err,
					h.store.current().Phase, called)
			}
		})
	}
}

// The paired parent may still own the previous journal after Healthy. Reject
// the successor before its native staging or process handoff can replace it.
func TestCoordinatorPreservesJournalWhilePairedTaskOwnsConsole(t *testing.T) {
	h := newCoordinatorHarness(t)
	prior := h.expected
	prior.TaskID = ids.New(ids.KindTask)
	prior.Manifest.ControllerSHA256 = h.input.PreviousController
	h.store.prepareExpected(prior)
	h.store.startCandidate()
	h.store.journal.Phase = upgrade.PhaseHealthy
	previous := h.store.current()

	coordinator := h.coordinator(t, h.input.PreviousController)
	coordinator.beforeControllerUpdate = func(_ context.Context, candidate upgrade.Manifest) error {
		if candidate != h.expected.Manifest {
			t.Errorf("Console guard received a different candidate: %+v", candidate)
		}
		return errs.New(errs.KindResourceInUse, "paired activation still owns the Console selection")
	}
	if err := coordinator.Restore(t.Context(), h.expected); err != nil {
		t.Fatal(err)
	}
	result, err := coordinator.Execute(t.Context(), h.expected, true, h.progress(t.Context()))
	if err != nil || !result.Settled || result.Outcome != workexecution.Failed ||
		h.store.current() != previous || h.unit.launches != 0 {
		t.Fatalf("successor displaced paired journal: result=%+v err=%v journal=%+v", result, err, h.store.current())
	}
}

// Rationale: active application work cannot be aborted or replaced to make an
// upgrade proceed. A bounded failed drain releases only its admission hold.
func TestCoordinatorBusyDrainLeavesRuntimeAndDispatchUntouched(t *testing.T) {
	h := newCoordinatorHarness(t)
	coordinator := h.coordinator(t, h.input.PreviousController)
	h.work.busy = true
	h.work.onCheck = func() { h.now = h.now.Add(121 * time.Second) }
	session, err := h.sessions.Open(
		context.Background(), h.input.Agent.ID, h.input.Agent.Generation,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	if err := coordinator.Restore(context.Background(), h.expected); err != nil {
		t.Fatal(err)
	}
	status, err := coordinator.Execute(
		context.Background(),
		h.expected,
		true,
		h.progress(context.Background()),
	)
	if err != nil || status.Outcome != workexecution.Failed || h.store.found || h.unit.launches != 0 ||
		len(h.agents.goals) != 0 || !session.AssignmentsAllowed() {
		t.Fatalf("busy preparation = %s, %v, dispatch %t", status.Outcome, err, session.AssignmentsAllowed())
	}
}

func TestCoordinatorDrainDeadlinePreservesOccupiedWorkReason(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newCoordinatorHarness(t)
		coordinator := h.coordinator(t, h.input.PreviousController)
		h.work.busy = true
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()

		err := coordinator.validateAndDrain(ctx, &nativeOperation{expected: h.expected})
		if failure := taskprogress.CaptureControllerFailure(err); failure == nil || failure.Code != "resource_in_use" {
			t.Fatalf("expired drain lost the occupied work reason: %v", err)
		}
	})
}

func TestCoordinatorDrainDeadlineDuringReadPreservesOccupiedWorkReason(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newCoordinatorHarness(t)
		coordinator := h.coordinator(t, h.input.PreviousController)
		ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
		defer cancel()
		h.work.busy = true
		checks := 0
		h.work.onCheck = func() {
			checks++
			if checks == 2 {
				<-ctx.Done()
				h.work.checkErr = ctx.Err()
			}
		}

		err := coordinator.validateAndDrain(ctx, &nativeOperation{expected: h.expected})
		if failure := taskprogress.CaptureControllerFailure(err); checks != 2 || failure == nil ||
			failure.Code != "resource_in_use" {
			t.Fatalf("interrupted drain read lost the occupied work reason after %d checks: %v", checks, err)
		}
	})
}

// Rationale: candidate failure cannot claim success or rely on candidate code
// to restore the old executable. The predecessor resumes Agent recovery later.
func TestCoordinatorBadCandidateRequestsNativeRollbackAndPredecessorRecovers(t *testing.T) {
	h := newCoordinatorHarness(t)
	h.store.prepareExpected(h.expected)
	h.store.startCandidate()
	h.agents.err = errs.New(errs.KindTaskTimedOut, "candidate not ready")
	ctx, cancel := context.WithCancel(context.Background())
	h.unit.launch = cancel
	candidate := h.coordinator(t, h.input.Manifest.ControllerSHA256)
	if err := candidate.Restore(ctx, h.expected); err != nil {
		t.Fatal(err)
	}
	status, err := candidate.Execute(ctx, h.expected, true, h.progress(ctx))
	if !errors.Is(err, context.Canceled) || status.Outcome != "" ||
		h.store.current().Phase != upgrade.PhaseRollingBack {
		t.Fatalf("candidate failure = %s, %v, journal %s", status.Outcome, err, h.store.current().Phase)
	}
	h.store.restorePredecessor()
	h.agents.err = nil
	predecessor := h.coordinator(t, h.input.PreviousController)
	if err := predecessor.Restore(context.Background(), h.expected); err != nil {
		t.Fatal(err)
	}
	status, err = predecessor.Execute(
		context.Background(),
		h.expected,
		true,
		h.progress(context.Background()),
	)
	if err != nil || status.Outcome != workexecution.Failed ||
		h.store.current().Phase != upgrade.PhaseRecovered ||
		h.agents.goals[len(h.agents.goals)-1] != localagent.UpdateRestore ||
		len(h.agents.preparedGoals) == 0 ||
		h.agents.preparedGoals[len(h.agents.preparedGoals)-1] != localagent.UpdateRestore {
		t.Fatalf("predecessor recovery = %s, %v, journal %s", status.Outcome, err, h.store.current().Phase)
	}
}

// Rationale: Abort and activation must have one winner. A cancelled prepared
// operation never launches, while committed activation cannot cancel recovery.
func TestCoordinatorAbortHasOneWinnerWithActivation(t *testing.T) {
	for _, committed := range []bool{false, true} {
		t.Run(map[bool]string{false: "prepared", true: "activated"}[committed], func(t *testing.T) {
			h := newCoordinatorHarness(t)
			h.store.prepareExpected(h.expected)
			if committed {
				h.store.journal.Phase = upgrade.PhaseActivating
			}
			coordinator := h.coordinator(t, h.input.PreviousController)
			if err := coordinator.Restore(context.Background(), h.expected); err != nil {
				t.Fatal(err)
			}
			err := coordinator.RequestAbort(context.Background(), h.expected.TaskID)
			if committed {
				if err != nil || coordinator.active.aborted || h.store.current().Phase != upgrade.PhaseActivating {
					t.Fatalf("committed abort = %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			status, err := coordinator.Execute(
				context.Background(),
				h.expected,
				true, h.progress(
					context.Background()))

			if err != nil || status.Outcome != workexecution.Cancelled ||
				h.store.current().Phase != upgrade.PhaseCancelled ||
				h.unit.launches != 0 {
				t.Fatalf("prepared abort = %s, %v", status.Outcome, err)
			}
		})
	}
}

// Rationale: an expired native Task must retain its claim until both executable
// and Agent recovery are proved; a storage outage cannot erase that authority.
func TestCoordinatorExpiredRecoveryKeepsUnresolvedClaim(t *testing.T) {
	h := newCoordinatorHarness(t)
	h.store.prepareExpected(h.expected)
	h.store.restorePredecessor()
	h.now = h.expected.Deadline.Add(time.Hour)
	h.agents.err = errs.New(errs.KindStorageUnavailable, "recovery unavailable")
	coordinator := h.coordinator(t, h.input.PreviousController)
	if err := coordinator.Restore(context.Background(), h.expected); err != nil {
		t.Fatal(err)
	}
	status, err := coordinator.Execute(
		context.Background(),
		h.expected,
		true,
		h.progress(context.Background()),
	)
	if !errors.Is(err, h.agents.err) || status.Outcome != "" || h.store.current().Phase != upgrade.PhaseRolledBack {
		t.Fatalf("unresolved late recovery = %s, %v", status.Outcome, err)
	}
	h.agents.err = nil
	status, err = coordinator.Execute(
		context.Background(),
		h.expected,
		true,
		h.progress(context.Background()),
	)
	if err != nil || status.Outcome != workexecution.Failed ||
		h.store.current().Phase != upgrade.PhaseRecovered {
		t.Fatalf("resolved late recovery = %s, %v", status.Outcome, err)
	}
}

type coordinatorHarness struct {
	input            upgrade.Input
	expected         upgrade.Journal
	store            *coordinatorStore
	unit             *coordinatorUnit
	agents           *coordinatorAgents
	work             *coordinatorWork
	now              time.Time
	sessions         *agentchannel.Registry
	trialConsole     func(context.Context, upgrade.Journal) error
	qualifiedConsole func(context.Context, upgrade.Journal) error
}

func newCoordinatorHarness(t *testing.T) *coordinatorHarness {
	t.Helper()
	now := time.Date(2026, 9, 10, 0, 0, 0, 0, time.UTC)
	input := nativeTestInput(t)
	capture := nativeTestCapture(t, input, now)
	expected, err := capture.Journal(now, now.Add(600*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	return &coordinatorHarness{input: input, expected: expected, now: now,
		store: &coordinatorStore{manifest: input.Manifest, installed: input.PreviousController},
		unit:  &coordinatorUnit{}, work: &coordinatorWork{},
		agents: &coordinatorAgents{agent: localagent.Agent{ID: input.Agent.ID, Image: input.Agent.Image,
			Generation: input.Agent.Generation, Phase: localagent.PhaseReady,
			Config: localagent.Config{MaxConcurrentTasks: 1, MaxParallelOperationsPerTask: 1, PullIntervalSeconds: 5}}},
	}
}

func (h *coordinatorHarness) coordinator(t *testing.T, process upgrade.Digest) *Coordinator {
	t.Helper()
	ready, err := NewReadiness(&readinessStorage{})
	if err != nil {
		t.Fatal(err)
	}
	ready.MarkHTTPReady()
	ready.MarkChannelReady()
	h.sessions = agentchannel.NewRegistry()
	coordinator, err := NewCoordinator(Dependencies{Journal: h.store, Unit: h.unit, Agents: h.agents,
		Work: h.work, Sessions: h.sessions, Readiness: ready, ProcessDigest: process,
		TrialConsole: h.trialConsole, QualifiedConsole: h.qualifiedConsole,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	coordinator.now = func() time.Time { return h.now }
	return coordinator
}

type coordinatorStore struct {
	mu        sync.Mutex
	journal   upgrade.Journal
	found     bool
	manifest  upgrade.Manifest
	installed upgrade.Digest
}

func (store *coordinatorStore) Current(context.Context) (upgrade.Journal, bool, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.journal, store.found, nil
}
func (store *coordinatorStore) current() upgrade.Journal {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.journal
}
func (store *coordinatorStore) prepareExpected(journal upgrade.Journal) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.journal, store.found = journal, true
}
func (store *coordinatorStore) Prepare(_ context.Context, journal upgrade.Journal) error {
	store.prepareExpected(journal)
	return nil
}
func (store *coordinatorStore) Inspect(context.Context, upgrade.Digest) (upgrade.Manifest, error) {
	return store.manifest, nil
}
func (store *coordinatorStore) Installed(context.Context) (upgrade.Digest, error) {
	return store.installed, nil
}
func (store *coordinatorStore) Advance(_ context.Context, id string, from, to upgrade.Phase) (upgrade.Journal, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.journal.TaskID != id || store.journal.Phase != from || !from.CanAdvance(to) {
		return upgrade.Journal{}, errs.New(errs.KindStateConflict, "journal changed")
	}
	store.journal.Phase = to
	return store.journal, nil
}
func (store *coordinatorStore) startCandidate() {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.journal.Phase = upgrade.PhaseStarting
	store.journal.TrialBootID = "12345678-1234-1234-1234-123456789abc"
	store.installed = store.manifest.ControllerSHA256
}

func (store *coordinatorStore) BeginRollback(_ context.Context, id string, from upgrade.Phase,
	failure *taskprogress.Failure,
) (upgrade.Journal, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.journal.TaskID != id || store.journal.Phase != from || !from.CanAdvance(upgrade.PhaseRollingBack) {
		return upgrade.Journal{}, errs.New(errs.KindStateConflict, "journal changed")
	}
	store.journal.Phase = upgrade.PhaseRollingBack
	store.journal.Failure = taskprogress.CloneFailure(failure)
	return store.journal, nil
}
func (store *coordinatorStore) restorePredecessor() {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.journal.Phase = upgrade.PhaseRolledBack
	store.installed = store.journal.PreviousController
}

type coordinatorUnit struct {
	launches int
	launch   func()
}

func (*coordinatorUnit) VerifyBootstrap(context.Context) error { return nil }
func (unit *coordinatorUnit) Launch(context.Context, string) error {
	unit.launches++
	if unit.launch != nil {
		unit.launch()
	}
	return nil
}

type coordinatorAgents struct {
	agent         localagent.Agent
	goals         []localagent.UpdateGoal
	preparedGoals []localagent.UpdateGoal
	err           error
}

func (agents *coordinatorAgents) ListHealth(context.Context) ([]localagent.Health, error) {
	return []localagent.Health{{Agent: agents.agent, Healthy: true}}, nil
}
func (agents *coordinatorAgents) Health(context.Context, string) (localagent.Health, error) {
	return localagent.Health{Agent: agents.agent, Healthy: true}, nil
}
func (agents *coordinatorAgents) RecoverUpdate(
	_ context.Context, request localagent.UpdateRequest, goal localagent.UpdateGoal,
	_ *taskprogress.Failure,
) (localagent.UpdateResult, error) {
	return agents.recover(request, goal)
}
func (agents *coordinatorAgents) RecoverPreparedUpdate(
	_ context.Context, request localagent.UpdateRequest, goal localagent.UpdateGoal,
	_ *taskprogress.Failure, authority localagent.PreparedUpdateAuthority,
) (localagent.UpdateResult, error) {
	if err := authority.Validate(request, goal); err != nil {
		return "", err
	}
	agents.preparedGoals = append(agents.preparedGoals, goal)
	return agents.recover(request, goal)
}
func (agents *coordinatorAgents) recover(
	request localagent.UpdateRequest,
	goal localagent.UpdateGoal,
) (localagent.UpdateResult, error) {
	agents.goals = append(agents.goals, goal)
	if agents.err != nil {
		return "", agents.err
	}
	if goal == localagent.UpdateRestore {
		agents.agent.Image, agents.agent.Generation = request.PreviousImage, request.StartingGeneration+2
		return localagent.UpdateReadyPrevious, nil
	}
	agents.agent.Image, agents.agent.Generation = request.DesiredImage, request.StartingGeneration+1
	return localagent.UpdateReadyDesired, nil
}

type coordinatorWork struct {
	retained        bool
	removalRetained bool
	busy            bool
	onCheck         func()
	checkErr        error
}

func (work *coordinatorWork) RequireIdle(context.Context, string, uint64, int32) error {
	if work.onCheck != nil {
		work.onCheck()
	}
	if work.checkErr != nil {
		return work.checkErr
	}
	if work.busy || work.retained || work.removalRetained {
		return errs.New(errs.KindResourceInUse, "active work")
	}
	return nil
}

func (owner *coordinatorWork) RequireUpgradeReady(
	ctx context.Context,
	agentID string,
	generation uint64,
	maximum int32,
) error {
	if owner.retained && !owner.busy {
		return nil
	}
	return owner.RequireIdle(ctx, agentID, generation, maximum)
}

func (owner *coordinatorWork) RequireControllerOnlyUpgradeReady(
	ctx context.Context,
	agentID string,
	generation uint64,
	maximum int32,
) error {
	if owner.removalRetained && !owner.busy {
		return nil
	}
	return owner.RequireUpgradeReady(ctx, agentID, generation, maximum)
}

// A retained-recovery exception may include a same-channel Agent replacement,
// but it cannot silently cross the closed channel format. Observe actual
// staging and handoff rather than method selection alone.
func TestControllerRecoveryAdmissionRequiresSameChannel(t *testing.T) {
	for _, retainedRemoval := range []bool{false, true} {
		for _, changedAgent := range []bool{false, true} {
			for _, changedChannel := range []bool{false, true} {
				h := newCoordinatorHarness(t)
				if !changedAgent {
					h.expected.Manifest.AgentImage = h.expected.Agent.Image
				}
				if changedChannel {
					h.expected.Manifest.ChannelSchema++
				}
				h.store.manifest = h.expected.Manifest
				h.work.retained = !retainedRemoval
				h.work.removalRetained = retainedRemoval
				h.work.onCheck = func() { h.now = h.now.Add(121 * time.Second) }
				coordinator := h.coordinator(t, h.input.PreviousController)
				ctx, cancel := context.WithCancel(t.Context())
				h.unit.launch = cancel
				if err := coordinator.Restore(ctx, h.expected); err != nil {
					t.Fatal(err)
				}
				result, err := coordinator.Execute(ctx, h.expected, true, h.progress(ctx))
				allowed := !changedChannel && (!retainedRemoval || !changedAgent)
				if allowed {
					if !errors.Is(err, context.Canceled) || !h.store.found || h.unit.launches != 1 ||
						h.store.current().Phase != upgrade.PhaseActivating {
						t.Fatalf("preserved Agent handoff=%v error=%v launches=%d", result, err, h.unit.launches)
					}
				} else if err != nil || result.Outcome != workexecution.Failed || h.store.found || h.unit.launches != 0 {
					t.Fatalf("unsafe handoff changedAgent=%v changedChannel=%v result=%v error=%v launches=%d", changedAgent, changedChannel, result, err, h.unit.launches)
				}
				cancel()
			}
		}
	}
}
