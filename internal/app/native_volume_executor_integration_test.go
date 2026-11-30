package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/volumeruntime"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/volumeexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/volume"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/internal/infra/agentworkjournal"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprintunits"
	"github.com/AlanD20/groundplane/internal/infra/etcd/executiondiagnostics"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/scriptexecutions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/scriptsourceevidence"
	"github.com/AlanD20/groundplane/internal/infra/etcd/scriptsourcepublication"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/scriptsourcereference"
	api "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// TASK-117: public acceptance, native assignment/Start, Agent executor, durable
// checkpoint journal and actual Controller settlement must agree. Effects and
// observations are simulated, not actual Docker or directory deletion. No old
// WorkerPool, plan resolver or generic removal runtime participates.
func TestNativeVolumeExecutorCreateRemoveSettlesExactResource(t *testing.T) {
	f := newNativeVolumeFixture(t)
	journal, err := agentworkjournal.Open(filepath.Join(t.TempDir(), "journal"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := journal.Close(); err != nil {
			t.Error(err)
		}
	})
	owner, err := volume.NewAgentWork(f.inputs, f.queue)
	if err != nil {
		t.Fatal(err)
	}
	forward := workdispatch.NewForwardGate()
	starts, err := workdispatch.NewAgentStarts(f.queue, forward, []workdispatch.AgentStartRegistration{
		{Operation: workexecution.Volume, Owner: owner},
	})
	if err != nil {
		t.Fatal(err)
	}
	host := &nativeVolumeExecutorHost{fixture: f, journal: journal}
	executor, err := volumeruntime.NewExecutor("/var/lib/groundplane/vol", journal, host)
	if err != nil {
		t.Fatal(err)
	}
	exchange := &nativeVolumeExecutorExchange{fixture: f, starts: starts}
	run := func(view workqueue.ResumeView, expected []volumeexecution.Stage) blueprintunits.AppliedRecord {
		t.Helper()
		assignment, err := owner.LoadWorkAssignment(t.Context(), view)
		if err != nil {
			t.Fatal(err)
		}
		input, err := volumeruntime.DecodeAssignment(assignment, f.authorization.Identity())
		if err != nil {
			t.Fatal(err)
		}
		host.view, host.procedure = view, assignment.Input
		host.applied = nil
		terminal, err := executor.Run(t.Context(), input, exchange)
		if err != nil || terminal.Outcome != workexecution.Succeeded || terminal.FinishedAt == nil ||
			terminal.ID != view.Attempt.Attempt.ID || !slices.Equal(host.applied, expected) {
			t.Fatalf(
				"native execution/settlement mismatch: terminal=%+v effects=%v err=%v",
				terminal,
				host.applied,
				err,
			)
		}
		saved, err := f.queue.ReadResult(t.Context(), terminal.TaskID, terminal.WorkItemID,
			terminal.ID, terminal.Executor, false)
		if err != nil || saved.Work.Item.Item.Phase != workexecution.Settled ||
			saved.Attempt.Attempt.Result == nil || *saved.Attempt.Attempt.Result != *terminal.Result {
			t.Fatalf("Agent completion disagrees with durable resource result: %v", err)
		}
		diagnostics, err := executiondiagnostics.New(f.store, f.queue)
		if err != nil {
			t.Fatal(err)
		}
		observed, err := diagnostics.Read(t.Context(), terminal.TaskID, terminal.WorkItemID, terminal.ID, 0)
		stageCount := len(expected)
		if stageCount == 0 {
			stageCount = 1 // Rename verifies storage without repeating its creation.
		}
		if err != nil || observed.Incomplete || observed.Record == nil || len(observed.Record.Stages) != stageCount {
			t.Fatalf("acknowledged storage effects lack complete diagnostic observations: %v", err)
		}
		for _, stage := range observed.Record.Stages {
			if stage.State != workexecution.StageSucceeded || stage.StartedAt == nil || stage.FinishedAt == nil ||
				stage.Observed == "" {
				t.Fatalf("storage stage did not preserve its checked execution result: %+v", stage)
			}
		}
		if err := executor.Retire(t.Context(), terminal); err != nil {
			t.Fatal(err)
		}
		repository, err := blueprintunits.NewRepository(f.store)
		if err != nil {
			t.Fatal(err)
		}
		snapshot, err := repository.LoadAtRevision(t.Context(), f.environmentID, saved.Work.ReadRevision)
		if err != nil {
			t.Fatal(err)
		}
		for _, record := range snapshot.Applied {
			receipt := record.Record
			if receipt.Target.Kind != ids.KindVolume || receipt.Target.ID != f.created.Volume.ID {
				continue
			}
			if receipt.Execution == nil || receipt.ParentTaskID != terminal.TaskID ||
				receipt.Execution.AttemptID != terminal.ID || receipt.Execution.Executor != terminal.Executor ||
				receipt.Execution.Input != terminal.Input || receipt.Execution.Result != *terminal.Result {
				t.Fatalf("Blueprint Volume receipt differs from verified host work: %+v", receipt)
			}
			return receipt
		}
		t.Fatal("settled Volume work has no Blueprint receipt at its completion revision")
		return blueprintunits.AppliedRecord{}
	}
	created := f.assign(t, f.created.TaskID)
	pause, err := forward.Pause()
	if err != nil {
		t.Fatal(err)
	}
	if err := pause.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := exchange.StartAttempt(t.Context(), created.Attempt.Attempt); !errors.Is(
		err,
		errs.New(errs.KindStorageUnavailable, ""),
	) {
		t.Fatalf("paused forward admission granted Agent work: %v", err)
	}
	fresh, err := f.queue.ReadResume(
		t.Context(),
		created.Attempt.Attempt.TaskID,
		created.Attempt.Attempt.WorkItemID,
		created.Attempt.Attempt.ID,
		created.Attempt.Attempt.Executor,
	)
	if err != nil || fresh.Attempt.Attempt.StartedAt != nil {
		t.Fatalf("paused Agent Start wrote a grant: %v", err)
	}
	if err := pause.Resume(); err != nil {
		t.Fatal(err)
	}
	initial := run(
		created,
		[]volumeexecution.Stage{volumeexecution.PrepareDirectory, volumeexecution.PrepareVolume},
	)
	if initial.State != blueprintunits.Applied || initial.Fingerprint == "" {
		t.Fatalf("created storage was not acknowledged: %+v", initial)
	}
	if applied, err := f.inputs.ReadApplied(t.Context(), f.created.Volume.ID, 0); err != nil || applied == nil {
		t.Fatalf("successful Agent create did not publish applied storage: %v", err)
	}
	// Model a Volume created before direct completion published Blueprint
	// receipts. An ordinary same-slug edit must prove and acknowledge it.
	if _, err := f.store.Delete(t.Context(), blueprintunits.AppliedKey(f.environmentID, initial.Target)); err != nil {
		t.Fatal(err)
	}
	verify, err := f.mutations.EditVolume(t.Context(), f.created.Volume.ID,
		api.VolumeEdit{Slug: "data"}, "native-volume-executor-verify")
	if err != nil {
		t.Fatal(err)
	}
	var verified api.TaskAccepted
	if err := json.Unmarshal(verify.Body, &verified); err != nil {
		t.Fatal(err)
	}
	recovered := run(f.assign(t, verified.TaskID), nil)
	if recovered.State != blueprintunits.Applied || recovered.Fingerprint != initial.Fingerprint {
		t.Fatalf("same-slug verification did not acknowledge the unchanged declaration: %+v", recovered)
	}
	rename, err := f.mutations.EditVolume(t.Context(), f.created.Volume.ID,
		api.VolumeEdit{Slug: "renamed"}, "native-volume-executor-rename")
	if err != nil {
		t.Fatal(err)
	}
	var edited api.TaskAccepted
	if err := json.Unmarshal(rename.Body, &edited); err != nil {
		t.Fatal(err)
	}
	// Renaming must verify the existing storage, not recreate it.
	renamed := run(f.assign(t, edited.TaskID), nil)
	if renamed.State != blueprintunits.Applied || renamed.Fingerprint == initial.Fingerprint {
		t.Fatalf("verified rename did not publish the new authored fingerprint: %+v", renamed)
	}
	impact, err := f.reads.GetVolumeDeletionImpact(t.Context(), f.created.Volume.ID, "", 40)
	if err != nil || !impact.Complete {
		t.Fatalf("removal impact: %v", err)
	}
	releaseSource := nativeVolumePreparedSource(t, f)
	beforeHead, found, err := f.blueprint.GetEnvironmentBlueprintHead(t.Context(), f.environmentID)
	if err != nil || !found {
		t.Fatalf("missing native Volume desired head: %v", err)
	}
	beforeTasks, err := f.queue.ListTasks(t.Context(), f.environmentID, "", 10, 0)
	if err != nil || beforeTasks.More {
		t.Fatalf("Task inventory before protected removal: %v", err)
	}
	protected, err := f.mutations.RemoveVolume(
		t.Context(),
		f.created.Volume.ID,
		impact.ImpactToken,
		"data",
		api.TaskRunAfterRequest{},
		"native-volume-source-protected-remove",
	)
	if err != nil {
		t.Fatal(err)
	}
	var rejected api.TaskAccepted
	if err := json.Unmarshal(protected.Body, &rejected); err != nil {
		t.Fatal(err)
	}
	f.preparationFailure(t, rejected.TaskID, errs.KindResourceInUse)
	afterHead, found, err := f.blueprint.GetEnvironmentBlueprintHead(t.Context(), f.environmentID)
	if err != nil || !found || afterHead.Revision != beforeHead.Revision {
		t.Fatalf("refused removal changed desired state: %v", err)
	}
	afterTasks, err := f.queue.ListTasks(t.Context(), f.environmentID, "", 10, 0)
	if err != nil || afterTasks.More || len(afterTasks.Tasks) != len(beforeTasks.Tasks)+1 {
		t.Fatalf("rejected preparation lost Task history: %v", err)
	}
	previous := map[string]int64{}
	for _, task := range afterTasks.Tasks {
		previous[task.Task.ID] = task.Revision
	}
	for _, task := range beforeTasks.Tasks {
		if previous[task.Task.ID] != task.Revision {
			t.Fatal("rejected removal changed another Task")
		}
	}
	releaseSource()
	response, err := f.mutations.RemoveVolume(t.Context(), f.created.Volume.ID, impact.ImpactToken,
		"data", api.TaskRunAfterRequest{}, "native-volume-executor-remove")
	if err != nil {
		t.Fatal(err)
	}
	var accepted api.TaskAccepted
	if err := json.Unmarshal(response.Body, &accepted); err != nil {
		t.Fatal(err)
	}
	removed := run(f.assign(t, accepted.TaskID), []volumeexecution.Stage{
		volumeexecution.DetachConsumers, volumeexecution.RemoveVolume, volumeexecution.RemoveDirectory,
	})
	if removed.State != blueprintunits.Absent || removed.Fingerprint != "" {
		t.Fatalf("removed storage retained its applied fingerprint: %+v", removed)
	}
	if applied, err := f.inputs.ReadApplied(t.Context(), f.created.Volume.ID, 0); err != nil || applied != nil {
		t.Fatalf("successful Agent removal retained applied storage: %v", err)
	}
	projection, found, err := f.blueprint.GetEnvironmentComposeProjection(t.Context(), f.environmentID)
	if err != nil || !found || len(projection.Record.Volumes) != 0 {
		t.Fatalf("successful Agent removal retained desired declaration: %v", err)
	}
}

func TestPausedForwardAdmissionReturnsExistingAgentStart(t *testing.T) {
	f := newNativeVolumeFixture(t)
	owner, err := volume.NewAgentWork(f.inputs, f.queue)
	if err != nil {
		t.Fatal(err)
	}
	forward := workdispatch.NewForwardGate()
	starts, err := workdispatch.NewAgentStarts(f.queue, forward, []workdispatch.AgentStartRegistration{
		{Operation: workexecution.Volume, Owner: owner},
	})
	if err != nil {
		t.Fatal(err)
	}
	view := f.assign(t, f.created.TaskID)
	exchange := &nativeVolumeExecutorExchange{fixture: f, starts: starts}
	first, err := exchange.StartAttempt(t.Context(), view.Attempt.Attempt)
	if err != nil || first == nil || first.StartedAt == nil || first.Reconcile {
		t.Fatalf("initial Agent Start was not granted: ack=%+v err=%v", first, err)
	}
	pause, err := forward.Pause()
	if err != nil {
		t.Fatal(err)
	}
	if err := pause.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	replayed, err := exchange.StartAttempt(t.Context(), view.Attempt.Attempt)
	if err != nil || replayed == nil || replayed.StartedAt == nil || !replayed.Reconcile ||
		!replayed.StartedAt.AsTime().Equal(first.StartedAt.AsTime()) {
		t.Fatalf("paused admission blocked existing Start reconciliation: ack=%+v err=%v", replayed, err)
	}
	if err := pause.Resume(); err != nil {
		t.Fatal(err)
	}
}

func nativeVolumePreparedSource(t *testing.T, f *nativeVolumeFixture) func() {
	t.Helper()
	authority, err := scriptsourcepublication.NewAuthority(f.store)
	if err != nil {
		t.Fatal(err)
	}
	executionID, snapshotID := ids.NewULID(), ids.NewULID()
	payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(&agentpb.ResolvedRunnerSnapshot{
		SnapshotId: snapshotID, ScriptExecutionId: executionID, EnvironmentId: f.environmentID,
		Mounts: []*agentpb.ScriptRunnerMount{{SourceId: f.created.Volume.ID}},
	})
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(payload)
	raw, err := recordcodec.Encode("script-runner-snapshot", scriptsourceevidence.StoredScriptRunnerSnapshot{
		ExecutionID: executionID, SnapshotID: snapshotID, SHA256: hex.EncodeToString(digest[:]), Payload: payload,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer clear(raw)
	key := scriptexecutions.ScriptRunnerSnapshotKey(snapshotID)
	revision, err := f.store.Put(t.Context(), key, raw)
	if err != nil {
		t.Fatal(err)
	}
	operationID := ids.New(ids.KindOperation)
	members := []scriptsourceevidence.ScriptSourcePreparationMember{{Reference: scriptsourcereference.Reference{
		OperationID: operationID, ScriptExecutionID: executionID,
		Source: scriptsourcereference.SourceIdentity{
			Kind:     scriptsourcereference.SourceVolume,
			VolumeID: f.created.Volume.ID,
		},
		SourceOwnerID: f.environmentID, SourceModRevision: revision, SourceDigest: hex.EncodeToString(digest[:]),
	}, Evidence: scriptsourceevidence.ScriptSourceEvidence{
		Existing: &scriptsourceevidence.ScriptExistingSourceEvidence{SourceKey: key},
	}}}
	if _, err := authority.Prepare(t.Context(), operationID, members); err != nil {
		t.Fatal(err)
	}
	return func() {
		if err := authority.Abandon(t.Context(), operationID, members); err != nil {
			t.Fatal(err)
		}
	}
}

type nativeVolumeExecutorExchange struct {
	fixture *nativeVolumeFixture
	starts  *workdispatch.AgentStarts
}

func (exchange *nativeVolumeExecutorExchange) StartAttempt(ctx context.Context,
	attempt workexecution.Attempt,
) (*agentpb.WorkStartAck, error) {
	wire, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	return exchange.starts.Start(ctx, exchange.fixture.authorization, &agentpb.WorkStartRequest{Attempt: wire})
}
func (exchange *nativeVolumeExecutorExchange) VolumeCheckpoint(ctx context.Context,
	request *agentpb.VolumeWorkCheckpointRequest,
) (*agentpb.VolumeWorkCheckpointAck, error) {
	return exchange.fixture.reports.CheckpointVolume(ctx, exchange.fixture.authorization, request)
}
func (exchange *nativeVolumeExecutorExchange) CompleteVolume(ctx context.Context,
	request *agentpb.VolumeWorkCompletionRequest,
) (*agentpb.VolumeWorkCompletionAck, error) {
	return exchange.fixture.reports.CompleteVolume(ctx, exchange.fixture.authorization, request)
}
func (exchange *nativeVolumeExecutorExchange) FailVolume(ctx context.Context,
	request *agentpb.VolumeWorkFailureRequest,
) (*agentpb.VolumeWorkFailureAck, error) {
	return exchange.fixture.reports.FailVolume(ctx, exchange.fixture.authorization, request)
}
func (exchange *nativeVolumeExecutorExchange) RecoverVolume(ctx context.Context,
	request *agentpb.VolumeWorkRecoveryReportRequest,
) (*agentpb.VolumeWorkRecoveryReportAck, error) {
	return exchange.fixture.reports.RecoverVolume(ctx, exchange.fixture.authorization, request)
}

type nativeVolumeExecutorHost struct {
	fixture                                        *nativeVolumeFixture
	journal                                        *agentworkjournal.Journal
	view                                           workqueue.ResumeView
	procedure                                      *agentpb.VolumeWorkInput
	applied                                        []volumeexecution.Stage
	directoryReady, volumeReady, consumersDetached bool
}

func (host *nativeVolumeExecutorHost) Apply(ctx context.Context, _ volumeruntime.Input,
	stage volumeexecution.Stage,
) error {
	attempt := host.view.Attempt.Attempt
	current, err := host.fixture.queue.ReadResume(ctx, attempt.TaskID, attempt.WorkItemID, attempt.ID, attempt.Executor)
	if err != nil {
		return err
	}
	saved, err := host.journal.Volume(ctx, current.Attempt.Attempt, host.procedure.Action, host.procedure.VolumeId)
	if err != nil {
		return err
	}
	if saved == nil || !saved.Acknowledged || !saved.Progress.InFlight || saved.Progress.Stage != stage ||
		current.Checkpoint.Record == nil || current.Checkpoint.Record.Sequence != saved.Progress.Sequence ||
		slices.Contains(host.applied, stage) {
		return errs.New(errs.KindStateConflict, "effect lacks its exact Controller and local journal acknowledgement")
	}
	host.applied = append(host.applied, stage)
	switch stage {
	case volumeexecution.PrepareDirectory:
		host.directoryReady = true
	case volumeexecution.PrepareVolume:
		host.volumeReady = true
	case volumeexecution.DetachConsumers:
		host.consumersDetached = true
	case volumeexecution.RemoveVolume:
		host.volumeReady = false
	case volumeexecution.RemoveDirectory:
		host.directoryReady = false
	default:
		return errs.New(errs.KindInternal, "unexpected mutation during native Volume verification")
	}
	return nil
}

func (host *nativeVolumeExecutorHost) Inspect(_ context.Context, _ volumeruntime.Input,
	_ volumeexecution.Stage,
) (volumeexecution.Observation, error) {
	return volumeexecution.Observation{VolumeID: host.procedure.VolumeId, Input: host.view.Attempt.Attempt.Input,
		At: time.Now().UTC(), DirectoryReady: host.directoryReady, VolumeReady: host.volumeReady,
		ConsumersDetached: host.consumersDetached, VolumeAbsent: !host.volumeReady,
		DirectoryAbsent: !host.directoryReady}, nil
}

func (*nativeVolumeExecutorHost) InspectRecovery(
	context.Context,
	volumeruntime.Input,
) (volumeexecution.Observation, error) {
	return volumeexecution.Observation{}, errs.New(
		errs.KindInternal,
		"unexpected cleanup in successful native Volume journey",
	)
}
