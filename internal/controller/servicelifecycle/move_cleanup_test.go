package servicelifecycle

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/lifecycleexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/servicelifecyclework"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestMoveCleanupCapturesOnlyRetainedSourceMembers(t *testing.T) {
	environmentID, serviceID := ids.New(ids.KindEnvironment), ids.New(ids.KindService)
	releaseID, priorID := ids.New(ids.KindDeployment), ids.New(ids.KindDeployment)
	source := acknowledgedRuntimeFixture(t, environmentID, serviceID, releaseID, priorID)
	task := workexecution.Task{
		ID: ids.New(ids.KindTask), Action: workexecution.ActionMove,
		TargetID: serviceID, Scope: workexecution.Scope{EnvironmentID: environmentID},
		CreatedAt: time.Now().UTC(),
	}
	item := workexecution.Item{
		ID: ids.New(
			ids.KindWorkItem,
		), Placement: workexecution.Placement{HostID: source.Source.Executor.HostID},
	}
	edge := ids.New(ids.KindHost)
	captured := etcd.MoveSourceCleanup{
		Source: source,
		Drain:  publicingress.MoveDrain{TaskID: task.ID, ReleaseID: releaseID},
	}
	input, err := sealMoveCleanup(task, item, edge, captured)
	if err != nil {
		t.Fatal(err)
	}
	procedure, err := BuildCapturedDestroy(
		task.ID,
		item.ID,
		task.CreatedAt,
		input.Reference,
		source,
	)
	if err != nil {
		t.Fatal(err)
	}
	if procedure.GetAction() != agentpb.ServiceLifecycleAction_SERVICE_LIFECYCLE_ACTION_DESTROY ||
		procedure.GetEnvironmentId() != environmentID || procedure.GetServiceId() != serviceID {
		t.Fatalf("unexpected destruction target: %v", procedure)
	}
	want := map[string]bool{"api--blue": true, "api--green": true, "api--proxy": true}
	for _, member := range procedure.GetMembers() {
		names := member.GetArtifact().GetServices()
		if len(names) != 1 || !want[names[0].GetComposeName()] {
			t.Fatalf("unexpected captured member: %v", names)
		}
		delete(want, names[0].GetComposeName())
	}
	if len(want) != 0 {
		t.Fatalf("missing captured members: %v", want)
	}

	withoutPrior := captured
	withoutPrior.Source.Runtime.RetainedPriorArtifact = nil
	resealed, err := sealMoveCleanup(task, item, edge, withoutPrior)
	if err != nil || resealed.Reference.ID != input.Reference.ID ||
		resealed.Reference.SHA256 == input.Reference.SHA256 {
		t.Fatalf("retained artifact drift must change the seal: %v, %v", resealed, err)
	}
	wrongHost := item
	wrongHost.Placement.HostID = ids.New(ids.KindHost)
	if _, err := sealMoveCleanup(task, wrongHost, edge, captured); err == nil {
		t.Fatal("cleanup accepted a different source Host")
	}
	wrongRelease := captured
	wrongRelease.Drain.ReleaseID = priorID
	if _, err := sealMoveCleanup(task, item, edge, wrongRelease); err == nil {
		t.Fatal("cleanup accepted a drain proof for a different Release")
	}
}

func TestMoveCleanupInterruptionBeforeFirstEffectRetainsOwnership(t *testing.T) {
	at := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	environmentID, serviceID := ids.New(ids.KindEnvironment), ids.New(ids.KindService)
	releaseID := ids.New(ids.KindDeployment)
	source := acknowledgedRuntimeFixture(t, environmentID, serviceID, releaseID, "")
	claim := workexecution.Claim{HostID: source.Source.Executor.HostID, ScopeID: serviceID}
	task := workexecution.Task{
		ID: ids.New(
			ids.KindTask,
		), Actor: workexecution.OperatorActor, Action: workexecution.ActionMove,
		TargetID: serviceID, TargetName: "api",
		Scope: workexecution.Scope{
			TenantID:      ids.New(ids.KindTenant),
			ProjectID:     ids.New(ids.KindProject),
			EnvironmentID: environmentID,
		},
		CreatedAt: at, UpdatedAt: at, Deadline: at.Add(time.Minute),
		ExpectedItems: 1, PublicationComplete: true, Progress: workexecution.Progress{Running: 1},
	}
	item := workexecution.Item{
		ID: ids.New(
			ids.KindWorkItem,
		), TaskID: task.ID, TargetID: serviceID, Operation: workexecution.ServiceLifecycle,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: claim.HostID},
		Claims: []workexecution.Claim{
			claim,
		}, Phase: workexecution.Ready, Cleanup: workexecution.CleanupNone,
		CreatedAt: at, UpdatedAt: at, Deadline: task.Deadline,
	}
	sealed, err := sealMoveCleanup(task, item, ids.New(ids.KindHost), etcd.MoveSourceCleanup{
		Source: source, Drain: publicingress.MoveDrain{TaskID: task.ID, ReleaseID: releaseID},
	})
	if err != nil {
		t.Fatal(err)
	}
	item.Input, task.Intent = &sealed.Reference, sealed.Reference
	input, err := BuildCapturedDestroy(task.ID, item.ID, at, sealed.Reference, source)
	if err != nil {
		t.Fatal(err)
	}
	item, attempt, err := workexecution.Assign(
		item,
		source.Source.Executor,
		ids.New(ids.KindAttempt),
		workexecution.Forward,
		at.Add(time.Second),
		task.Deadline,
	)
	if err != nil {
		t.Fatal(err)
	}
	item, attempt, err = workexecution.Start(item, attempt, at.Add(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	view := workqueue.ResumeView{
		Work: workqueue.View{Task: workqueue.TaskSnapshot{Task: task, Revision: 4},
			Item: workqueue.ItemSnapshot{Item: item, Revision: 4}},
		Attempt: workqueue.AttemptSnapshot{
			Attempt:  attempt,
			Revision: 4,
		}, ExecutorRevision: 5, ActiveAttempt: true,
	}
	claimOwner := workqueue.ClaimOwner{TaskID: task.ID, WorkItemID: item.ID}
	completion := workqueue.Completion{
		Task: view.Work.Task, Item: view.Work.Item, Attempt: view.Attempt,
		Slot: workqueue.SlotSnapshot{
			Record:   workqueue.Slot{TaskID: task.ID, WorkItemID: item.ID, AttemptID: attempt.ID},
			Revision: 4,
		},
		Claims:     []workqueue.ClaimSnapshot{{Claim: claim, Owner: &claimOwner, Revision: 4}},
		HostEffect: workqueue.HostEffectSnapshot{Owner: &claimOwner, Revision: 4},
	}
	environmentGuard := keyvalue.Condition{
		Key: workqueue.TaskReservationKey(
			workexecution.Claim{ScopeID: environmentID},
		), ModRevision: 2,
	}
	procedure := moveCleanupProcedure{
		input:      input,
		conditions: []keyvalue.Condition{environmentGuard},
	}
	change, err := prepareCleanupFailure(view, procedure, completion,
		nil, keyvalue.Condition{}, lifecycleexecution.ExecutionInterrupted, at.Add(3*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	var failed workexecution.Attempt
	var raw []byte
	recordedAttention := false
	for _, mutation := range change.Mutations {
		switch mutation.Key {
		case workqueue.ItemKey(item.ID):
			next, err := workqueue.DecodeItem(mutation.Value)
			if err != nil || next.Phase != workexecution.Attention ||
				next.Cleanup != workexecution.CleanupRequired {
				t.Fatalf("interruption lost unresolved cleanup: %v/%v", next, err)
			}
			recordedAttention = true
		case environmentGuard.Key,
			workqueue.ClaimKey(claim),
			workqueue.HostEffectKey(claim.HostID, item.ID):
			t.Fatalf("interruption changed retained effect ownership: %s", mutation.Key)
		case workqueue.AttemptKey(attempt.ID):
			failed, err = workqueue.DecodeAttempt(mutation.Value)
			if err != nil {
				t.Fatal(err)
			}
		case servicelifecyclework.FailureKey(attempt.ID):
			raw = mutation.Value
		}
	}
	if !recordedAttention || failed.Result == nil {
		t.Fatal("interruption did not record both unresolved Work and failed attempt")
	}
	failure, err := lifecycleexecution.DecodeFailure(failed, input, raw, *failed.Result)
	if err != nil || failure.Reason != lifecycleexecution.ExecutionInterrupted ||
		failure.Checkpoint != nil {
		t.Fatalf("unexpected failure boundary: %v/%v", failure, err)
	}

	for _, mutation := range change.Mutations {
		if mutation.Key == moveCleanupRecoveryKey(item.ID, failed.Result.ID) {
			saved, err := lifecycleexecution.DecodeRecovery(input, mutation.Value)
			if err != nil {
				t.Fatal(err)
			}
			verifyInspectedCleanupContinues(t, input, completion, saved)
		}
	}
	progress, err := lifecycleexecution.NewProgress(attempt, input, at.Add(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	progress, err = progress.Begin(attempt, input, at.Add(3*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	checkpoint, err := progress.Checkpoint(attempt, input)
	if err != nil {
		t.Fatal(err)
	}
	view.Checkpoint = workqueue.CheckpointSnapshot{Record: &checkpoint, Revision: 6}
	report := keyvalue.Condition{
		Key:         servicelifecyclework.ReportKey(attempt.ID, checkpoint.Sequence),
		ModRevision: 6,
	}
	capturedFailure, err := prepareCleanupFailure(view, procedure, completion,
		&progress, report, lifecycleexecution.ExecutionInterrupted, at.Add(4*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(capturedFailure.Mutations)
	recoveryKey := moveCleanupRecoveryKey(item.ID, failed.Result.ID)
	for _, mutation := range capturedFailure.Mutations {
		if mutation.Key != recoveryKey {
			continue
		}
		saved, err := lifecycleexecution.DecodeRecovery(input, mutation.Value)
		if err != nil || saved.Progress == nil || saved.Progress.BeganAt == nil ||
			saved.Failure.Checkpoint == nil || *saved.Failure.Checkpoint != checkpoint ||
			!workexecution.SameAssignment(attempt, saved.Forward) {
			t.Fatalf("recovery did not preserve the exact in-flight stage: %v/%v", saved, err)
		}
		verifyInspectedCleanupContinues(t, input, completion, saved)
		return
	}
	t.Fatal("interrupted stage did not publish recovery evidence with the failure")
}

func verifyInspectedCleanupContinues(t *testing.T, input *agentpb.ServiceLifecycleWorkInput,
	request workqueue.Completion, source lifecycleexecution.Recovery,
) {
	t.Helper()
	forward := source.Forward
	at := *forward.FinishedAt
	item, _, err := workexecution.Finish(
		request.Item.Item,
		request.Attempt.Attempt,
		workexecution.Completion{
			Outcome: forward.Outcome, Evidence: source.Evidence,
		},
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	deadline := at.Add(time.Minute)
	item, err = workexecution.Retry(item, forward, workexecution.RetryDecision{
		Direction: workexecution.Recovery, Result: source.Evidence, NotBefore: at, Deadline: deadline,
	}, at)
	if err != nil {
		t.Fatal(err)
	}
	item, inspection, err := workexecution.Assign(item, forward.Executor, ids.New(ids.KindAttempt),
		workexecution.Recovery, at.Add(time.Second), deadline)
	if err != nil {
		t.Fatal(err)
	}
	item, inspection, err = workexecution.Start(item, inspection, at.Add(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	report := lifecycleexecution.RecoveryReport{
		AttemptID: inspection.ID, ForwardID: forward.ID, Failure: source.Evidence,
		ExecutionStopped: true, ObservedAt: at.Add(3 * time.Second),
	}
	_, evidence, err := lifecycleexecution.EncodeRecoveryReport(inspection, input, source, report)
	if err != nil {
		t.Fatal(err)
	}
	request.Item.Item, request.Attempt.Attempt = item, inspection
	request.Slot.Record.AttemptID = inspection.ID
	request.Result = workexecution.Completion{Outcome: workexecution.Failed, Evidence: evidence}
	request.At = at.Add(4 * time.Second)
	change, err := prepareInspectedCleanupContinuation(
		input,
		request,
		source,
		report,
		nil,
		deadline,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	var queued workexecution.Item
	var captured lifecycleexecution.Continuation
	for _, mutation := range change.Mutations {
		switch mutation.Key {
		case workqueue.ItemKey(item.ID):
			queued, err = workqueue.DecodeItem(mutation.Value)
		case servicelifecyclework.ContinuationKey(item.ID, inspection.Number+1):
			captured, err = lifecycleexecution.DecodeContinuation(input, mutation.Value)
		case workqueue.ClaimKey(item.Claims[0]):
			t.Fatal("inspection released the source Service claim")
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if queued.Phase != workexecution.Ready || queued.Cleanup != workexecution.CleanupNone ||
		queued.FirstFailure == nil || *queued.FirstFailure != source.Evidence {
		t.Fatalf(
			"inspection did not queue the same Work and preserve the original failure: %v",
			queued,
		)
	}
	completed, err := captured.Completed(input)
	inFlight := source.Progress != nil && source.Progress.BeganAt != nil
	if err != nil || len(completed) != 0 || (captured.Inspection != nil) != inFlight ||
		captured.Inspection != nil && captured.Inspection.Receipt != nil {
		t.Fatalf("stopped but incomplete removal must retry its exact member: %v/%v", captured, err)
	}
}
