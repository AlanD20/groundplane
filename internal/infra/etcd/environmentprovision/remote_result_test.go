package environmentprovision

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/environmentexecution"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remotehosts"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestRemoteDirectoryPreflightFencesDestinationAndDesiredHead(t *testing.T) {
	fixture, input := newDirectoryFixture(t)
	revision := fixture.revision
	guards, err := fixture.repository.CaptureRemoteAuthority(t.Context(), input)
	if err != nil || !fixture.matches(guards) || fixture.revision != revision {
		t.Fatalf("preflight did not capture read-only destination authority: %v", err)
	}
	head := blueprints.EnvironmentBlueprintHeadKey(input.Scope.EnvironmentID)
	input.Source.ReadRevision = fixture.put(head, fixture.values[head].Value, nil)
	if fixture.matches(guards) {
		t.Fatal("a new desired head did not invalidate preflight publication")
	}
	if _, err := fixture.repository.CaptureRemoteAuthority(t.Context(), input); err == nil {
		t.Fatal("stale desired input was accepted in the new snapshot")
	}
	input.Source.DesiredRevision = input.Source.ReadRevision
	replacement := input
	replacement.ProcessGeneration = [16]byte{2}
	fixture.register(replacement)
	input.Source.ReadRevision = fixture.revision
	if _, err := fixture.repository.CaptureRemoteAuthority(t.Context(), input); err == nil {
		t.Fatal("a replaced Agent process retained destination authority")
	}
	replacement.Source = input.Source
	replacement.Environment.ProvisioningState = hierarchy.EnvironmentProvisioningProvisioning
	if _, err := fixture.repository.CaptureRemoteAuthority(t.Context(), replacement); err == nil {
		t.Fatal("preflight accepted an Environment whose original provisioning is incomplete")
	}
}

func TestRemoteDirectoryReceiptBelongsToExactDeployAndProcess(t *testing.T) {
	fixture, input := newDirectoryFixture(t)
	view, report := fixture.start(input, workexecution.ActionDeploy)
	repository := fixture.repository
	if _, _, err := repository.ReadRemoteApplied(t.Context(), input, fixture.revision); err == nil {
		t.Fatal("no successful report has established readiness")
	}
	if _, _, err := repository.ReadyRemoteForHost(t.Context(), view.Work, input.Executor); err != nil {
		t.Fatal(err)
	}
	environmentKey := hierarchy.EnvironmentKey(input.Scope.EnvironmentID)
	original := fixture.values[environmentKey].ModRevision
	fixture.report(view, report, workexecution.Succeeded)
	receipt, guards, err := repository.ReadRemoteApplied(t.Context(), input, fixture.revision)
	if err != nil || receipt.Record.AttemptID != view.Attempt.Attempt.ID || !fixture.matches(guards) {
		t.Fatalf("could not read exact ready destination, receipt %v error %v", receipt, err)
	}
	other := input
	other.TaskID = ids.New(ids.KindTask)
	if _, _, err := repository.ReadRemoteApplied(t.Context(), other, fixture.revision); err == nil {
		t.Fatal("an unrelated Deploy inherited directory readiness")
	}

	// A different process may only qualify after its own successful native
	// observation, even if the stable Agent identity has not changed.
	replacement := other
	replacement.WorkItemID = ids.New(ids.KindWorkItem)
	replacement.PlanID = ids.New(ids.KindPlan)
	replacement.ProcessGeneration = [16]byte{2}
	fixture.register(replacement)
	if fixture.matches(guards) {
		t.Fatal("replaced process still matches the old receipt guards")
	}
	if _, _, err := repository.ReadRemoteApplied(t.Context(), input, fixture.revision); err == nil {
		t.Fatal("previous process retained authority after replacement")
	}
	view, report = fixture.start(replacement, workexecution.ActionMove)
	fixture.report(view, report, workexecution.Succeeded)
	receipt, _, err = repository.ReadRemoteApplied(t.Context(), replacement, fixture.revision)
	if err != nil || receipt.Record.ProcessGeneration != replacement.ProcessGeneration {
		t.Fatalf("the new process failed to replace the old observation: %v", err)
	}
	if fixture.values[environmentKey].ModRevision != original {
		t.Fatal("remote preparation changed the original Environment")
	}
}

func TestRunningRemoteDirectoryCanSettleAfterEpochChanges(t *testing.T) {
	fixture, input := newDirectoryFixture(t)
	view, report := fixture.start(input, workexecution.ActionDeploy)
	// Retry may use an earlier item deadline than the Task-wide deadline.
	item := view.Work.Item.Item
	item.Deadline = item.Deadline.Add(-time.Second)
	if err := input.Match(view.Work.Task.Task, item); err != nil {
		t.Fatalf("retained work rejected shorter retry deadline: %v", err)
	}
	key := hierarchy.EnvironmentMutationEpochKey(input.Scope.EnvironmentID)
	fixture.put(key, fixture.values[key].Value, nil)
	view.Work.ReadRevision = fixture.revision
	if _, _, err := fixture.repository.ReadyRemoteForHost(t.Context(), view.Work, input.Executor); err == nil {
		t.Fatal("changed epoch admitted a new forward effect")
	}
	fixture.report(view, report, workexecution.Superseded)
	if _, exists := fixture.values[RemoteAppliedKey(input.Executor.HostID, input.Scope.EnvironmentID)]; exists {
		t.Fatal("completed stale helper published readiness")
	}
	attempt := view.Attempt.Attempt
	receipt, err := fixture.repository.ReadResult(t.Context(), attempt, fixture.revision)
	if err != nil || receipt.Record.Report != report || receipt.Record.Attempt.Outcome != workexecution.Superseded {
		t.Fatalf("stale authorized effect lost its terminal evidence: %v", err)
	}
}

func TestReplacementCanRecordRemoteDirectoryInterruptionWithoutReadiness(t *testing.T) {
	fixture, input := newDirectoryFixture(t)
	view, report := fixture.start(input, workexecution.ActionDeploy)
	replacement := input
	replacement.Executor.Generation++
	replacement.ProcessGeneration = [16]byte{2}
	fixture.register(replacement)
	view.CurrentExecutor = false
	view.ExecutorRevision, view.Work.ReadRevision = fixture.revision, fixture.revision

	report.DirectoryReady, report.HelpersAbsent = false, false
	report.Failure = "Agent execution was interrupted before the directory result was recorded"
	report.CleanupFailure = "The original helper and directory need inspection on the captured host"
	repository := fixture.repository
	at := report.ObservedAt
	if _, _, err := repository.PrepareRemoteResult(t.Context(), view, report, at); err == nil {
		t.Fatal("ordinary Agent reporting accepted the replaced attempt")
	}
	otherHost := replacement.Executor
	otherHost.HostID = ids.New(ids.KindHost)
	for _, invalid := range []workexecution.Identity{otherHost, input.Executor} {
		if _, _, err := repository.PrepareInterruptedRemoteResult(t.Context(), view, invalid, report, at); err == nil {
			t.Fatal("interruption accepted an executor other than the registered same-Host replacement")
		}
	}
	later := replacement.Executor
	later.Generation++
	if _, _, err := repository.PrepareInterruptedRemoteResult(t.Context(), view, later, report, at); err == nil {
		t.Fatal("interruption accepted an unregistered replacement generation")
	}
	unproved := report
	unproved.DirectoryReady, unproved.HelpersAbsent, unproved.CleanupFailure = true, true, ""
	if _, _, err := repository.PrepareInterruptedRemoteResult(
		t.Context(), view, replacement.Executor, unproved, at,
	); err == nil {
		t.Fatal("replacement interruption accepted unproved cleanup or directory readiness")
	}

	change, result, err := repository.PrepareInterruptedRemoteResult(
		t.Context(),
		view,
		replacement.Executor,
		report,
		at,
	)
	if err != nil || result.Outcome != workexecution.Failed || result.EffectsSettled {
		t.Fatalf("interruption failed to retain unknown effects: %+v, %v", result, err)
	}
	executorGuard := keyvalue.Condition{
		Key:         workqueue.ExecutorKey(replacement.Executor),
		ModRevision: view.ExecutorRevision,
	}
	if !slices.Contains(change.Conditions, executorGuard) {
		t.Fatal("interruption does not compare the authenticated replacement executor")
	}
	fixture.apply(change)
	if _, exists := fixture.values[RemoteAppliedKey(input.Executor.HostID, input.Scope.EnvironmentID)]; exists {
		t.Fatal("interruption granted forward directory readiness")
	}
	attention, terminal, err := workexecution.Finish(view.Work.Item.Item, view.Attempt.Attempt, result, at)
	if err != nil || attention.Phase != workexecution.Attention || attention.Result == nil {
		t.Fatalf("retained interruption did not require explicit cleanup: %+v, %v", attention, err)
	}
	receipt, err := repository.ReadResult(t.Context(), terminal, fixture.revision)
	if err != nil || receipt.Record.Report != report || receipt.Record.Attempt.Executor != input.Executor {
		t.Fatalf("receipt did not preserve the interrupted attempt and unknown effects: %v", err)
	}
	cleanupView := view.Work
	cleanupView.Item.Item, cleanupView.ReadRevision = attention, fixture.revision
	source, err := repository.PrepareCleanupSource(
		t.Context(),
		cleanupView,
		workqueue.AttemptSnapshot{Attempt: terminal},
	)
	if err != nil {
		t.Fatal(err)
	}
	fixture.apply(source)
	cleanupView.ReadRevision = fixture.revision
	captured, _, err := repository.LoadRecovery(t.Context(), cleanupView)
	if err != nil || !workexecution.SameAssignment(captured, terminal) || captured.Result == nil ||
		*captured.Result != result.Evidence {
		t.Fatalf("cleanup did not bind the exact original interruption: %v", err)
	}

	replacement.Executor.Generation++
	replacement.ProcessGeneration = [16]byte{3}
	fixture.register(replacement)
	if fixture.matches([]keyvalue.Condition{executorGuard}) {
		t.Fatal("interruption authority remained valid after another Agent replaced the executor")
	}
}

func TestStoppedDeployCanRetainDirectoryCaptureAfterEpochChanges(t *testing.T) {
	fixture, input := newDirectoryFixture(t)
	ref, err := input.Reference()
	if err != nil {
		t.Fatal(err)
	}
	now := input.CreatedAt
	task := workexecution.Task{ID: input.TaskID, Scope: input.Scope, TargetID: input.ServiceID,
		Actor: workexecution.OperatorActor, Action: workexecution.ActionDeploy, Intent: ref,
		ExpectedItems: 3, CreatedAt: now, UpdatedAt: now, Deadline: now.Add(time.Minute)}
	item, err := input.WorkItem(task)
	if err != nil {
		t.Fatal(err)
	}
	epoch := hierarchy.EnvironmentMutationEpochKey(input.Scope.EnvironmentID)
	fixture.put(epoch, fixture.values[epoch].Value, nil)
	snapshot := workqueue.TaskSnapshot{Task: task, Revision: fixture.revision}
	if _, _, err := fixture.repository.PrepareRemoteCapture(t.Context(), snapshot, item, input, fixture.revision); err == nil {
		t.Fatal("stale forward Deploy staged its directory")
	}
	task, err = workexecution.RequestStop(task, workexecution.Superseded, now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := workqueue.EncodeTask(task)
	fixture.put(workqueue.TaskKey(task.ID), raw, err)
	snapshot = workqueue.TaskSnapshot{Task: task, Revision: fixture.revision}
	change, ready, err := fixture.repository.PrepareRemoteCapture(t.Context(), snapshot, item, input, fixture.revision)
	if err != nil || ready || len(change.Mutations) != 1 || !fixture.matches(change.Conditions) {
		t.Fatalf("stopped work cannot retain its directory input for settlement: %v", err)
	}
	fixture.apply(change)
	view := workqueue.View{Task: snapshot, Item: workqueue.ItemSnapshot{Item: item}, ReadRevision: fixture.revision}
	if _, _, err := fixture.repository.LoadRemote(t.Context(), view); err != nil {
		t.Fatal(err)
	}
	if _, _, err := fixture.repository.ReadyRemoteForHost(t.Context(), view, input.Executor); err == nil {
		t.Fatal("retained capture granted forward authority to a stopped Deploy")
	}
	if _, exists := fixture.values[RemoteAppliedKey(input.Executor.HostID, input.Scope.EnvironmentID)]; exists {
		t.Fatal("unstarted directory staging published a readiness receipt")
	}
}

type directoryFixture struct {
	t          *testing.T
	repository *Repository
	revision   int64
	values     map[string]keyvalue.KeyValue
}

func newDirectoryFixture(t *testing.T) (*directoryFixture, RemoteInput) {
	t.Helper()
	f := &directoryFixture{t: t, revision: 1, values: make(map[string]keyvalue.KeyValue)}
	f.repository = &Repository{store: f}
	now := time.Now().UTC()
	tenant := hierarchy.TenantRecord{ID: ids.New(ids.KindTenant), Name: "Tenant", Slug: "tenant"}
	project := hierarchy.ProjectRecord{ID: ids.New(ids.KindProject), TenantID: tenant.ID, Name: "Project",
		Slug: "project", Kind: hierarchy.ProjectKindTenant}
	environment, err := hierarchy.NewProvisioningEnvironment(environmentpath.DefaultVolumeRoot, project,
		ids.New(ids.KindEnvironment), "production", "10.200.0.0/16", ids.New(ids.KindTask), now)
	if err != nil {
		t.Fatal(err)
	}
	environment, err = hierarchy.CompleteEnvironmentProvisioning(environment, environment.CreateTaskID, true)
	if err != nil {
		t.Fatal(err)
	}
	executor := workexecution.Identity{Executor: workexecution.Agent, HostID: ids.New(ids.KindHost),
		AgentID: ids.New(ids.KindAgent), Generation: 1}
	input := RemoteInput{TaskID: ids.New(ids.KindTask), WorkItemID: ids.New(ids.KindWorkItem),
		PlanID: ids.New(ids.KindPlan), Scope: workexecution.Scope{TenantID: tenant.ID, ProjectID: project.ID,
			EnvironmentID: environment.ID}, ServiceID: ids.New(ids.KindService), Executor: executor,
		ProcessGeneration: [16]byte{
			1,
		}, VolumeRoot: environmentpath.DefaultVolumeRoot, Environment: environment, CreatedAt: now}
	raw, err := hierarchy.EncodeTenant(tenant)
	input.Source.TenantRevision = f.put(hierarchy.TenantKey(tenant.ID), raw, err)
	raw, err = hierarchy.EncodeProject(project)
	input.Source.ProjectRevision = f.put(hierarchy.ProjectKey(project.ID), raw, err)
	raw, err = hierarchy.EncodeEnvironment(environment)
	input.Source.EnvironmentRevision = f.put(hierarchy.EnvironmentKey(environment.ID), raw, err)
	input.Source.DesiredRevision = f.put(blueprints.EnvironmentBlueprintHeadKey(environment.ID), []byte(`{}`), nil)
	raw, err = backupruntime.EncodeEnvironmentMutationEpochRecord(backupruntime.EnvironmentMutationEpochRecord{
		EnvironmentID: environment.ID})
	input.Source.EpochRevision = f.put(hierarchy.EnvironmentMutationEpochKey(environment.ID), raw, err)
	binding, err := hostbindings.PrepareCreation(
		hostbindings.Binding{HostID: executor.HostID, AgentID: executor.AgentID},
	)
	if err != nil {
		t.Fatal(err)
	}
	f.apply(binding)
	raw, err = recordcodec.Encode(
		"remote-host",
		remotehost.Host{ID: executor.HostID, Name: "destination", Generation: 1,
			Agent: &remotehost.AgentCredential{AgentID: executor.AgentID,
				Certificate: remotehost.CertificateCredential{Digest: [32]byte{1}, ExpiresAt: now.Add(time.Hour)}}},
	)
	f.put(remotehosts.Key(executor.HostID), raw, err)
	f.register(input)
	input.Source.ReadRevision = f.revision
	return f, input
}

func (f *directoryFixture) register(input RemoteInput) {
	f.t.Helper()
	raw, err := workqueue.EncodeExecutor(workqueue.ExecutorRecord{Identity: input.Executor,
		ProcessGeneration: input.ProcessGeneration, Ready: true, Capacity: 1, MaxConcurrentTasks: 1,
		MaxParallelOperationsPerTask: 1, Operations: []workexecution.Operation{workexecution.Environment}})
	f.put(workqueue.ExecutorKey(input.Executor), raw, err)
}

func (f *directoryFixture) start(
	input RemoteInput,
	action workexecution.Action,
) (workqueue.ResumeView, environmentexecution.Result) {
	f.t.Helper()
	now := input.CreatedAt
	task := workexecution.Task{ID: input.TaskID, Scope: input.Scope, TargetID: input.ServiceID,
		Action: action, CreatedAt: now, Deadline: now.Add(time.Minute)}
	item, err := input.WorkItem(task)
	if err != nil {
		f.t.Fatal(err)
	}
	snapshot := workqueue.TaskSnapshot{Task: task, Revision: f.revision}
	change, ready, err := f.repository.PrepareRemoteCapture(f.t.Context(), snapshot, item, input, f.revision)
	if err != nil || ready {
		f.t.Fatalf("unable to stage clean directory capture: %v", err)
	}
	f.apply(change)
	replay, ready, err := f.repository.PrepareRemoteCapture(f.t.Context(), snapshot, item, input, f.revision)
	if err != nil || !ready || len(replay.Mutations) != 0 || !f.matches(replay.Conditions) {
		f.t.Fatalf("identical capture replay did not return durable comparisons: %v", err)
	}
	item, attempt, err := workexecution.Assign(item, input.Executor, ids.New(ids.KindAttempt),
		workexecution.Forward, now, item.Deadline)
	if err != nil {
		f.t.Fatal(err)
	}
	item, attempt, err = workexecution.Start(item, attempt, now)
	if err != nil {
		f.t.Fatal(err)
	}
	snapshot.Task.PublicationComplete = true
	view := workqueue.ResumeView{Work: workqueue.View{Task: snapshot,
		Item: workqueue.ItemSnapshot{Item: item}, ReadRevision: f.revision},
		Attempt: workqueue.AttemptSnapshot{Attempt: attempt}, ActiveAttempt: true, CurrentExecutor: true}
	return view, environmentexecution.Result{AttemptID: attempt.ID, DirectoryReady: true, HelpersAbsent: true,
		ObservedAt: now.Add(time.Second)}
}

func (f *directoryFixture) report(
	view workqueue.ResumeView,
	report environmentexecution.Result,
	want workexecution.Outcome,
) {
	f.t.Helper()
	change, completion, err := f.repository.PrepareRemoteResult(f.t.Context(), view, report, report.ObservedAt)
	if err != nil || completion.Outcome != want || !completion.EffectsSettled {
		f.t.Fatalf("outcome %s, want %s, error %v", completion.Outcome, want, err)
	}
	f.apply(change)
}

func (f *directoryFixture) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	values := make([]*keyvalue.KeyValue, len(request.Keys))
	for index, key := range request.Keys {
		if value, ok := f.values[key]; ok {
			value.Value = append([]byte(nil), value.Value...)
			values[index] = &value
		}
	}
	return &keyvalue.GetManyResult{ReadRevision: f.revision, ResponseRevision: f.revision, Values: values}, nil
}

func (f *directoryFixture) put(key string, raw []byte, err error) int64 {
	f.t.Helper()
	if err != nil {
		f.t.Fatal(err)
	}
	f.revision++
	f.values[key] = keyvalue.KeyValue{Key: key, Value: raw, ModRevision: f.revision}
	return f.revision
}

func (f *directoryFixture) apply(change workqueue.Change) {
	f.t.Helper()
	if !f.matches(change.Conditions) {
		f.t.Fatal("fixture tried to apply stale comparisons")
	}
	f.revision++
	for _, mutation := range change.Mutations {
		if mutation.Type != keyvalue.MutationPut {
			f.t.Fatalf("unexpected remote directory mutation: %v", mutation.Type)
		}
		f.values[mutation.Key] = keyvalue.KeyValue{Key: mutation.Key, Value: mutation.Value, ModRevision: f.revision}
	}
}

func (f *directoryFixture) matches(guards []keyvalue.Condition) bool {
	for _, guard := range guards {
		if f.values[guard.Key].ModRevision != guard.ModRevision {
			return false
		}
	}
	return true
}
