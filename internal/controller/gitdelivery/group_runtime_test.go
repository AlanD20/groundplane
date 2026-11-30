package gitdelivery

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestGroupRuntimeDoesNotBuildAfterReviewedBranchMoves(t *testing.T) {
	service, _, _, execution := newGroupRuntimeFixture(t)
	advanceRuntimeGroup(t, service, execution.Group.ID, 1)
	github := service.github.(*testGitHub)
	github.commit = strings.Repeat("f", 40)
	advanceRuntimeGroup(t, service, execution.Group.ID, 4)
	stopped, members, err := service.GetGroupRun(
		t.Context(),
		execution.Group.Scope,
		execution.Group.GroupID,
		execution.Group.ID,
	)
	if err != nil || stopped.Phase != GroupFailed || stopped.ErrorCode != "group_member_source_unavailable" ||
		len(members) != 1 || github.dispatches != 0 {
		t.Fatalf("changed reviewed commit allowed Group build or lost diagnostic: %+v, %v", stopped, err)
	}
}

func TestGroupRuntimeResumesEnrollmentAndReplaysNativeAdmission(t *testing.T) {
	ctx := t.Context()
	service, bridge, admission, execution := newGroupRuntimeFixture(t)
	admission.blocked = true
	if err := service.AdvanceGroupRun(ctx, execution.Group.ID); err == nil ||
		bridge.store.lookup(runKey(execution.Sources[0].RunID)) != nil {
		t.Fatalf("Controller trial allowed Group enrollment: %v", err)
	}
	admission.blocked = false
	advanceRuntimeGroup(t, service, execution.Group.ID, 1)
	first := execution.Sources[0].RunID
	if run, err := service.Advance(ctx, first); err != nil || run.Phase != Queued {
		t.Fatalf("unsealed member could dispatch: %v, %v", run.Phase, err)
	}
	replacement, err := NewService(service.repository, service.github, service.access, bridge)
	if err != nil {
		t.Fatal(err)
	}
	configureCoveredGroup(t, replacement, execution.Group, 2)
	replacement.ConfigureGroupMutationAdmission(admission)
	advanceRuntimeGroup(t, replacement, execution.Group.ID, 2)
	for _, source := range execution.Sources {
		setGroupMemberFetchReady(t, replacement, source.RunID)
	}
	bridge.loseReply = true
	if err := replacement.AdvanceGroupRun(ctx, execution.Group.ID); err == nil {
		t.Fatal("fixture did not exercise lost native acceptance reply")
	}
	pin := requireRuntimeGroupPin(t, bridge, execution.Group.ID)
	replacement, err = NewService(service.repository, service.github, service.access, bridge)
	if err != nil {
		t.Fatal(err)
	}
	configureCoveredGroup(t, replacement, execution.Group, 2)
	replacement.ConfigureGroupMutationAdmission(admission)
	advanceRuntimeGroup(t, replacement, execution.Group.ID, 5)
	finished, members, err := replacement.GetGroupRun(
		ctx,
		execution.Group.Scope,
		execution.Group.GroupID,
		execution.Group.ID,
	)
	if err != nil || finished.Phase != GroupSucceeded || finished.DeployTaskID != bridge.taskID ||
		bridge.submissions != 1 ||
		len(members) != 2 {
		t.Fatalf("Group did not settle exact native receipt once: %+v, %v", finished, err)
	}
	if bridge.store.lookup(pin) != nil {
		t.Fatal("persisted ordered Releases did not consume the accepted Task pin")
	}
	nativeGroupOperationID := ids.New(ids.KindOperation)
	for index, member := range members {
		if member.ID != execution.Sources[index].RunID || member.ReleaseID != bridge.releases[index] ||
			member.DeployTaskID != bridge.taskID || member.Phase != Succeeded || bridge.store.lookup(lockKey(member.Binding.ServiceID)) != nil {
			t.Fatalf("member %d lost native order, result or activation ownership: %+v", index, member)
		}
		intent := releaseIntentForGitReceipt(member)
		intent.GroupOperationID, intent.GroupMemberOrdinal = nativeGroupOperationID, uint32(index+1)
		provenance, err := replacement.ReadReleaseProvenance(ctx, intent, bridge.store.revision)
		if err != nil || provenance == nil || provenance.RunID != member.ID ||
			provenance.GroupID != execution.Group.GroupID ||
			provenance.GroupRunID != execution.Group.ID ||
			provenance.DeployTaskID != bridge.taskID {
			t.Fatalf("member %d lost exact Group provenance: %+v, %v", index, provenance, err)
		}
		intent.GroupMemberOrdinal = uint32(len(members) - index)
		if provenance, err := replacement.ReadReleaseProvenance(ctx, intent, bridge.store.revision); err != nil ||
			provenance != nil {
			t.Fatalf("another Group member ordinal produced provenance: %+v, %v", provenance, err)
		}
	}
}

func TestGroupRuntimeRetainsTaskUntilTerminalFailureCommits(t *testing.T) {
	ctx := t.Context()
	service, bridge, _, execution := newGroupRuntimeFixture(t)
	advanceRuntimeGroup(t, service, execution.Group.ID, 3)
	for _, source := range execution.Sources {
		setGroupMemberFetchReady(t, service, source.RunID)
	}
	advanceRuntimeGroup(t, service, execution.Group.ID, 1)
	pin := requireRuntimeGroupPin(t, bridge, execution.Group.ID)
	taskID, err := service.StopGroupRun(ctx, execution.Group.Scope, execution.Group.GroupID, execution.Group.ID)
	if err != nil || taskID != bridge.taskID || bridge.store.lookup(pin) == nil {
		t.Fatalf("Stop of accepted Group lost its native Task handoff: %s, %v", taskID, err)
	}
	bridge.result = TaskAttention
	advanceRuntimeGroup(t, service, execution.Group.ID, 1)
	if bridge.store.lookup(pin) == nil {
		t.Fatal("Task requiring attention released the pin before its result")
	}
	bridge.result = TaskFailed
	bridge.afterResult = func() {
		if _, err := bridge.store.Transact(ctx, nil, []keyvalue.Mutation{put(workqueue.TaskKey(taskID), []byte("retry"))}); err != nil {
			t.Fatal(err)
		}
	}
	if err := service.AdvanceGroupRun(ctx, execution.Group.ID); !isGitGroupConflict(err) ||
		bridge.store.lookup(pin) == nil {
		t.Fatalf("stale terminal result released Task pin: %v", err)
	}
	bridge.afterResult = nil
	advanceRuntimeGroup(t, service, execution.Group.ID, 4)
	final, _, err := service.GetGroupRun(ctx, execution.Group.Scope, execution.Group.GroupID, execution.Group.ID)
	if err != nil || final.Phase != GroupFailed || final.ErrorCode != "group_task_failed" ||
		bridge.store.lookup(pin) != nil {
		t.Fatalf("matched terminal failure did not consume the pin: %+v, %v", final, err)
	}
}

func requireRuntimeGroupPin(t *testing.T, bridge *runtimeGroupNative, groupID string) string {
	t.Helper()
	key := workqueue.TaskKey(bridge.taskID)
	entry := bridge.store.lookup(key)
	if entry == nil {
		t.Fatal("fixture did not accept a native Task")
	}
	pin, err := workqueue.PrepareGitGroupTaskRetentionRelease(t.Context(), bridge.store,
		bridge.taskID, groupID, condition(key, entry.ModRevision))
	if err != nil {
		t.Fatal(err)
	}
	return pin.Mutations[0].Key
}

func TestGroupRuntimeStopRevokesSealedAdmissionAndDrainsLocks(t *testing.T) {
	ctx := t.Context()
	service, bridge, _, execution := newGroupRuntimeFixture(t)
	advanceRuntimeGroup(t, service, execution.Group.ID, 3)
	for _, source := range execution.Sources {
		setGroupMemberFetchReady(t, service, source.RunID)
	}
	prepared, err := service.PrepareGroupDeploy(ctx, execution.Group.ID, bridge.VerifyGroupFetchAt)
	if err != nil {
		t.Fatal(err)
	}
	if task, err := service.StopGroupRun(ctx, execution.Group.Scope, execution.Group.GroupID, execution.Group.ID); err != nil ||
		task != "" {
		t.Fatalf("pre-admission Group stop = %q, %v", task, err)
	}
	if task, err := bridge.SubmitGroupAdmission(ctx, prepared); task != "" || !isGitGroupConflict(err) {
		t.Fatalf("stale Group admission crossed stop: %q, %v", task, err)
	}
	advanceRuntimeGroup(t, service, execution.Group.ID, 3)
	stopped, members, err := service.GetGroupRun(
		ctx,
		execution.Group.Scope,
		execution.Group.GroupID,
		execution.Group.ID,
	)
	if err != nil || stopped.Phase != GroupFailed || stopped.ErrorCode != "group_stopped" || len(members) != 2 {
		t.Fatalf("stopped Group did not drain: %+v, %v", stopped, err)
	}
	for _, member := range members {
		if member.Phase != Failed || bridge.store.lookup(lockKey(member.Binding.ServiceID)) != nil {
			t.Fatalf("Group stop leaked activation ownership: %+v", member)
		}
	}
}

func newGroupRuntimeFixture(t *testing.T) (*Service, *runtimeGroupNative, *groupTrialFixture, GroupExecution) {
	t.Helper()
	ctx := t.Context()
	native := &testReleases{placement: Placement{HostID: ids.New(ids.KindHost)}}
	service, first, _ := testService(t, native)
	second := first
	second.ServiceID = ids.New(ids.KindService)
	if _, err := service.Bind(ctx, second, 0); err != nil {
		t.Fatal(err)
	}
	store := service.repository.store.(*testStore)
	definition := "/test/runtime-group"
	scope := runScope(Run{Binding: first})
	head := blueprints.EnvironmentBlueprintHeadKey(scope.EnvironmentID)
	stored, err := store.Transact(
		ctx,
		nil,
		[]keyvalue.Mutation{put(definition, []byte("ordered")), put(head, []byte("desired"))},
	)
	if err != nil {
		t.Fatal(err)
	}
	plan := GroupInventory{Scope: scope, GroupID: ids.New(ids.KindReleaseGroup), HostID: native.placement.HostID,
		GroupDefinitionKey: definition, GroupRevision: stored.Revision, DesiredRevision: stored.Revision,
		ServiceIDs: []string{second.ServiceID, first.ServiceID}}
	bridge := &runtimeGroupNative{testReleases: native, store: store, inventory: plan,
		taskID: ids.New(ids.KindTask), releases: []string{ids.New(ids.KindDeployment), ids.New(ids.KindDeployment)}}
	service.releases = bridge
	configureCoveredGroup(t, service, GroupRun{Scope: scope}, 1)
	admission := &groupTrialFixture{}
	service.ConfigureGroupMutationAdmission(admission)
	review, err := service.ReviewGroupRun(ctx, scope, plan.GroupID, nil)
	if err != nil || len(review.Sources) != 2 || review.Sources[0].ServiceID != second.ServiceID {
		t.Fatalf("review = %+v, %v", review, err)
	}
	selection := []GroupSourceSelection{review.Sources[0].GroupSourceSelection, review.Sources[1].GroupSourceSelection}
	runID := ids.New(ids.KindOperation)
	execution, err := service.ScheduleGroupRun(ctx, scope, plan.GroupID, runID, review.ReviewID, selection)
	if err != nil {
		t.Fatal(err)
	}
	if replay, err := service.ScheduleGroupRun(ctx, scope, plan.GroupID, runID, review.ReviewID, selection); err != nil ||
		!replay.Group.same(execution.Group) {
		t.Fatalf("exact Run receipt replay = %+v, %v", replay, err)
	}
	selection[0], selection[1] = selection[1], selection[0]
	if _, err := service.ScheduleGroupRun(ctx, scope, plan.GroupID, runID, review.ReviewID, selection); !errors.Is(
		err,
		errs.New(errs.KindIdempotencyMismatch, ""),
	) {
		t.Fatalf("reordered same Run request replayed: %v", err)
	}
	return service, bridge, admission, execution
}

func advanceRuntimeGroup(t *testing.T, service *Service, id string, steps int) {
	t.Helper()
	for index := range steps {
		if err := service.AdvanceGroupRun(t.Context(), id); err != nil {
			t.Fatalf("Group step %d: %v", index, err)
		}
	}
}

type groupTrialFixture struct{ blocked bool }

func (fixture *groupTrialFixture) CheckMutation(context.Context, string) error {
	if fixture.blocked {
		return errs.New(errs.KindStateConflict, "Controller is validating an update")
	}
	return nil
}

type runtimeGroupNative struct {
	*testReleases
	store       *testStore
	inventory   GroupInventory
	taskID      string
	releases    []string
	submissions int
	loseReply   bool
	result      TaskState
	afterResult func()
}

func (fixture *runtimeGroupNative) GitGroupInventory(
	_ context.Context,
	scope workexecution.Scope,
	id string,
) (GroupInventory, error) {
	plan := fixture.inventory
	if plan.Scope != scope || plan.GroupID != id {
		return GroupInventory{}, groupChanged()
	}
	plan.ReadRevision = fixture.store.revision
	return plan, nil
}

func (fixture *runtimeGroupNative) VerifyGroupFetchAt(
	_ context.Context,
	input TaskInput,
	at int64,
) (string, []keyvalue.Condition, error) {
	key := workqueue.TaskKey(input.TaskID)
	entry := fixture.store.lookup(key)
	if entry == nil || entry.ModRevision > at {
		return "", nil, groupChanged()
	}
	return testDigest, []keyvalue.Condition{condition(key, entry.ModRevision)}, nil
}

func (fixture *runtimeGroupNative) ReadGroupAdmissionReceipt(
	_ context.Context,
	intent GroupDeployIntent,
) (string, keyvalue.Condition, error) {
	key := "/test/native-group-receipt/" + intent.Group.ID
	if receipt := fixture.store.lookup(key); receipt != nil {
		return string(receipt.Value), keyvalue.Condition{}, nil
	}
	return "", condition(key, 0), nil
}

func (fixture *runtimeGroupNative) SubmitGroupAdmission(
	ctx context.Context,
	admission GroupDeployAdmission,
) (string, error) {
	intent, fence, guards, err := admission.NativeAuthority()
	if err != nil {
		return "", err
	}
	key := "/test/native-group-receipt/" + intent.Group.ID
	taskKey := workqueue.TaskKey(fixture.taskID)
	pin, err := workqueue.PrepareGitGroupTaskRetention(fixture.taskID, intent.Group.ID)
	if err != nil {
		return "", err
	}
	writes := append(
		pin.Mutations,
		put(key, []byte(fixture.taskID)),
		put(taskKey, []byte("completed native Group Task")),
	)
	result, err := fixture.store.Transact(ctx, append(guards, fence, condition(key, 0), condition(taskKey, 0)), writes)
	if err != nil {
		return "", err
	}
	if !result.Succeeded {
		return "", groupChanged()
	}
	fixture.submissions++
	if fixture.loseReply {
		return "", errs.New(errs.KindRequestUnavailable, "lost native acceptance reply")
	}
	return fixture.taskID, nil
}

func (fixture *runtimeGroupNative) GitGroupResult(
	_ context.Context,
	intent GroupDeployIntent,
	task string,
) (TaskState, []string, keyvalue.Condition, error) {
	if intent.Group.GroupID != fixture.inventory.GroupID || task != fixture.taskID {
		return "", nil, keyvalue.Condition{}, groupChanged()
	}
	key := workqueue.TaskKey(task)
	entry := fixture.store.lookup(key)
	if entry == nil {
		return "", nil, keyvalue.Condition{}, groupChanged()
	}
	if fixture.afterResult != nil {
		fixture.afterResult()
	}
	if fixture.result != "" {
		return fixture.result, nil, condition(key, entry.ModRevision), nil
	}
	return TaskSucceeded, fixture.releases, condition(key, entry.ModRevision), nil
}
