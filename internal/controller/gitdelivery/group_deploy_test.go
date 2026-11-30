package gitdelivery

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitgroupauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestMaximumGitGroupEnrollmentFitsOrdinaryTransactions(t *testing.T) {
	ctx := t.Context()
	native := &testReleases{placement: Placement{HostID: ids.New(ids.KindHost)}}
	service, first, _ := testService(t, native)
	store := &boundedGroupStore{testStore: service.repository.store.(*testStore)}
	service.repository.store = store
	group := GroupRun{
		ID:                 ids.New(ids.KindOperation),
		GroupID:            ids.New(ids.KindReleaseGroup),
		HostID:             native.placement.HostID,
		Scope:              runScope(Run{Binding: first}),
		GroupDefinitionKey: "/native-max-group-definition",
	}
	for index := range release.MaximumGroupMembers {
		member := first
		if index != 0 {
			member.ServiceID = ids.New(ids.KindService)
			if _, err := service.Bind(ctx, member, 0); err != nil {
				t.Fatal(err)
			}
		}
		group.Members = append(
			group.Members,
			GroupRunMember{ServiceID: member.ServiceID, RunID: ids.New(ids.KindOperation)},
		)
	}
	desiredKey := blueprints.EnvironmentBlueprintHeadKey(first.EnvironmentID)
	snapshot, err := store.Transact(ctx, nil, []keyvalue.Mutation{
		put(group.GroupDefinitionKey, []byte("ordered group")), put(desiredKey, []byte("desired revision")),
	})
	if err != nil {
		t.Fatal(err)
	}
	group.GroupRevision, group.DesiredRevision = snapshot.Revision, snapshot.Revision
	if err := service.RegisterGroupRun(ctx, group); err != nil {
		t.Fatal(err)
	}
	for _, member := range group.Members {
		if run, err := service.BeginGroupMember(ctx, group.ID, member.ServiceID, ""); err != nil ||
			run.ID != member.RunID {
			t.Fatalf("maximum Group could not create each prebound member: %v", err)
		}
	}
	if err := service.SealGroupEnrollment(ctx, group.ID); err != nil {
		t.Fatalf("maximum Group could not seal enrollment within the Store operation limit: %v", err)
	}
	verify := func(_ context.Context, input TaskInput, at int64) (string, []keyvalue.Condition, error) {
		key := workqueue.TaskKey(input.TaskID)
		entry := store.lookup(key)
		if entry == nil || entry.ModRevision > at {
			t.Fatal("bounded Fetch stage did not read its current Task")
		}
		return "sha256:" + strings.Repeat("a", 64), []keyvalue.Condition{condition(key, entry.ModRevision)}, nil
	}
	for _, member := range group.Members {
		setGroupMemberFetchReady(t, service, member.RunID)
		if err := service.StageGroupFetchReceipt(ctx, group.ID, member.RunID, verify); err != nil {
			t.Fatalf("maximum Group could not stage one exact Fetch within the Store operation limit: %v", err)
		}
	}
	if _, err := service.PrepareGroupDeploy(ctx, group.ID, verify); !isGitGroupConflict(err) ||
		store.lookup(groupActivationKey(group.ID)) != nil {
		t.Fatalf("Group activated without writer coverage: %v", err)
	}
	configureCoveredGroup(t, service, group, 1)
	prepared, err := service.PrepareGroupDeploy(ctx, group.ID, verify)
	if err != nil {
		t.Fatalf("maximum Group could not seal its exact staged receipts: %v", err)
	}
	intent, fence, guards, err := prepared.NativeAuthority()
	if err != nil || len(intent.Members) != release.MaximumGroupMembers || fence.ModRevision <= 0 ||
		len(guards) != 7+release.MaximumGroupMembers {
		t.Fatalf("bounded native admission lost its member or shared authority: %v", err)
	}
}

type boundedGroupStore struct{ *testStore }

func (store *boundedGroupStore) Transact(ctx context.Context, guards []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	if len(guards)+len(mutations) > keyvalue.MaximumOperations {
		return keyvalue.TransactionResult{}, errs.New(errs.KindValidationFailed, "transaction exceeds operation limit")
	}
	return store.testStore.Transact(ctx, guards, mutations)
}

func TestGitGroupSealsOnlyAllVerifiedMembersAndFencesIndividualDeploy(t *testing.T) {
	ctx := t.Context()
	native := &testReleases{placement: Placement{HostID: ids.New(ids.KindHost)}}
	service, first, github := testService(t, native)
	second := first
	second.ServiceID = ids.New(ids.KindService)
	if _, err := service.Bind(ctx, second, 0); err != nil {
		t.Fatal(err)
	}
	store := service.repository.store.(*testStore)
	definitionKey := "/native-group-definition"
	desiredKey := blueprints.EnvironmentBlueprintHeadKey(first.EnvironmentID)
	groupSources, err := store.Transact(ctx, nil, []keyvalue.Mutation{
		put(definitionKey, []byte("ordered group")), put(desiredKey, []byte("desired revision")),
	})
	if err != nil {
		t.Fatal(err)
	}
	group := GroupRun{
		ID:                 ids.New(ids.KindOperation),
		GroupID:            ids.New(ids.KindReleaseGroup),
		HostID:             native.placement.HostID,
		Scope:              runScope(Run{Binding: first}),
		GroupDefinitionKey: definitionKey,
		GroupRevision:      groupSources.Revision,
		DesiredRevision:    groupSources.Revision,
		Members: []GroupRunMember{
			{ServiceID: second.ServiceID, RunID: ids.New(ids.KindOperation)},
			{ServiceID: first.ServiceID, RunID: ids.New(ids.KindOperation)},
		},
	}
	if err := service.RegisterGroupRun(ctx, group); err != nil {
		t.Fatal(err)
	}
	secondRun, err := service.BeginGroupMember(ctx, group.ID, second.ServiceID, "")
	if err != nil || secondRun.ID != group.Members[0].RunID {
		t.Fatalf("group failed to create its prebound member: %v", err)
	}
	if run, err := service.Advance(ctx, secondRun.ID); err != nil || run.Phase != Queued || github.dispatches != 0 {
		t.Fatalf("member dispatched before enrollment was sealed: %v, %v", run.Phase, err)
	}
	if err := service.SealGroupEnrollment(ctx, group.ID); err == nil {
		t.Fatal("incomplete Group enrollment was sealed")
	}
	firstRun, err := service.BeginGroupMember(ctx, group.ID, first.ServiceID, "")
	if err != nil || firstRun.ID != group.Members[1].RunID {
		t.Fatalf("group failed to create its second prebound member: %v", err)
	}
	if err := service.SealGroupEnrollment(ctx, group.ID); err != nil {
		t.Fatal(err)
	}
	configureGroupWriter(t, service, 1)
	seedScope := &groupSeedScopeFixture{Releases: service.releases, group: group}
	service.releases = seedScope
	secondTask := setGroupMemberFetchReady(t, service, secondRun.ID)
	digest := "sha256:" + strings.Repeat("a", 64)
	verify := func(_ context.Context, input TaskInput, at int64) (string, []keyvalue.Condition, error) {
		key := workqueue.TaskKey(input.TaskID)
		entry := store.lookup(key)
		if input.Kind != TaskFetch || input.Placement.HostID != group.HostID || entry == nil || entry.ModRevision > at {
			t.Fatal("coordinator did not pass the exact member Fetch and snapshot")
		}
		return digest, []keyvalue.Condition{{Key: key, ModRevision: entry.ModRevision}}, nil
	}
	tenantEpoch := gitgroupauthority.Tenant(group.Scope.TenantID).Key()
	envEpoch := gitgroupauthority.Environment(group.Scope.EnvironmentID).Key()
	priorEnv := store.lookup(envEpoch).ModRevision
	seedRace := &groupSeedRaceFixture{testStore: store, key: tenantEpoch}
	service.repository.store = seedRace
	if _, err := service.PrepareGroupDeploy(ctx, group.ID, verify); !isGitGroupConflict(err) ||
		store.lookup(groupActivationKey(group.ID)) != nil {
		t.Fatalf("Group activation appeared before all verified Fetches: %v", err)
	}
	service.repository.store = store
	if epoch := store.lookup(tenantEpoch); epoch == nil || epoch.ModRevision != seedRace.ownerRevision ||
		store.lookup(envEpoch).ModRevision != priorEnv || seedScope.calls != 1 {
		t.Fatal("seed overwrote a concurrent owner revision or an existing Environment marker")
	}
	if run, err := service.Advance(ctx, secondRun.ID); err != nil || run.Phase != DeployPending || native.deploys != 0 {
		t.Fatalf("member attempted an individual Deploy: %v, %v", run.Phase, err)
	}
	firstTask := setGroupMemberFetchReady(t, service, firstRun.ID)
	if err := service.StageGroupFetchReceipt(ctx, group.ID, firstRun.ID, verify); err != nil ||
		store.lookup(groupFetchStageKey(group.ID, firstRun.ID)) == nil {
		t.Fatalf("exact Fetch could not be staged independently: %v", err)
	}
	assertStagedFetchUsesScopedEpoch(t, service, group, first, firstRun.ID)
	prepared, err := service.PrepareGroupDeploy(ctx, group.ID, verify)
	if err != nil {
		t.Fatal(err)
	}
	intent, fence, guards, err := prepared.NativeAuthority()
	if err != nil || fence.ModRevision <= 0 || len(intent.Members) != 2 ||
		intent.Members[0].FetchTaskID != secondTask || intent.Members[1].FetchTaskID != firstTask {
		t.Fatalf("Group did not seal the exact verified members in native release order: %+v, %v", prepared, err)
	}
	if replay, err := service.PrepareGroupDeploy(ctx, group.ID, verify); err != nil || replay.fence != fence {
		t.Fatalf("retry changed the immutable Group activation: %v, %v", replay.fence, err)
	}
	replacement, err := NewService(service.repository, service.github, service.access, service.releases)
	if err != nil {
		t.Fatal(err)
	}
	priorTenant := store.lookup(tenantEpoch).ModRevision
	configureGroupWriter(t, replacement, 2)
	if store.lookup(tenantEpoch).ModRevision != priorTenant {
		t.Fatal("restart rewrote existing scope authority")
	}
	if _, err := service.PrepareGroupDeploy(ctx, group.ID, verify); !isGitGroupConflict(err) {
		t.Fatalf("older writer generation regained Group authority: %v", err)
	}
	if accepted, err := store.Transact(ctx, append(guards, fence), nil); err != nil || accepted.Succeeded {
		t.Fatalf("older write generation could still admit a native Task: %v, %v", accepted.Succeeded, err)
	}
	if replay, err := service.ReadGroupDeployIntent(ctx, group.ID); err != nil ||
		!slices.Equal(replay.Members, intent.Members) {
		t.Fatalf("new Controller generation removed durable native receipt input: %v", err)
	}
	nativeReceipt := &acceptedGroupReceiptFixture{Releases: service.releases, taskID: ids.New(ids.KindTask)}
	service.releases = nativeReceipt
	if task, err := service.AdmitGroupDeploy(ctx, group.ID); err != nil || task != nativeReceipt.taskID ||
		!slices.Equal(nativeReceipt.observed.Members, intent.Members) || nativeReceipt.attemptedFresh {
		t.Fatalf("accepted Group replay required a fresh writer or native submission: %v, %v", task, err)
	}
	if recaptured, err := replacement.PrepareGroupDeploy(ctx, group.ID, verify); err != nil ||
		recaptured.fence == fence {
		t.Fatalf("replacement writer did not restage and reauthorize the exact intent: %v", err)
	}
	service.repository.store = groupSealRace{testStore: store, key: groupActivationKey(group.ID),
		changed: put(desiredKey, []byte("concurrent edit"))}
	if _, err := replacement.PrepareGroupDeploy(ctx, group.ID, verify); !isGitGroupConflict(err) {
		t.Fatalf("concurrent desired change preserved Group activation authority: %v", err)
	}
	if accepted, err := store.Transact(ctx, append(guards, fence), nil); err != nil || accepted.Succeeded {
		t.Fatalf("native admission could reuse stale Group authority: %v, %v", accepted.Succeeded, err)
	}
}

type groupSeedScopeFixture struct {
	Releases
	group GroupRun
	calls int
}

func (fixture *groupSeedScopeFixture) GroupSeedAuthorityAt(_ context.Context, group GroupRun, at int64) (
	[]keyvalue.Condition, error,
) {
	fixture.calls++
	if !fixture.group.same(group) || at < group.GroupRevision {
		return nil, groupChanged()
	}
	return group.authority(), nil
}

type groupSeedRaceFixture struct {
	*testStore
	key           string
	ownerRevision int64
}

func (store *groupSeedRaceFixture) Transact(ctx context.Context, guards []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	for _, mutation := range mutations {
		if mutation.Key == store.key && store.ownerRevision == 0 {
			raced, err := store.testStore.Transact(ctx, nil, []keyvalue.Mutation{
				put("/fixture/credential-authority", []byte("current")), mutation,
			})
			if err != nil {
				return keyvalue.TransactionResult{}, err
			}
			store.ownerRevision = raced.Revision
		}
	}
	return store.testStore.Transact(ctx, guards, mutations)
}

func assertStagedFetchUsesScopedEpoch(t *testing.T, service *Service, group GroupRun, binding Binding, runID string) {
	t.Helper()
	ctx := t.Context()
	store := service.repository.store.(*testStore)
	value := store.lookup(groupFetchStageKey(group.ID, runID))
	stage, err := recordcodec.Decode[groupFetchStage](value.Value, groupFetchStageKind)
	if err != nil {
		t.Fatal(err)
	}
	epochKey := gitgroupauthority.Environment(group.Scope.EnvironmentID).Key()
	before := store.lookup(epochKey)
	if before == nil || !slices.Contains(stage.Guards, condition(epochKey, before.ModRevision)) {
		t.Fatal("staged Fetch has no exact Environment epoch")
	}
	other := binding
	other.EnvironmentID, other.ServiceID = ids.New(ids.KindEnvironment), ids.New(ids.KindService)
	other.ConnectionScopeID = other.EnvironmentID
	if _, err := service.Bind(ctx, other, 0); err != nil {
		t.Fatal(err)
	}
	if result, err := store.Transact(ctx, stage.Guards, nil); err != nil || !result.Succeeded {
		t.Fatalf("an unrelated Environment change invalidated staged Fetch: %v", err)
	}
	changed := binding
	changed.ServiceID = ids.New(ids.KindService)
	changedBinding, err := service.Bind(ctx, changed, 0)
	if err != nil {
		t.Fatal(err)
	}
	if epoch := store.lookup(epochKey); epoch.ModRevision != changedBinding.Revision ||
		epoch.ModRevision <= before.ModRevision {
		t.Fatal("Git binding did not advance its Environment marker in the same transaction")
	}
	if result, err := store.Transact(ctx, stage.Guards, nil); err != nil || result.Succeeded {
		t.Fatalf("same Environment authority change did not invalidate staged Fetch: %v", err)
	}
}

type acceptedGroupReceiptFixture struct {
	Releases
	taskID         string
	observed       GroupDeployIntent
	attemptedFresh bool
}

func (fixture *acceptedGroupReceiptFixture) VerifyGroupFetchAt(context.Context, TaskInput, int64) (
	string, []keyvalue.Condition, error,
) {
	fixture.attemptedFresh = true
	return "", nil, groupChanged()
}

func (fixture *acceptedGroupReceiptFixture) SubmitGroupAdmission(
	context.Context,
	GroupDeployAdmission,
) (string, error) {
	fixture.attemptedFresh = true
	return "", groupChanged()
}

func (fixture *acceptedGroupReceiptFixture) ReadGroupAdmissionReceipt(_ context.Context, intent GroupDeployIntent) (
	string, keyvalue.Condition, error,
) {
	fixture.observed = intent
	return fixture.taskID, keyvalue.Condition{}, nil
}

type groupSealRace struct {
	*testStore
	key     string
	changed keyvalue.Mutation
}

func (store groupSealRace) Transact(ctx context.Context, guards []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	if slices.ContainsFunc(guards, func(guard keyvalue.Condition) bool { return guard.Key == store.key }) {
		if _, err := store.testStore.Transact(ctx, nil, []keyvalue.Mutation{store.changed}); err != nil {
			return keyvalue.TransactionResult{}, err
		}
	}
	return store.testStore.Transact(ctx, guards, mutations)
}

func configureCoveredGroup(t *testing.T, service *Service, group GroupRun, generation uint64) {
	t.Helper()
	writes, err := gitgroupauthority.AppendMutations(nil, gitgroupauthority.Tenant(group.Scope.TenantID))
	if err != nil {
		t.Fatal(err)
	}
	if result, err := service.repository.store.Transact(t.Context(), nil, writes); err != nil || !result.Succeeded {
		t.Fatalf("could not initialize fixture Tenant authority: %v", err)
	}
	configureGroupWriter(t, service, generation)
}

func configureGroupWriter(t *testing.T, service *Service, generation uint64) {
	t.Helper()
	identity := workexecution.Identity{Executor: workexecution.Controller, Generation: generation}
	value, err := workqueue.EncodeExecutor(workqueue.ExecutorRecord{Identity: identity, Capacity: 1, Ready: true,
		Operations: []workexecution.Operation{workexecution.Release}})
	if err != nil {
		t.Fatal(err)
	}
	writes := []keyvalue.Mutation{put(workqueue.ExecutorKey(identity), value)}
	if result, err := service.repository.store.Transact(t.Context(), nil, writes); err != nil || !result.Succeeded {
		t.Fatalf("could not publish test Controller writer authority: %v", err)
	}
	if err := service.ConfigureGroupAuthority(identity, GroupAuthorityCoverage{GitDelivery: true, Connection: true,
		Runner: true, Environment: true, NativeFetch: true, Tombstones: true}); err != nil {
		t.Fatal(err)
	}
}

func setGroupMemberFetchReady(t *testing.T, service *Service, id string) string {
	t.Helper()
	view, err := service.repository.run(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	run := view.run
	run.Phase, run.FetchTaskID = DeployPending, ids.New(ids.KindTask)
	run.GitHubRunID, run.GitHubRunAttempt, run.GitHubRunnerID = 1, 1, run.EligibleRunners[0]
	run.ImageDigest = "sha256:" + strings.Repeat("b", 64)
	if _, err := service.repository.updateRun(t.Context(), view, run, nil, func(Run) (
		[]keyvalue.Condition, []keyvalue.Mutation, error,
	) {
		return nil, []keyvalue.Mutation{put(workqueue.TaskKey(run.FetchTaskID), []byte("verified Fetch fixture"))}, nil
	}); err != nil {
		t.Fatal(err)
	}
	return run.FetchTaskID
}

func isGitGroupConflict(err error) bool { return errors.Is(err, errs.New(errs.KindStateConflict, "")) }
