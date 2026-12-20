package backingchange

import (
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestManagedPostgresRollbackPolicyTakeoverLeaseGuardsOriginalDispatch(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := nativeCutoverFixture(t)
	replacement := ref.Executor
	replacement.Generation++
	switchKey := workqueue.CheckpointKey(ref.AttemptID)
	switchRevision := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: switchKey, Value: []byte("sealed reverse switch"),
	}}})
	switched := managedPostgresRollbackSwitchedDelivery{delivery: executionplan.ManagedPostgresRollbackAssignment{
		SwitchRevision: switchRevision, SwitchProof: testInput("a"),
	}, recordedAt: now}
	guards := []keyvalue.Condition{{Key: switchKey, ModRevision: switchRevision}}
	authorization := managedPostgresRollbackServingAuthorization{}
	prepare := func(actor workexecution.Identity, at time.Time) (PreparedManagedPostgresRollbackPolicyTakeover, error) {
		return repository.prepareManagedPostgresRollbackPolicyTakeover(
			ctx,
			ref,
			store.revision,
			actor,
			switched,
			authorization,
			guards,
			at,
		)
	}
	foreign := replacement
	foreign.HostID = ids.New(ids.KindHost)
	if _, err := prepare(foreign, now.Add(time.Second)); err == nil {
		t.Fatal("foreign host obtained a policy observation lease")
	}
	firstAt := now.Add(time.Second)
	first, err := prepare(replacement, firstAt)
	if err != nil {
		t.Fatal(err)
	}
	leaseKey := managedPostgresRollbackPolicyTakeoverKey(ref.WorkID, replacement)
	dispatchKey := managedPostgresRollbackServingDispatchKey(ref.WorkID)
	if len(first.Change.Mutations) != 1 || first.Change.Mutations[0].Key != leaseKey ||
		first.AnchorRevision != switchRevision || !first.AnchorAt.Equal(now) {
		t.Fatal("pre-dispatch observation granted another effect or lost the switch anchor")
	}
	firstRevision := store.commit(t, first.Change)
	rollbackJoinedMarkVersions(store, first.Change)
	replay, err := prepare(replacement, firstAt.Add(time.Second))
	if err != nil || replay.ReplayRevision != firstRevision || len(replay.Change.Mutations) != 0 ||
		!replay.Recovery.AdmittedAt.Equal(firstAt) {
		t.Fatalf("same replacement did not reopen its exact observation lease: %+v, %v", replay.Recovery, err)
	}
	expiry := firstAt.Add(managedPostgresRollbackServingRecoveryWindow)
	renewal, err := prepare(replacement, expiry)
	if err != nil || renewal.ReplayRevision != 0 || !renewal.Recovery.AdmittedAt.Equal(expiry) {
		t.Fatalf("expired observation did not require a fresh lease: %+v, %v", renewal.Recovery, err)
	}
	store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: dispatchKey, Value: []byte("competing consumed dispatch"),
	}}})
	result, err := store.Transact(ctx, renewal.Change.Conditions, renewal.Change.Mutations)
	if err != nil || result.Succeeded || store.at(leaseKey, store.revision).ModRevision != firstRevision {
		t.Fatalf("new observation lease raced past a consumed dispatch: %+v, %v", result, err)
	}
}

func TestManagedPostgresRollbackPolicyTakeoverDispatchReopensAfterOriginalDeadline(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := nativeCutoverFixture(t)
	base, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	direct, _ := rollbackJoinedSource(t, base.state.Plan, ref, now)
	seed, _, _ := seedRollbackJoinedSeam(t, store, repository, base, ref, direct, now)
	attempt := seed.view.Attempt.Attempt
	snapshot, _ := managedPublicationAssignment(t, attempt, base.state.Plan)
	_, approval, err := change.CaptureManagedPostgresRollbackAuthority(
		snapshot.Plan,
		snapshot.ForwardPlan,
		snapshot.ForwardCutover,
		snapshot.Endpoint,
		snapshot.Current,
		snapshot.Original,
		snapshot.OriginalFence.FinishedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	attempt.Input = approval
	snapshot = stageManagedPublication(t, attempt, snapshot)
	switched := managedPostgresRollbackSwitchedDelivery{delivery: snapshot, recordedAt: snapshot.Switched.ObservedAt}
	for store.revision < snapshot.SwitchRevision {
		store.commit(t, workqueue.Change{})
	}
	actor := ref.Executor
	actor.Generation++
	at := attempt.Deadline.Add(time.Second)
	lease, err := repository.prepareManagedPostgresRollbackPolicyTakeover(ctx, ref, store.revision, actor, switched,
		managedPostgresRollbackServingAuthorization{}, nil, at)
	if err != nil {
		t.Fatal(err)
	}
	lease.Recovery.Revision = store.commit(t, lease.Change)
	rollbackJoinedMarkVersions(store, lease.Change)
	scope := executionplan.ManagedPostgresRollbackPolicyTakeoverScope{
		Recovery: lease.Recovery, AnchorRevision: lease.AnchorRevision, AnchorAt: lease.AnchorAt,
	}
	onSwitch := snapshot.Switched
	before := executionplan.ManagedPostgresRollbackServingReadback{
		OriginalContainerID: onSwitch.OriginalContainerID, OriginalStartedAt: onSwitch.OriginalStartedAt,
		OriginalEndpointID: onSwitch.OriginalEndpointID, ServerVersion: "16.13", PostmasterStartedAt: onSwitch.OriginalStartedAt,
		StableAlias: backingendpoint.New(
			snapshot.Original.ServiceID,
		), Route: onSwitch.Route, ConfigSHA256: onSwitch.ConfigSHA256,
		Policy: change.RestartPolicy{Name: "no"}, ObservedAt: at.Add(time.Second),
	}
	record := storedManagedPostgresRollbackServingDispatch{
		Attempt:    ref,
		Before:     before,
		RecordedAt: at.Add(2 * time.Second),
		Takeover:   &scope,
	}
	dispatchKey := managedPostgresRollbackServingDispatchKey(ref.WorkID)
	dispatch, err := prepareManagedPostgresRollbackMutation(lease.Change.Conditions, dispatchKey,
		managedPostgresRollbackServingDispatchKind, record)
	if err != nil {
		t.Fatal(err)
	}
	// The production dispatch reopens the lease before writing. Its transaction
	// therefore compares the admitted revision, not the pre-issuance absence.
	for i := range dispatch.Conditions {
		if dispatch.Conditions[i].Key == managedPostgresRollbackPolicyTakeoverKey(ref.WorkID, actor) {
			dispatch.Conditions[i].ModRevision = lease.Recovery.Revision
		}
	}
	revision := store.commit(t, dispatch)
	rollbackJoinedMarkVersions(store, dispatch)
	bound := managedPostgresRollbackAssignment{
		view: workqueue.ResumeView{Attempt: workqueue.AttemptSnapshot{Attempt: attempt}},
	}
	auth, err := repository.readManagedPostgresRollbackServingAuthorization(ctx, ref, revision, bound, switched)
	if err != nil || auth.dispatchRevision != revision || auth.grantRevision != lease.Recovery.Revision ||
		auth.dispatch.Takeover == nil || *auth.dispatch.Takeover != scope {
		t.Fatalf("durable late dispatch failed to reopen its historical takeover: %v", err)
	}
	leaseKey := managedPostgresRollbackPolicyTakeoverKey(ref.WorkID, actor)
	altered := store.at(leaseKey, revision).Value
	changed := store.commit(
		t,
		workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: leaseKey, Value: altered}}},
	)
	if _, err := repository.readManagedPostgresRollbackServingAuthorization(ctx, ref, changed, bound, switched); err == nil {
		t.Fatal("late dispatch accepted a different revision of its consumed lease")
	}
}
