package backingchange

import (
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestManagedOriginalRetirementRequiresFirstCustodyForPartialRemoval(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := nativeCutoverFixture(t)
	pending, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	phase := store.commit(t, pending.Change)
	loaded, err := repository.load(ctx, ref, phase)
	if err != nil {
		t.Fatal(err)
	}
	// This fixture isolates retirement custody from the earlier typed fence
	// reader. The original Start and all later effects are outside this grant.
	replacement := ref.Executor
	replacement.Generation++
	scope := ManagedPostgresOriginalRecovery{Forward: loaded.view.Attempt.Attempt, AuthorityInput: testInput("5"),
		Original: change.ManagedPostgresTopology{
			Route:        backingendpoint.ManagedRoute{Generation: 3},
			ConfigSHA256: "captured",
		},
		Candidate: executionplan.DormantBackingCandidate{
			ContainerID: "candidate",
		}, Fenced: PostgresFencePresent{ContainerID: "original",
			FinishedAt: now.Add(
				-time.Second,
			)}, PhaseRevision: phase, FenceRevision: phase - 1, VerifiedRevision: phase - 2,
		process: [16]byte{2}}
	seen := ManagedPostgresOriginalRetirementObservation{Candidate: scope.Candidate, Fenced: scope.Fenced,
		EndpointEpoch: scope.Original.Route.Generation, ConfigSHA256: scope.Original.ConfigSHA256, ObservedAt: now}
	prepare := func(identity workexecution.Identity, observation *ManagedPostgresOriginalRetirementObservation, at time.Time) (
		PreparedManagedPostgresOriginalRetirement, error,
	) {
		loaded.view.Work.ReadRevision = store.revision
		return repository.prepareManagedPostgresOriginalRetirement(ctx, ref, loaded, scope, identity, observation, at)
	}
	partial := seen
	partial.CandidateAbsent = true
	if _, err := prepare(replacement, &partial, now); err == nil {
		t.Fatal("first cleanup claimed a missing candidate without durable custody")
	}
	first, err := prepare(replacement, &seen, now)
	if err != nil || len(first.Change.Mutations) != 2 || first.ReplayRevision != 0 {
		t.Fatalf("first exact retirement did not reserve custody: %+v %v", first, err)
	}
	issued := store.commit(t, first.Change)
	markFixtureFirstVersion(store, managedOriginalRetirementKey(ref))
	markFixtureFirstVersion(store, managedOriginalRetirementGrantKey(ref, replacement))
	// A repeated delivery cannot write, even if it is replayed before the
	// first window expires. A newer process takes over through a new grant.
	replay, err := prepare(replacement, nil, now.Add(time.Second))
	if err != nil || replay.ReplayRevision != issued || len(replay.Change.Mutations) != 0 {
		t.Fatalf("same-process replay did not reopen exact readback authority: %+v %v", replay, err)
	}
	scope.process = [16]byte{3}
	if _, err := prepare(replacement, &partial, now.Add(time.Second)); err == nil {
		t.Fatal("a different process reused the same Agent generation")
	}
	replacement.Generation++
	newer, err := prepare(replacement, &partial, now.Add(time.Second))
	if err != nil || newer.PriorCleanupRevision != issued || len(newer.Change.Mutations) != 1 {
		t.Fatalf("replacement process could not resume exact partial removal: %+v %v", newer, err)
	}
	store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut,
		Key: managedOriginalRetiredKey(ref), Value: []byte("receipt committed after preparation")}}})
	outcome, err := store.Transact(ctx, newer.Change.Conditions, newer.Change.Mutations)
	if err != nil || outcome.Succeeded {
		t.Fatalf("new retirement raced past the earlier completion: %+v %v", outcome, err)
	}
}
