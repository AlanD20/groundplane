package gitdelivery

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestPullRequestWakeAdmissionAndStaleAcknowledgement(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	service, _, _ := testService(t, &testReleases{})
	store := &pushTestStore{service.repository.store.(*testStore)}
	service.repository.store = store
	revision, err := store.Transact(ctx, nil, []keyvalue.Mutation{
		put("/fixture/current-github-credential", []byte("active")),
		put("/fixture/current-preview-policy", []byte("listed")),
	})
	if err != nil {
		t.Fatal(err)
	}
	credential := condition("/fixture/current-github-credential", revision.Revision)
	policy := condition("/fixture/current-preview-policy", revision.Revision)
	wake := PullRequestWake{Source: PullRequestWakeSource{
		ConnectionID: ids.New(githubconnection.IDKind), ConnectionScopeKind: ids.KindProject,
		ConnectionScopeID: ids.New(ids.KindProject), ConnectionGeneration: 3,
		InstallationID: 4, RepositoryID: 5,
	}, Number: 9}
	if err := service.QueuePullRequestWake(ctx, wake, []keyvalue.Condition{
		credential, condition(policy.Key, policy.ModRevision+1),
	}); err == nil || store.lookup(wake.Source.key()) != nil {
		t.Fatal("a changed policy admitted a durable wake")
	}
	guards := []keyvalue.Condition{credential, policy}
	if err := service.QueuePullRequestWake(ctx, wake, guards); err != nil {
		t.Fatal(err)
	}
	read := func() []PullRequestWakeReceipt {
		t.Helper()
		receipts, _, err := service.PendingPullRequestWakes(ctx, "")
		if err != nil {
			t.Fatal(err)
		}
		return receipts
	}
	first := read()
	if len(first) != 1 || first[0].Wake != wake {
		t.Fatalf("unexpected pending wake: %+v", first)
	}
	if err := service.QueuePullRequestWake(ctx, wake, guards); err != nil {
		t.Fatal(err)
	}
	if err := service.CompletePullRequestWake(ctx, first[0]); err != nil {
		t.Fatal(err)
	}
	second := read()
	if len(second) != 1 || second[0].Wake != wake || second[0].marker == first[0].marker {
		t.Fatal("in-flight provider read consumed a later event")
	}
	if err := service.CompletePullRequestWake(ctx, second[0]); err != nil {
		t.Fatal(err)
	}
	if receipts := read(); len(receipts) != 0 || store.lookup(wake.Source.key()) != nil {
		t.Fatal("completed wake left a pending source record")
	}
}
