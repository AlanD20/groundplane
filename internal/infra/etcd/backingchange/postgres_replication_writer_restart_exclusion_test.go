package backingchange

import (
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyPostgresReplicationWriterRestartExclusion(t *testing.T, store *mvccStore, ref AttemptRef,
	grant change.PostgresReplicationWriterFenceGrant,
) {
	t.Helper()
	repository, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: store})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	session := []keyvalue.Condition{
		{Key: workqueue.ExecutorKey(ref.Executor), ModRevision: loaded.view.ExecutorRevision},
	}
	fence := grant.Preflight.Intent.FenceRevision
	at := grant.AdmittedAt.Add(time.Millisecond)
	observed := change.PostgresReplicationWriterRestartExclusion{
		Intent: grant.Preflight.Intent, GrantRevision: grant.Revision, ObservedAt: at,
		UpdateCompleted: grant.Preflight.Intent.Original.Target.RestartPolicy != (change.RestartPolicy{Name: "no"}),
	}
	commit := func(report *change.PostgresReplicationWriterRestartExclusion, grantRevision int64, now time.Time, guards []keyvalue.Condition) (
		PreparedPostgresReplicationWriterRestartExclusion, error,
	) {
		return repository.CommitPostgresReplicationWriterRestartExclusion(
			ctx,
			ref,
			store.revision,
			fence,
			grantRevision,
			report,
			now,
			guards,
		)
	}
	baseline := store.revision
	if _, err := commit(nil, 0, at, session); err == nil {
		t.Fatal("lookup manufactured the missing restart proof")
	}
	if _, err := commit(&observed, grant.Revision, grant.ExpiresAt, session); err == nil {
		t.Fatal("expired grant wrote a new restart proof")
	}
	stale := []keyvalue.Condition{{Key: session[0].Key, ModRevision: session[0].ModRevision - 1}}
	if _, err := commit(&observed, grant.Revision, at, stale); err == nil {
		t.Fatal("stale session wrote a restart proof")
	}
	foreign := observed
	foreign.UpdateCompleted = !foreign.UpdateCompleted
	if _, err := commit(&foreign, grant.Revision, at, session); err == nil || store.revision != baseline {
		t.Fatal("different original restart policy report changed native state")
	}
	result, err := commit(&observed, grant.Revision, at, session)
	proof, proofErr := observed.Reference(grant)
	if err != nil || proofErr != nil || result.ReplayRevision <= grant.Revision || result.Evidence != proof ||
		result.Grant != grant {
		t.Fatalf("exact ordinary restart exclusion did not commit: %v", err)
	}
	markFixtureFirstVersion(store, postgresReplicationWriterRestartExclusionKey(ref.WorkID))
	later := loaded.view.Attempt.Attempt.Deadline.Add(time.Minute)
	for _, report := range []*change.PostgresReplicationWriterRestartExclusion{nil, &observed} {
		grantRevision := grant.Revision
		if report == nil {
			grantRevision = 0
		}
		lookup, err := commit(report, grantRevision, later, session)
		if err != nil || lookup.ReplayRevision != result.ReplayRevision || lookup.Observation != observed ||
			lookup.Evidence != proof || lookup.Grant != grant || store.revision != result.ReplayRevision {
			t.Fatalf("lookup or matching ACK retry lost the original proof after expiry: %v", err)
		}
	}
	if _, err := commit(&foreign, grant.Revision, later, session); err == nil {
		t.Fatal("stale ACK accepted a substituted restart proof")
	}
	read, err := repository.ReadPostgresReplicationWriterRestartExclusion(ctx, ref, store.revision, grant, later)
	if err != nil || read.ReplayRevision != result.ReplayRevision || read.Evidence != proof {
		t.Fatalf("read-only historical selector did not reopen exact restart proof: %v", err)
	}
}
