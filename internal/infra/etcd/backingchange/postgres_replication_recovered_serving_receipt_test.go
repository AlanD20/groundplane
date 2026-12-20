package backingchange

import (
	"context"
	"maps"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type recoveredReplicationServingTestStore struct {
	*protectedPostgresCleanupStore
	workID string
}

func (store *recoveredReplicationServingTestStore) Transact(
	ctx context.Context, conditions []keyvalue.Condition, mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	result, err := store.protectedPostgresCleanupStore.Transact(ctx, conditions, mutations)
	if err == nil && result.Succeeded {
		for _, mutation := range mutations {
			switch mutation.Key {
			case GrantKey(store.workID, 6),
				ReceiptKey(store.workID, 6),
				postgresReplicationOriginalRetirementKey(store.workID),
				postgresReplicationOriginalRetiredKey(store.workID),
				postgresReplicationReplacementRestartKey(store.workID),
				postgresReplicationReplacementRestartedKey(store.workID),
				postgresReplicationVerifiedServingKey(store.workID),
				postgresReplicationServingRecoveryKey(store.workID):
				markFixtureFirstVersion(store.mvccStore, mutation.Key)
			}
		}
	}
	return result, err
}

func (store *recoveredReplicationServingTestStore) TransactDirectPostgresRestore(
	ctx context.Context, conditions []keyvalue.Condition, mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	store.compares, store.writes = len(conditions), len(mutations)
	return store.Transact(ctx, conditions, mutations)
}

func verifyRecoveredPostgresReplicationVerifyServing(
	t *testing.T,
	original *mvccStore,
	ref AttemptRef,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	switchRevision int64,
	at time.Time,
) {
	t.Helper()
	store := &recoveredReplicationServingTestStore{
		protectedPostgresCleanupStore: &protectedPostgresCleanupStore{
			mvccStore: &mvccStore{records: maps.Clone(original.records), revision: original.revision},
		},
		workID: ref.WorkID,
	}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	at = at.Add(time.Second)
	stale := append([]keyvalue.Condition(nil), session...)
	stale[0].ModRevision--
	if _, err := repository.AdmitInterruptedPostgresReplicationVerifyServing(ctx, ref, store.revision, actor, stale, switchRevision, at); err == nil {
		t.Fatal("stale session reserved a serving checkpoint")
	}
	scope, err := repository.AdmitInterruptedPostgresReplicationVerifyServing(
		ctx,
		ref,
		store.revision,
		actor,
		session,
		switchRevision,
		at,
	)
	if err != nil || scope.GrantRevision <= switchRevision ||
		scope.Replacement.AuthorizationRevision <= scope.GrantRevision ||
		scope.AccessProbeRequired ||
		!scope.GrantRecordedAt.Equal(at) {
		t.Fatalf("zero-consumer serving grant was not opened with its separate read-only token: %v", err)
	}
	unchanged := store.revision
	replay, err := repository.AdmitInterruptedPostgresReplicationVerifyServing(
		ctx,
		ref,
		store.revision,
		actor,
		session,
		switchRevision,
		at,
	)
	if err != nil || replay.Replacement != scope.Replacement || store.revision != unchanged {
		t.Fatalf("lost serving delivery wrote another token: %v", err)
	}
	at = at.Add(time.Second)
	observation := executionplan.PostgresServingObservation{Candidate: scope.Candidate, ServerVersion: "16.13",
		PostmasterStartedAt: scope.Candidate.StartedAt, ObservedAt: at}
	wireRequest, digest := verifyInterruptedReplicationServingWire(t, scope, observation)
	request := postgrescandidateaccess.ServingRequest{
		GrantRevision: scope.GrantRevision,
		EndpointProof: scope.Endpoint.Switch.Proof,
		Observation:   observation,
		Replacement:   scope.Replacement,
	}
	verifyRecoveredPostgresReplicationMatrixCustody(t, store.mvccStore, ref, actor, scope, request, at)
	commit := func(request postgrescandidateaccess.ServingRequest, guards []keyvalue.Condition, hash string, now time.Time) (
		int64, change.Receipt, error,
	) {
		return repository.CommitInterruptedPostgresReplicationVerifyServing(ctx, ref, store.revision, actor, guards,
			switchRevision, request, hash, now)
	}
	for _, change := range []func(*postgrescandidateaccess.ServingRequest){
		func(value *postgrescandidateaccess.ServingRequest) {
			value.Observation.Candidate.EndpointID = strings.Repeat("9", 64)
		},
		func(value *postgrescandidateaccess.ServingRequest) { value.Observation.ObservedAt = at.Add(-time.Hour) },
		func(value *postgrescandidateaccess.ServingRequest) { value.Replacement.AuthorizationRevision++ },
	} {
		bad := request
		change(&bad)
		if _, _, err := commit(bad, session, digest, at); err == nil {
			t.Fatal("foreign process, stale observation or substituted token advanced serving")
		}
	}
	if _, err := repository.PrepareInterruptedPostgresServingCredentials(ctx, ref, store.revision, request, actor, at); err == nil {
		t.Fatal("zero-consumer token opened credential delivery")
	}
	recorded, receipt, err := commit(request, session, digest, at)
	if err != nil || recorded <= scope.Replacement.AuthorizationRevision ||
		receipt.Effect.Step != change.VerifyServing {
		t.Fatalf("exact replacement serving validation did not advance checkpoint: %v", err)
	}
	verifyProtectedCleanupTransactionArms(t, store.protectedPostgresCleanupStore)
	if store.writes != 5 {
		t.Fatalf("VerifyServing produced %d native writes", store.writes)
	}
	verifyPromotionTestReply(t, wireRequest, actor, executionplan.PostgresReplicationBridgeRetirementResult{
		Revision: recorded, Evidence: receipt.Proof,
	})
	if revision, replayed, err := commit(request, session, digest, at.Add(time.Hour)); err != nil ||
		revision != recorded || replayed != receipt || store.revision != recorded {
		t.Fatalf("lost VerifyServing ACK did not replay the exact committed receipt: %v", err)
	}
	if _, _, err := commit(request, session, strings.Repeat("d", 64), at); err == nil {
		t.Fatal("a substituted delivery scope replayed VerifyServing")
	}
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil || loaded.view.Checkpoint.Record.Sequence != 12 ||
		loaded.view.Work.Item.Item.Phase != workexecution.Running ||
		store.at(postgresReplicationOriginalRetirementKey(ref.WorkID), recorded) != nil {
		t.Fatalf("VerifyServing released its Work or began original retirement: %v", err)
	}
	verifyRecoveredPostgresReplicationOriginalRetirement(
		t,
		store.mvccStore,
		ref,
		actor,
		session,
		recorded,
		0,
		at.Add(time.Second),
	)
	latest := actor
	latest.AgentID, latest.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store.mvccStore, latest)
	if _, _, err := commit(request, session, digest, at); err == nil {
		t.Fatal("superseded Agent replayed VerifyServing")
	}
}
