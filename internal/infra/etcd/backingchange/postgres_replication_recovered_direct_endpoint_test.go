package backingchange

import (
	"context"
	"maps"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type recoveredDirectEndpointTestStore struct {
	*protectedPostgresCleanupStore
	workID string
}

func (store *recoveredDirectEndpointTestStore) Transact(
	ctx context.Context, conditions []keyvalue.Condition, mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	result, err := store.protectedPostgresCleanupStore.Transact(ctx, conditions, mutations)
	if err == nil && result.Succeeded {
		for _, mutation := range mutations {
			switch mutation.Key {
			case GrantKey(store.workID, 5),
				ReceiptKey(store.workID, 5),
				postgresReplicationDirectEndpointKey(store.workID):
				markFixtureFirstVersion(store.mvccStore, mutation.Key)
			}
		}
	}
	return result, err
}

func (store *recoveredDirectEndpointTestStore) TransactDirectPostgresRestore(
	ctx context.Context, conditions []keyvalue.Condition, mutations []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	store.compares, store.writes = len(conditions), len(mutations)
	return store.Transact(ctx, conditions, mutations)
}

func verifyRecoveredDirectEndpoint(
	t *testing.T,
	original *mvccStore,
	ref AttemptRef,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	activationRevision int64,
	floor executionplan.PostgresReplicationServingStarted,
	at time.Time,
) {
	t.Helper()
	for _, pending := range []bool{false, true} {
		name := "from activation"
		if pending {
			name = "after Grant 5"
		}
		t.Run(name, func(t *testing.T) {
			store := &recoveredDirectEndpointTestStore{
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
			loaded, err := repository.load(ctx, ref, store.revision)
			if err != nil {
				t.Fatal(err)
			}
			at := at.Add(time.Second)
			observation := executionplan.PostgresReplicationDirectEndpointObservation{
				StableAlias: backingendpoint.New(loaded.state.Plan.Service), Serving: floor,
			}
			observation.Serving.ObservedAt, observation.Serving.Identity.FlushLSN = at, "1/1"
			at = at.Add(time.Second)
			beforeGrant := observation
			commit := func(observed executionplan.PostgresReplicationDirectEndpointObservation, guards []keyvalue.Condition,
				scopeDigest string, now time.Time,
			) (int64, change.Receipt, error) {
				return repository.CommitInterruptedPostgresReplicationDirectEndpoint(
					ctx,
					ref,
					store.revision,
					actor,
					guards,
					activationRevision,
					observed,
					scopeDigest,
					now,
				)
			}
			if pending {
				scope, err := repository.readRecoveredDirectEndpointCommitScope(ctx, ref, store.revision, actor, at,
					activationRevision, observation, 0)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := repository.commitRecoveredDirectEndpointGrant(ctx, ref, scope, session, at); err != nil {
					t.Fatalf("interrupted standalone Grant 5: %v", err)
				}
				at = at.Add(time.Second)
				observation.Serving.ObservedAt = at
				at = at.Add(time.Second)
				if _, _, err := commit(beforeGrant, session, strings.Repeat("a", 64), at); err == nil {
					t.Fatal("inherited grant accepted a physical readback predating it")
				}
			}
			delivery, err := repository.ReadInterruptedPostgresReplicationDirectEndpoint(
				ctx,
				ref,
				store.revision,
				actor,
				at,
			)
			if err != nil {
				t.Fatal(err)
			}
			wire := interruptedServingStartTestWire(delivery.Start)
			wire.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown.Storage.Create.Start.DirectEndpoint =
				&executionplan.PostgresReplicationInterruptedDirectEndpointScope{
					ActivationRevision: delivery.Activation.ReplayRevision,
					ServingFloor:       delivery.Activation.ServingFloor(),
				}
			encoded, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
			if err != nil {
				t.Fatalf("Direct endpoint scope did not encode: %v", err)
			}
			request, err := executionplan.EncodePostgresReplicationInterruptedStartRequest(encoded.GetScope(),
				executionplan.PostgresReplicationInterruptedStartReport{DirectEndpoint: &observation})
			if err != nil {
				t.Fatalf("Direct endpoint report did not encode: %v", err)
			}
			_, report, err := executionplan.DecodePostgresReplicationInterruptedStartRequest(request, actor)
			if err != nil || report.DirectEndpoint == nil || *report.DirectEndpoint != observation {
				t.Fatalf("Direct endpoint report changed on the wire: %v", err)
			}
			digest := report.ScopeSHA256
			regressed := "0/1"
			if floor.Identity.FlushLSN == "1/0" {
				regressed = "0/FFFFFFFF"
			}
			before := store.revision
			for _, modify := range []func(*executionplan.PostgresReplicationDirectEndpointObservation){
				func(report *executionplan.PostgresReplicationDirectEndpointObservation) {
					report.StableAlias = backingendpoint.New(ids.New(ids.KindService))
				},
				func(report *executionplan.PostgresReplicationDirectEndpointObservation) {
					report.Serving.Identity.FlushLSN = regressed
				},
				func(report *executionplan.PostgresReplicationDirectEndpointObservation) {
					report.Serving.EndpointID = strings.Repeat("9", 64)
				},
				func(report *executionplan.PostgresReplicationDirectEndpointObservation) {
					report.Serving.ObservedAt = at.Add(-time.Hour)
				},
			} {
				foreign := observation
				modify(&foreign)
				if _, _, err := commit(foreign, session, digest, at); err == nil {
					t.Fatal("foreign, stale, or regressed alias readback advanced endpoint verification")
				}
			}
			stale := append([]keyvalue.Condition(nil), session...)
			stale[0].ModRevision--
			if _, _, err := commit(observation, stale, digest, at); err == nil || store.revision != before {
				t.Fatalf("unauthorized endpoint readback changed native state: %v", err)
			}
			revision, receipt, err := commit(observation, session, digest, at)
			if err != nil || revision <= before || receipt.Effect.Step != change.SwitchEndpoint {
				t.Fatalf("exact replacement readback did not settle Direct endpoint: %v", err)
			}
			verifyProtectedCleanupTransactionArms(t, store.protectedPostgresCleanupStore)
			if store.writes != 4 {
				t.Fatalf("Direct endpoint transaction issued %d writes", store.writes)
			}
			verifyPromotionTestReply(t, request, actor, executionplan.PostgresReplicationBridgeRetirementResult{
				Revision: revision, Evidence: receipt.Proof,
			})
			if reopened, observed, err := commit(observation, session, digest, at.Add(time.Hour)); err != nil ||
				reopened != revision || observed != receipt || store.revision != revision {
				t.Fatalf("lost Direct endpoint acknowledgment did not replay the exact ordinary receipt: %v", err)
			}
			if _, _, err := commit(observation, session, strings.Repeat("b", 64), at); err == nil {
				t.Fatal("a different authenticated delivery replayed Direct endpoint evidence")
			}
			verifyRecoveredDirectEndpointCustody(t, repository, store.mvccStore, ref, receipt, revision, at)
			latest := actor
			latest.AgentID, latest.Generation = ids.New(ids.KindAgent), actor.Generation+1
			installPostgresReplicationInterruptionReplacement(t, store.mvccStore, latest)
			if _, _, err := commit(observation, session, digest, at); err == nil {
				t.Fatal("superseded Agent replayed Direct endpoint evidence")
			}
		})
	}
}

func verifyRecoveredDirectEndpointCustody(t *testing.T, repository *Repository, store *mvccStore, ref AttemptRef,
	receipt change.Receipt, revision int64, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	grant := store.at(GrantKey(ref.WorkID, 5), revision)
	candidate, guards, err := repository.readPostgresReplicationServingEndpoint(ctx, ref, revision, loaded, at)
	if err != nil || candidate.EndpointID == "" || len(guards) == 0 || grant == nil || grant.ModRevision >= revision ||
		len(loaded.state.Cutover.Receipts) != 5 || loaded.state.Cutover.Receipts[4] != receipt ||
		loaded.view.Checkpoint.Record.Sequence != 10 || loaded.state.Cutover.Pending != nil ||
		loaded.view.Work.Item.Item.Phase != workexecution.Running || store.at(GrantKey(ref.WorkID, 6), revision) != nil {
		t.Fatalf("ordinary serving reader did not reopen exact endpoint; next effect must remain held: %v", err)
	}
}

func verifyRecoveredOrdinaryDirectEndpointGrant(t *testing.T, original *mvccStore, ref AttemptRef,
	started executionplan.PostgresReplicationServingStarted, grantRevision int64, at time.Time,
) {
	t.Helper()
	store := &recoveredDirectEndpointTestStore{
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
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	if !at.After(loaded.view.Attempt.Attempt.Deadline) {
		at = loaded.view.Attempt.Attempt.Deadline.Add(time.Second)
	}
	replacement := ref.Executor
	replacement.AgentID, replacement.Generation = ids.New(ids.KindAgent), replacement.Generation+1
	executor := installPostgresReplicationInterruptionReplacement(t, store.mvccStore, replacement)
	session := []keyvalue.Condition{{Key: workqueue.ExecutorKey(replacement), ModRevision: executor}}
	scope, err := repository.ReadInterruptedPostgresReplicationDirectEndpoint(ctx, ref, store.revision, replacement, at)
	if err != nil || scope.Activation.ActivationReadback.GrantRevision != 0 ||
		scope.Activation.ServingFloor() != started {
		t.Fatalf("ordinary activation did not reopen under replacement: %v", err)
	}
	observation := executionplan.PostgresReplicationDirectEndpointObservation{
		StableAlias: backingendpoint.New(loaded.state.Plan.Service), Serving: started,
	}
	observation.Serving.ObservedAt = at
	before := store.revision
	revision, receipt, err := repository.CommitInterruptedPostgresReplicationDirectEndpoint(ctx, ref, before,
		replacement, session, scope.Activation.ReplayRevision, observation, strings.Repeat("a", 64), at)
	if err != nil || revision != before+1 || store.at(GrantKey(ref.WorkID, 5), revision).ModRevision != grantRevision {
		t.Fatalf("replacement did not reuse the original ordinary Grant 5: %v", err)
	}
	verifyRecoveredDirectEndpointCustody(t, repository, store.mvccStore, ref, receipt, revision, at)
	t.Run("replacement verifies serving after endpoint switch", func(t *testing.T) {
		verifyRecoveredPostgresReplicationVerifyServing(
			t,
			store.mvccStore,
			ref,
			replacement,
			session,
			revision,
			at.Add(time.Second),
		)
	})
}

func verifyInterruptedReplicationServingWire(t *testing.T, scope InterruptedPostgresReplicationVerifyServing,
	observation executionplan.PostgresServingObservation,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, string) {
	t.Helper()
	endpoint := scope.Endpoint
	wire := interruptedServingStartTestWire(endpoint.Endpoint.Start)
	start := wire.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown.Storage.Create.Start
	start.VerifyServing = &executionplan.PostgresReplicationInterruptedVerifyServingScope{
		Switch: endpoint.Switch, SwitchRevision: endpoint.SwitchRevision, ServingFloor: endpoint.Floor,
		GrantRevision: scope.GrantRevision, GrantRecordedAt: scope.GrantRecordedAt,
		AuthorizationRevision: scope.Replacement.AuthorizationRevision, ExpiresAt: scope.Replacement.ExpiresAt,
		AccessProbeRequired: scope.AccessProbeRequired,
	}
	delivery, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
	if err != nil {
		t.Fatalf("serving recovery scope did not encode: %v", err)
	}
	request, err := executionplan.EncodePostgresReplicationInterruptedStartRequest(
		delivery.GetScope(), executionplan.PostgresReplicationInterruptedStartReport{VerifyServing: &observation},
	)
	if err != nil {
		t.Fatalf("serving recovery report did not encode: %v", err)
	}
	_, opened, err := executionplan.DecodePostgresReplicationInterruptedStartRequest(
		request,
		scope.Replacement.Identity,
	)
	if err != nil || opened.VerifyServing == nil || *opened.VerifyServing != observation {
		t.Fatalf("serving recovery observation changed over the wire: %v", err)
	}
	return request, opened.ScopeSHA256
}
