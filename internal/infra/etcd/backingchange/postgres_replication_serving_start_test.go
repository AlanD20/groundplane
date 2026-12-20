package backingchange

import (
	"maps"
	"net/netip"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
)

func verifyPostgresReplicationServingStart(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	enableRevision, promotionRevision, shutdownRevision, storageRevision int64,
	created PreparedPostgresReplicationServingCreated,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	createdRevision := created.ReplayRevision
	t.Run(
		"interrupted_serving_start_before_grant",
		func(t *testing.T) { verifyInterruptedServingStart(t, store, ref, ref.Executor, false) },
	)
	if _, err := repository.PreparePostgresReplicationServingStart(ctx, ref, store.revision, enableRevision, promotionRevision, shutdownRevision, storageRevision, createdRevision-1, true, at); err == nil {
		t.Fatal("foreign Created receipt authorized Start")
	}
	lookup, err := repository.PreparePostgresReplicationServingStart(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		storageRevision,
		createdRevision,
		false,
		at,
	)
	if err != nil || len(lookup.Change.Mutations) != 0 || lookup.ReplayRevision != 0 || lookup.Grant.Revision != 0 {
		t.Fatalf("read-only lookup admitted Start: %v", err)
	}
	prepare := func() PreparedPostgresReplicationServingStart {
		t.Helper()
		result, err := repository.PreparePostgresReplicationServingStart(
			ctx,
			ref,
			store.revision,
			enableRevision,
			promotionRevision,
			shutdownRevision,
			storageRevision,
			createdRevision,
			true,
			at,
		)
		if err != nil || len(result.Change.Mutations) != 1 || result.Grant.Replay || result.Grant.Revision != 0 ||
			result.Grant.CreatedEvidence != created.Evidence || result.Grant.CreatedRevision != createdRevision ||
			result.Grant.Created != created.Observation || result.Grant.Effect != created.Grant.Effect ||
			!result.Grant.ExpiresAt.Equal(at.Add(executionplan.PostgresReplicationServingStartWindow)) {
			t.Fatalf("prepare exact bounded Start: %v", err)
		}
		return result
	}
	first, competing := prepare(), prepare()
	for _, predecessor := range []string{postgresReplicationServingCreatedKey(ref.WorkID), postgresReplicationWriterFenceObservationKey(ref.WorkID)} {
		raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		putRollbackJoined(t, raced, predecessor, []byte("changed predecessor"))
		if result, err := raced.Transact(ctx, first.Change.Conditions, first.Change.Mutations); err != nil ||
			result.Succeeded {
			t.Fatalf("modified %s raced Start admission: %+v %v", predecessor, result, err)
		}
	}
	grantRevision := store.commit(t, first.Change)
	markFixtureFirstVersion(store, postgresReplicationServingStartKey(ref.WorkID))
	t.Run(
		"interrupted_serving_start_after_grant",
		func(t *testing.T) { verifyInterruptedServingStart(t, store, ref, ref.Executor, true) },
	)
	if result, err := store.Transact(ctx, competing.Change.Conditions, competing.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("Start was admitted twice: %+v %v", result, err)
	}
	readAt := first.Grant.ExpiresAt.Add(time.Second)
	replay, err := repository.PreparePostgresReplicationServingStart(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		storageRevision,
		createdRevision,
		true,
		readAt,
	)
	if err != nil || len(replay.Change.Mutations) != 0 || !replay.Grant.Replay ||
		replay.ReplayRevision != grantRevision {
		t.Fatalf("Start replay authorized another dispatch: %v", err)
	}
	missing, err := repository.PreparePostgresReplicationServingStarted(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		storageRevision,
		createdRevision,
		nil,
		readAt,
	)
	if err != nil || missing.ReplayRevision != 0 || len(missing.Change.Mutations) != 0 {
		t.Fatalf("lookup inferred a running process from the grant: %v", err)
	}
	observed := executionplan.PostgresReplicationServingStarted{
		GrantRevision:   grantRevision,
		CreatedEvidence: created.Evidence,
		StartedAt: at.Add(
			time.Second,
		),
		ObservedAt: readAt,
		Network:    first.servingNetwork,
		NetworkID:  first.serving.NetworkID,
		EndpointID: strings.Repeat(
			"e",
			64,
		),
		Address:  netip.MustParseAddr("10.77.25.3"),
		Identity: first.shutdown.Checkpoint,
	}
	for _, mutate := range []func(*executionplan.PostgresReplicationServingStarted){
		func(proof *executionplan.PostgresReplicationServingStarted) { proof.GrantRevision++ },
		func(proof *executionplan.PostgresReplicationServingStarted) { proof.CreatedEvidence = testInput("8") },
		func(proof *executionplan.PostgresReplicationServingStarted) { proof.Network = ids.New(ids.KindNetwork) },
		func(proof *executionplan.PostgresReplicationServingStarted) {
			proof.NetworkID = strings.Repeat("1", 64)
		},
		func(proof *executionplan.PostgresReplicationServingStarted) {
			proof.EndpointID = first.serving.EndpointID
		},
		func(proof *executionplan.PostgresReplicationServingStarted) { proof.Identity.Timeline-- },
		func(proof *executionplan.PostgresReplicationServingStarted) { proof.Identity.FlushLSN = "0/1" },
		func(proof *executionplan.PostgresReplicationServingStarted) { proof.StartedAt = readAt },
	} {
		altered := observed
		mutate(&altered)
		if _, err := repository.PreparePostgresReplicationServingStarted(ctx, ref, store.revision, enableRevision, promotionRevision, shutdownRevision, storageRevision, createdRevision, &altered, readAt); err == nil {
			t.Fatal("wrong Created receipt, network, endpoint, PostgreSQL lineage, or Start window was credited")
		}
	}
	receipt, err := repository.PreparePostgresReplicationServingStarted(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		storageRevision,
		createdRevision,
		&observed,
		readAt,
	)
	if err != nil || len(receipt.Change.Mutations) != 1 {
		t.Fatalf("exact running runtime was not recorded: %v", err)
	}
	receiptRevision := store.commit(t, receipt.Change)
	markFixtureFirstVersion(store, postgresReplicationServingStartedKey(ref.WorkID))
	t.Run("interrupted_serving_activation_after_forward_started", func(t *testing.T) {
		verifyInterruptedActivationAfterForwardStarted(t, store, ref, observed, receiptRevision, receipt.Evidence)
	})
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil || loaded.stateRevision != enableRevision || loaded.state.Cutover.Pending == nil ||
		loaded.state.Cutover.Pending.Step != change.EnableCandidate || loaded.view.Checkpoint.Record.Sequence != 7 {
		t.Fatalf("Start altered the native serving checkpoint: %v", err)
	}
	lookupReceipt, err := repository.PreparePostgresReplicationServingStarted(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		storageRevision,
		createdRevision,
		nil,
		readAt.Add(time.Second),
	)
	if err != nil || lookupReceipt.ReplayRevision != receiptRevision || len(lookupReceipt.Change.Mutations) != 0 ||
		lookupReceipt.Observation != observed || lookupReceipt.Evidence != receipt.Evidence {
		t.Fatalf("exact started runtime receipt did not reopen: %v", err)
	}
	conflicting := observed
	conflicting.StartedAt = conflicting.StartedAt.Add(time.Second)
	if _, err := repository.PreparePostgresReplicationServingStarted(ctx, ref, store.revision, enableRevision, promotionRevision, shutdownRevision, storageRevision, createdRevision, &conflicting, readAt); err == nil {
		t.Fatal("a replacement process start could overwrite running identity")
	}
	verifyPostgresReplicationEnableCandidate(
		t,
		store,
		repository,
		ref,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		storageRevision,
		createdRevision,
		lookupReceipt,
		readAt.Add(time.Second),
	)
}
