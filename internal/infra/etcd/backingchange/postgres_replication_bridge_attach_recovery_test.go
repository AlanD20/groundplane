package backingchange

import (
	"maps"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPostgresReplicationInterruptedBridgeAttachReopensOnlyExactExpiredDispatch(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := postgresReplicationBridgeFixtureWithRuntime(t, true, true)
	first, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	verify := store.commit(t, first.Change)
	at := now.Add(time.Second)
	scope, err := repository.loadPostgresReplicationBridgeScope(ctx, ref, store.revision, verify, at)
	if err != nil {
		t.Fatal(err)
	}
	preflight := change.PostgresReplicationPrivateBridgePreflight{Action: change.PostgresReplicationBridgeCreate,
		Scope: scope.Ref, Source: scope.Source, ServingNetworksSHA256: strings.Repeat("c", 64), ObservedAt: at}
	create := commitTestPostgresReplicationBridgeGrant(t, store, repository, ref, verify, preflight, at)
	created := change.PostgresReplicationCreatedPrivateBridge{
		Scope:          scope.Ref,
		CreateRevision: create.Revision,
		NetworkID:      strings.Repeat("b", 64),
		CreatedAt: at.Add(
			time.Second,
		),
		ObservedAt:            at.Add(2 * time.Second),
		ServingNetworksSHA256: preflight.ServingNetworksSHA256,
	}
	report, err := repository.PreparePostgresReplicationPrivateBridgeCreated(
		ctx,
		ref,
		store.revision,
		verify,
		&created,
		created.ObservedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	createdRevision := store.commit(t, report.Change)
	keys := postgresReplicationBridgeKeys(ref.WorkID)
	markFixtureFirstVersion(store, keys[1])
	preflight.Action, preflight.NetworkID, preflight.CreateRevision = change.PostgresReplicationBridgeAttach, created.NetworkID, create.Revision
	preflight.ObservedAt = created.ObservedAt.Add(time.Second)
	attach := commitTestPostgresReplicationBridgeGrant(
		t,
		store,
		repository,
		ref,
		verify,
		preflight,
		preflight.ObservedAt,
	)
	attached := change.PostgresReplicationAttachedPrivateBridge{Created: created, AttachRevision: attach.Revision,
		SourceEndpointID: strings.Repeat("d", 64), ObservedAt: attach.AdmittedAt.Add(time.Second)}
	final, err := repository.PreparePostgresReplicationPrivateBridgeAttached(
		ctx,
		ref,
		store.revision,
		verify,
		&attached,
		attached.ObservedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	withoutReceipt := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	attachedRevision := store.commit(t, final.Change)
	markFixtureFirstVersion(store, keys[3])

	replacement := ref.Executor
	replacement.Generation++
	for _, test := range []struct {
		name        string
		store       *mvccStore
		attachedRev int64
		sourceOnly  bool
	}{
		{name: "lost receipt, primary absent from bridge", store: withoutReceipt},
		{name: "lost receipt, source only", store: &mvccStore{records: maps.Clone(withoutReceipt.records), revision: withoutReceipt.revision}, sourceOnly: true},
		{name: "committed receipt", store: store, attachedRev: attachedRevision, sourceOnly: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ledger, err := NewRepository(test.store)
			if err != nil {
				t.Fatal(err)
			}
			installPostgresReplicationInterruptionReplacement(t, test.store, replacement)
			if _, err := ledger.ReadInterruptedPostgresReplicationBridgeAttach(ctx, ref, test.store.revision, replacement,
				attach.ExpiresAt.Add(-time.Nanosecond)); err == nil {
				t.Fatal("Attach remained eligible before the original dispatch expired")
			}
			after := now.Add(2 * time.Hour)
			recovered, err := ledger.ReadInterruptedPostgresReplicationBridgeAttach(
				ctx,
				ref,
				test.store.revision,
				replacement,
				after,
			)
			if err != nil || recovered.Created != created || recovered.CreatedRevision != createdRevision ||
				recovered.Attach.Revision != attach.Revision || !recovered.Attach.Replay || recovered.Replacement != replacement ||
				recovered.AttachedRevision != test.attachedRev {
				t.Fatalf("replacement did not reopen the exact expired Attach scope: %+v %v", recovered, err)
			}
			if test.attachedRev > 0 &&
				(recovered.Attached != attached || recovered.AttachedEvidence != final.Evidence) {
				t.Fatal("replacement changed the committed forward Attached receipt")
			}
			if test.attachedRev == 0 && recovered.Attached != (change.PostgresReplicationAttachedPrivateBridge{}) {
				t.Fatal("missing Attached receipt was materialized without physical observation")
			}
			if _, err := ledger.ReadInterruptedPostgresReplicationBridge(ctx, ref, test.store.revision, replacement, after); err == nil {
				t.Fatal("the empty-bridge retirement path reopened consumed Attach")
			}
			if err := ledger.ConfirmGrantReplay(ctx, recovered.Conditions); err != nil {
				t.Fatalf("exact Attach recovery comparisons did not hold: %v", err)
			}
			observed := change.PostgresReplicationBridgeAttachObservation{
				PostgresReplicationPrivateBridgeRetirementPreflight: change.PostgresReplicationPrivateBridgeRetirementPreflight{
					Scope:                  created.Scope,
					NetworkID:              created.NetworkID,
					CreatedReceiptRevision: createdRevision,
					ServingNetworksSHA256:  created.ServingNetworksSHA256,
					ObservedAt:             after,
				},
				AttachRevision: attach.Revision, AttachedReceiptRevision: test.attachedRev,
			}
			if test.sourceOnly {
				observed.SourceEndpointID = attached.SourceEndpointID
			}
			for _, edit := range []func(*change.PostgresReplicationBridgeAttachObservation){
				func(bad *change.PostgresReplicationBridgeAttachObservation) { bad.NetworkID = strings.Repeat("f", 64) },
				func(bad *change.PostgresReplicationBridgeAttachObservation) { bad.AttachRevision++ },
				func(bad *change.PostgresReplicationBridgeAttachObservation) { bad.AttachedReceiptRevision++ },
				func(bad *change.PostgresReplicationBridgeAttachObservation) {
					bad.ObservedAt = attach.ExpiresAt.Add(-time.Nanosecond)
				},
				func(bad *change.PostgresReplicationBridgeAttachObservation) {
					bad.SourceEndpointID = "short Docker endpoint"
				},
			} {
				bad := observed
				edit(&bad)
				if _, err := ledger.PrepareInterruptedPostgresReplicationBridgeAttachObservation(ctx, ref, test.store.revision, replacement, bad, after); err == nil {
					t.Fatal("foreign, stale or malformed Attach observation was accepted")
				}
			}
			if test.attachedRev > 0 {
				bad := observed
				bad.SourceEndpointID = ""
				if _, err := ledger.PrepareInterruptedPostgresReplicationBridgeAttachObservation(ctx, ref, test.store.revision, replacement, bad, after); err == nil {
					t.Fatal("empty readback contradicted the exact saved source endpoint")
				}
			}
			prepared, err := ledger.PrepareInterruptedPostgresReplicationBridgeAttachObservation(
				ctx,
				ref,
				test.store.revision,
				replacement,
				observed,
				after,
			)
			if err != nil || len(prepared.Change.Mutations) != 1 || prepared.Evidence.Validate() != nil ||
				prepared.ReplayRevision != 0 {
				t.Fatalf("exact positive observation was not prepared: %+v %v", prepared, err)
			}
			defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
			raced := &mvccStore{records: maps.Clone(test.store.records), revision: test.store.revision}
			raced.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut,
				Key: postgresReplicationSlotActionKey(ref.WorkID), Value: []byte("later effect")}}})
			if result, err := raced.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations); err != nil ||
				result.Succeeded {
				t.Fatalf("a Slot grant raced observation publication: %+v %v", result, err)
			}
			observedRevision := test.store.commit(t, prepared.Change)
			markFixtureFirstVersion(test.store, postgresReplicationBridgeAttachObservationKey(ref.WorkID))
			if result, err := test.store.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations); err != nil ||
				result.Succeeded {
				t.Fatalf("first observation was overwritten: %+v %v", result, err)
			}
			later := after.Add(time.Hour)
			previous, err := ledger.ReadInterruptedPostgresReplicationBridgeAttach(
				ctx,
				ref,
				test.store.revision,
				replacement,
				later,
			)
			if err != nil || previous.Observation != observed || previous.ObservationRevision != observedRevision ||
				previous.ObservationEvidence != prepared.Evidence {
				t.Fatalf("read-only lookup did not expose committed observation: %+v %v", previous, err)
			}
			grantAt := after.Add(time.Second)
			preflight := observed.PostgresReplicationPrivateBridgeRetirementPreflight
			preflight.ObservedAt = grantAt
			if test.sourceOnly {
				if _, err := ledger.ReadInterruptedPostgresReplicationBridge(ctx, ref, test.store.revision, replacement, grantAt); err == nil {
					t.Fatal("source-only Attach observation opened empty bridge retirement")
				}
				if _, err := ledger.PrepareInterruptedPostgresReplicationBridgeRetirement(ctx, ref, test.store.revision, replacement, &preflight, grantAt); err == nil {
					t.Fatal("source-only bridge received a remove grant")
				}
				verifyInterruptedSourceOnlyPostgresBridgeDetach(t, test.store, ref, replacement, previous, grantAt)
			} else {
				verifyInterruptedEmptyPostgresAttachRetirement(t, test.store, ledger, ref, replacement, observed, preflight, grantAt)
			}
			replay, err := ledger.PrepareInterruptedPostgresReplicationBridgeAttachObservation(
				ctx,
				ref,
				test.store.revision,
				replacement,
				observed,
				later,
			)
			if err != nil || replay.Observation != observed || replay.Evidence != prepared.Evidence ||
				replay.ReplayRevision != observedRevision || len(replay.Change.Mutations) != 0 {
				t.Fatalf("late exact replay changed the observation: %+v %v", replay, err)
			}
			changed := observed
			changed.ObservedAt = later
			if _, err := ledger.PrepareInterruptedPostgresReplicationBridgeAttachObservation(ctx, ref, test.store.revision, replacement, changed, later); err == nil {
				t.Fatal("new observation could overwrite immutable readback")
			}
			newer := replacement
			newer.Generation++
			installPostgresReplicationInterruptionReplacement(t, test.store, newer)
			if err := ledger.ConfirmGrantReplay(ctx, replay.Change.Conditions); err == nil {
				t.Fatal("previous replacement's session still matched after another replacement registered")
			}
			replay, err = ledger.PrepareInterruptedPostgresReplicationBridgeAttachObservation(
				ctx,
				ref,
				test.store.revision,
				newer,
				observed,
				later,
			)
			if err != nil || replay.ReplayRevision != observedRevision || replay.Evidence != prepared.Evidence ||
				len(replay.Change.Mutations) != 0 {
				t.Fatalf("newer same-host Agent could not reopen exact observation: %+v %v", replay, err)
			}
			test.store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut,
				Key: postgresReplicationSlotActionKey(ref.WorkID), Value: []byte("later effect")}}})
			if err := ledger.ConfirmGrantReplay(ctx, replay.Change.Conditions); err == nil {
				t.Fatal("an intervening Slot grant did not defeat the readback scope")
			}
			if _, err := ledger.ReadInterruptedPostgresReplicationBridgeAttach(ctx, ref, test.store.revision, newer, later); err == nil {
				t.Fatal("an admitted Slot allowed bridge-only readback")
			}
		})
	}
}

func verifyInterruptedSourceOnlyPostgresBridgeDetach(
	t *testing.T,
	source *mvccStore,
	ref AttemptRef,
	actor workexecution.Identity,
	scope PostgresReplicationBridgeAttachRecovery,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(source.records), revision: source.revision}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	lookup, err := repository.PrepareInterruptedPostgresReplicationBridgeDetach(
		ctx,
		ref,
		store.revision,
		actor,
		scope.ObservationRevision,
		nil,
		at,
	)
	if err != nil || !lookup.Absent || len(lookup.Change.Mutations) != 0 {
		t.Fatalf("absent detach grant did not stay read-only: %+v %v", lookup, err)
	}
	preflight := change.PostgresReplicationBridgeDetachPreflight{
		Observed: scope.Observation, ObservationRevision: scope.ObservationRevision, SourceContainerID: scope.Slot.Source.Target.ContainerID,
	}
	preflight.Observed.ObservedAt = at
	for _, edit := range []func(*change.PostgresReplicationBridgeDetachPreflight){
		func(bad *change.PostgresReplicationBridgeDetachPreflight) {
			bad.SourceContainerID = strings.Repeat("3", 64)
		},
		func(bad *change.PostgresReplicationBridgeDetachPreflight) {
			bad.Observed.SourceEndpointID = strings.Repeat("f", 64)
		},
		func(bad *change.PostgresReplicationBridgeDetachPreflight) { bad.ObservationRevision++ },
	} {
		bad := preflight
		edit(&bad)
		if _, err := repository.PrepareInterruptedPostgresReplicationBridgeDetach(ctx, ref, store.revision, actor, scope.ObservationRevision, &bad, at); err == nil {
			t.Fatal("detach grant accepted substituted source observation")
		}
	}
	admitted, err := repository.PrepareInterruptedPostgresReplicationBridgeDetach(
		ctx,
		ref,
		store.revision,
		actor,
		scope.ObservationRevision,
		&preflight,
		at,
	)
	if err != nil || len(admitted.Change.Mutations) != 1 || admitted.Grant.Replay || admitted.Absent ||
		admitted.Grant.Preflight != preflight || admitted.Grant.Actor != actor {
		t.Fatalf("exact one-use detach grant was not prepared: %+v %v", admitted, err)
	}
	grantRevision := store.commit(t, admitted.Change)
	markFixtureFirstVersion(store, postgresReplicationBridgeDetachKey(ref.WorkID))
	newer := actor
	newer.Generation++
	installPostgresReplicationInterruptionReplacement(t, store, newer)
	if _, err := repository.PrepareInterruptedPostgresReplicationBridgeDetach(ctx, ref, store.revision, newer, scope.ObservationRevision,
		nil, admitted.Grant.ExpiresAt.Add(-time.Nanosecond)); err == nil {
		t.Fatal("newer Agent reopened an unresolved grant before the original could no longer dispatch")
	}
	after := admitted.Grant.ExpiresAt.Add(time.Second)
	replay, err := repository.PrepareInterruptedPostgresReplicationBridgeDetach(
		ctx,
		ref,
		store.revision,
		newer,
		scope.ObservationRevision,
		nil,
		after,
	)
	if err != nil || replay.GrantRevision != grantRevision || replay.ReplayRevision != grantRevision ||
		!replay.Grant.Replay || replay.Grant.Actor != actor || len(replay.Change.Mutations) != 0 {
		t.Fatalf("replacement lookup did not preserve the old consumed grant: %+v %v", replay, err)
	}
	detached := change.PostgresReplicationBridgeDetached{
		Empty:         preflight.Observed.PostgresReplicationPrivateBridgeRetirementPreflight,
		GrantRevision: grantRevision,
		Actor:         newer,
	}
	detached.Empty.ObservedAt = after
	if _, err := repository.PrepareInterruptedPostgresReplicationBridgeRetirement(ctx, ref, store.revision, newer, &detached.Empty, after); err == nil {
		t.Fatal("detachment grant alone authorized bridge removal")
	}
	wrong := detached
	wrong.Empty.ObservedAt = admitted.Grant.ExpiresAt.Add(-time.Nanosecond)
	if _, err := repository.PrepareInterruptedPostgresReplicationBridgeDetached(ctx, ref, store.revision, newer, scope.ObservationRevision, grantRevision,
		&wrong, after); err == nil {
		t.Fatal("replacement reported absence from before the consumed grant expired")
	}
	prepared, err := repository.PrepareInterruptedPostgresReplicationBridgeDetached(ctx, ref, store.revision, newer,
		scope.ObservationRevision, grantRevision, &detached, after)
	if err != nil || len(prepared.Change.Mutations) != 1 || prepared.Evidence.Validate() != nil {
		t.Fatalf("exact empty detached receipt was not prepared: %+v %v", prepared, err)
	}
	raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	raced.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut,
		Key: postgresReplicationSlotActionKey(ref.WorkID), Value: []byte("later effect")}}})
	if result, err := raced.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("a Slot grant raced detach receipt: %+v %v", result, err)
	}
	receiptRevision := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, postgresReplicationBridgeDetachedKey(ref.WorkID))
	later := after.Add(time.Minute)
	readback, err := repository.PrepareInterruptedPostgresReplicationBridgeDetached(ctx, ref, store.revision, newer,
		scope.ObservationRevision, grantRevision, &detached, later)
	if err != nil || readback.ReplayRevision != receiptRevision || readback.Detached != detached ||
		readback.Evidence != prepared.Evidence || len(readback.Change.Mutations) != 0 {
		t.Fatalf("detach receipt did not replay immutably: %+v %v", readback, err)
	}
	removalPreflight := detached.Empty
	removalPreflight.ObservedAt = later
	verifyInterruptedEmptyPostgresAttachRetirement(
		t,
		store,
		repository,
		ref,
		newer,
		scope.Observation,
		removalPreflight,
		later,
	)
}

func verifyInterruptedEmptyPostgresAttachRetirement(
	t *testing.T,
	source *mvccStore,
	sourceLedger *Repository,
	ref AttemptRef,
	replacement workexecution.Identity,
	observed change.PostgresReplicationBridgeAttachObservation,
	preflight change.PostgresReplicationPrivateBridgeRetirementPreflight,
	grantAt time.Time,
) {
	t.Helper()
	ctx := t.Context()
	stale := preflight
	stale.ObservedAt = observed.ObservedAt.Add(-time.Nanosecond)
	if _, err := sourceLedger.PrepareInterruptedPostgresReplicationBridgeRetirement(ctx, ref, source.revision, replacement, &stale, grantAt); err == nil {
		t.Fatal("retirement accepted a physical preflight older than the committed empty observation")
	}
	store := &mvccStore{records: maps.Clone(source.records), revision: source.revision}
	ledger, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	grant, err := ledger.PrepareInterruptedPostgresReplicationBridgeRetirement(
		ctx,
		ref,
		store.revision,
		replacement,
		&preflight,
		grantAt,
	)
	if err != nil || len(grant.Change.Mutations) != 1 || grant.Grant.Replay {
		t.Fatalf("exact committed empty observation did not allow retirement: %+v %v", grant, err)
	}
	grantRevision := store.commit(t, grant.Change)
	markFixtureFirstVersion(store, postgresReplicationBridgeRetirementKey(ref.WorkID))
	at := grantAt.Add(time.Second)
	absence := change.PostgresReplicationPrivateBridgeRetirementObservation{
		Scope: preflight.Scope, NetworkID: preflight.NetworkID, CreatedReceiptRevision: preflight.CreatedReceiptRevision,
		ServingNetworksSHA256: preflight.ServingNetworksSHA256, ObservedAt: at, Removed: true, GrantRevision: grantRevision,
	}
	if store.at(postgresReplicationWALPolicyKeys(ref.WorkID)[1], store.revision) != nil {
		verifyInterruptedBridgeWALHandoff(t, store, ledger, ref, replacement, absence)
		return
	}
	verifyPostgresReplicationBridgeSettlement(t, store, ref, replacement, absence, 0, at)
	receipt, err := ledger.PrepareInterruptedPostgresReplicationBridgeRetired(
		ctx,
		ref,
		store.revision,
		replacement,
		&absence,
		at,
	)
	if err != nil || len(receipt.Change.Mutations) != 1 {
		t.Fatalf("retirement receipt could not record bridge absence: %+v %v", receipt, err)
	}
	receiptRevision := store.commit(t, receipt.Change)
	markFixtureFirstVersion(store, postgresReplicationBridgeRetiredKey(ref.WorkID))
	verifyPostgresReplicationBridgeSettlement(t, store, ref, replacement, absence, receiptRevision, at.Add(time.Second))
}
