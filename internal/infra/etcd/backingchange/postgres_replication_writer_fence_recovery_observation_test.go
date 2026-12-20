package backingchange

import (
	"maps"
	"slices"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func verifyWriterFenceRecoveryObservationCommit(
	t *testing.T,
	original *mvccStore,
	ref AttemptRef,
	scope InterruptedPostgresReplicationWriterFence,
	at time.Time,
	resolve PostgresReplicationWriterFenceRecoveryAuthority,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(original.records), revision: original.revision}
	repository, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: store})
	if err != nil {
		t.Fatal(err)
	}
	actor := scope.Replacement
	observed := change.PostgresReplicationWriterFenceRecoveryObservation{
		FenceRevision:          scope.FenceRevision,
		GrantRevision:          scope.Grant.Revision,
		IsolationRevision:      scope.IsolationRevision,
		DrainRevision:          scope.DrainRevision,
		State:                  change.PostgresReplicationWriterAttached,
		Source:                 scope.Standby.Standby.SourceFloor,
		NoLocalWriters:         true,
		NoPreparedTransactions: true,
		NoLogicalWriters:       true,
		ObservedAt:             at,
	}
	if scope.IsolationRevision > 0 {
		observed.State = change.PostgresReplicationWriterIsolated
	}
	if scope.DrainGrant != nil {
		observed.DrainGrantRevision = scope.DrainGrant.Revision
	}
	if scope.DrainRevision == 0 {
		started := at.Add(-time.Minute).Truncate(time.Second).Add(876543 * time.Microsecond)
		observed.Backends = make(
			[]change.PostgresReplicationWriterBackend,
			change.MaximumPostgresReplicationDrainBackends,
		)
		for i := range observed.Backends {
			observed.Backends[i] = change.PostgresReplicationWriterBackend{
				PID:       2000000000 + int32(i),
				StartedAt: started,
			}
		}
	}
	bad := observed
	bad.Source.Timeline++
	if _, err := repository.PrepareInterruptedPostgresReplicationWriterFenceRecoveryObservation(
		ctx, ref, store.revision, actor, bad, at, resolve); err == nil {
		t.Fatal("foreign source lineage passed writer fence recovery observation")
	}
	if scope.Grant.Revision == 0 {
		bad = observed
		bad.State = change.PostgresReplicationWriterIsolated
		if _, err := repository.PrepareInterruptedPostgresReplicationWriterFenceRecoveryObservation(
			ctx, ref, store.revision, actor, bad, at, resolve); err == nil {
			t.Fatal("an absent disconnect grant permitted a report of isolation")
		}
	}
	if _, err := repository.PrepareInterruptedPostgresReplicationWriterFenceRecoveryObservation(
		ctx, ref, store.revision, actor, observed, at.Add(time.Hour), resolve); err == nil {
		t.Fatal("stale writer fence observation could open a new record")
	}
	prepare := func() PreparedInterruptedPostgresReplicationWriterFenceRecoveryObservation {
		t.Helper()
		result, err := repository.PrepareInterruptedPostgresReplicationWriterFenceRecoveryObservation(
			ctx,
			ref,
			store.revision,
			actor,
			observed,
			at,
			resolve,
		)
		if err != nil || len(result.Change.Mutations) != 1 || result.ReplayRevision != 0 {
			t.Fatalf("exact fresh writer fence observation was not prepared: %v", err)
		}
		return result
	}
	key := postgresReplicationWriterFenceRecoveryObservationKey(ref.WorkID, actor)
	prepared, competing, alter := prepare(), prepare(), prepare()
	alter.Change.Conditions = slices.DeleteFunc(
		slices.Clone(alter.Change.Conditions),
		func(condition keyvalue.Condition) bool {
			return condition.Key == GrantKey(ref.WorkID, 4)
		},
	)
	if _, err := repository.CommitInterruptedPostgresReplicationWriterFenceRecoveryObservation(
		ctx,
		alter,
		nil,
	); err == nil {
		t.Fatal("bounded observation commit accepted changed phase guards")
	}
	sessionKey := "/test/authenticated-writer-fence-recovery"
	previousSession := putRollbackJoined(t, store, sessionKey, []byte("prior session"))
	currentSession := putRollbackJoined(t, store, sessionKey, []byte("current session"))
	if _, err := repository.CommitInterruptedPostgresReplicationWriterFenceRecoveryObservation(ctx, competing,
		[]keyvalue.Condition{{Key: sessionKey, ModRevision: previousSession}}); err == nil {
		t.Fatal("writer fence observation accepted stale authenticated session")
	}
	session := []keyvalue.Condition{{Key: sessionKey, ModRevision: currentSession}}
	revision, err := repository.CommitInterruptedPostgresReplicationWriterFenceRecoveryObservation(
		ctx,
		prepared,
		session,
	)
	if err != nil || revision <= scope.FenceRevision {
		t.Fatalf("writer fence observation was not recorded through its closed commit: %v", err)
	}
	verifyWriterFenceRecoveryWire(t, scope, observed, revision, prepared.Evidence)
	markFixtureFirstVersion(store, key)
	late := at.Add(time.Hour)
	replay, err := repository.PrepareInterruptedPostgresReplicationWriterFenceRecoveryObservation(
		ctx,
		ref,
		store.revision,
		actor,
		observed,
		late,
		resolve,
	)
	if err != nil || replay.ReplayRevision != revision || replay.Evidence != prepared.Evidence ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("exact writer fence observation failed immutable replay: %v", err)
	}
	if confirmed, err := repository.CommitInterruptedPostgresReplicationWriterFenceRecoveryObservation(
		ctx,
		replay,
		session,
	); err != nil ||
		confirmed != revision ||
		store.revision != revision {
		t.Fatalf("writer fence receipt replay did not confirm without writes: %v", err)
	}
	reopened, err := repository.ReadInterruptedPostgresReplicationWriterFence(
		ctx,
		ref,
		store.revision,
		actor,
		late,
		resolve,
	)
	if err != nil || reopened.RecoveryObservationRevision != revision ||
		reopened.RecoveryObservationEvidence != prepared.Evidence ||
		!reopened.RecoveryObservation.Equal(observed) ||
		reopened.Cutover.Pending == nil ||
		reopened.Cutover.Pending.Step != change.FenceOriginal ||
		reopened.Forward.FinishedAt != nil {
		t.Fatalf("observation changed or advanced the pending FenceOriginal: %v", err)
	}
	if err := repository.ConfirmInterruptedPostgresReplicationWriterFenceRecoveryDelivery(
		ctx,
		reopened,
		session,
	); err == nil {
		t.Fatal("an accepted fence observation reopened probe delivery")
	}
	bad = observed
	bad.ObservedAt = observed.ObservedAt.Add(time.Millisecond)
	if _, err := repository.PrepareInterruptedPostgresReplicationWriterFenceRecoveryObservation(
		ctx, ref, store.revision, actor, bad, late, resolve); err == nil {
		t.Fatal("changed writer fence observation overwrote the recorded report")
	}
	next := actor
	next.AgentID, next.Generation = ids.New(ids.KindAgent), next.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, next)
	if _, err := repository.CommitInterruptedPostgresReplicationWriterFenceRecoveryObservation(
		ctx,
		replay,
		session,
	); err == nil {
		t.Fatal("superseded Agent could still acknowledge its observation")
	}
	current, err := repository.ReadInterruptedPostgresReplicationWriterFence(
		ctx,
		ref,
		store.revision,
		next,
		late,
		resolve,
	)
	if err != nil || current.RecoveryObservationRevision != 0 || current.Grant != scope.Grant ||
		store.at(key, store.revision) == nil {
		t.Fatalf("replacement lost original fence lineage or inherited the prior observer record: %v", err)
	}
}

// BAK-24: An authenticated Agent must be able to open the full native standby
// history and acknowledge the same observed fence without authorizing a new one.
func verifyWriterFenceRecoveryWire(t *testing.T, scope InterruptedPostgresReplicationWriterFence,
	observed change.PostgresReplicationWriterFenceRecoveryObservation, revision int64, evidence workexecution.Input,
) {
	t.Helper()
	verified := scope.Standby.Standby
	var explicitIntent change.PostgresReplicationWriterFenceIntent
	if scope.Grant.Revision == 0 {
		explicitIntent = scope.Intent
	}
	delivery, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(
		executionplan.PostgresReplicationBridgeRetirementScope{
			Forward: scope.Forward, Replacement: scope.Replacement, Plan: scope.Plan, Cutover: scope.Cutover,
			VerifyCandidateRevision: verified.VerifyCandidateRevision,
			Review: executionplan.PostgresRuntimeChangeReview{
				Source:                  scope.SlotReview.Source,
				Bridge:                  scope.BridgeReview,
				SeedTools:               scope.SlotReview.SeedTools,
				SlotNonce:               scope.SlotReview.AllocationNonce,
				MaximumRetainedWALBytes: scope.SlotReview.MaximumRetainedWALBytes,
			},
			WriterFenceRecovery: &executionplan.PostgresReplicationWriterFenceRecovery{
				Intent:            explicitIntent,
				Verified:          verified,
				SlotReceipt:       scope.SlotReceipt,
				SlotRevision:      scope.SlotReceiptRevision,
				SlotEvidence:      scope.SlotReceiptEvidence,
				Seed:              scope.SeedReceipt,
				StandbyCreate:     scope.StandbyCreate,
				TLS:               scope.TLS,
				FenceEvidence:     scope.FenceEvidence,
				Grant:             scope.Grant,
				GrantEvidence:     scope.GrantEvidence,
				Isolation:         scope.Isolation,
				IsolationRevision: scope.IsolationRevision,
				IsolationEvidence: scope.IsolationEvidence,
				DrainGrant:        scope.DrainGrant,
				DrainEvidence:     scope.DrainGrantEvidence,
				Drain:             scope.Drain,
				DrainRevision:     scope.DrainRevision,
				DrainedEvidence:   scope.DrainEvidence,
			},
		},
	)
	if err != nil {
		t.Fatalf("native fence scope could not be sent over the Agent channel: %v", err)
	}
	request, err := executionplan.EncodePostgresReplicationWriterFenceRecoveryObservationRequest(
		delivery.GetScope(),
		observed,
	)
	if err != nil {
		t.Fatal(err)
	}
	if scope.Grant.Revision == 0 {
		bad := observed
		bad.State = change.PostgresReplicationWriterIsolated
		if _, err := executionplan.EncodePostgresReplicationWriterFenceRecoveryObservationRequest(
			delivery.GetScope(),
			bad,
		); err == nil {
			t.Fatal("read-only wire accepted an isolated report without prior disconnect authority")
		}
	}
	claimed, report, err := executionplan.DecodePostgresReplicationWriterFenceRecoveryObservationRequest(
		request,
		scope.Replacement,
	)
	if err != nil || !report.Equal(observed) || claimed.WriterFenceRecovery.Verified != verified ||
		claimed.WriterFenceRecovery.SlotEvidence != scope.SlotReceiptEvidence ||
		claimed.WriterFenceRecovery.Seed.ManifestSHA256 != scope.SeedReceipt.ManifestSHA256 {
		t.Fatalf("wire report lost native standby lineage or its observation: %v", err)
	}
	reply, err := executionplan.EncodePostgresReplicationBridgeRetirementReply(
		request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			Revision:                       revision,
			Evidence:                       evidence,
			WriterFenceRecoveryObservation: &observed,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	accepted, err := executionplan.OpenPostgresReplicationBridgeRetirementReply(reply, request, scope.Replacement)
	if err != nil || accepted.Revision != revision || accepted.Evidence != evidence ||
		accepted.WriterFenceRecoveryObservation == nil || !accepted.WriterFenceRecoveryObservation.Equal(observed) {
		t.Fatalf("wire acknowledgment lost the exact recorded observation: %v", err)
	}
}
