package backingchange

import (
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
)

func verifyPostgresReplicationStandbyObservation(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	parentRevision int64,
	launch PreparedPostgresReplicationStandbyLaunch,
) PreparedPostgresReplicationStandbyObservation {
	t.Helper()
	at := launch.RecordedAt.Add(2 * time.Second)
	replay := postgres16protocol.PhysicalReplay{
		Before: launch.SourceFloor, After: launch.SourceFloor, ServerVersion: "16.13", InRecovery: true,
		ReplayPauseState: "not paused", ReceiverStatus: "streaming", ReceiverTimeline: launch.SourceFloor.Timeline,
		ReceiverFlushLSN: launch.SourceFloor.FlushLSN, ReplayLSN: launch.SourceFloor.FlushLSN,
	}
	request := change.PostgresReplicationStandbyObservation{
		LaunchRevision: launch.ReplayRevision, StartedAt: launch.RecordedAt.Add(time.Second), ObservedAt: at,
		NetworkID: launch.Launch.NetworkID, EndpointID: strings.Repeat("a", 64), Address: launch.Launch.Address, Replay: replay,
	}
	for name, mutate := range map[string]func(*change.PostgresReplicationStandbyObservation){
		"different launch": func(value *change.PostgresReplicationStandbyObservation) { value.LaunchRevision-- },
		"source endpoint":  func(value *change.PostgresReplicationStandbyObservation) { value.EndpointID = launch.SourceEndpoint },
		"promoted":         func(value *change.PostgresReplicationStandbyObservation) { value.Replay.InRecovery = false },
		"older WAL":        func(value *change.PostgresReplicationStandbyObservation) { value.Replay.ReplayLSN = "0/1" },
		"late start": func(value *change.PostgresReplicationStandbyObservation) {
			value.StartedAt = launch.RecordedAt.Add(change.PostgresReplicationStandbyDispatchWindow)
			value.ObservedAt = value.StartedAt
		},
	} {
		t.Run(name, func(t *testing.T) {
			changed := request
			mutate(&changed)
			if _, err := repository.PreparePostgresReplicationStandbyVerification(t.Context(), ref, store.revision, parentRevision,
				&changed, changed.ObservedAt); err == nil {
				t.Fatal("accepted observation without the exact start and slot proof")
			}
		})
	}
	prepare := func() PreparedPostgresReplicationStandbyVerification {
		t.Helper()
		result, err := repository.PreparePostgresReplicationStandbyVerification(
			t.Context(),
			ref,
			store.revision,
			parentRevision,
			&request,
			at,
		)
		if err != nil || len(result.Change.Mutations) != 5 || result.ReplayRevision != 0 ||
			result.Evidence.Validate() != nil {
			t.Fatalf("standby observation did not prepare one atomic VerifyCandidate receipt: %v", err)
		}
		return result
	}
	initial, concurrent := prepare(), prepare()
	if _, err := repository.PrepareReceipt(t.Context(), ref, store.revision,
		Report{GrantRevision: parentRevision, Receipt: initial.Receipt}, at); err == nil {
		t.Fatal("untyped VerifyCandidate receipt bypassed private standby verification")
	}
	recorded := store.commit(t, initial.Change)
	for _, key := range []string{postgresReplicationStandbyObservationKey(ref.WorkID), postgresReplicationVerifiedStandbyKey(ref.WorkID),
		GrantKey(ref.WorkID, 1), ReceiptKey(ref.WorkID, 1)} {
		markFixtureFirstVersion(store, key)
	}
	if result, err := store.Transact(t.Context(), concurrent.Change.Conditions, concurrent.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("standby proof overwrote a committed observation: %+v %v", result, err)
	}
	replayed, err := repository.PreparePostgresReplicationStandbyVerification(
		t.Context(),
		ref,
		store.revision,
		parentRevision,
		nil,
		at.Add(time.Minute),
	)
	if err != nil || len(replayed.Change.Mutations) != 0 || replayed.ReplayRevision != recorded ||
		replayed.ObservationRevision != recorded || replayed.Observation != request || replayed.Evidence != initial.Evidence ||
		replayed.Receipt != initial.Receipt {
		t.Fatalf("standby replay did not reopen its exact observation and checkpoint: %v", err)
	}
	request.EndpointID = strings.Repeat("b", 64)
	if _, err := repository.PreparePostgresReplicationStandbyVerification(t.Context(), ref, store.revision, parentRevision, &request, at); err == nil {
		t.Fatal("accepted a different receiver endpoint on replay")
	}
	next, err := repository.PrepareGrant(t.Context(), ref, store.revision, 2, at.Add(time.Second))
	if err != nil || next.Effect.Step != change.FenceOriginal || next.Effect.After != initial.Evidence ||
		next.Effect.FinalCommit.Validate() == nil {
		t.Fatalf("standby receipt did not preserve the separate writer fence: %v", err)
	}
	nextRevision := store.commit(t, next.Change)
	markFixtureFirstVersion(store, GrantKey(ref.WorkID, 2))
	previous, err := repository.ReadPostgresReplicationVerifiedStandby(
		t.Context(),
		ref,
		nextRevision,
		at.Add(time.Second),
	)
	if err != nil || previous.Revision != recorded || previous.Receipt != initial.Receipt ||
		previous.Standby.ObservationEvidence != initial.Evidence || previous.Standby.Created.Placement.DataStorage != launch.preparation.Seed.Data {
		t.Fatalf("writer fence could not reopen exact standby and storage history: %v", err)
	}
	verifyPostgresReplicationWriterFence(t, store, repository, ref, nextRevision, at.Add(2*time.Second), previous)
	return replayed.PreparedPostgresReplicationStandbyObservation
}
