package backingchange

import (
	"bytes"
	"maps"
	"net/netip"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// BAK-24: Only one Start can be authorized for the exact dormant
// container. A replacement can record the running process after expiry.
func verifyInterruptedServingStart(t *testing.T, original *mvccStore, ref AttemptRef,
	previous workexecution.Identity, hadGrant bool,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(original.records), revision: original.revision}
	repository, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: store})
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.state.Plan.Mode == change.Managed &&
		store.at(postgresReplicationRuntimeInputKey(ref.WorkID), store.revision) == nil {
		return // This synthetic precedent is exercised through the Create rejection.
	}
	actor := previous
	actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, actor)
	createdKey := postgresReplicationServingCreatedKey(ref.WorkID)
	saved, err := decode[storedPostgresReplicationServingCreated](postgresReplicationServingCreatedKind,
		store.at(createdKey, store.revision), createdKey, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	at := loaded.view.Attempt.Attempt.Deadline.Add(2 * time.Hour)
	if next := saved.RecordedAt.Add(time.Minute); next.After(at) {
		at = next
	}
	scope, err := repository.ReadInterruptedPostgresReplicationServingStart(ctx, ref, store.revision, actor, at)
	if err != nil || scope.Create.Observation != saved.Observation ||
		hadGrant != (scope.Grant.Revision > 0) || scope.ObservationRevision != 0 {
		t.Fatalf("Start did not reopen exact dormant Created authority: %v", err)
	}
	sessionKey := "/test/interrupted-postgres-start-session"
	expiredSession := putRollbackJoined(t, store, sessionKey, []byte("expired session"))
	currentSession := putRollbackJoined(t, store, sessionKey, []byte("current session"))
	session := []keyvalue.Condition{{Key: sessionKey, ModRevision: currentSession}}
	stale := []keyvalue.Condition{{Key: sessionKey, ModRevision: expiredSession}}
	if err := repository.ConfirmInterruptedPostgresReplicationServingStartDelivery(ctx, scope, session); err != nil {
		t.Fatal(err)
	}
	verifyInterruptedServingStartInput(t, store, repository, ref, scope, at, session, stale)
	if !hadGrant {
		verifyFreshInterruptedServingStart(t, store, repository, ref, scope, at, session, stale)
	}
	at = at.Add(time.Minute)
	scope, err = repository.ReadInterruptedPostgresReplicationServingStart(ctx, ref, store.revision, actor, at)
	if err != nil || !scope.Grant.Replay || scope.Grant.Created != scope.Create.Observation ||
		scope.Grant.ExpiresAt.After(at) ||
		hadGrant && scope.GrantActor != ref.Executor ||
		!hadGrant && scope.GrantActor != actor {
		t.Fatalf("consumed Start authority did not reopen read-only: %v", err)
	}
	verifyInterruptedServingStartInput(t, store, repository, ref, scope, at, session, stale)
	if _, err := repository.PrepareInterruptedPostgresReplicationServingStart(ctx, ref, store.revision, actor, true,
		strings.Repeat("3", 64), at); err == nil {
		t.Fatal("an existing Start grant authorized a new physical action")
	}
	verifyInterruptedServingStarted(t, store, repository, ref, scope, at, session)
}

func verifyFreshInterruptedServingStart(t *testing.T, store *mvccStore, repository *Repository, ref AttemptRef,
	scope InterruptedPostgresReplicationServingStart, at time.Time, session, stale []keyvalue.Condition,
) {
	t.Helper()
	ctx := t.Context()
	actor := scope.Create.Storage.Shutdown.Promotion.WriterFence.Replacement
	request, report := recoverServingStartTestRequest(
		t,
		scope,
		executionplan.PostgresReplicationInterruptedStartReport{Admit: true},
	)
	digest := report.ScopeSHA256
	prepared, err := repository.PrepareInterruptedPostgresReplicationServingStart(
		ctx,
		ref,
		store.revision,
		actor,
		true,
		digest,
		at,
	)
	if err != nil || len(prepared.Change.Mutations) != 1 || prepared.Grant.Replay ||
		prepared.Grant.CreatedEvidence != scope.Create.ObservationEvidence || prepared.Grant.Created != scope.Create.Observation {
		t.Fatalf("exact reviewed Start did not prepare a single admission: %v", err)
	}
	bad := prepared
	bad.Change.Mutations = keyvalue.CloneMutations(prepared.Change.Mutations)
	if _, err := repository.CommitInterruptedPostgresReplicationServingStart(ctx, bad, stale); err == nil {
		t.Fatal("stale session admitted Start")
	}
	revision, err := repository.CommitInterruptedPostgresReplicationServingStart(ctx, prepared, session)
	if err != nil || revision <= scope.Create.ObservationRevision {
		t.Fatalf("exact Start admission did not commit: %v", err)
	}
	markFixtureFirstVersion(store, postgresReplicationServingStartKey(ref.WorkID))
	committed := prepared.Grant
	committed.Revision = revision
	verifyPromotionTestReply(t, request, actor, executionplan.PostgresReplicationBridgeRetirementResult{
		ServingRecoveryStartGrant: &committed, Revision: revision, Evidence: prepared.Evidence})
	observed := testInterruptedServingStarted(t, scope, committed, at.Add(time.Second))
	observationRequest, observation := recoverServingStartTestRequest(
		t,
		scope,
		executionplan.PostgresReplicationInterruptedStartReport{
			Grant: &committed, Observation: &observed},
	)
	if observation.ScopeSHA256 != digest {
		t.Fatal("fresh Start did not retain the pre-admission digest")
	}
	candidate, err := repository.PrepareInterruptedPostgresReplicationServingStarted(
		ctx, ref, store.revision, actor, observed, observation.ScopeSHA256, at.Add(time.Second))
	if err != nil || len(candidate.Change.Mutations) != 1 {
		t.Fatalf("fresh Started observation did not reopen: %v", err)
	}
	keyvalue.ClearMutationValues(candidate.Change.Mutations)
	verifyPromotionTestReply(t, observationRequest, actor, executionplan.PostgresReplicationBridgeRetirementResult{
		ServingRecoveryStarted: &observed, Revision: revision + 1, Evidence: candidate.Evidence})
	replayed, err := repository.PrepareInterruptedPostgresReplicationServingStart(
		ctx, ref, store.revision, actor, true, digest, at.Add(time.Minute))
	if err != nil || replayed.ReplayRevision != revision || !replayed.Grant.Replay ||
		replayed.Evidence != prepared.Evidence || len(replayed.Change.Mutations) != 0 {
		t.Fatalf("exact lost Start acknowledgment did not replay read-only: %v", err)
	}
}

func verifyInterruptedServingStarted(t *testing.T, store *mvccStore, repository *Repository, ref AttemptRef,
	scope InterruptedPostgresReplicationServingStart, at time.Time, session []keyvalue.Condition,
) {
	t.Helper()
	ctx := t.Context()
	shutdown := scope.Create.Storage.Shutdown
	actor := shutdown.Promotion.WriterFence.Replacement
	observed := testInterruptedServingStarted(t, scope, scope.Grant, at)
	request, report := recoverServingStartTestRequest(t, scope, executionplan.PostgresReplicationInterruptedStartReport{
		Grant: &scope.Grant, Observation: &observed})
	digest := report.ScopeSHA256
	bad := observed
	bad.EndpointID = shutdown.Promotion.WriterFence.Isolation.Intent.Binding.Serving.EndpointID
	if _, err := repository.PrepareInterruptedPostgresReplicationServingStarted(
		ctx, ref, store.revision, actor, bad, digest, at); err == nil {
		t.Fatal("the incumbent endpoint was accepted as the running candidate")
	}
	prepared, err := repository.PrepareInterruptedPostgresReplicationServingStarted(
		ctx, ref, store.revision, actor, observed, digest, at)
	if err != nil || len(prepared.Change.Mutations) != 1 {
		t.Fatalf("exact running process did not prepare one receipt: %v", err)
	}
	race := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	putRollbackJoined(t, race, ReceiptKey(ref.WorkID, 4), []byte("competing EnableCandidate"))
	rival, err := NewRepository(race)
	if err != nil {
		t.Fatal(err)
	}
	competing := prepared
	competing.Change.Mutations = keyvalue.CloneMutations(prepared.Change.Mutations)
	if _, err := rival.CommitInterruptedPostgresReplicationServingStarted(ctx, competing, session); err == nil {
		t.Fatal("EnableCandidate raced the native running receipt")
	}
	revision, err := repository.CommitInterruptedPostgresReplicationServingStarted(ctx, prepared, session)
	if err != nil || revision <= scope.Grant.Revision {
		t.Fatalf("exact running process did not commit: %v", err)
	}
	markFixtureFirstVersion(store, postgresReplicationServingStartedKey(ref.WorkID))
	verifyPromotionTestReply(t, request, actor, executionplan.PostgresReplicationBridgeRetirementResult{
		ServingRecoveryStarted: &observed, Revision: revision, Evidence: prepared.Evidence})
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil || loaded.stateRevision != shutdown.Promotion.EnableRevision ||
		loaded.view.Checkpoint.Record.Sequence != 7 || store.at(ReceiptKey(ref.WorkID, 4), store.revision) != nil {
		t.Fatalf("running observation advanced EnableCandidate: %v", err)
	}
	replayed, err := repository.PrepareInterruptedPostgresReplicationServingStarted(
		ctx, ref, store.revision, actor, observed, digest, at.Add(time.Hour))
	if err != nil || replayed.ReplayRevision != revision || replayed.Evidence != prepared.Evidence ||
		len(replayed.Change.Mutations) != 0 {
		t.Fatalf("lost running receipt did not reopen read-only: %v", err)
	}
	if shutdown.Promotion.BeforeEnable != nil {
		verifyInterruptedServingActivation(t, store, ref, scope, observed, revision, prepared.Evidence, session)
		return
	}
	activation, err := repository.ReadInterruptedPostgresReplicationServingStart(ctx, ref, revision, actor,
		at.Add(time.Minute))
	if err != nil || activation.ObservationRevision != revision || activation.Observation != observed ||
		activation.ObservationEvidence != prepared.Evidence {
		t.Fatalf("recovered Start did not reopen exact serving activation authority: %v", err)
	}
}

func verifyInterruptedServingStartInput(t *testing.T, store *mvccStore, repository *Repository, ref AttemptRef,
	scope InterruptedPostgresReplicationServingStart, at time.Time, session, stale []keyvalue.Condition,
) {
	t.Helper()
	ctx := t.Context()
	actor := scope.Create.Storage.Shutdown.Promotion.WriterFence.Replacement
	input, err := repository.ReadInterruptedPostgresReplicationServingStartInput(ctx, ref, store.revision, actor, at)
	if err != nil || input.ArtifactID != scope.Create.ArtifactID ||
		input.CandidateInput != scope.Create.CandidateInput ||
		input.ManagedInput != scope.Create.ManagedInput ||
		len(input.RuntimeInput) == 0 {
		t.Fatalf("exact approved input did not open: %v", err)
	}
	defer input.Clear()
	if err := repository.ConfirmInterruptedPostgresReplicationServingStartInput(ctx, input, stale); err == nil {
		t.Fatal("stale session opened serving Start input")
	}
	if err := repository.ConfirmInterruptedPostgresReplicationServingCreateInput(ctx, input, session); err == nil {
		t.Fatal("Start input unexpectedly authorized a Create exchange")
	}
	if err := repository.ConfirmInterruptedPostgresReplicationServingStartInput(ctx, input, session); err != nil {
		t.Fatal(err)
	}
	request, _ := recoverServingStartTestRequest(
		t,
		scope,
		executionplan.PostgresReplicationInterruptedStartReport{ReadInput: true},
	)
	wire := &agentpb.BackingChangePostgresReplicationServingInput{RuntimeInput: bytes.Clone(input.RuntimeInput)}
	defer clear(wire.RuntimeInput)
	if input.ManagedEndpoint != nil {
		wire.ManagedEndpointAuthority, wire.ManagedEndpointInput, err = executionplan.CaptureManagedEndpointAuthority(
			scope.Create.Storage.Shutdown.Promotion.WriterFence.Plan, *input.ManagedEndpoint)
		if err != nil {
			t.Fatal(err)
		}
	}
	reply, err := executionplan.EncodePostgresReplicationBridgeRetirementReply(request,
		executionplan.PostgresReplicationBridgeRetirementResult{Revision: scope.Create.ObservationRevision,
			Evidence: scope.Create.CandidateInput, ServingRuntimeInput: wire})
	if err != nil {
		t.Fatal(err)
	}
	opened, err := executionplan.OpenPostgresReplicationBridgeRetirementReply(reply, request, actor)
	if err != nil || opened.ServingRuntimeInput == nil ||
		!bytes.Equal(opened.ServingRuntimeInput.RuntimeInput, input.RuntimeInput) {
		t.Fatalf("Start could not open exact protected runtime input: %v", err)
	}
	wire.RuntimeInput[0] ^= 0x80
	if _, err := executionplan.OpenPostgresReplicationBridgeRetirementReply(reply, request, actor); err == nil {
		t.Fatal("wire accepted altered runtime input for Start")
	}

}

func recoverServingStartTestRequest(
	t *testing.T,
	scope InterruptedPostgresReplicationServingStart,
	report executionplan.PostgresReplicationInterruptedStartReport,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, executionplan.PostgresReplicationInterruptedStartReport) {
	t.Helper()
	wire := interruptedServingStartTestWire(scope)
	delivery, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
	if err != nil {
		t.Fatalf("Start scope did not encode: %v", err)
	}
	request, err := executionplan.EncodePostgresReplicationInterruptedStartRequest(delivery.GetScope(), report)
	if err != nil {
		t.Fatalf("Start request did not encode: %v", err)
	}
	_, opened, err := executionplan.DecodePostgresReplicationInterruptedStartRequest(
		request, scope.Create.Storage.Shutdown.Promotion.WriterFence.Replacement)
	if err != nil {
		t.Fatalf("Start request did not reopen: %v", err)
	}
	return request, opened
}

func interruptedServingStartTestWire(
	scope InterruptedPostgresReplicationServingStart,
) executionplan.PostgresReplicationBridgeRetirementScope {
	wire := interruptedStorageTransferTestWire(scope.Create.Storage)
	create := interruptedServingCreateTestWire(scope.Create)
	create.Start = &executionplan.PostgresReplicationInterruptedStartScope{
		Created: scope.Create.Observation, CreatedRevision: scope.Create.ObservationRevision,
		CreatedEvidence: scope.Create.ObservationEvidence, CreatedRecordedAt: scope.Create.ObservationRecordedAt,
	}
	if scope.Grant.Revision != 0 {
		create.Start.Grant = &scope.Grant
	}
	if scope.ObservationRevision != 0 {
		create.Start.Started, create.Start.StartedRevision, create.Start.StartedEvidence =
			&scope.Observation, scope.ObservationRevision, scope.ObservationEvidence
	}
	wire.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown.Storage.Create = create
	return wire
}

func testInterruptedServingStarted(t *testing.T, scope InterruptedPostgresReplicationServingStart,
	grant executionplan.PostgresReplicationServingStartGrant, at time.Time,
) executionplan.PostgresReplicationServingStarted {
	t.Helper()
	shutdown := scope.Create.Storage.Shutdown
	serving := shutdown.Promotion.WriterFence.Isolation.Intent.Binding.Serving
	network, err := networkname.New(serving.Network)
	if err != nil {
		t.Fatal(err)
	}
	return executionplan.PostgresReplicationServingStarted{GrantRevision: grant.Revision,
		CreatedEvidence: grant.CreatedEvidence, StartedAt: grant.AdmittedAt.Add(time.Millisecond),
		ObservedAt: at, Network: network, NetworkID: serving.NetworkID, EndpointID: strings.Repeat("e", 64),
		Address: netip.MustParseAddr("10.77.25.3"), Identity: shutdown.Observation.Checkpoint}
}
