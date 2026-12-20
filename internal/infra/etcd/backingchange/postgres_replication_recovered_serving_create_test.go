package backingchange

import (
	"bytes"
	"maps"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// BAK-24: Losing serving Create acknowledgement must preserve one
// dormant create admission and the exact runtime before serving Start.
func verifyInterruptedServingCreate(
	t *testing.T,
	original *mvccStore,
	ref AttemptRef,
	previous workexecution.Identity,
	hadGrant bool,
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
	actor := previous
	actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, actor)
	at := loaded.view.Attempt.Attempt.Deadline.Add(2 * time.Hour)
	storageKey := postgresReplicationStorageTransferObservationKey(ref.WorkID)
	saved, err := decode[storedPostgresReplicationStorageTransferObservation](
		postgresReplicationStorageTransferObservationKind,
		store.at(storageKey, store.revision),
		storageKey,
		store.revision,
	)
	if err != nil {
		t.Fatal(err)
	}
	if next := saved.RecordedAt.Add(time.Minute); next.After(at) {
		at = next
	}
	if loaded.state.Plan.Mode == change.Managed &&
		store.at(postgresReplicationRuntimeInputKey(ref.WorkID), store.revision) == nil {
		if _, err := repository.ReadInterruptedPostgresReplicationServingCreateInput(
			ctx,
			ref,
			store.revision,
			actor,
			at,
		); err == nil {
			t.Fatal("missing approved runtime was delivered")
		}
		return
	}
	scope, err := repository.ReadInterruptedPostgresReplicationServingCreate(ctx, ref, store.revision, actor, at)
	if err != nil || scope.Storage.ObservationRevision <= scope.Storage.Grant.Revision ||
		scope.Storage.Shutdown.Promotion.EnableRevision != loaded.stateRevision ||
		(hadGrant != (scope.Grant.Revision > 0)) ||
		scope.ObservationRevision != 0 ||
		scope.Storage.Shutdown.Promotion.WriterFence.Replacement != actor {
		t.Fatalf("serving Create did not reopen exact adopted inode and approved runtime: %v", err)
	}
	sessionKey := "/test/interrupted-postgres-create-session"
	expiredSession := putRollbackJoined(t, store, sessionKey, []byte("expired session"))
	currentSession := putRollbackJoined(t, store, sessionKey, []byte("current session"))
	session := []keyvalue.Condition{{Key: sessionKey, ModRevision: currentSession}}
	stale := []keyvalue.Condition{{Key: sessionKey, ModRevision: expiredSession}}
	if err := repository.ConfirmInterruptedPostgresReplicationServingCreateDelivery(ctx, scope, session); err != nil {
		t.Fatal(err)
	}
	verifyInterruptedServingCreateInput(t, store, repository, ref, scope, at, session, stale)
	if !hadGrant {
		verifyFreshInterruptedServingCreate(t, store, repository, ref, scope, at, session, stale)
	}
	at = at.Add(time.Minute)
	scope, err = repository.ReadInterruptedPostgresReplicationServingCreate(ctx, ref, store.revision, actor, at)
	if err != nil || !scope.Grant.Replay || scope.Grant.StorageEvidence != scope.Storage.ObservationEvidence ||
		!scope.Grant.ExpiresAt.Before(at) ||
		(hadGrant && scope.GrantActor != ref.Executor) ||
		(!hadGrant && (scope.GrantActor != actor || len(scope.GrantScopeSHA256) != 64)) {
		t.Fatalf("consumed create authority did not reopen read-only: %v", err)
	}
	verifyInterruptedServingCreateInput(t, store, repository, ref, scope, at, session, stale)
	if _, err := repository.PrepareInterruptedPostgresReplicationServingCreate(ctx, ref, store.revision, actor, true,
		strings.Repeat("3", 64), at); err == nil {
		t.Fatal("an expired accepted grant authorized a new create scope")
	}
	observed := testInterruptedServingCreated(scope, scope.Grant, at)
	request, report := recoverServingCreateTestRequest(
		t,
		scope,
		executionplan.PostgresReplicationInterruptedCreateReport{
			Grant: &scope.Grant, Observation: &observed},
	)
	bad := observed
	bad.Candidate.ArtifactID = ids.New(ids.KindConfig)
	if _, err := repository.PrepareInterruptedPostgresReplicationServingCreated(
		ctx,
		ref,
		store.revision,
		actor,
		bad,
		report.ScopeSHA256,
		at,
	); err == nil {
		t.Fatal("a different reviewed artifact obtained serving Created receipt")
	}
	prepared, err := repository.PrepareInterruptedPostgresReplicationServingCreated(
		ctx,
		ref,
		store.revision,
		actor,
		observed,
		report.ScopeSHA256,
		at,
	)
	if err != nil || len(prepared.Change.Mutations) != 1 {
		t.Fatalf("exact create checkpoint did not prepare one receipt: %v", err)
	}
	race := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	putRollbackJoined(t, race, postgresReplicationServingStartKey(ref.WorkID), []byte("competing serving Start"))
	rival, err := NewRepository(race)
	if err != nil {
		t.Fatal(err)
	}
	conflicting := prepared
	conflicting.Change.Mutations = keyvalue.CloneMutations(prepared.Change.Mutations)
	if _, err := rival.CommitInterruptedPostgresReplicationServingCreated(
		ctx,
		conflicting,
		session,
	); err == nil {
		t.Fatal("a serving Start raced the serving Created receipt")
	}
	revision, err := repository.CommitInterruptedPostgresReplicationServingCreated(ctx, prepared, session)
	if err != nil || revision <= scope.Grant.Revision {
		t.Fatalf("exact storage custody readback did not commit: %v", err)
	}
	markFixtureFirstVersion(store, postgresReplicationServingCreatedKey(ref.WorkID))
	if scope.Storage.Shutdown.Promotion.BeforeEnable != nil {
		t.Run(
			"interrupted_serving_start_after_recovered_create",
			func(t *testing.T) { verifyInterruptedServingStart(t, store, ref, actor, false) },
		)
	} else {
		start, err := repository.ReadInterruptedPostgresReplicationServingStart(ctx, ref, revision, actor,
			at.Add(time.Minute))
		if err != nil || start.Create.ObservationRevision != revision || start.Create.Observation != observed ||
			start.Grant.Revision != 0 {
			t.Fatalf("recovered create did not reopen exact serving Start authority: %v", err)
		}
	}
	verifyPromotionTestReply(t, request, actor, executionplan.PostgresReplicationBridgeRetirementResult{
		ServingRecoveryCreated: &observed, Revision: revision, Evidence: prepared.Evidence})
	loaded, err = repository.load(ctx, ref, store.revision)
	if err != nil || loaded.stateRevision != scope.Storage.Shutdown.Promotion.EnableRevision ||
		loaded.view.Checkpoint.Record.Sequence != 7 ||
		store.at(postgresReplicationServingStartKey(ref.WorkID), store.revision) != nil {
		t.Fatalf("storage create observation advanced serving or created a runtime: %v", err)
	}
	if _, err := repository.PrepareInterruptedPostgresReplicationServingCreated(
		ctx,
		ref,
		store.revision,
		actor,
		observed,
		strings.Repeat("4", 64),
		at.Add(time.Hour),
	); err == nil {
		t.Fatal("a changed scope hash could reopen create acknowledgement")
	}
	replayed, err := repository.PrepareInterruptedPostgresReplicationServingCreated(
		ctx,
		ref,
		store.revision,
		actor,
		observed,
		report.ScopeSHA256,
		at.Add(time.Hour),
	)
	if err != nil || replayed.ReplayRevision != revision || replayed.Evidence != prepared.Evidence ||
		len(replayed.Change.Mutations) != 0 {
		t.Fatalf("lost create acknowledgement did not reopen read-only: %v", err)
	}
	if result, err := repository.CommitInterruptedPostgresReplicationServingCreated(
		ctx,
		replayed,
		session,
	); err != nil ||
		result != revision ||
		store.revision != revision {
		t.Fatalf("exact create acknowledgement did not replay: %v", err)
	}
}

func verifyFreshInterruptedServingCreate(t *testing.T, store *mvccStore, repository *Repository, ref AttemptRef,
	scope InterruptedPostgresReplicationServingCreate, at time.Time, session, stale []keyvalue.Condition,
) {
	t.Helper()
	ctx := t.Context()
	actor := scope.Storage.Shutdown.Promotion.WriterFence.Replacement
	request, report := recoverServingCreateTestRequest(
		t,
		scope,
		executionplan.PostgresReplicationInterruptedCreateReport{Admit: true},
	)
	prepared, err := repository.PrepareInterruptedPostgresReplicationServingCreate(
		ctx,
		ref,
		store.revision,
		actor,
		report.Admit,
		report.ScopeSHA256,
		at,
	)
	if err != nil || len(prepared.Change.Mutations) != 1 || prepared.Grant.Replay {
		t.Fatalf("exact recovered create did not prepare one physical grant: %v", err)
	}
	bad := prepared
	bad.Change.Mutations = keyvalue.CloneMutations(prepared.Change.Mutations)
	if _, err := repository.CommitInterruptedPostgresReplicationServingCreate(ctx, bad, stale); err == nil {
		t.Fatal("an expired session granted create")
	}
	revision, err := repository.CommitInterruptedPostgresReplicationServingCreate(ctx, prepared, session)
	if err != nil || revision <= scope.Storage.ObservationRevision {
		t.Fatalf("could not commit exact private create: %v", err)
	}
	markFixtureFirstVersion(store, postgresReplicationServingCreateKey(ref.WorkID))
	grant := prepared.Grant
	grant.Revision = revision
	verifyPromotionTestReply(t, request, actor, executionplan.PostgresReplicationBridgeRetirementResult{
		ServingRecoveryCreateGrant: &grant, Revision: revision, Evidence: prepared.Evidence})
	readAt := at.Add(time.Second)
	observed := testInterruptedServingCreated(scope, grant, readAt)
	_, observation := recoverServingCreateTestRequest(
		t,
		scope,
		executionplan.PostgresReplicationInterruptedCreateReport{
			Grant: &grant, Observation: &observed},
	)
	if observation.ScopeSHA256 != report.ScopeSHA256 {
		t.Fatal("fresh private create lost its exact pre-admit wire scope")
	}
	verified, err := repository.PrepareInterruptedPostgresReplicationServingCreated(
		ctx,
		ref,
		store.revision,
		actor,
		observed,
		observation.ScopeSHA256,
		readAt,
	)
	if err != nil || len(verified.Change.Mutations) != 1 {
		t.Fatalf("fresh create readback could not use pre-admit scope: %v", err)
	}
	keyvalue.ClearMutationValues(verified.Change.Mutations)
	replayed, err := repository.PrepareInterruptedPostgresReplicationServingCreate(
		ctx,
		ref,
		store.revision,
		actor,
		true,
		report.ScopeSHA256,
		at.Add(time.Minute),
	)
	if err != nil || !replayed.Grant.Replay || replayed.ReplayRevision != revision ||
		len(replayed.Change.Mutations) != 0 {
		t.Fatalf("lost create grant ACK reopened dispatch: %v", err)
	}
	if result, err := repository.CommitInterruptedPostgresReplicationServingCreate(
		ctx,
		replayed,
		session,
	); err != nil ||
		result != revision {
		t.Fatalf("read-only create grant ACK did not replay: %v", err)
	}
	race := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	replacement := actor
	replacement.AgentID, replacement.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, race, replacement)
	rival, err := NewRepository(race)
	if err != nil {
		t.Fatal(err)
	}
	held, err := rival.ReadInterruptedPostgresReplicationServingCreate(
		ctx,
		ref,
		race.revision,
		replacement,
		at.Add(time.Minute),
	)
	if err != nil || held.GrantActor != actor || !held.Grant.Replay || held.Grant.Revision != revision ||
		held.GrantScopeSHA256 != report.ScopeSHA256 {
		t.Fatalf("a new Agent lost existing read-only create authority: %v", err)
	}
	if _, err := rival.CommitInterruptedPostgresReplicationServingCreate(ctx, replayed, session); err == nil {
		t.Fatal("previous create actor could still ACK after replacement")
	}
}

func testInterruptedServingCreated(scope InterruptedPostgresReplicationServingCreate,
	grant executionplan.PostgresReplicationServingCreateGrant, at time.Time,
) executionplan.PostgresReplicationServingCreated {
	standby := scope.Storage.Shutdown.Promotion.Intent.Standby
	return executionplan.PostgresReplicationServingCreated{
		GrantRevision:   grant.Revision,
		StorageEvidence: scope.Storage.ObservationEvidence,
		CreatedAt: grant.AdmittedAt.Add(
			time.Millisecond,
		),
		ObservedAt: at,
		Candidate: executionplan.DormantBackingCandidate{
			Input:          scope.CandidateInput,
			ArtifactID:     scope.ArtifactID,
			ContainerID:    strings.Repeat("d", 64),
			LocalImageID:   standby.Created.Placement.ImageID,
			ConfigSHA256:   [32]byte{2},
			DataVolumeID:   scope.Storage.Observation.VolumeID,
			DataDockerName: "gp_vol_" + strings.ToLower(scope.Storage.Observation.VolumeID),
			DataDevice:     scope.Storage.Observation.Data.Device,
			DataInode:      scope.Storage.Observation.Data.Inode,
		},
	}
}

func recoverServingCreateTestRequest(
	t *testing.T,
	scope InterruptedPostgresReplicationServingCreate,
	report executionplan.PostgresReplicationInterruptedCreateReport,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, executionplan.PostgresReplicationInterruptedCreateReport) {
	t.Helper()
	wire := interruptedStorageTransferTestWire(scope.Storage)
	create := interruptedServingCreateTestWire(scope)
	wire.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown.Storage.Create = create
	delivery, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
	if err != nil {
		t.Fatalf("storage create scope did not encode: %v", err)
	}
	request, err := executionplan.EncodePostgresReplicationInterruptedCreateRequest(delivery.GetScope(), report)
	if err != nil {
		t.Fatalf("storage create report did not encode: %v", err)
	}
	_, opened, err := executionplan.DecodePostgresReplicationInterruptedCreateRequest(
		request,
		scope.Storage.Shutdown.Promotion.WriterFence.Replacement,
	)
	if err != nil {
		t.Fatalf("storage create report did not reopen: %v", err)
	}
	return request, opened
}

func interruptedServingCreateTestWire(
	scope InterruptedPostgresReplicationServingCreate,
) *executionplan.PostgresReplicationInterruptedCreateScope {
	create := &executionplan.PostgresReplicationInterruptedCreateScope{
		Storage:           scope.Storage.Observation,
		StorageRevision:   scope.Storage.ObservationRevision,
		StorageEvidence:   scope.Storage.ObservationEvidence,
		StorageRecordedAt: scope.Storage.ObservationRecordedAt,
		CandidateInput:    scope.CandidateInput,
		ArtifactID:        scope.ArtifactID,
		ManagedInput:      scope.ManagedInput,
	}
	if scope.Grant.Revision != 0 {
		create.Grant = &scope.Grant
	}
	return create
}

func verifyInterruptedServingCreateInput(t *testing.T, store *mvccStore, repository *Repository, ref AttemptRef,
	scope InterruptedPostgresReplicationServingCreate, at time.Time, session, stale []keyvalue.Condition,
) {
	t.Helper()
	ctx := t.Context()
	actor := scope.Storage.Shutdown.Promotion.WriterFence.Replacement
	input, err := repository.ReadInterruptedPostgresReplicationServingCreateInput(ctx, ref, store.revision, actor, at)
	if err != nil || input.ArtifactID != scope.ArtifactID || input.CandidateInput != scope.CandidateInput ||
		input.ManagedInput != scope.ManagedInput || len(input.RuntimeInput) == 0 {
		t.Fatalf("exact approved input did not open: %v", err)
	}
	defer input.Clear()
	if err := repository.ConfirmInterruptedPostgresReplicationServingCreateInput(ctx, input, stale); err == nil {
		t.Fatal("stale session opened serving runtime input")
	}
	original := input.RuntimeInput[0]
	input.RuntimeInput[0] ^= 0x80
	if err := repository.ConfirmInterruptedPostgresReplicationServingCreateInput(ctx, input, session); err == nil {
		t.Fatal("modified serving runtime input passed sealed confirmation")
	}
	input.RuntimeInput[0] = original
	if err := repository.ConfirmInterruptedPostgresReplicationServingCreateInput(ctx, input, session); err != nil {
		t.Fatal(err)
	}
	request, _ := recoverServingCreateTestRequest(
		t,
		scope,
		executionplan.PostgresReplicationInterruptedCreateReport{ReadInput: true},
	)
	wire := &agentpb.BackingChangePostgresReplicationServingInput{RuntimeInput: bytes.Clone(input.RuntimeInput)}
	defer clear(wire.RuntimeInput)
	if input.ManagedEndpoint != nil {
		wire.ManagedEndpointAuthority, wire.ManagedEndpointInput, err = executionplan.CaptureManagedEndpointAuthority(
			scope.Storage.Shutdown.Promotion.WriterFence.Plan, *input.ManagedEndpoint)
		if err != nil {
			t.Fatal(err)
		}
	}
	reply, err := executionplan.EncodePostgresReplicationBridgeRetirementReply(request,
		executionplan.PostgresReplicationBridgeRetirementResult{Revision: scope.Storage.ObservationRevision,
			Evidence: scope.CandidateInput, ServingRuntimeInput: wire})
	if err != nil {
		t.Fatal(err)
	}
	opened, err := executionplan.OpenPostgresReplicationBridgeRetirementReply(reply, request, actor)
	if err != nil || opened.ServingRuntimeInput == nil ||
		!bytes.Equal(opened.ServingRuntimeInput.RuntimeInput, input.RuntimeInput) {
		t.Fatalf("protected runtime did not round-trip: %v", err)
	}
	echo, err := proto.Marshal(reply.GetAccepted())
	if err != nil || bytes.Contains(echo, input.RuntimeInput) {
		t.Fatalf("ordinary request echo disclosed protected runtime: %v", err)
	}
	wire.RuntimeInput[0] ^= 0x80
	if _, err := executionplan.OpenPostgresReplicationBridgeRetirementReply(reply, request, actor); err == nil {
		t.Fatal("wire accepted a changed protected runtime input")
	}
	if _, err := executionplan.EncodePostgresReplicationBridgeRetirementReply(request,
		executionplan.PostgresReplicationBridgeRetirementResult{Revision: scope.Storage.ObservationRevision,
			Evidence: scope.CandidateInput, ServingRuntimeInput: wire}); err == nil {
		t.Fatal("wire published a changed protected runtime input")
	}
	aliased := input.RuntimeInput
	input.Clear()
	if !bytes.Equal(aliased, make([]byte, len(aliased))) {
		t.Fatal("clearing input retained protected runtime")
	}
}
