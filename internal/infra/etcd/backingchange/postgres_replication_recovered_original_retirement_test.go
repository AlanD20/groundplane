package backingchange

import (
	"maps"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func verifyRecoveredOrdinaryPostgresRetirement(
	t *testing.T,
	original *mvccStore,
	ref AttemptRef,
	servingRevision, grantRevision int64,
) {
	t.Helper()
	store := &mvccStore{records: maps.Clone(original.records), revision: original.revision}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := repository.load(t.Context(), ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	actor := ref.Executor
	actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+1
	executor := installPostgresReplicationInterruptionReplacement(t, store, actor)
	verifyRecoveredPostgresReplicationOriginalRetirement(t, store, ref, actor,
		[]keyvalue.Condition{{Key: workqueue.ExecutorKey(actor), ModRevision: executor}},
		servingRevision, grantRevision, loaded.view.Attempt.Attempt.Deadline.Add(time.Second))
}

func verifyRecoveredPostgresReplicationOriginalRetirement(
	t *testing.T,
	original *mvccStore,
	ref AttemptRef,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	servingRevision, inheritedGrant int64,
	at time.Time,
) {
	t.Helper()
	store := &recoveredReplicationServingTestStore{protectedPostgresCleanupStore: &protectedPostgresCleanupStore{
		mvccStore: &mvccStore{records: maps.Clone(original.records), revision: original.revision},
	}, workID: ref.WorkID}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	read, err := repository.ReadInterruptedPostgresReplicationOriginalRetirement(ctx, ref, store.revision, actor, at)
	if err != nil || read.Basis.ServingRevision != servingRevision || (read.Grant == nil) != (inheritedGrant == 0) {
		t.Fatalf("read-only native retirement scope differs from recorded serving: %v", err)
	}
	wire := verifyInterruptedRetirementRuntime(t, repository, store.mvccStore, ref, actor, read, session, at)
	digest := interruptedRetirementReportDigest(
		t,
		wire,
		actor,
		executionplan.PostgresReplicationInterruptedStartReport{ReadInput: true},
	)
	admit := func(guard []keyvalue.Condition) (InterruptedPostgresReplicationOriginalRetirement, error) {
		return repository.AdmitInterruptedPostgresReplicationOriginalRetirement(ctx, ref, store.revision, actor,
			guard, servingRevision, digest, at)
	}
	stale := append([]keyvalue.Condition(nil), session...)
	stale[0].ModRevision--
	if _, err := admit(stale); err == nil {
		t.Fatal("stale session reserved a retirement")
	}
	admitted, err := admit(session)
	if err != nil || admitted.Grant == nil || admitted.Grant.Revision <= servingRevision ||
		admitted.Grant.Replay != (inheritedGrant != 0) || inheritedGrant != 0 && admitted.Grant.Revision != inheritedGrant {
		t.Fatalf("replacement did not obtain the exact one-shot or inherited retirement grant: %v", err)
	}
	grant := *admitted.Grant
	if inheritedGrant == 0 {
		request, err := executionplan.EncodePostgresReplicationInterruptedStartRequest(
			wire, executionplan.PostgresReplicationInterruptedStartReport{AdmitRetirement: true},
		)
		if err != nil {
			t.Fatal(err)
		}
		verifyPromotionTestReply(t, request, actor, executionplan.PostgresReplicationBridgeRetirementResult{
			Revision: grant.Revision, ServingRecoveryOriginalRetirementGrant: &grant,
		})
	}
	expected := grant
	expected.Replay = true
	before := store.revision
	reopened, err := admit(session)
	if err != nil || reopened.Grant == nil || *reopened.Grant != expected || store.revision != before {
		t.Fatalf("readback re-admitted an original stop: %v", err)
	}
	verifyInterruptedRetirementRuntime(t, repository, store.mvccStore, ref, actor, reopened, session, at)
	source := grant.Basis.Fence.Intent.Original
	now := at.Add(time.Second)
	if grant.Replay && now.Before(grant.ExpiresAt) {
		now = grant.ExpiresAt
	}
	observed := executionplan.PostgresReplicationOriginalRetired{
		GrantRevision: grant.Revision,
		ContainerID:   source.Target.ContainerID,
		Storage:       source.Storage,
		StartedAt:     source.Target.StartedAt,
		FinishedAt:    grant.AdmittedAt.Add(time.Millisecond),
		ObservedAt:    now,
		RestartPolicy: change.RestartPolicy{Name: "no"},
		ExitedCleanly: true,
	}
	verifyRecoveredPostgresRetirementReceipt(
		t,
		repository,
		store.mvccStore,
		ref,
		actor,
		session,
		grant,
		observed,
		digest,
		wire,
		now,
	)
}

func verifyInterruptedRetirementRuntime(
	t *testing.T,
	repository *Repository,
	store *mvccStore,
	ref AttemptRef,
	actor workexecution.Identity,
	scope InterruptedPostgresReplicationOriginalRetirement,
	session []keyvalue.Condition,
	at time.Time,
) *agentpb.BackingChangePostgresReplicationBridgeRetirementScope {
	t.Helper()
	ctx := t.Context()
	endpoint, err := repository.ReadInterruptedPostgresReplicationRetirementEndpoint(
		ctx,
		ref,
		store.revision,
		actor,
		at,
	)
	if err != nil || endpoint.Endpoint.Activation.Receipt != scope.Activation.Receipt {
		t.Fatalf("retirement did not reopen the committed endpoint and activated boot: %v", err)
	}
	if err := repository.ConfirmInterruptedPostgresReplicationOriginalRetirementDelivery(ctx, scope, session, endpoint.Conditions); err != nil {
		t.Fatal(err)
	}
	input, err := repository.ReadInterruptedPostgresReplicationEndpointInput(
		ctx,
		ref,
		store.revision,
		endpoint.Endpoint,
	)
	if err != nil || len(input.RuntimeInput) == 0 {
		t.Fatalf("retirement did not reopen the exact protected serving artifact: %v", err)
	}
	defer input.Clear()
	if err := repository.ConfirmInterruptedPostgresReplicationEndpointInput(ctx, input, session); err != nil {
		t.Fatal(err)
	}
	return interruptedRetirementTestWire(t, endpoint, scope)
}

func verifyRecoveredPostgresRetirementReceipt(
	t *testing.T,
	repository *Repository,
	store *mvccStore,
	ref AttemptRef,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	grant executionplan.PostgresReplicationOriginalRetirementGrant,
	observation executionplan.PostgresReplicationOriginalRetired,
	digest string,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	commit := func(requested executionplan.PostgresReplicationOriginalRetirementGrant,
		proof executionplan.PostgresReplicationOriginalRetired, hash string, now time.Time,
	) (int64, workexecution.Input, error) {
		return repository.CommitInterruptedPostgresReplicationOriginalRetired(ctx, ref, store.revision, actor, session,
			requested, proof, hash, now)
	}
	for _, invalid := range []func(*executionplan.PostgresReplicationOriginalRetired){
		func(proof *executionplan.PostgresReplicationOriginalRetired) { proof.Storage.Inode++ },
		func(proof *executionplan.PostgresReplicationOriginalRetired) { proof.FinishedAt = grant.ExpiresAt },
	} {
		foreign := observation
		invalid(&foreign)
		if _, _, err := commit(grant, foreign, digest, at); err == nil {
			t.Fatal("foreign inode or late stop advanced retirement")
		}
	}
	fakeGrant := grant
	fakeGrant.AdmittedAt = grant.AdmittedAt.Add(-time.Millisecond)
	if _, _, err := commit(fakeGrant, observation, digest, at); err == nil {
		t.Fatal("retirement accepted a substituted admission")
	}
	committed, evidence, err := commit(grant, observation, digest, at)
	if err != nil || committed <= grant.Revision || evidence.Validate() != nil {
		t.Fatalf("exact clean retirement was not recorded: %v", err)
	}
	report := executionplan.PostgresReplicationInterruptedStartReport{
		RetirementGrant: &grant,
		OriginalRetired: &observation,
	}
	if interruptedRetirementReportDigest(t, wire, actor, report) != digest {
		t.Fatal("wire report lost the exact admission scope")
	}
	request, err := executionplan.EncodePostgresReplicationInterruptedStartRequest(wire, report)
	if err != nil {
		t.Fatal(err)
	}
	verifyPromotionTestReply(t, request, actor, executionplan.PostgresReplicationBridgeRetirementResult{
		Revision: committed, Evidence: evidence, ServingRecoveryOriginalRetired: &observation,
	})
	if _, _, err := commit(grant, observation, strings.Repeat("a", 64), at); err == nil {
		t.Fatal("substituted wire scope replayed retirement")
	}
	if rev, proof, err := commit(grant, observation, digest, at.Add(time.Hour)); err != nil ||
		rev != committed || proof != evidence || store.revision != committed {
		t.Fatalf("lost retirement acknowledgment was not replayed exactly: %v", err)
	}
	status, err := repository.ReadPostgresReplicationInterruption(ctx, ref, store.revision, actor, at)
	if err != nil || status.Phase != PostgresReplicationInterruptedRestartPolicy ||
		status.ReceiptRevision != committed ||
		status.ReceiptProof != evidence ||
		store.at(postgresReplicationReplacementRestartKey(ref.WorkID), committed) != nil {
		t.Fatalf("ordinary history did not reopen retirement while keeping restart held: %v", err)
	}
	latest := actor
	latest.AgentID, latest.Generation = ids.New(ids.KindAgent), actor.Generation+1
	executor := installPostgresReplicationInterruptionReplacement(t, store, latest)
	if _, _, err := commit(grant, observation, digest, at); err == nil {
		t.Fatal("superseded Agent replayed retirement")
	}
	latestStatus, err := repository.ReadPostgresReplicationInterruption(ctx, ref, store.revision, latest, at)
	if err != nil || latestStatus.ReceiptProof != evidence ||
		latestStatus.Phase != PostgresReplicationInterruptedRestartPolicy {
		t.Fatalf("new Agent could not reopen exact completed retirement for restart-policy recovery: %v", err)
	}
	next, err := repository.ReadInterruptedPostgresReplicationRestartEndpoint(ctx, ref, store.revision, latest, at)
	if err != nil || next.Endpoint.Activation.startedCandidate() != grant.Basis.Serving.Candidate {
		t.Fatalf("restart history could not reopen the committed serving runtime: %v", err)
	}
	verifyRecoveredPostgresReplicationReplacementRestart(
		t,
		store,
		ref,
		latest,
		[]keyvalue.Condition{
			{Key: workqueue.ExecutorKey(latest), ModRevision: executor},
		},
		committed,
		0,
		at.Add(time.Second),
	)
}

func interruptedRetirementReportDigest(
	t *testing.T,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	actor workexecution.Identity,
	report executionplan.PostgresReplicationInterruptedStartReport,
) string {
	t.Helper()
	request, err := executionplan.EncodePostgresReplicationInterruptedStartRequest(wire, report)
	if err != nil {
		t.Fatal(err)
	}
	_, opened, err := executionplan.DecodePostgresReplicationInterruptedStartRequest(request, actor)
	if err != nil {
		t.Fatal(err)
	}
	return opened.ScopeSHA256
}
