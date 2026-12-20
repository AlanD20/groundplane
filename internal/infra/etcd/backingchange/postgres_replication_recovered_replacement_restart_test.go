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
)

func verifyRecoveredOrdinaryPostgresRestart(t *testing.T, original *mvccStore, ref AttemptRef, retired, grant int64) {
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
	verifyRecoveredPostgresReplicationReplacementRestart(t, store, ref, actor,
		[]keyvalue.Condition{{Key: workqueue.ExecutorKey(actor), ModRevision: executor}},
		retired, grant, loaded.view.Attempt.Attempt.Deadline.Add(time.Second))
}

func verifyRecoveredPostgresReplicationReplacementRestart(
	t *testing.T,
	original *mvccStore,
	ref AttemptRef,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	retiredRevision, inheritedRevision int64,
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
	scope, err := repository.ReadInterruptedPostgresReplicationReplacementRestart(ctx, ref, store.revision, actor, at)
	if err != nil || scope.OriginalRetiredRevision != retiredRevision ||
		(scope.Grant == nil) != (inheritedRevision == 0) {
		t.Fatalf("restart scope did not reopen exact source retirement: %v", err)
	}
	endpoint, err := repository.ReadInterruptedPostgresReplicationRestartEndpoint(ctx, ref, store.revision, actor, at)
	if err != nil {
		t.Fatal(err)
	}
	if err := repository.ConfirmInterruptedPostgresReplicationReplacementRestartDelivery(ctx, scope, session, endpoint.Conditions); err != nil {
		t.Fatal(err)
	}
	input, err := repository.ReadInterruptedPostgresReplicationEndpointInput(
		ctx,
		ref,
		store.revision,
		endpoint.Endpoint,
	)
	if err != nil || len(input.RuntimeInput) == 0 {
		t.Fatalf("restart did not reopen the exact protected serving artifact: %v", err)
	}
	defer input.Clear()
	if err := repository.ConfirmInterruptedPostgresReplicationEndpointInput(ctx, input, session); err != nil {
		t.Fatal(err)
	}
	wire := interruptedServingStartTestWire(endpoint.Endpoint.Start)
	start := wire.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown.Storage.Create.Start
	start.OriginalRetirement = &executionplan.PostgresReplicationInterruptedOriginalRetirementScope{
		Switch: endpoint.Switch, SwitchRevision: endpoint.SwitchRevision, ServingFloor: endpoint.Floor,
		Serving: scope.Retirement.ServingReceipt, ServingRevision: scope.Retirement.Basis.ServingRevision,
		Basis: scope.Retirement.Basis, Grant: scope.Retirement.Grant,
		Restart: &executionplan.PostgresReplicationInterruptedReplacementRestartScope{
			OriginalRetired: scope.OriginalRetired, OriginalRetiredRevision: scope.OriginalRetiredRevision,
			OriginalRetiredProof: scope.OriginalRetiredProof, Grant: scope.Grant,
		},
	}
	delivery, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
	if err != nil {
		t.Fatalf("restart scope could not encode: %v", err)
	}
	digest := interruptedRetirementReportDigest(
		t,
		delivery.GetScope(),
		actor,
		executionplan.PostgresReplicationInterruptedStartReport{ReadInput: true},
	)
	admitted, err := repository.AdmitInterruptedPostgresReplicationReplacementRestart(ctx, ref, store.revision, actor,
		session, retiredRevision, digest, at)
	if err != nil || admitted.Grant == nil || admitted.Grant.Replay != (inheritedRevision != 0) ||
		inheritedRevision != 0 && admitted.Grant.Revision != inheritedRevision {
		t.Fatalf("restart did not return the exact one-shot or historical grant: %v", err)
	}
	grant := *admitted.Grant
	if inheritedRevision == 0 {
		admission, err := executionplan.EncodePostgresReplicationInterruptedStartRequest(
			delivery.GetScope(), executionplan.PostgresReplicationInterruptedStartReport{AdmitRestart: true},
		)
		if err != nil {
			t.Fatal(err)
		}
		verifyPromotionTestReply(t, admission, actor, executionplan.PostgresReplicationBridgeRetirementResult{
			Revision: grant.Revision, ServingRecoveryReplacementRestartGrant: &grant,
		})
	}
	at = at.Add(time.Second)
	if grant.Replay && at.Before(grant.ExpiresAt) {
		at = grant.ExpiresAt
	}
	observed := executionplan.PostgresReplicationReplacementRestarted{
		GrantRevision: grant.Revision,
		Policy:        grant.Policy,
		Serving:       grant.OriginalGrant.Basis.Serving,
	}
	observed.Serving.ObservedAt = at
	commit := func(report executionplan.PostgresReplicationReplacementRestarted, sha string, now time.Time) (int64, workexecution.Input, error) {
		return repository.CommitInterruptedPostgresReplicationReplacementRestarted(
			ctx,
			ref,
			store.revision,
			actor,
			session,
			grant,
			report,
			sha,
			now,
		)
	}
	unknown := observed
	unknown.Policy = change.RestartPolicy{Name: "no"}
	if _, _, err := commit(unknown, digest, at); err == nil {
		t.Fatal("unobserved restart policy credited a historical operation")
	}
	before := store.revision
	reopenAt := grant.ExpiresAt.Add(time.Second)
	if reopenAt.Before(at) {
		reopenAt = at
	}
	replayed, err := repository.AdmitInterruptedPostgresReplicationReplacementRestart(ctx, ref, before, actor,
		session, retiredRevision, digest, reopenAt)
	if err != nil || replayed.Grant == nil || !replayed.Grant.Replay || replayed.Grant.Revision != grant.Revision ||
		store.revision != before {
		t.Fatalf("an unresolved policy operation was re-admitted: %v", err)
	}
	recorded, proof, err := commit(observed, digest, at)
	if err != nil || recorded <= grant.Revision || proof.Validate() != nil {
		t.Fatalf("exact same-boot policy change did not commit: %v", err)
	}
	report := executionplan.PostgresReplicationInterruptedStartReport{
		RestartGrant:         &grant,
		ReplacementRestarted: &observed,
	}
	if interruptedRetirementReportDigest(t, delivery.GetScope(), actor, report) != digest {
		t.Fatal("restart report lost exact admission scope")
	}
	request, err := executionplan.EncodePostgresReplicationInterruptedStartRequest(delivery.GetScope(), report)
	if err != nil {
		t.Fatal(err)
	}
	verifyPromotionTestReply(t, request, actor, executionplan.PostgresReplicationBridgeRetirementResult{
		Revision: recorded, Evidence: proof, ServingRecoveryReplacementRestarted: &observed,
	})
	if revision, evidence, err := commit(observed, digest, at.Add(time.Hour)); err != nil ||
		revision != recorded || evidence != proof || store.revision != recorded {
		t.Fatalf("lost policy receipt did not replay exactly: %v", err)
	}
	if _, _, err := commit(observed, strings.Repeat("a", 64), at); err == nil {
		t.Fatal("a different scope replayed policy receipt")
	}
	status, err := repository.ReadPostgresReplicationInterruption(ctx, ref, store.revision, actor, at)
	if err != nil || status.Phase != PostgresReplicationInterruptedPublication || status.ReceiptRevision != recorded ||
		status.ReceiptProof != proof || store.at(postgresReplicationPublicationKey(ref.WorkID), recorded) != nil {
		t.Fatalf("standard publication history did not reopen exact completed policy without releasing claims: %v", err)
	}
	verifyRecoveredPostgresReplicationPublication(t, store.mvccStore, ref, actor, proof, at)
}
