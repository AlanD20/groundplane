package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

const postgresReplicationServingRecoveryKind = "postgres-replication-serving-recovery"

type storedPostgresReplicationServingRecovery struct {
	Attempt          AttemptRef                             `json:"attempt"`
	Report           postgrescandidateaccess.ServingRequest `json:"report"`
	SwitchRevision   int64                                  `json:"switch_revision"`
	ExecutorRevision int64                                  `json:"executor_revision"`
	ScopeSHA256      string                                 `json:"scope_sha256"`
	RecordedAt       time.Time                              `json:"recorded_at"`
}

func postgresReplicationServingRecoveryKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-serving-recovery"
}

func (repository *Repository) CommitInterruptedPostgresReplicationVerifyServing(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	switchRevision int64,
	request postgrescandidateaccess.ServingRequest,
	scopeSHA256 string,
	at time.Time,
) (int64, change.Receipt, error) {
	var zero change.Receipt
	if len(session) == 0 || !recordcodec.IsCanonicalUTC(at) ||
		!validPostgresReplicationProtectedSetupDigest(scopeSHA256) ||
		switchRevision <= 0 ||
		request.Validate() != nil ||
		request.Replacement.Identity != actor {
		return 0, zero, invalidPostgresReplicationServingEndpoint()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return 0, zero, err
	}
	if loaded.state.Plan.Operation != change.ChangeRuntime {
		return 0, zero, invalidPostgresReplicationServingEndpoint()
	}
	if len(loaded.state.Cutover.Receipts) == 6 {
		return repository.replayInterruptedReplicationServingReceipt(ctx, ref, loaded, actor, session, switchRevision,
			request, scopeSHA256, at)
	}
	basis, err := repository.readInterruptedReplicationServingBasis(ctx, ref, revision, actor, at)
	if err != nil {
		return 0, zero, err
	}
	scope, token, err := repository.openReplicationServingToken(ctx, ref, basis, actor, request.Replacement, at)
	if err != nil {
		return 0, zero, err
	}
	if scope.Endpoint.SwitchRevision != switchRevision ||
		!validInterruptedReplicationServingRequest(scope, token, request, at) ||
		at.Sub(request.Observation.ObservedAt) > postgresReplicationWriterFencePreflightAge {
		return 0, zero, invalidPostgresReplicationServingEndpoint()
	}
	access, err := repository.readPostgresCandidateAccess(ctx, loaded.state.Plan, basis.consumers, revision)
	if err != nil {
		return 0, zero, err
	}
	defer access.Clear()
	proof, guards, err := repository.readInterruptedReplicationServingAccessProof(
		ctx,
		ref,
		loaded,
		access,
		request,
		switchRevision,
	)
	if err != nil || proof != basis.proofRevision {
		return 0, zero, invalidPostgresReplicationConsumerAccess()
	}
	scope.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		scope.Conditions,
		guards,
	)
	if err != nil {
		return 0, zero, err
	}
	return repository.commitInterruptedReplicationServingReceipt(
		ctx,
		ref,
		basis,
		scope,
		session,
		request,
		proof,
		scopeSHA256,
		at,
	)
}

func (repository *Repository) commitInterruptedReplicationServingReceipt(
	ctx context.Context,
	ref AttemptRef,
	basis interruptedReplicationServingBasis,
	scope InterruptedPostgresReplicationVerifyServing,
	session []keyvalue.Condition,
	request postgrescandidateaccess.ServingRequest,
	proofRevision int64,
	scopeSHA256 string,
	at time.Time,
) (int64, change.Receipt, error) {
	var zero change.Receipt
	loaded, effect := basis.loaded, *basis.cutover.Pending
	standard, err := environmentprojection.EncodeBackingPostgresRuntimeChangeServingWitness(
		loaded.view.Attempt.Attempt, scope.GrantRevision, proofRevision, request.Observation)
	if err != nil {
		return 0, zero, err
	}
	defer clear(standard)
	receipt := change.Receipt{
		Effect:                effect,
		Observed:              effect.Target,
		ObservedEndpointEpoch: effect.EndpointEpoch,
		Proof:                 evidence(standard, effect.Plan),
	}
	loaded.state.Cutover, err = basis.cutover.Acknowledge(loaded.state.Plan, receipt)
	if err != nil {
		return 0, zero, err
	}
	native, err := encode(
		receiptKind,
		storedReceipt{Attempt: ref, Report: Report{Receipt: receipt, GrantRevision: scope.GrantRevision}},
	)
	if err != nil {
		return 0, zero, err
	}
	defer clear(native)
	recovery, err := encode(postgresReplicationServingRecoveryKind, storedPostgresReplicationServingRecovery{
		Attempt: ref, Report: request, SwitchRevision: scope.Endpoint.SwitchRevision, ExecutorRevision: loaded.view.ExecutorRevision,
		ScopeSHA256: scopeSHA256, RecordedAt: at,
	})
	if err != nil {
		return 0, zero, err
	}
	transition, err := loaded.prepareTransition(effect, ReceiptKey(ref.WorkID, 6), native, 12, at, loaded.guards(ref))
	if err != nil {
		clear(recovery)
		return 0, zero, err
	}
	transition.Mutations = append(
		transition.Mutations,
		keyvalue.Mutation{
			Type:  keyvalue.MutationPut,
			Key:   postgresReplicationVerifiedServingKey(ref.WorkID),
			Value: append([]byte(nil), standard...),
		},
		keyvalue.Mutation{
			Type:  keyvalue.MutationPut,
			Key:   postgresReplicationServingRecoveryKey(ref.WorkID),
			Value: recovery,
		},
	)
	committed, err := repository.commitRecoveredPostgresEndpointTransition(ctx, transition, scope.Conditions, session,
		max(scope.Replacement.AuthorizationRevision, proofRevision))
	if err != nil {
		return 0, zero, err
	}
	return committed, receipt, nil
}

func (repository *Repository) readInterruptedReplicationServingAccessProof(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	access PostgresCandidateAccess,
	request postgrescandidateaccess.ServingRequest,
	switchRevision int64,
) (int64, []keyvalue.Condition, error) {
	revision := loaded.view.Work.ReadRevision
	key := postgresServingAccessProofKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return 0, nil, err
	}
	defer keyvalue.ClearValues(rows)
	if len(access.Consumers) == 0 {
		if rows[0] != nil {
			return 0, nil, invalidPostgresReplicationConsumerAccess()
		}
		return 0, append(access.Conditions, keyvalue.Condition{Key: key}), nil
	}
	proof, err := readCandidateCheckpoint[storedPostgresServingAccessProof](
		rows[0],
		key,
		request.GrantRevision,
		revision,
	)
	count := 0
	for _, credential := range access.Credentials {
		count += 1 + len(credential.Grants)
	}
	matrix := workexecution.Input{ID: proof.Review.ID, SHA256: proof.ChecksSHA256}
	process, processErr := postgresServingProcessDigest(request.Observation)
	if err != nil || processErr != nil || count == 0 || count != proof.CheckCount ||
		proof.Review.ID != loaded.state.Cutover.Plan.ID ||
		proof.Review.Validate() != nil ||
		matrix.Validate() != nil ||
		proof.EndpointProof != request.EndpointProof ||
		proof.ProcessSHA256 != process ||
		proof.ObservedAt.Before(request.Observation.PostmasterStartedAt) ||
		proof.ObservedAt.After(request.Observation.ObservedAt) {
		return 0, nil, invalidPostgresReplicationConsumerAccess()
	}
	proofRevision := rows[0].ModRevision
	guards := append(access.Conditions, keyvalue.Condition{Key: key, ModRevision: proofRevision})
	if proof.Replacement == (postgrescandidateaccess.ServingReplacement{}) {
		if !proof.ObservedAt.Before(loaded.view.Attempt.Attempt.Deadline) {
			return 0, nil, invalidPostgresReplicationConsumerAccess()
		}
		return proofRevision, guards, nil
	}
	owner := proof.Replacement.Identity
	if !historicalPromotionRecoveryActor(ref.Executor, request.Replacement.Identity, owner) {
		return 0, nil, invalidPostgresReplicationConsumerAccess()
	}
	tokenKey := postgresReplicationServingProbeKey(ref.WorkID, owner.Generation, false)
	token, err := repository.readExact(ctx, revision, tokenKey)
	if err != nil {
		return 0, nil, err
	}
	defer keyvalue.ClearValues(token)
	saved, err := openInterruptedReplicationServingProbe(
		token[0],
		tokenKey,
		revision,
		interruptedReplicationServingProbe{
			Forward: ref, Actor: owner, GrantRevision: request.GrantRevision, SwitchRevision: switchRevision, Endpoint: request.EndpointProof,
			Consumers: loaded.state.Plan.Consumers, Candidate: request.Observation.Candidate, AccessRequired: true,
		},
	)
	if err != nil || token[0].ModRevision != proof.Replacement.AuthorizationRevision ||
		token[0].ModRevision >= proofRevision ||
		!saved.ExpiresAt.Equal(proof.Replacement.ExpiresAt) ||
		saved.RecordedAt.Before(loaded.view.Attempt.Attempt.Deadline) ||
		proof.ObservedAt.Before(saved.RecordedAt) ||
		!proof.ObservedAt.Before(saved.ExpiresAt) {
		return 0, nil, invalidPostgresReplicationConsumerAccess()
	}
	return proofRevision, append(guards, keyvalue.Condition{Key: tokenKey, ModRevision: token[0].ModRevision}), nil
}

func (repository *Repository) replayInterruptedReplicationServingReceipt(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	switchRevision int64,
	request postgrescandidateaccess.ServingRequest,
	scopeSHA256 string,
	at time.Time,
) (int64, change.Receipt, error) {
	var zero change.Receipt
	executor, err := repository.readInterruptedManagedEndpointExecutor(ctx, ref, loaded, actor)
	if err != nil {
		return 0, zero, err
	}
	recovery, receipt, revision, guards, err := repository.readRecoveredPostgresReplicationVerifiedServing(
		ctx,
		ref,
		loaded,
		at,
	)
	if err != nil {
		return 0, zero, err
	}
	if recovery.Report != request || recovery.SwitchRevision != switchRevision || recovery.ScopeSHA256 != scopeSHA256 ||
		executor.ModRevision < recovery.ExecutorRevision {
		return 0, zero, invalidPostgresReplicationServingEndpoint()
	}
	guards, err = joinPostgresCredentialReadConditionsWithin(keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		guards, loaded.guards(ref), session, []keyvalue.Condition{executor})
	if err != nil {
		return 0, zero, err
	}
	if err := repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm); err != nil {
		return 0, zero, err
	}
	return revision, receipt, nil
}

func (repository *Repository) readRecoveredPostgresReplicationVerifiedServing(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	at time.Time,
) (storedPostgresReplicationServingRecovery, change.Receipt, int64, []keyvalue.Condition, error) {
	var zero storedPostgresReplicationServingRecovery
	var noReceipt change.Receipt
	revision := loaded.view.Work.ReadRevision
	if loaded.state.Plan.Operation != change.ChangeRuntime || len(loaded.state.Cutover.Receipts) != 6 {
		return zero, noReceipt, 0, nil, invalidPostgresReplicationServingEndpoint()
	}
	final, endpoint := loaded.state.Cutover.Receipts[5], loaded.state.Cutover.Receipts[4]
	standard, committed, history, err := readPostgresRestoreEvidence[storedPostgresReplicationServing](
		ctx,
		repository,
		ref,
		revision,
		final,
		postgresReplicationVerifiedServingKey(ref.WorkID),
		postgresReplicationVerifiedServingKind,
	)
	if err != nil {
		return zero, noReceipt, 0, nil, err
	}
	key, switchKey := postgresReplicationServingRecoveryKey(ref.WorkID), ReceiptKey(ref.WorkID, 5)
	rows, err := repository.readExact(ctx, revision, key, switchKey)
	if err != nil {
		return zero, noReceipt, 0, nil, err
	}
	defer keyvalue.ClearValues(rows)
	saved, err := decode[storedPostgresReplicationServingRecovery](
		postgresReplicationServingRecoveryKind,
		rows[0],
		key,
		revision,
	)
	probe := saved.Report
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != committed || rows[1] == nil ||
		rows[1].Version != 1 ||
		saved.Attempt != ref ||
		standard.Attempt != ref ||
		saved.SwitchRevision != rows[1].ModRevision ||
		saved.SwitchRevision <= 0 ||
		saved.SwitchRevision >= probe.GrantRevision ||
		probe.GrantRevision != standard.Request.GrantRevision ||
		probe.Observation != standard.Request.Observation ||
		probe.EndpointProof != endpoint.Proof ||
		probe.Replacement.AuthorizationRevision >= committed ||
		saved.ExecutorRevision <= 0 ||
		saved.ExecutorRevision >= committed ||
		standard.AccessProofRevision >= committed ||
		probe.Validate() != nil ||
		!validBridgeRetirementActor(ref.Executor, probe.Replacement.Identity, probe.Replacement.Identity) ||
		!validPostgresReplicationProtectedSetupDigest(saved.ScopeSHA256) ||
		!recordcodec.IsCanonicalUTC(saved.RecordedAt) ||
		saved.RecordedAt.After(at) ||
		!saved.RecordedAt.Before(probe.Replacement.ExpiresAt) ||
		saved.RecordedAt.Before(probe.Observation.ObservedAt) ||
		saved.RecordedAt.Sub(probe.Observation.ObservedAt) > postgresReplicationWriterFencePreflightAge {
		return zero, noReceipt, 0, nil, invalidPostgresReplicationServingEndpoint()
	}
	if loaded.stateRevision == committed && (loaded.view.Checkpoint.Record == nil ||
		!saved.RecordedAt.Equal(loaded.view.Checkpoint.Record.RecordedAt)) {
		return zero, noReceipt, 0, nil, invalidPostgresReplicationServingEndpoint()
	}
	history = append(history, keyvalue.Condition{Key: key, ModRevision: committed},
		keyvalue.Condition{Key: switchKey, ModRevision: saved.SwitchRevision})
	tokenGuards, err := repository.readHistoricalReplicationServingToken(
		ctx,
		ref,
		loaded,
		saved,
		standard.AccessProofRevision > 0,
	)
	if err != nil {
		return zero, noReceipt, 0, nil, err
	}
	candidate, endpointGuards, err := repository.readPostgresReplicationServingEndpoint(ctx, ref, revision, loaded, at)
	if err != nil || candidate != probe.Observation.Candidate {
		return zero, noReceipt, 0, nil, invalidPostgresReplicationServingEndpoint()
	}
	consumers, closure, err := repository.readPostgresReplicationConsumerAccess(ctx, ref, revision, loaded)
	if err != nil {
		return zero, noReceipt, 0, nil, err
	}
	access, err := repository.readPostgresCandidateAccess(ctx, loaded.state.Plan, consumers, revision)
	if err != nil {
		return zero, noReceipt, 0, nil, err
	}
	defer access.Clear()
	proof, accessGuards, err := repository.readInterruptedReplicationServingAccessProof(
		ctx,
		ref,
		loaded,
		access,
		probe,
		saved.SwitchRevision,
	)
	if err != nil || proof != standard.AccessProofRevision {
		return zero, noReceipt, 0, nil, invalidPostgresReplicationConsumerAccess()
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		history, tokenGuards, endpointGuards, accessGuards, []keyvalue.Condition{closure})
	return saved, final, committed, guards, err
}

func (repository *Repository) readHistoricalReplicationServingToken(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	saved storedPostgresReplicationServingRecovery,
	hasAccessProof bool,
) ([]keyvalue.Condition, error) {
	request, revision := saved.Report, loaded.view.Work.ReadRevision
	owner := request.Replacement.Identity
	initial, final := postgresReplicationServingProbeKey(ref.WorkID, owner.Generation, false),
		postgresReplicationServingProbeKey(ref.WorkID, owner.Generation, true)
	rows, err := repository.readExact(ctx, revision, initial, final)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	followup := rollbackOptionalRevision(rows[0]) != request.Replacement.AuthorizationRevision
	row, key := rows[0], initial
	if followup {
		row, key = rows[1], final
	}
	token, err := openInterruptedReplicationServingProbe(row, key, revision, interruptedReplicationServingProbe{
		Forward: ref, Actor: owner, GrantRevision: request.GrantRevision, SwitchRevision: saved.SwitchRevision, Endpoint: request.EndpointProof,
		Consumers: loaded.state.Plan.Consumers, Candidate: request.Observation.Candidate, AccessRequired: hasAccessProof && !followup,
	})
	if err != nil || followup && !hasAccessProof || row.ModRevision != request.Replacement.AuthorizationRevision ||
		!token.ExpiresAt.Equal(
			request.Replacement.ExpiresAt,
		) || token.RecordedAt.Before(loaded.view.Attempt.Attempt.Deadline) ||
		request.Observation.ObservedAt.Before(
			token.RecordedAt,
		) || !request.Observation.ObservedAt.Before(token.ExpiresAt) {
		return nil, invalidPostgresReplicationServingEndpoint()
	}
	return []keyvalue.Condition{{Key: key, ModRevision: row.ModRevision}}, nil
}
