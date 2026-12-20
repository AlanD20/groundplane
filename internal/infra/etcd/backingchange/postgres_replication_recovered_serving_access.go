package backingchange

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (repository *Repository) ReadInterruptedPostgresReplicationVerifyServing(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
) (InterruptedPostgresReplicationVerifyServing, error) {
	basis, err := repository.readInterruptedReplicationServingBasis(ctx, ref, revision, actor, at)
	if err != nil {
		return InterruptedPostgresReplicationVerifyServing{}, err
	}
	scope, _, err := repository.openReplicationServingToken(
		ctx,
		ref,
		basis,
		actor,
		postgrescandidateaccess.ServingReplacement{},
		at,
	)
	return scope, err
}

func (repository *Repository) ReadInterruptedPostgresReplicationVerifyServingForRequest(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	replacement postgrescandidateaccess.ServingReplacement,
	at time.Time,
) (InterruptedPostgresReplicationVerifyServing, error) {
	basis, err := repository.readInterruptedReplicationServingBasis(ctx, ref, revision, actor, at)
	if err != nil {
		return InterruptedPostgresReplicationVerifyServing{}, err
	}
	scope, _, err := repository.openReplicationServingToken(ctx, ref, basis, actor, replacement, at)
	return scope, err
}

func (repository *Repository) openReplicationServingToken(
	ctx context.Context,
	ref AttemptRef,
	basis interruptedReplicationServingBasis,
	actor workexecution.Identity,
	replacement postgrescandidateaccess.ServingReplacement,
	at time.Time,
) (InterruptedPostgresReplicationVerifyServing, interruptedReplicationServingProbe, error) {
	var zero InterruptedPostgresReplicationVerifyServing
	var noProbe interruptedReplicationServingProbe
	initial, final := postgresReplicationServingProbeKey(ref.WorkID, actor.Generation, false),
		postgresReplicationServingProbeKey(ref.WorkID, actor.Generation, true)
	revision := basis.loaded.view.Work.ReadRevision
	rows, err := repository.readExact(ctx, revision, initial, final)
	if err != nil {
		return zero, noProbe, err
	}
	defer keyvalue.ClearValues(rows)
	afterAccess := basis.proofRevision > 0
	if replacement != (postgrescandidateaccess.ServingReplacement{}) {
		if replacement.Identity != actor {
			return zero, noProbe, invalidPostgresReplicationServingEndpoint()
		}
		afterAccess = rollbackOptionalRevision(rows[0]) != replacement.AuthorizationRevision
	}
	row, key := rows[0], initial
	if afterAccess {
		if basis.proofRevision <= 0 {
			return zero, noProbe, invalidPostgresReplicationServingEndpoint()
		}
		row, key = rows[1], final
	}
	saved, err := openInterruptedReplicationServingProbe(row, key, revision, basis.probe(ref, actor, afterAccess))
	if err != nil || at.Before(saved.RecordedAt) || !at.Before(saved.ExpiresAt) ||
		saved.RecordedAt.Before(basis.GrantRecordedAt) ||
		saved.RecordedAt.Before(basis.Forward.Deadline) {
		return zero, noProbe, invalidPostgresReplicationServingEndpoint()
	}
	token := postgrescandidateaccess.ServingReplacement{
		Identity:              actor,
		AuthorizationRevision: row.ModRevision,
		ExpiresAt:             saved.ExpiresAt,
	}
	if replacement != (postgrescandidateaccess.ServingReplacement{}) && replacement != token {
		return zero, noProbe, invalidPostgresReplicationServingEndpoint()
	}
	result := basis.InterruptedPostgresReplicationVerifyServing
	result.Replacement, result.AccessProbeRequired = token, saved.AccessRequired
	result.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		result.Conditions,
		[]keyvalue.Condition{{Key: key, ModRevision: row.ModRevision}},
	)
	return result, saved, err
}

func (repository *Repository) prepareInterruptedReplicationServingCredentials(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	request postgrescandidateaccess.ServingRequest,
	actor workexecution.Identity,
	at time.Time,
	allowCommittedProof bool,
) (PostgresServingCredentialAuthority, error) {
	var zero PostgresServingCredentialAuthority
	basis, err := repository.readInterruptedReplicationServingBasis(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	scope, token, err := repository.openReplicationServingToken(ctx, ref, basis, actor, request.Replacement, at)
	if err != nil {
		return zero, err
	}
	if !scope.AccessProbeRequired || (!allowCommittedProof && basis.proofRevision != 0) ||
		!validInterruptedReplicationServingRequest(scope, token, request, at) {
		return zero, invalidPostgresReplicationConsumerAccess()
	}
	access, err := repository.readPostgresCandidateAccess(ctx, basis.loaded.state.Plan, basis.consumers, revision)
	if err != nil {
		return zero, err
	}
	access.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		scope.Conditions,
		access.Conditions,
	)
	if err != nil {
		access.Clear()
		return zero, err
	}
	access.Attempt, access.Effect, access.GrantRevision = basis.Forward, *basis.cutover.Pending, scope.GrantRevision
	return PostgresServingCredentialAuthority{
		Candidate: PostgresCandidateCredentialAuthority{Plan: basis.loaded.state.Plan, Access: access},
		Request:   request,
	}, nil
}

func validInterruptedReplicationServingRequest(
	scope InterruptedPostgresReplicationVerifyServing,
	token interruptedReplicationServingProbe,
	request postgrescandidateaccess.ServingRequest,
	at time.Time,
) bool {
	return request.Validate() == nil && request.GrantRevision == scope.GrantRevision &&
		request.EndpointProof == scope.Endpoint.Switch.Proof &&
		request.Replacement == scope.Replacement &&
		request.Observation.Candidate == scope.Candidate &&
		!request.Observation.ObservedAt.Before(token.RecordedAt) &&
		!request.Observation.ObservedAt.After(at)
}

// ConfirmInterruptedPostgresReplicationServingAccess uses the bounded read
// lane for the complete protected replication history and consumer closure.
func (repository *Repository) ConfirmInterruptedPostgresReplicationServingAccess(ctx context.Context,
	conditions []keyvalue.Condition,
) error {
	return repository.confirmGrantReplay(ctx, conditions, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm)
}

// CommitInterruptedPostgresReplicationServingAccessProof permits only the
// typed immutable serving proof prepared by the existing credential flow.
func (repository *Repository) CommitInterruptedPostgresReplicationServingAccessProof(ctx context.Context,
	transaction workqueue.Change,
) (keyvalue.TransactionResult, error) {
	var zero keyvalue.TransactionResult
	if len(transaction.Mutations) != 1 {
		return zero, invalidPostgresReplicationConsumerAccess()
	}
	mutation := transaction.Mutations[0]
	stem := strings.TrimPrefix(mutation.Key, "/v1/runtime/backing-change/")
	workID, _, _ := strings.Cut(stem, "/")
	var proof storedPostgresServingAccessProof
	if mutation.Type != keyvalue.MutationPut || ids.Validate(ids.KindWorkItem, workID) != nil ||
		mutation.Key != postgresServingAccessProofKey(workID) || json.Unmarshal(mutation.Value, &proof) != nil ||
		proof.Replacement.Identity.Validate() != nil || proof.Replacement.Identity.Executor != workexecution.Agent ||
		proof.Replacement.AuthorizationRevision <= 0 || !recordcodec.IsCanonicalUTC(proof.Replacement.ExpiresAt) ||
		!recordcodec.IsCanonicalUTC(proof.ObservedAt) || !proof.ObservedAt.Before(proof.Replacement.ExpiresAt) ||
		proof.EndpointProof.Validate() != nil || proof.Review.Validate() != nil || proof.CheckCount <= 0 ||
		!recordcodec.ValidSHA256(proof.ProcessSHA256) || !recordcodec.ValidSHA256(proof.ChecksSHA256) ||
		!guardArmsVerifyServingProbe(transaction.Conditions, workID, proof.Replacement) {
		return zero, invalidPostgresReplicationConsumerAccess()
	}
	return repository.commitPostgresServingPublication(ctx, transaction, nil)
}

func guardArmsVerifyServingProbe(
	conditions []keyvalue.Condition,
	workID string,
	replacement postgrescandidateaccess.ServingReplacement,
) bool {
	proofKey, probeKey := postgresServingAccessProofKey(
		workID,
	), postgresReplicationServingProbeKey(
		workID,
		replacement.Identity.Generation,
		false,
	)
	grantKey, receiptKey := GrantKey(workID, 6), ReceiptKey(workID, 6)
	var absent, probe, grant, unsettled bool
	for _, condition := range conditions {
		absent = absent || condition == (keyvalue.Condition{Key: proofKey})
		probe = probe ||
			condition == (keyvalue.Condition{Key: probeKey, ModRevision: replacement.AuthorizationRevision})
		unsettled = unsettled || condition == (keyvalue.Condition{Key: receiptKey})
		grant = grant || condition.Key == grantKey && !condition.Prefix && condition.ModRevision > 0 &&
			condition.ModRevision < replacement.AuthorizationRevision
	}
	return absent && probe && grant && unsettled
}
