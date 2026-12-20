package backingchange

import (
	"context"
	"encoding/hex"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (repository *Repository) readMySQLConnectedRetention(
	ctx context.Context,
	revision int64,
	state storedState,
	stateRevision int64,
	inputs InstanceInputs,
	prior executionplan.BackingInstancePriorProof,
	candidate executionplan.DormantBackingCandidate,
	fence storedMySQLFenceReceipt,
	fenceRevision int64,
) (*mysqlRetainedConnectedLineage, []keyvalue.Condition, error) {
	ref, plan, progress := *state.Attempt, state.Plan, state.Cutover
	terminal, err := repository.readMySQLTerminalServing(ctx, ref, revision, stateRevision, state, inputs)
	if err != nil {
		return nil, nil, err
	}
	startReceipt, finalReceipt := progress.Receipts[3], progress.Receipts[2]
	started, startRevision, startGuards, err := readMySQLCommittedReceipt[storedMySQLCandidateEnabled](
		ctx,
		repository,
		ref,
		revision,
		startReceipt,
		mysqlCandidateEnabledKey(ref.WorkID),
		mysqlCandidateEnabledKind,
	)
	if err != nil {
		return nil, nil, err
	}
	final, finalRevision, finalGuards, err := readMySQLCommittedReceipt[storedMySQLFinalData](
		ctx,
		repository,
		ref,
		revision,
		finalReceipt,
		mysqlFinalDataKey(ref.WorkID),
		mysqlFinalDataKind,
	)
	if err != nil {
		return nil, nil, err
	}
	request := started.Request
	finalData := request.Started.Prepared
	if !matchesMySQLDirectEndpointRequest(terminal.Endpoint.Request, plan, MySQLCandidateEnabledEvidence{
		Receipt: startReceipt, Request: request, Revision: startRevision,
	}) || started.Attempt != ref || validateMySQLCandidateEnabledRequest(request) != nil ||
		request.Grant != startReceipt.Effect || request.GrantRevision != startGuards[2].ModRevision ||
		started.FinalDataProof != finalReceipt.Proof || request.Grant.After != finalReceipt.Proof ||
		final.Request.GrantRevision != finalGuards[2].ModRevision || final.Request.GrantRevision <= fenceRevision ||
		request.GrantRevision <= finalRevision || request.DispatchRevision >= startRevision || finalData != final.Request.Observation ||
		finalData.Candidate != candidate || validateMySQLStartedNetwork(request.Started, prior) != nil ||
		!validMySQLEnableWitness(plan, progress, ref, final, fence, request.Started.StartedAt) {
		return nil, nil, invalidMySQLRetention()
	}
	dispatch, err := repository.readMySQLStartedDispatch(ctx, ref, revision, started)
	if err != nil {
		return nil, nil, err
	}
	var target change.FenceTarget
	var storage change.MySQLFenceStorage
	if prior.Runtime != nil {
		target, storage = prior.Runtime.Target, fence.Request.Present.Storage
	}
	actions, err := repository.readMySQLFenceActions(ctx, ref, revision, fence.Request.GrantRevision, target, storage)
	if err != nil {
		return nil, nil, err
	}
	if actions.disabledRevision != fence.DisabledRevision || actions.shutdownRevision != fence.ShutdownRevision ||
		actions.shutdownRevision >= fenceRevision || fence.GrantedAt.IsZero() || fence.Request.ObservedAt.Before(fence.GrantedAt) {
		return nil, nil, invalidMySQLRetention()
	}
	if err := validateMySQLFenceObservation(fence.Request, prior, candidate, actions, fence.GrantedAt, reviewedMySQLFenceAttachIDs(inputs.Access)); err != nil {
		return nil, nil, err
	}
	lineage, candidateAccessGuard, err := repository.readMySQLRetainedAccessLineage(
		ctx,
		ref,
		revision,
		state,
		terminal,
		request.Started,
		fenceRevision,
	)
	if err != nil {
		return nil, nil, err
	}
	guards, err := JoinPostgresCredentialReadConditions(
		terminal.Conditions,
		startGuards,
		finalGuards,
		actions.conditions,
		[]keyvalue.Condition{dispatch, candidateAccessGuard},
	)
	if err != nil {
		return nil, nil, err
	}
	return &lineage, guards, nil
}

func (repository *Repository) readMySQLRetainedAccessLineage(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	state storedState,
	terminal mysqlTerminalServingEvidence,
	started MySQLStartedCandidateObservation,
	fenceRevision int64,
) (mysqlRetainedConnectedLineage, keyvalue.Condition, error) {
	access, err := repository.readMySQLHistoricalAccess(ctx, ref, revision, state, terminal, started, fenceRevision)
	if err != nil {
		return mysqlRetainedConnectedLineage{}, keyvalue.Condition{}, err
	}
	return mysqlRetainedConnectedLineage{
		Consumers: state.Plan.Consumers,
		Access:    access.Proof,
		Started:   started,
	}, access.Candidate, nil
}

type mysqlHistoricalAccess struct {
	Proof       workexecution.Input
	Candidate   keyvalue.Condition
	Certificate [32]byte
}

func (repository *Repository) readMySQLHistoricalAccess(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	state storedState,
	terminal mysqlTerminalServingEvidence,
	started MySQLStartedCandidateObservation,
	fenceRevision int64,
) (mysqlHistoricalAccess, error) {
	var zero mysqlHistoricalAccess
	scope, plan := terminal.Report, state.Plan
	accessKey, candidateKey := terminal.AccessGuard.Key, mysqlInstanceAccessProofKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, accessKey, candidateKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	serving, err := decode[storedMySQLServingAccess](mysqlServingAccessKind, rows[0], accessKey, revision)
	if err != nil || rows[0].ModRevision != scope.AccessProofRevision || serving.CandidateAccess >= fenceRevision {
		return zero, invalidMySQLRetention()
	}
	private, err := decode[storedMySQLInstanceAccessProof](
		mysqlInstanceAccessProofKind,
		rows[1],
		candidateKey,
		revision,
	)
	if err != nil || rows[1].Version != 1 || rows[1].ModRevision != serving.CandidateAccess ||
		private.Basis.Attempt != ref || private.Basis.LoaderRevision >= serving.CandidateAccess ||
		private.Basis.RuntimeInput != plan.CandidateInput || private.Basis.Artifact != *plan.RestoreArtifact ||
		private.Basis.Consumers != plan.Consumers || private.Proof.Consumers != plan.Consumers ||
		private.Proof.ConsumerCount != serving.ConsumerCount || private.Proof.CredentialsVerified != serving.CredentialCount ||
		private.Proof.Review != serving.Review || private.Proof.CertificateSHA256 != serving.CertificateSHA256 ||
		private.Observation.ServerUUID != started.Prepared.Storage.ServerUUID ||
		private.Observation.LocalImageID != started.Prepared.Candidate.LocalImageID ||
		private.Observation.CatalogSHA256 != hex.EncodeToString(started.Prepared.CatalogSHA256[:]) {
		return zero, invalidMySQLRetention()
	}
	return mysqlHistoricalAccess{Proof: evidence(rows[0].Value, state.Cutover.Plan),
		Candidate:   keyvalue.Condition{Key: candidateKey, ModRevision: rows[1].ModRevision},
		Certificate: serving.CertificateSHA256}, nil
}
