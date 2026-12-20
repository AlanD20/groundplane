package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// MySQLFinalDataAuthority is the private step-three delivery. The caller must
// join the grant's conditions with the live authenticated Agent session.
type MySQLFinalDataAuthority struct {
	Grant       PreparedInstanceGrant
	Candidate   MySQLFenceCandidateAuthority
	FenceReport *agentpb.BackingChangeMySQLFenceReport
	FenceAck    *agentpb.BackingChangeMySQLFenceReceiptAck
}

func (repository *Repository) PrepareMySQLFinalDataGrant(ctx context.Context, ref AttemptRef, revision int64,
	at time.Time,
) (PreparedInstanceGrant, error) {
	authority, err := repository.loadMySQLFinalData(ctx, ref, revision, 0, at)
	return authority.Grant, err
}

func (repository *Repository) ReadMySQLFinalDataAuthority(
	ctx context.Context,
	ref AttemptRef,
	revision, grantRevision int64,
	at time.Time,
) (MySQLFinalDataAuthority, error) {
	if grantRevision <= 0 {
		return MySQLFinalDataAuthority{}, invalidMySQLFinalDataAuthority()
	}
	return repository.loadMySQLFinalData(ctx, ref, revision, grantRevision, at)
}

func (repository *Repository) loadMySQLFinalData(ctx context.Context, ref AttemptRef, revision, grantRevision int64,
	at time.Time,
) (MySQLFinalDataAuthority, error) {
	var zero MySQLFinalDataAuthority
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	plan, cutover := loaded.state.Plan, loaded.state.Cutover
	if plan.Mode != change.Direct || plan.Operation != change.RestoreInstance || len(cutover.Receipts) != 2 ||
		cutover.Pending != nil && (cutover.Pending.Step != change.VerifyFinalData || cutover.Pending.Sequence != 3) ||
		grantRevision > 0 && (cutover.Pending == nil || loaded.stateRevision != grantRevision) {
		return zero, invalidMySQLFinalDataAuthority()
	}
	authority, savedRevision, err := repository.readMySQLFinalDataBasis(ctx, ref, revision, loaded, at)
	if err != nil {
		return zero, err
	}
	candidate, fence := authority.Candidate, cutover.Receipts[1]
	grant, err := repository.PrepareInstanceGrant(ctx, ref, revision, 3, at)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err != nil {
			keyvalue.ClearMutationValues(grant.Change.Mutations)
		}
	}()
	if grant.Effect.Step != change.VerifyFinalData || grant.Effect.Sequence != 3 || grant.Effect.After != fence.Proof ||
		grant.Effect.FinalCommit != (workexecution.Input{}) || grant.Effect.Target != candidate.Verified.Observed ||
		grant.ReplayRevision != 0 && grant.ReplayRevision <= savedRevision ||
		grantRevision > 0 && (grant.ReplayRevision != grantRevision || len(grant.Change.Mutations) != 0) {
		err = invalidMySQLFinalDataAuthority()
		return zero, err
	}
	grant.Change.Conditions, err = JoinPostgresCredentialReadConditions(grant.Change.Conditions, candidate.Conditions)
	if err != nil {
		return zero, err
	}
	authority.Grant = grant
	return authority, nil
}

func (repository *Repository) readMySQLFinalDataBasis(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	at time.Time,
) (MySQLFinalDataAuthority, int64, error) {
	authority, fenceRevision, err := repository.readMySQLCommittedFenceBasis(ctx, ref, revision, loaded, at)
	if err != nil {
		return MySQLFinalDataAuthority{}, 0, err
	}
	if err := repository.bindMySQLFenceCandidateAccess(ctx, ref, revision, &authority.Candidate, at); err != nil {
		clearInterruptedPostgresServingInputs(authority.Candidate.Inputs)
		return MySQLFinalDataAuthority{}, 0, err
	}
	return authority, fenceRevision, nil
}

func (repository *Repository) readMySQLCommittedFenceBasis(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	at time.Time,
) (_ MySQLFinalDataAuthority, _ int64, resultErr error) {
	var zero MySQLFinalDataAuthority
	plan, cutover := loaded.state.Plan, loaded.state.Cutover
	fence := cutover.Receipts[1]
	saved, savedRevision, guards, err := readMySQLCommittedReceipt[storedMySQLFenceReceipt](
		ctx,
		repository,
		ref,
		revision,
		fence,
		mysqlFenceReceiptKey(ref.WorkID),
		mysqlFenceReceiptKind,
	)
	if err != nil {
		return zero, 0, err
	}
	if saved.Request.GrantRevision != guards[2].ModRevision {
		return zero, 0, invalidMySQLFinalDataAuthority()
	}
	attempt := loaded.view.Attempt.Attempt
	report, ack, err := reopenMySQLFinalDataFence(ref, attempt, fence, saved, savedRevision, at)
	if err != nil {
		return zero, 0, err
	}
	inputs, inputGuard, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, 0, err
	}
	defer func() {
		if resultErr != nil {
			clearInterruptedPostgresServingInputs(inputs)
		}
	}()
	runtime, prior, err := inputs.validate(plan, ref.Executor.HostID)
	if err != nil {
		return zero, 0, err
	}
	if !mySQLCommittedFenceMatchesPrior(prior, saved.Request) {
		return zero, 0, invalidMySQLFinalDataAuthority()
	}
	dormant, candidateGuards, err := repository.readMySQLFenceCandidate(
		ctx,
		ref,
		revision,
		loaded,
		inputGuard,
		runtime,
		prior,
		at,
	)
	if err != nil {
		return zero, 0, err
	}
	if prior.Absence != nil {
		if err := validateMySQLFenceAbsence(saved.Request.Absence, prior.Absence, dormant, reviewedMySQLFenceAttachIDs(inputs.Access)); err != nil {
			return zero, 0, err
		}
	}
	candidateGuards, err = keyvalue.MergeExactGuards(candidateGuards, guards)
	if err != nil {
		return zero, 0, err
	}
	candidate := MySQLFenceCandidateAuthority{Attempt: attempt, Plan: plan, Inputs: inputs, Fence: fence.Effect,
		FenceRevision: saved.Request.GrantRevision, FenceGranted: saved.GrantedAt, Verified: cutover.Receipts[0], Dormant: dormant,
		Conditions: candidateGuards}
	if err := repository.readMySQLFenceHistoricalCandidate(ctx, ref, revision, &candidate); err != nil {
		return zero, 0, err
	}
	return MySQLFinalDataAuthority{Candidate: candidate, FenceReport: report, FenceAck: ack}, savedRevision, nil
}

func reopenMySQLFinalDataFence(ref AttemptRef, attempt workexecution.Attempt, fence change.Receipt,
	saved storedMySQLFenceReceipt, savedRevision int64, at time.Time,
) (*agentpb.BackingChangeMySQLFenceReport, *agentpb.BackingChangeMySQLFenceReceiptAck, error) {
	request := saved.Request
	if saved.Attempt != ref || fence.Effect.Step != change.FenceOriginal || fence.Effect.Sequence != 2 ||
		fence.FinalCommit != (workexecution.Input{}) || saved.GrantedAt.IsZero() || attempt.StartedAt == nil ||
		saved.GrantedAt.Before(
			*attempt.StartedAt,
		) || request.ObservedAt.Before(saved.GrantedAt) || request.ObservedAt.After(at) ||
		(saved.Recovery == "" && !request.ObservedAt.Before(attempt.Deadline)) {
		return nil, nil, invalidMySQLFinalDataAuthority()
	}
	scope, err := executionplan.EncodeMySQLFenceCandidateRequest(attempt, fence.Effect, request.GrantRevision)
	if err != nil {
		return nil, nil, err
	}
	var report *agentpb.BackingChangeMySQLFenceReport
	if saved.Recovery != "" {
		report, err = openRetainedMySQLFenceReadback(attempt, saved, savedRevision)
	} else {
		report, err = executionplan.EncodeMySQLFenceReport(scope, executionplan.MySQLFenceObservation{
			ObservedAt: request.ObservedAt, Present: request.Present, Absence: request.Absence,
		})
	}
	if err != nil {
		return nil, nil, err
	}
	if !proto.Equal(report.GetScope(), scope) {
		return nil, nil, invalidMySQLFinalDataAuthority()
	}
	ack, err := executionplan.EncodeMySQLFenceReceiptAck(report, fence, savedRevision)
	if err != nil {
		return nil, nil, err
	}
	return report, ack, nil
}

func mySQLCommittedFenceMatchesPrior(
	prior executionplan.BackingInstancePriorProof,
	request MySQLFenceReceiptRequest,
) bool {
	if prior.Runtime != nil {
		return prior.Absence == nil && prior.Runtime.Target.Engine == change.MySQL && request.Absence == nil &&
			request.Present != nil && request.Present.ContainerID == prior.Runtime.Target.ContainerID &&
			request.Present.StartedAt.Equal(prior.Runtime.Target.StartedAt)
	}
	return prior.Absence != nil && request.Present == nil && request.Absence != nil
}

func invalidMySQLFinalDataAuthority() error {
	return conflict(
		"MySQL final data requires the authenticated original fence and the next committed Direct restore effect",
	)
}
