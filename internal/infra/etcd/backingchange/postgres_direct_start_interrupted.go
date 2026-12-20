package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type InterruptedDirectPostgresStartReport struct {
	Forward     workexecution.Attempt
	Replacement workexecution.Identity
	AdmittedAt  time.Time
	Original    executionplan.PostgresOriginalRecoveryFence
	Enabled     PostgresCandidateEnabledRequest
}

// Reopen the existing dispatch and fenced predecessor for readback by an
// authenticated same-host replacement.
func (repository *Repository) readInterruptedDirectPostgresStart(ctx context.Context, ref AttemptRef, loaded snapshot,
	replacement workexecution.Identity,
) (InterruptedPostgresOriginalRecoveryScope, error) {
	var zero InterruptedPostgresOriginalRecoveryScope
	if !interruptedDirectPostgresStartAuthorized(loaded) {
		return zero, invalidInterruptedDirectPostgresStart()
	}
	revision := loaded.view.Work.ReadRevision
	scope, err := repository.ReadInterruptedPostgresOriginalRecovery(ctx, ref, revision, replacement)
	if err != nil {
		return zero, err
	}
	keep := false
	defer func() {
		if !keep {
			clearInterruptedPostgresServingInputs(scope.Inputs)
		}
	}()
	policyIntent, policyReceipt := postgresOriginalRecoveryPolicyKeys(ref)
	keys := []string{postgresOriginalRecoveryRetirementGrantKey(ref), postgresOriginalRecoveryRetiredKey(ref),
		postgresOriginalRecoveryRestartKey(ref), postgresOriginalRecoveryRunningKey(ref),
		policyIntent, policyReceipt, postgresOriginalRecoveryPublicationKey(ref)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	for index, row := range rows {
		if row != nil {
			return zero, conflict("Direct PostgreSQL start readback found admitted original recovery activity")
		}
		scope.Conditions = append(scope.Conditions, keyvalue.Condition{Key: keys[index]})
	}
	keep = true
	return scope, nil
}

// PrepareInterruptedDirectPostgresStartedReceipt acknowledges only the
// existing Start. The resulting checkpoint carries no authority to restart,
// retire, or publish either runtime.
func (repository *Repository) PrepareInterruptedDirectPostgresStartedReceipt(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	report InterruptedDirectPostgresStartReport,
	at time.Time,
) (PreparedPostgresCandidateEnabled, error) {
	var zero PreparedPostgresCandidateEnabled
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	attempt, cutover := loaded.view.Attempt.Attempt, loaded.state.Cutover
	if !interruptedDirectPostgresStartAuthorized(loaded) || len(cutover.Receipts) < 3 ||
		!workexecution.SameAssignment(
			report.Forward,
			attempt,
		) || report.Forward.StartedAt == nil || attempt.StartedAt == nil ||
		!report.Forward.StartedAt.Equal(*attempt.StartedAt) {
		return zero, invalidInterruptedDirectPostgresStart()
	}
	request := report.Enabled
	request.Started.StartedAt, request.ObservedAt, at = request.Started.StartedAt.UTC(), request.ObservedAt.UTC(), at.UTC()
	if request.GrantRevision <= 0 || request.DispatchRevision <= request.GrantRevision ||
		request.Started.Validate() != nil ||
		!recordcodec.IsCanonicalUTC(report.AdmittedAt) ||
		request.Started.StartedAt.Before(report.AdmittedAt) ||
		!request.Started.StartedAt.Before(attempt.Deadline) ||
		!request.Started.StartedAt.After(report.Original.FinishedAt) ||
		!recordcodec.IsCanonicalUTC(request.ObservedAt) ||
		request.ObservedAt.Before(request.Started.StartedAt) ||
		!recordcodec.IsCanonicalUTC(at) ||
		request.ObservedAt.After(at) {
		return zero, invalidInterruptedDirectPostgresStart()
	}
	finalData := cutover.Receipts[2]
	record := storedPostgresCandidateEnabled{Attempt: ref, Request: request, FinalDataProof: finalData.Proof}
	if len(cutover.Receipts) >= 4 {
		return repository.replayInterruptedDirectPostgresStart(ctx, ref, loaded, report, record)
	}
	scope, err := repository.readInterruptedDirectPostgresStart(ctx, ref, loaded, report.Replacement)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	stopped := scope.FencedOriginal
	original := executionplan.PostgresOriginalRecoveryFence{
		ContainerID: stopped.ContainerID,
		StartedAt:   stopped.StartedAt,
		FinishedAt:  stopped.FinishedAt,
		Data:        stopped.Storage,
	}
	if request.GrantRevision != scope.EnableGrantRevision || request.DispatchRevision != scope.StartDispatchRevision ||
		!report.AdmittedAt.Equal(
			scope.DispatchAdmittedAt,
		) || report.Original != original || request.Started.Prepared != scope.Candidate ||
		at.Sub(request.ObservedAt) > postgresRollbackPreflightAge ||
		validatePostgresCandidateConsumerNetwork(
			request.Started,
			executionplan.BackingInstancePriorProof{Runtime: &scope.Original},
		) != nil {
		return zero, invalidInterruptedDirectPostgresStart()
	}
	key := postgresCandidateEnabledKey(ref.WorkID)
	raw, err := encode(postgresCandidateEnabledKind, record)
	if err != nil {
		return zero, err
	}
	effect := *scope.Cutover.Pending
	receipt := change.Receipt{Effect: effect, Observed: effect.Target, Proof: evidence(raw, effect.Plan)}
	loaded.state.Cutover, err = scope.Cutover.Acknowledge(scope.Plan, receipt)
	if err != nil {
		clear(raw)
		return zero, err
	}
	recorded, err := encode(
		receiptKind,
		storedReceipt{Attempt: ref, Report: Report{Receipt: receipt, GrantRevision: scope.EnableGrantRevision}},
	)
	if err != nil {
		clear(raw)
		return zero, err
	}
	defer clear(recorded)
	transition, err := loaded.prepareTransition(
		effect,
		ReceiptKey(ref.WorkID, effect.Sequence),
		recorded,
		2*effect.Sequence,
		at,
		scope.Conditions,
	)
	if err != nil {
		clear(raw)
		return zero, err
	}
	transition.Mutations = append(
		transition.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: raw},
	)
	return PreparedPostgresCandidateEnabled{PreparedReceipt: PreparedReceipt{Change: transition}, Receipt: receipt}, nil
}

func interruptedDirectPostgresStartAuthorized(loaded snapshot) bool {
	view, plan := loaded.view, loaded.state.Plan
	return !view.CurrentExecutor && view.ActiveAttempt && view.Work.Task.Task.Stop == nil &&
		!view.Work.Item.Item.ForwardRevoked &&
		view.Work.Item.Item.Phase == workexecution.Running &&
		view.Attempt.Attempt.FinishedAt == nil &&
		plan.Mode == change.Direct &&
		plan.Operation == change.ReplaceWithDatabase &&
		plan.PriorRuntime != nil
}

func (repository *Repository) replayInterruptedDirectPostgresStart(ctx context.Context, ref AttemptRef, loaded snapshot,
	report InterruptedDirectPostgresStartReport, record storedPostgresCandidateEnabled,
) (PreparedPostgresCandidateEnabled, error) {
	var zero PreparedPostgresCandidateEnabled
	cutover, revision := loaded.state.Cutover, loaded.view.Work.ReadRevision
	dispatch, fence, dispatchGuards, err := repository.readInterruptedDirectPostgresDispatch(
		ctx,
		ref,
		loaded,
		report.Replacement,
		record.Request,
	)
	if err != nil || !dispatch.AdmittedAt.Equal(report.AdmittedAt) || fence != report.Original {
		return zero, invalidInterruptedDirectPostgresStart()
	}
	receipt := cutover.Receipts[3]
	saved, recorded, receiptGuards, err := readPostgresRestoreEvidence[storedPostgresCandidateEnabled](
		ctx,
		repository,
		ref,
		revision,
		receipt,
		postgresCandidateEnabledKey(ref.WorkID),
		postgresCandidateEnabledKind,
	)
	if err != nil || receipt.Effect.Step != change.EnableCandidate || saved != record ||
		recorded <= record.Request.DispatchRevision {
		return zero, invalidInterruptedDirectPostgresStart()
	}
	guards, err := JoinPostgresCredentialReadConditions(loaded.guards(ref), dispatchGuards, receiptGuards)
	if err != nil {
		return zero, err
	}
	return PreparedPostgresCandidateEnabled{
		PreparedReceipt: PreparedReceipt{Change: workqueue.Change{Conditions: guards},
			ReplayRevision: recorded},
		Receipt: receipt,
	}, nil
}

func invalidInterruptedDirectPostgresStart() error {
	return conflict("Direct PostgreSQL start readback requires the exact admitted candidate boot and original fence")
}
