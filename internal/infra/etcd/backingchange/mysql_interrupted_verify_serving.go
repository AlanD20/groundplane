package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type InterruptedMySQLVerifyServing struct {
	Forward          workexecution.Attempt
	Replacement      workexecution.Identity
	GrantRevision    int64
	GrantAt          time.Time
	EndpointRevision int64
	Assignment       *agentpb.BackingChangeAssignment
	Conditions       []keyvalue.Condition
}

func (inspection *InterruptedMySQLVerifyServing) Clear() {
	if assignment := inspection.Assignment; assignment != nil {
		clear(assignment.GetRestoreArtifact())
		clear(assignment.GetRuntimeInput())
		clear(assignment.GetPriorRuntimeInput())
		clear(assignment.GetPriorAbsenceInput())
		inspection.Assignment = nil
	}
}

type interruptedMySQLVerifyServingBasis struct {
	loaded     snapshot
	transcript interruptedMySQLStartedTranscript
	endpoint   MySQLDirectEndpointEvidence
	conditions []keyvalue.Condition
}

// PrepareInterruptedMySQLVerifyServingGrant advances only the closed read-only
// serving check. Neither the grant nor its replay authorizes credentials.
func (repository *Repository) PrepareInterruptedMySQLVerifyServingGrant(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
) (PreparedInstanceGrant, error) {
	basis, err := repository.readInterruptedMySQLVerifyServingBasis(ctx, ref, revision, replacement, at)
	if err != nil || basis.endpoint.Revision == 0 {
		return PreparedInstanceGrant{}, err
	}
	defer clearInterruptedPostgresServingInputs(basis.transcript.inputs)
	prepared, err := prepareInterruptedMySQLVerifyServingGrant(ref, basis, at)
	return PreparedInstanceGrant{PreparedGrant: prepared}, err
}

func prepareInterruptedMySQLVerifyServingGrant(
	ref AttemptRef,
	basis interruptedMySQLVerifyServingBasis,
	at time.Time,
) (PreparedGrant, error) {
	loaded := basis.loaded
	cutover := loaded.state.Cutover
	if cutover.Pending != nil {
		return PreparedGrant{Effect: *cutover.Pending, ReplayRevision: loaded.stateRevision,
			Change: workqueue.Change{Conditions: basis.conditions}}, nil
	}
	next, err := cutover.Begin(loaded.state.Plan)
	if err != nil || next.Pending == nil || !matchesMySQLVerifyServingEffect(*next.Pending, basis.endpoint.Receipt) {
		return PreparedGrant{}, invalidInterruptedMySQLVerifyServing()
	}
	effect := *next.Pending
	raw, err := encode(grantKind, storedGrant{Attempt: ref, Effect: effect})
	if err != nil {
		return PreparedGrant{}, err
	}
	defer clear(raw)
	loaded.state.Cutover = next
	prepared, err := loaded.prepareTransition(
		effect,
		GrantKey(ref.WorkID, effect.Sequence),
		raw,
		11,
		at,
		basis.conditions,
	)
	if err != nil {
		return PreparedGrant{}, err
	}
	return PreparedGrant{Effect: effect, Change: prepared}, nil
}

// ReadInterruptedMySQLVerifyServing returns only the original pending grant
// and its historical assignment. The Controller separately fences delivery
// and authenticates any later credential request.
func (repository *Repository) ReadInterruptedMySQLVerifyServing(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, at time.Time,
) (InterruptedMySQLVerifyServing, error) {
	basis, err := repository.readInterruptedMySQLVerifyServingBasis(ctx, ref, revision, replacement, at)
	if err != nil || basis.endpoint.Revision == 0 {
		return InterruptedMySQLVerifyServing{}, err
	}
	keep := false
	defer func() {
		if !keep {
			clearInterruptedPostgresServingInputs(basis.transcript.inputs)
		}
	}()
	loaded := basis.loaded
	if loaded.state.Cutover.Pending == nil {
		return InterruptedMySQLVerifyServing{}, nil
	}
	attempt := loaded.view.Attempt.Attempt
	assignment, err := encodeInterruptedMySQLStartedAssignment(loaded, basis.transcript, at)
	if err != nil {
		return InterruptedMySQLVerifyServing{}, err
	}
	report, err := encodeRetainedMySQLEndpointReport(
		attempt,
		basis.endpoint,
		assignment.GetVerifiedMysqlStarted().GetReport(),
	)
	if err != nil {
		return InterruptedMySQLVerifyServing{}, err
	}
	ack, err := executionplan.EncodeMySQLDirectEndpointAck(report, basis.endpoint.Receipt, basis.endpoint.Revision)
	if err != nil {
		return InterruptedMySQLVerifyServing{}, err
	}
	assignment.VerifiedMysqlEndpoint = &agentpb.BackingChangeMySQLCommittedEndpoint{Report: report, Ack: ack}
	if _, err := executionplan.OpenBackingChangeAssignment(assignment, ref.Executor); err != nil {
		return InterruptedMySQLVerifyServing{}, err
	}
	keep = true
	return InterruptedMySQLVerifyServing{
		Forward:          attempt,
		Replacement:      replacement,
		GrantRevision:    loaded.stateRevision,
		GrantAt:          loaded.view.Checkpoint.Record.RecordedAt,
		EndpointRevision: basis.endpoint.Revision,
		Assignment:       assignment,
		Conditions:       basis.conditions,
	}, nil
}

func (repository *Repository) readInterruptedMySQLVerifyServingBasis(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
) (_ interruptedMySQLVerifyServingBasis, resultErr error) {
	var zero interruptedMySQLVerifyServingBasis
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view, plan, cutover := loaded.view, loaded.state.Plan, loaded.state.Cutover
	if plan.Mode != change.Direct || plan.Operation != change.RestoreInstance || len(cutover.Receipts) != 5 ||
		cutover.Pending != nil && (cutover.Pending.Step != change.VerifyServing || cutover.Pending.Sequence != 6) {
		return zero, nil
	}
	identified, _, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	runtime, prior, err := identified.validate(plan, ref.Executor.HostID)
	clearInterruptedPostgresServingInputs(identified)
	if err != nil {
		return zero, err
	}
	if runtime.GetMysqlRestoreTool() == nil {
		return zero, nil
	}
	attempt, checkpoint := view.Attempt.Attempt, view.Checkpoint
	expectedCheckpoint := uint64(10)
	if cutover.Pending != nil {
		expectedCheckpoint = 11
	}
	if view.CurrentExecutor || !view.ActiveAttempt || view.Work.Item.Item.Phase != workexecution.Running ||
		view.Work.Task.Task.Stop != nil ||
		view.Work.Item.Item.ForwardRevoked ||
		attempt.StartedAt == nil ||
		attempt.FinishedAt != nil ||
		checkpoint.Record == nil ||
		checkpoint.Record.Sequence != expectedCheckpoint ||
		checkpoint.Revision != loaded.stateRevision ||
		checkpoint.Record.RecordedAt.Before(*attempt.StartedAt) ||
		at.Before(checkpoint.Record.RecordedAt) ||
		replacement.Validate() != nil ||
		replacement.Executor != workexecution.Agent ||
		replacement.HostID != ref.Executor.HostID ||
		replacement.Generation <= ref.Executor.Generation {
		return zero, invalidInterruptedMySQLVerifyServing()
	}
	executor, err := repository.readInterruptedMySQLServingExecutor(ctx, revision, view.ExecutorRevision, replacement)
	if err != nil {
		return zero, err
	}
	started, process, err := repository.readMySQLHistoricalCandidateEnabled(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	if validateMySQLStartedNetwork(started.Request.Started, prior) != nil {
		return zero, invalidInterruptedMySQLVerifyServing()
	}
	endpoint, err := repository.readMySQLDirectEndpointFromStart(ctx, ref, revision, loaded, started)
	if err != nil {
		return zero, err
	}
	if endpoint.Request.ObservedAt.After(checkpoint.Record.RecordedAt) {
		return zero, invalidInterruptedMySQLVerifyServing()
	}
	transcript, err := repository.readInterruptedMySQLStartedTranscript(ctx, ref, loaded, started, process)
	if err != nil {
		return zero, err
	}
	defer func() {
		if resultErr != nil {
			clearInterruptedPostgresServingInputs(transcript.inputs)
		}
	}()
	grant, err := repository.readInterruptedMySQLVerifyServingGuards(ctx, ref, loaded, endpoint, transcript, at)
	if err != nil {
		return zero, err
	}
	claims, err := repository.readPostgresCleanupResourceClaims(ctx, view.Work)
	if err != nil {
		return zero, err
	}
	guards, err := JoinPostgresCredentialReadConditions(loaded.guards(ref), []keyvalue.Condition{executor},
		grant, transcript.conditions, endpoint.Conditions, claims)
	if err != nil {
		return zero, err
	}
	guards, err = repository.readInstanceOwnerGuards(ctx, loaded, guards)
	if err != nil {
		return zero, err
	}
	return interruptedMySQLVerifyServingBasis{
		loaded:     loaded,
		transcript: transcript,
		endpoint:   endpoint,
		conditions: guards,
	}, nil
}

func (repository *Repository) readInterruptedMySQLVerifyServingGuards(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	endpoint MySQLDirectEndpointEvidence,
	transcript interruptedMySQLStartedTranscript,
	at time.Time,
) ([]keyvalue.Condition, error) {
	workID, revision := ref.WorkID, loaded.view.Work.ReadRevision
	pending := loaded.state.Cutover.Pending
	grantKey, accessKey := GrantKey(workID, 6), mysqlServingAccessKey(workID)
	keys := []string{grantKey, accessKey, ReceiptKey(workID, 6), mysqlVerifyServingKey(workID),
		mysqlServingPublicationKey(workID), PostgresServingPublicationKey(workID)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	var guards []keyvalue.Condition
	if pending == nil {
		if endpoint.Revision != loaded.stateRevision || rows[0] != nil || rows[1] != nil {
			return nil, invalidInterruptedMySQLVerifyServing()
		}
	} else {
		grant, err := decode[storedGrant](grantKind, rows[0], grantKey, revision)
		if err != nil || rows[0].Version != 1 || rows[0].ModRevision != loaded.stateRevision ||
			endpoint.Revision >= rows[0].ModRevision || grant != (storedGrant{Attempt: ref, Effect: *pending}) ||
			!matchesMySQLVerifyServingEffect(*pending, endpoint.Receipt) {
			return nil, invalidInterruptedMySQLVerifyServing()
		}
		guards = append(guards, keyvalue.Condition{Key: grantKey, ModRevision: rows[0].ModRevision})
	}
	// Any proof from the original authenticated probe stays immutable. It is
	// neither reissued nor used instead of the replacement's fresh observation.
	if rows[1] != nil {
		if err := validateInterruptedMySQLOriginalServingAccess(ref, loaded, endpoint, transcript, rows[1], at); err != nil {
			return nil, err
		}
	}
	guards = append(guards, keyvalue.Condition{Key: accessKey, ModRevision: keyvalue.RevisionOf(rows[1])})
	for index, row := range rows[2:] {
		if row != nil {
			return nil, invalidInterruptedMySQLVerifyServing()
		}
		guards = append(guards, keyvalue.Condition{Key: keys[index+2]})
	}
	return guards, nil
}

func validateInterruptedMySQLOriginalServingAccess(
	ref AttemptRef,
	loaded snapshot,
	endpoint MySQLDirectEndpointEvidence,
	transcript interruptedMySQLStartedTranscript,
	row *keyvalue.KeyValue,
	at time.Time,
) error {
	pending, plan := loaded.state.Cutover.Pending, loaded.state.Plan
	attempt, checkpoint := loaded.view.Attempt.Attempt, loaded.view.Checkpoint
	access, err := decode[storedMySQLServingAccess](
		mysqlServingAccessKind,
		row,
		mysqlServingAccessKey(ref.WorkID),
		loaded.view.Work.ReadRevision,
	)
	credentials := 0
	for _, consumer := range transcript.inputs.Access {
		if consumer.AttachID == consumer.CredentialAttachID {
			credentials++
		}
	}
	certificate := transcript.final.GetDelivery().GetCandidate().GetCertificateSha256()
	if err != nil || pending == nil || checkpoint.Record == nil || row.Version != 1 ||
		row.ModRevision <= loaded.stateRevision ||
		access.Attempt != ref ||
		access.EndpointRevision != endpoint.Revision ||
		access.CandidateAccess != transcript.access.ModRevision ||
		access.Scope.Grant != *pending ||
		access.Scope.GrantRevision != loaded.stateRevision ||
		access.Scope.AccessProofRevision != 0 ||
		access.ConsumerCount != len(transcript.inputs.Access) ||
		access.CredentialCount != credentials ||
		len(certificate) != len(access.CertificateSHA256) ||
		access.CertificateSHA256 != [32]byte(certificate) ||
		access.Scope.ObservedAt.Before(checkpoint.Record.RecordedAt) ||
		!access.RecordedAt.Before(attempt.Deadline) ||
		!validMySQLServingRequest(access.Scope, plan, endpoint, attempt.Deadline, at) ||
		!validMySQLServingAccessProof(access, endpoint.Request.ObservedAt, at) {
		return invalidInterruptedMySQLVerifyServing()
	}
	return nil
}

func invalidInterruptedMySQLVerifyServing() error {
	return conflict(
		"interrupted MySQL serving verification requires the exact recorded endpoint, pending grant and current replacement Agent",
	)
}
