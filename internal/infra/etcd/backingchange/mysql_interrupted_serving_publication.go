package backingchange

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const mysqlServingReadbackResultKind = "mysql-interrupted-serving-readback-result"

type mysqlServingReadbackResult struct {
	Forward AttemptRef `json:"forward"`
	Report  [32]byte   `json:"report_sha256"`
}

func mysqlServingReadbackResultKey(workID string) string {
	return StateKey(workID) + "/mysql-serving-readback-result"
}

// PublishInterruptedMySQLRestore settles only the old attempt and only after
// the current Agent observes the exact serving endpoint. The report and
// desired/applied publications share the transaction that releases ownership.
func (repository *Repository) PublishInterruptedMySQLRestore(
	ctx context.Context,
	authority workqueue.ResumeView,
	compiled environmentprojection.EnvironmentComposeProjection,
	desired workqueue.Change,
	report *agentpb.BackingChangeMySQLServingReadbackReport,
	replacement workexecution.Identity,
	session []keyvalue.Condition,
	at time.Time,
) (keyvalue.TransactionResult, error) {
	var zero keyvalue.TransactionResult
	scope, observationAt, err := executionplan.OpenMySQLServingReadbackReport(report, replacement)
	attempt, revision := authority.Attempt.Attempt, authority.Work.ReadRevision
	if err != nil || observationAt.After(at) || authority.CurrentExecutor ||
		!workexecution.SameAssignment(scope.Forward, attempt) ||
		attempt.StartedAt == nil ||
		!scope.Forward.StartedAt.Equal(*attempt.StartedAt) {
		return zero, invalidInterruptedMySQLServing()
	}
	ref := AttemptRef{
		TaskID:    attempt.TaskID,
		WorkID:    attempt.WorkItemID,
		AttemptID: attempt.ID,
		Executor:  attempt.Executor,
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if err := validateBackingSettlementAuthority(authority, loaded.view); err != nil {
		return zero, err
	}
	lease, err := repository.ReadInterruptedMySQLServing(ctx, ref, revision, replacement, scope.LeaseRevision, at)
	if err != nil {
		return zero, err
	}
	defer lease.Inspection.Clear()
	if !lease.AdmittedAt.Equal(scope.AdmittedAt) || !lease.ExpiresAt.Equal(scope.ExpiresAt) {
		return zero, invalidInterruptedMySQLServing()
	}
	if err := executionplan.VerifyMySQLServingReadbackReport(report, replacement, lease.Inspection.Assignment); err != nil {
		return zero, err
	}
	inputs, inputGuard, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	plan := loaded.state.Plan
	_, prior, err := inputs.validate(plan, ref.Executor.HostID)
	if err != nil {
		return zero, err
	}
	var networkID string
	if prior.Runtime != nil {
		networkID = prior.Runtime.ConsumerNetworkID
	} else {
		networkID = prior.Absence.ConsumerNetworkID
	}
	closure, err := repository.readMySQLCurrentConsumerClosure(ctx, plan, networkID, revision, inputs.Access)
	if err != nil {
		return zero, err
	}
	terminal, err := repository.readMySQLTerminalServing(ctx, ref, revision, loaded.stateRevision, loaded.state, inputs)
	if err != nil {
		return zero, err
	}
	proof := environmentprojection.BackingMySQLRestoreRuntimeReceipt{Plan: plan, Cutover: loaded.state.Cutover,
		Witness: terminal.Witness, Runtime: inputs.Runtime, Candidate: terminal.Endpoint.Request.Started.Started.Prepared.Candidate}
	guards := append(lease.Change.Conditions, inputGuard)
	guards, err = keyvalue.MergeExactGuards(append(closure, guards...), session)
	if err != nil {
		return zero, err
	}
	publication, err := repository.prepareMySQLRestorePublication(
		ctx,
		authority,
		loaded,
		ref,
		compiled,
		desired,
		proof,
		inputs,
		guards,
		at,
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(publication.Mutations)
	result, err := encodeMySQLServingReadbackResult(ref, report)
	if err != nil {
		return zero, err
	}
	defer clear(result)
	key := mysqlServingReadbackResultKey(ref.WorkID)
	publication.Conditions = append(publication.Conditions, keyvalue.Condition{Key: key})
	publication.Mutations = append(
		publication.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: result},
	)
	return repository.work.Commit(ctx, publication)
}

// ReplayInterruptedMySQLRestore acknowledges only the exact lease and observed
// identity recorded at Work completion. A readback repeated after a lost
// response may have a different observation time inside the original lease.
func (repository *Repository) ReplayInterruptedMySQLRestore(
	ctx context.Context,
	view workqueue.ResumeView,
	report *agentpb.BackingChangeMySQLServingReadbackReport,
	replacement workexecution.Identity,
	session []keyvalue.Condition,
) (int64, error) {
	scope, _, err := executionplan.OpenMySQLServingReadbackReport(report, replacement)
	attempt, revision := view.Attempt.Attempt, view.Work.ReadRevision
	if err != nil || view.CurrentExecutor || view.ActiveAttempt ||
		!workexecution.SameAssignment(scope.Forward, attempt) ||
		attempt.StartedAt == nil ||
		!scope.Forward.StartedAt.Equal(*attempt.StartedAt) ||
		attempt.FinishedAt == nil ||
		attempt.Outcome != workexecution.Succeeded ||
		attempt.Result == nil ||
		*attempt.Result != scope.ServingProof ||
		view.Attempt.Revision <= scope.LeaseRevision {
		return 0, invalidInterruptedMySQLServing()
	}
	ref := AttemptRef{
		TaskID:    attempt.TaskID,
		WorkID:    attempt.WorkItemID,
		AttemptID: attempt.ID,
		Executor:  attempt.Executor,
	}
	key := mysqlServingReadbackResultKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return 0, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil || row.Version != 1 || row.ModRevision != view.Attempt.Revision {
		return 0, invalidInterruptedMySQLServing()
	}
	saved, err := decode[mysqlServingReadbackResult](mysqlServingReadbackResultKind, row, key, revision)
	expected, expectedErr := hashMySQLServingReadbackResult(ref, report)
	if err != nil || expectedErr != nil || saved != expected {
		return 0, invalidInterruptedMySQLServing()
	}
	guards, err := keyvalue.MergeExactGuards(session, []keyvalue.Condition{
		{Key: key, ModRevision: row.ModRevision},
		{Key: workqueue.AttemptKey(attempt.ID), ModRevision: view.Attempt.Revision},
	})
	if err != nil {
		return 0, err
	}
	if err := repository.ConfirmGrantReplay(ctx, guards); err != nil {
		return 0, err
	}
	return row.ModRevision, nil
}

func encodeMySQLServingReadbackResult(
	ref AttemptRef,
	report *agentpb.BackingChangeMySQLServingReadbackReport,
) ([]byte, error) {
	result, err := hashMySQLServingReadbackResult(ref, report)
	if err != nil {
		return nil, err
	}
	return encode(mysqlServingReadbackResultKind, result)
}

func hashMySQLServingReadbackResult(
	ref AttemptRef,
	report *agentpb.BackingChangeMySQLServingReadbackReport,
) (mysqlServingReadbackResult, error) {
	evidence := &agentpb.BackingChangeMySQLServingReadbackReport{
		Scope: report.GetScope(), ObservationSha256: report.GetObservationSha256(),
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(evidence)
	if err != nil {
		return mysqlServingReadbackResult{}, err
	}
	return mysqlServingReadbackResult{Forward: ref, Report: sha256.Sum256(raw)}, nil
}
