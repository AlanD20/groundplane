package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func mysqlDormantKey(workID string) string { return CandidateLaunchKey(workID) + "/mysql-dormant" }

// PrepareDormantMySQLCandidate retains only the exact never-started runtime
// prepared from the locked plan and complete isolated source/adoption chain.
// It grants no authority to fence the predecessor or start this candidate.
func (repository *Repository) PrepareDormantMySQLCandidate(ctx context.Context, ref AttemptRef, revision int64,
	scope *agentpb.BackingChangeLaunchRequest, observed *executionplan.DormantBackingCandidate, at time.Time,
) (PreparedCandidateCheckpoint[executionplan.DormantBackingCandidate], error) {
	var zero PreparedCandidateCheckpoint[executionplan.DormantBackingCandidate]
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if !scope.GetLookup() || executionplan.ValidateBackingChangeLaunch(scope, loaded.view.Attempt.Attempt,
		agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1) != nil {
		return zero, conflict("MySQL dormant verification requires the original running assignment and candidate grant")
	}
	inputs, inputGuard, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	plan := loaded.state.Plan
	runtime, predecessor, err := inputs.validate(plan, ref.Executor.HostID)
	if err != nil {
		return zero, err
	}
	if len(loaded.state.Cutover.Receipts) != 0 {
		return repository.readVerifiedMySQLDormant(
			ctx,
			ref,
			revision,
			loaded,
			inputGuard,
			runtime,
			scope.GetGrantRevision(),
			observed,
			at,
		)
	}
	transfer, source, err := repository.readMySQLDormantSource(ctx, ref, revision, scope, at)
	if err != nil {
		return zero, err
	}
	return repository.prepareMySQLDormantAgainstTransfer(
		ctx,
		ref,
		revision,
		plan,
		runtime,
		predecessor,
		transfer,
		source,
		observed,
	)
}

func (repository *Repository) prepareMySQLDormantAgainstTransfer(ctx context.Context, ref AttemptRef, revision int64,
	plan change.Plan, runtime *agentpb.BackingInstanceRuntime, predecessor executionplan.BackingInstancePriorProof,
	transfer PreparedCandidateCheckpoint[string], source *agentpb.BackingChangeMySQLShutdownIntent,
	observed *executionplan.DormantBackingCandidate,
) (PreparedCandidateCheckpoint[executionplan.DormantBackingCandidate], error) {
	var zero PreparedCandidateCheckpoint[executionplan.DormantBackingCandidate]
	if transfer.Observation == nil || transfer.ReplayRevision <= 0 ||
		!slices.Contains(
			transfer.Change.Conditions,
			keyvalue.Condition{Key: mysqlHandoffKey(ref.WorkID, executionplan.MySQLTransferred),
				ModRevision: transfer.ReplayRevision},
		) || len(transfer.Change.Mutations) != 0 {
		return zero, conflict("MySQL dormant verification requires the current immutable transfer proof")
	}
	adopted, err := executionplan.OpenMySQLHandoffEvidence(executionplan.MySQLTransferred, *transfer.Observation)
	if err != nil {
		return zero, err
	}
	validate := func(observation executionplan.DormantBackingCandidate) error {
		if predecessor.Runtime != nil && observation.ContainerID == predecessor.Runtime.Target.ContainerID {
			return conflict("MySQL dormant candidate cannot be the original serving container")
		}
		_, err := executionplan.ValidateDormantMySQLCandidate(
			observation,
			plan,
			runtime,
			source,
			adopted.GetTransferred(),
		)
		return err
	}
	return prepareCandidateCheckpoint(ctx, repository, transfer.Change, mysqlDormantKey(ref.WorkID),
		revision, transfer.ReplayRevision, observed, validate)
}

func (repository *Repository) readMySQLDormantSource(ctx context.Context, ref AttemptRef, revision int64,
	scope *agentpb.BackingChangeLaunchRequest, at time.Time,
) (PreparedCandidateCheckpoint[string], *agentpb.BackingChangeMySQLShutdownIntent, error) {
	var zero PreparedCandidateCheckpoint[string]
	transfer, err := repository.PrepareMySQLHandoff(ctx, ref, revision, scope, executionplan.MySQLTransferred, nil, at)
	if err != nil {
		return zero, nil, err
	}
	if transfer.Observation == nil || transfer.ReplayRevision <= scope.GetGrantRevision() {
		return zero, nil, conflict("MySQL dormant candidate requires a completed durable storage transfer")
	}
	key := mysqlHandoffKey(ref.WorkID, executionplan.MySQLShutdownIntent)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(values)
	durable, err := readCandidateCheckpoint[string](values[0], key, scope.GetGrantRevision(), transfer.ReplayRevision-1)
	if err != nil {
		return zero, nil, err
	}
	source, err := executionplan.OpenMySQLHandoffEvidence(executionplan.MySQLShutdownIntent, durable)
	if err != nil {
		return zero, nil, err
	}
	return transfer, source.GetShutdownIntent(), nil
}

// PrepareVerifiedMySQLCandidate derives the first native receipt from the
// acknowledged dormant checkpoint. The production route must remain gated
// until MySQL predecessor fencing and consumer access reconciliation ship.
func (repository *Repository) PrepareVerifiedMySQLCandidate(ctx context.Context, ref AttemptRef, revision int64,
	scope *agentpb.BackingChangeLaunchRequest, expected executionplan.DormantBackingCandidate, at time.Time,
) (PreparedReceipt, error) {
	var zero PreparedReceipt
	dormant, err := repository.PrepareDormantMySQLCandidate(ctx, ref, revision, scope, &expected, at)
	if err != nil {
		return zero, err
	}
	if dormant.Observation == nil || dormant.ReplayRevision <= scope.GetGrantRevision() ||
		len(dormant.Change.Mutations) != 0 {
		keyvalue.ClearMutationValues(dormant.Change.Mutations)
		return zero, conflict("MySQL candidate verification requires its original durable dormant checkpoint")
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	cutover := loaded.state.Cutover
	if len(cutover.Receipts) != 0 {
		retained, err := repository.PrepareReceipt(ctx, ref, revision, Report{GrantRevision: scope.GetGrantRevision(),
			Receipt: cutover.Receipts[0]}, at)
		if err != nil {
			return zero, err
		}
		retained.Change = dormant.Change
		return retained, nil
	}
	if cutover.Pending == nil || cutover.Pending.Step != change.VerifyCandidate || cutover.Pending.Sequence != 1 {
		return zero, conflict("MySQL dormant verification has no matching pending grant")
	}
	generation, err := expected.Generation()
	if err != nil {
		return zero, err
	}
	prepared, err := repository.PrepareReceipt(ctx, ref, revision, Report{GrantRevision: scope.GetGrantRevision(),
		Receipt: change.Receipt{Effect: *cutover.Pending, Observed: generation, Proof: generation.Runtime}}, at)
	if err != nil {
		return zero, err
	}
	joined, err := workqueue.JoinChanges(prepared.Change, dormant.Change)
	if err != nil {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, err
	}
	return PreparedReceipt{Change: joined}, nil
}

func (repository *Repository) readVerifiedMySQLDormant(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	inputGuard keyvalue.Condition,
	runtime *agentpb.BackingInstanceRuntime,
	grantRevision int64,
	observed *executionplan.DormantBackingCandidate,
	at time.Time,
) (PreparedCandidateCheckpoint[executionplan.DormantBackingCandidate], error) {
	var zero PreparedCandidateCheckpoint[executionplan.DormantBackingCandidate]
	key := mysqlDormantKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, key, ReceiptKey(ref.WorkID, 1))
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	candidate, err := readCandidateCheckpoint[executionplan.DormantBackingCandidate](
		values[0],
		key,
		grantRevision,
		revision,
	)
	receipt := loaded.state.Cutover.Receipts[0]
	if err != nil || values[1] == nil || values[0].ModRevision >= values[1].ModRevision ||
		(observed != nil && candidate != *observed) ||
		executionplan.ValidateVerifiedMySQLCandidate(candidate, loaded.state.Plan, runtime, receipt) != nil {
		return zero, conflict("MySQL verified candidate does not match the retained dormant runtime")
	}
	retained, err := repository.PrepareReceipt(
		ctx,
		ref,
		revision,
		Report{GrantRevision: grantRevision, Receipt: receipt},
		at,
	)
	if err != nil || retained.ReplayRevision != values[1].ModRevision {
		return zero, conflict("MySQL verified candidate requires the original committed receipt")
	}
	retained.Change.Conditions, err = keyvalue.MergeExactGuards(retained.Change.Conditions,
		[]keyvalue.Condition{{Key: key, ModRevision: values[0].ModRevision}, inputGuard})
	if err != nil {
		return zero, err
	}
	return PreparedCandidateCheckpoint[executionplan.DormantBackingCandidate]{Observation: &candidate,
		ReplayRevision: values[0].ModRevision, Change: retained.Change}, nil
}
