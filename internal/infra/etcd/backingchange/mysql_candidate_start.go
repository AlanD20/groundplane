package backingchange

import (
	"bytes"
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const mysqlCandidateStartKind = "backing-change-mysql-candidate-start"

type MySQLCandidateStartRequest struct {
	Grant          change.Effect                           `json:"grant"`
	GrantRevision  int64                                   `json:"grant_revision"`
	FinalDataProof workexecution.Input                     `json:"final_data_proof"`
	Candidate      executionplan.MySQLFinalDataObservation `json:"candidate"`
}

type MySQLCandidateStartAdmission struct {
	Attempt    AttemptRef                 `json:"attempt"`
	Request    MySQLCandidateStartRequest `json:"request"`
	Process    [16]byte                   `json:"process"`
	AdmittedAt time.Time                  `json:"admitted_at"`
}

// PreparedMySQLCandidateStart carries explicit guarded absence for a lookup,
// a first admission to commit, or the exact saved admission for readback.
type PreparedMySQLCandidateStart struct {
	Change         workqueue.Change
	Admission      *MySQLCandidateStartAdmission
	ReplayRevision int64
}

type mysqlCandidateStartAuthority struct {
	grant     PreparedInstanceGrant
	final     change.Receipt
	verified  MySQLFinalDataRequest
	attempt   workexecution.Attempt
	grantedAt time.Time
	process   [16]byte
}

func mysqlCandidateStartKey(workID string) string { return StateKey(workID) + "/mysql-enable/start" }

// PrepareMySQLEnableCandidateGrant verifies the committed MySQL final-data
// witness before creating or reopening the native EnableCandidate effect.
// The Controller still owns the authenticated session guards.
func (repository *Repository) PrepareMySQLEnableCandidateGrant(ctx context.Context, ref AttemptRef, revision int64,
	at time.Time,
) (PreparedInstanceGrant, error) {
	authority, err := repository.loadMySQLCandidateStart(ctx, ref, revision, 0, at)
	return authority.grant, err
}

func (repository *Repository) LookupMySQLCandidateStart(ctx context.Context, ref AttemptRef, revision int64,
	request MySQLCandidateStartRequest, at time.Time,
) (PreparedMySQLCandidateStart, error) {
	return repository.mySQLCandidateStart(ctx, ref, revision, request, at, false)
}

// PrepareMySQLCandidateStart reserves the exact Docker start under an
// authenticated attempt. Dispatch is permitted only to the caller that
// successfully commits the insertion with current session guards.
func (repository *Repository) PrepareMySQLCandidateStart(ctx context.Context, ref AttemptRef, revision int64,
	request MySQLCandidateStartRequest, at time.Time,
) (PreparedMySQLCandidateStart, error) {
	return repository.mySQLCandidateStart(ctx, ref, revision, request, at, true)
}

func (repository *Repository) mySQLCandidateStart(ctx context.Context, ref AttemptRef, revision int64,
	request MySQLCandidateStartRequest, at time.Time, admit bool,
) (PreparedMySQLCandidateStart, error) {
	if request.GrantRevision <= 0 || request.Grant.Step != change.EnableCandidate || request.Grant.Sequence != 4 ||
		request.FinalDataProof.Validate() != nil || request.Candidate.Validate() != nil {
		return PreparedMySQLCandidateStart{}, invalidMySQLCandidateStartAuthority()
	}
	authority, err := repository.loadMySQLCandidateStart(ctx, ref, revision, request.GrantRevision, at)
	if err != nil {
		return PreparedMySQLCandidateStart{}, err
	}
	return repository.prepareMySQLCandidateStartRecord(ctx, ref, revision, request, authority, at, admit)
}

func (repository *Repository) loadMySQLCandidateStart(
	ctx context.Context,
	ref AttemptRef,
	revision, grantRevision int64,
	at time.Time,
) (mysqlCandidateStartAuthority, error) {
	var zero mysqlCandidateStartAuthority
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if err := loaded.validateRunning(at); err != nil {
		return zero, err
	}
	plan, cutover := loaded.state.Plan, loaded.state.Cutover
	if plan.Mode != change.Direct || plan.Operation != change.RestoreInstance || len(cutover.Receipts) != 3 ||
		cutover.Pending != nil && (cutover.Pending.Step != change.EnableCandidate || cutover.Pending.Sequence != 4) ||
		grantRevision > 0 && (cutover.Pending == nil || loaded.stateRevision != grantRevision) {
		return zero, invalidMySQLCandidateStartAuthority()
	}
	final, fence := cutover.Receipts[2], cutover.Receipts[1]
	saved, savedRevision, guards, err := readMySQLCommittedReceipt[storedMySQLFinalData](ctx, repository, ref, revision,
		final, mysqlFinalDataKey(ref.WorkID), mysqlFinalDataKind)
	if err != nil {
		return zero, err
	}
	fenced, fenceRevision, fenceGuards, err := readMySQLCommittedReceipt[storedMySQLFenceReceipt](
		ctx,
		repository,
		ref,
		revision,
		fence,
		mysqlFenceReceiptKey(ref.WorkID),
		mysqlFenceReceiptKind,
	)
	if err != nil {
		return zero, err
	}
	attempt := loaded.view.Attempt.Attempt
	_, _, err = reopenMySQLFinalDataFence(ref, attempt, fence, fenced, fenceRevision, at)
	if err != nil || fenced.Request.GrantRevision != fenceGuards[2].ModRevision ||
		saved.Request.GrantRevision != guards[2].ModRevision || saved.Request.GrantRevision <= fenceRevision ||
		!validMySQLEnableWitness(plan, cutover, ref, saved, fenced, at) {
		return zero, invalidMySQLCandidateStartAuthority()
	}
	process, processGuard, err := repository.readMySQLCurrentStartProcess(
		ctx,
		ref,
		revision,
		loaded.view.ExecutorRevision,
	)
	if err != nil {
		return zero, err
	}
	grant, err := repository.PrepareInstanceGrant(ctx, ref, revision, 4, at)
	if err != nil {
		return zero, err
	}
	keepGrant := false
	defer func() {
		if !keepGrant {
			keyvalue.ClearMutationValues(grant.Change.Mutations)
		}
	}()
	if grant.Effect.Step != change.EnableCandidate || grant.Effect.Sequence != 4 || grant.Effect.After != final.Proof ||
		grant.Effect.Target != final.Observed ||
		grant.ReplayRevision > 0 && grant.ReplayRevision <= savedRevision ||
		grantRevision > 0 && (grant.ReplayRevision != grantRevision || len(grant.Change.Mutations) != 0) {
		return zero, invalidMySQLCandidateStartAuthority()
	}
	artifact, err := executionplan.OpenBackupInstanceRestoreArtifact(grant.Inputs.Artifact, saved.Request.Artifact)
	if err != nil {
		return zero, err
	}
	catalog := saved.Request.Observation.CatalogSHA256
	if artifact.GetArchive().
		GetFormat() !=
		agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1 ||
		!bytes.Equal(catalog[:], artifact.GetArchive().GetCatalogInventorySha256()) {
		return zero, invalidMySQLCandidateStartAuthority()
	}
	var grantedAt time.Time
	if grant.ReplayRevision != 0 {
		checkpoint := loaded.view.Checkpoint.Record
		if checkpoint == nil || checkpoint.Sequence != 7 || checkpoint.RecordedAt.Before(saved.Request.ObservedAt) ||
			checkpoint.RecordedAt.After(at) || !checkpoint.RecordedAt.Before(attempt.Deadline) {
			return zero, invalidMySQLCandidateStartAuthority()
		}
		grantedAt = checkpoint.RecordedAt.UTC()
	}
	grant.Change.Conditions, err = keyvalue.MergeExactGuards(
		grant.Change.Conditions,
		append(append(guards, fenceGuards...), processGuard),
	)
	if err != nil {
		return zero, err
	}
	keepGrant = true
	return mysqlCandidateStartAuthority{
		grant:     grant,
		final:     final,
		verified:  saved.Request,
		attempt:   attempt,
		grantedAt: grantedAt,
		process:   process,
	}, nil
}

func validMySQLEnableWitness(plan change.Plan, cutover change.Cutover, ref AttemptRef, saved storedMySQLFinalData,
	fenced storedMySQLFenceReceipt, at time.Time,
) bool {
	request, final, fence := saved.Request, cutover.Receipts[2], cutover.Receipts[1]
	generation, err := request.Observation.Candidate.Generation()
	return err == nil && saved.Attempt == ref && request.Observation.Validate() == nil && plan.RestoreArtifact != nil &&
		request.Artifact == *plan.RestoreArtifact && request.FenceProof == fence.Proof &&
		final.Effect.Step == change.VerifyFinalData && final.Effect.Sequence == 3 && final.Effect.After == fence.Proof &&
		final.Effect.Target == generation && final.Observed == generation && cutover.Receipts[0].Observed == generation &&
		!request.ObservedAt.IsZero() && !request.ObservedAt.Before(fenced.Request.ObservedAt) && !request.ObservedAt.After(at)
}

func (repository *Repository) readMySQLCurrentStartProcess(
	ctx context.Context,
	ref AttemptRef,
	revision, executorRevision int64,
) (
	[16]byte, keyvalue.Condition, error,
) {
	key := workqueue.ExecutorKey(ref.Executor)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return [16]byte{}, keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(values)
	value := values[0]
	if value == nil || value.Key != key || value.ModRevision != executorRevision {
		return [16]byte{}, keyvalue.Condition{}, invalidMySQLCandidateStartAuthority()
	}
	executor, err := workqueue.DecodeExecutor(value.Value)
	if err != nil || executor.Identity != ref.Executor || executor.ProcessGeneration == ([16]byte{}) ||
		!executor.Ready {
		return [16]byte{}, keyvalue.Condition{}, invalidMySQLCandidateStartAuthority()
	}
	return executor.ProcessGeneration, keyvalue.Condition{Key: key, ModRevision: value.ModRevision}, nil
}

func (repository *Repository) prepareMySQLCandidateStartRecord(ctx context.Context, ref AttemptRef, revision int64,
	request MySQLCandidateStartRequest, authority mysqlCandidateStartAuthority, at time.Time, admit bool,
) (PreparedMySQLCandidateStart, error) {
	var zero PreparedMySQLCandidateStart
	if request.GrantRevision != authority.grant.ReplayRevision || request.Grant != authority.grant.Effect ||
		request.Candidate != authority.verified.Observation || request.FinalDataProof != authority.final.Proof ||
		authority.attempt.StartedAt == nil || authority.grantedAt.IsZero() || at.Before(authority.grantedAt) ||
		!at.Before(authority.attempt.Deadline) || authority.process == ([16]byte{}) {
		return zero, invalidMySQLCandidateStartAuthority()
	}
	key := mysqlCandidateStartKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	expected := MySQLCandidateStartAdmission{
		Attempt:    ref,
		Request:    request,
		Process:    authority.process,
		AdmittedAt: at.UTC(),
	}
	guard := keyvalue.Condition{Key: key}
	if value := values[0]; value != nil {
		saved, err := decode[MySQLCandidateStartAdmission](mysqlCandidateStartKind, value, key, revision)
		expected.AdmittedAt = saved.AdmittedAt
		if err != nil || value.Version != 1 || value.ModRevision <= request.GrantRevision ||
			saved.AdmittedAt.Before(authority.grantedAt) || saved.AdmittedAt.After(at) || saved != expected {
			return zero, invalidMySQLCandidateStartAuthority()
		}
		guard.ModRevision = value.ModRevision
	}
	guards, err := keyvalue.MergeExactGuards(authority.grant.Change.Conditions, []keyvalue.Condition{guard})
	if err != nil {
		return zero, err
	}
	prepared := PreparedMySQLCandidateStart{
		Change:         workqueue.Change{Conditions: guards},
		ReplayRevision: guard.ModRevision,
	}
	if guard.ModRevision > 0 {
		prepared.Admission = &expected
		return prepared, nil
	}
	if !admit {
		return prepared, nil
	}
	raw, err := encode(mysqlCandidateStartKind, expected)
	if err != nil {
		return zero, err
	}
	prepared.Admission = &expected
	prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return prepared, nil
}

func invalidMySQLCandidateStartAuthority() error {
	return conflict(
		"MySQL candidate start requires the committed final-data witness, enable grant and original Agent process",
	)
}
