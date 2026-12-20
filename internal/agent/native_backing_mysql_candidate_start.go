package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type mysqlCandidateStartReadback struct {
	Grant            backingchange.Effect
	GrantRevision    int64
	DispatchRevision int64
	Observation      backingfence.MySQLStartedCandidate
	Report           *agentpb.BackingChangeMySQLCandidateStartedReport
	Receipt          backingchange.Receipt
	ReceiptRevision  int64
}

// startDirectMySQLCandidate grants the exact next effect under the Controller
// and delegates the sole possible Docker start to committed admission.
func (exchange *nativeExchange) startDirectMySQLCandidate(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	final verifiedMySQLFinalData,
	volumeRoot string,
) (_ mysqlCandidateStartReadback, resultErr error) {
	var zero mysqlCandidateStartReadback
	if ctx == nil || exchange == nil || started.Executor != exchange.identity {
		return zero, invalidDirectMySQLCandidate()
	}
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, exchange.identity)
	if err != nil {
		return zero, err
	}
	if bound.VerifiedMySQLStarted != nil {
		if final.Receipt != (backingchange.Receipt{}) && final.Receipt != bound.Cutover.Receipts[2] {
			return zero, invalidDirectMySQLCandidate()
		}
		return reopenMySQLCandidateStartReadback(ctx, assignment, bound, started)
	}
	if final.Delivery == nil && final.Report == nil && final.Ack == nil && len(bound.Cutover.Receipts) == 3 {
		receipt := bound.Cutover.Receipts[2]
		if final.Receipt != (backingchange.Receipt{}) && final.Receipt != receipt {
			return zero, invalidDirectMySQLCandidate()
		}
		final, err = reopenMySQLFinalDataFromAssignment(assignment, receipt)
		if err != nil {
			return zero, err
		}
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	input, candidate, err := openMySQLNativeCandidateStart(assignment, bound, started, final, volumeRoot, time.Now())
	if err != nil {
		return zero, err
	}
	revision, replay, err := exchange.BackingChangeGrant(ctx, started, input.Enable)
	if err != nil {
		return zero, err
	}
	if revision <= final.Ack.GetReceiptRevision() ||
		bound.Cutover.Pending != nil && bound.Cutover.Pending.Sequence == 4 &&
			(!replay || revision != bound.PendingGrantRevision) {
		return zero, invalidDirectMySQLCandidate()
	}
	input.EnableRevision = revision
	executor, err := backingfence.New(volumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	var dispatchRevision int64
	authority := trackMySQLStartAdmission(exchange.mySQLCandidateStartAuthority(), &dispatchRevision)
	observed, err := executor.EnableMySQLCandidate(ctx, input, authority, func(ctx context.Context) error {
		return verifyDirectMySQLGeneratedFile(ctx, bound.Runtime, volumeRoot)
	})
	if err != nil {
		return zero, err
	}
	if dispatchRevision <= revision || observed.Prepared != candidate || observed.StartedAt.IsZero() {
		return zero, invalidDirectMySQLCandidate()
	}
	report, err := executionplan.EncodeMySQLCandidateStartedReport(
		started,
		executionplan.MySQLCandidateStartedWireObservation{
			Intent: executionplan.MySQLCandidateStartWireIntent{
				Grant: input.Enable, GrantRevision: revision, FinalDataProof: input.Enable.After, Candidate: observed.Prepared,
			},
			DispatchRevision: dispatchRevision, StartedAt: observed.StartedAt, ObservedAt: time.Now().UTC(),
			Network: observed.Network, EndpointID: observed.EndpointID, Address: observed.Address,
		},
	)
	if err != nil {
		return zero, err
	}
	readback := mysqlCandidateStartReadback{
		Grant: input.Enable, GrantRevision: revision, DispatchRevision: dispatchRevision, Observation: observed, Report: report,
	}
	readback.Receipt, readback.ReceiptRevision, err = exchange.reportMySQLCandidateStarted(ctx, report)
	return readback, err
}

func reopenMySQLCandidateStartReadback(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	bound executionplan.BoundBackingChange,
	started workexecution.Attempt,
) (mysqlCandidateStartReadback, error) {
	record := bound.VerifiedMySQLStarted
	if record == nil || started.StartedAt == nil || started.FinishedAt != nil ||
		!workexecution.SameAssignment(bound.Attempt, started) {
		return mysqlCandidateStartReadback{}, invalidDirectMySQLCandidate()
	}
	if err := ctx.Err(); err != nil {
		return mysqlCandidateStartReadback{}, err
	}
	observed := record.Observation
	return mysqlCandidateStartReadback{
		Grant: observed.Intent.Grant, GrantRevision: observed.Intent.GrantRevision, DispatchRevision: observed.DispatchRevision,
		Observation: backingfence.MySQLStartedCandidate{Prepared: observed.Intent.Candidate,
			StartedAt: observed.StartedAt, Network: observed.Network, EndpointID: observed.EndpointID, Address: observed.Address},
		Report: assignment.GetVerifiedMysqlStarted().
			GetReport(),
		Receipt: record.Receipt, ReceiptRevision: record.ReceiptRevision,
	}, nil
}

func openMySQLNativeCandidateStart(assignment *agentpb.BackingChangeAssignment, bound executionplan.BoundBackingChange,
	started workexecution.Attempt, final verifiedMySQLFinalData, volumeRoot string, at time.Time,
) (backingfence.MySQLCandidateStartInput, executionplan.MySQLFinalDataObservation, error) {
	var zero backingfence.MySQLCandidateStartInput
	var noCandidate executionplan.MySQLFinalDataObservation
	if !workexecution.SameAssignment(bound.Attempt, started) || started.StartedAt == nil ||
		!at.Before(started.Deadline) ||
		bound.Plan.Mode != backingchange.Direct ||
		bound.Plan.RestoreArtifact == nil ||
		bound.Artifact.GetArchive().
			GetFormat() !=
			agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1 {
		return zero, noCandidate, invalidDirectMySQLCandidate()
	}
	if final.Delivery == nil || final.Report == nil || final.Ack == nil {
		return zero, noCandidate, errs.New(
			errs.KindStateConflict,
			"MySQL candidate start requires the authenticated retained final-data report and acknowledgement",
		)
	}
	receipt, err := executionplan.DecodeMySQLFinalDataAck(final.Ack, final.Report)
	if err != nil || receipt != final.Receipt {
		return zero, noCandidate, invalidDirectMySQLCandidate()
	}
	historical, err := mySQLStartFinalDataPrefix(bound, receipt)
	if err != nil {
		return zero, noCandidate, err
	}
	report, err := executionplan.DecodeMySQLFinalDataReport(final.Report)
	if err != nil || report.Artifact != *bound.Plan.RestoreArtifact || report.ObservedAt.After(at) {
		return zero, noCandidate, invalidDirectMySQLCandidate()
	}
	finalInput, fence, err := openMySQLFinalDataHostInput(assignment, historical, started, receipt.Effect,
		final.Report.GetScope().GetGrantRevision(), final.Delivery, volumeRoot, at)
	if err != nil {
		return zero, noCandidate, err
	}
	if report.FenceProof != fence.Proof || report.Observation.Candidate != finalInput.Fence.Dormant {
		return zero, noCandidate, invalidDirectMySQLCandidate()
	}
	progress := backingchange.Cutover{
		Plan:     started.Input,
		Receipts: []backingchange.Receipt{finalInput.Fence.Verified, fence, receipt},
	}
	progress, err = progress.Begin(bound.Plan)
	if err != nil || progress.Pending == nil || progress.Pending.Step != backingchange.EnableCandidate ||
		progress.Pending.Sequence != 4 ||
		bound.Cutover.Pending != nil && bound.Cutover.Pending.Sequence == 4 &&
			*bound.Cutover.Pending != *progress.Pending {
		return zero, noCandidate, invalidDirectMySQLCandidate()
	}
	return backingfence.MySQLCandidateStartInput{
		FinalData: finalInput, FinalReport: final.Report, FinalAck: final.Ack, Enable: *progress.Pending,
	}, report.Observation, nil
}

// mySQLStartFinalDataPrefix only projects a known later assignment back to
// its verified prefix after the retained final-data receipt compares exactly.
func mySQLStartFinalDataPrefix(bound executionplan.BoundBackingChange, final backingchange.Receipt) (
	executionplan.BoundBackingChange, error,
) {
	progress := bound.Cutover
	if err := progress.Validate(bound.Plan); err != nil || len(progress.Receipts) > 3 {
		return executionplan.BoundBackingChange{}, invalidDirectMySQLCandidate()
	}
	if len(progress.Receipts) == 3 {
		if progress.Receipts[2] != final || progress.Pending != nil && progress.Pending.Sequence != 4 {
			return executionplan.BoundBackingChange{}, invalidDirectMySQLCandidate()
		}
		bound.Cutover.Receipts = progress.Receipts[:2]
		bound.Cutover.Pending = nil
		bound.PendingGrantRevision = 0
	}
	return bound, nil
}

func trackMySQLStartAdmission(
	authority backingfence.MySQLCandidateStartAuthority,
	revision *int64,
) backingfence.MySQLCandidateStartAuthority {
	return backingfence.MySQLCandidateStartAuthority{
		Lookup: func(ctx context.Context, intent backingfence.MySQLCandidateStartIntent) (*backingfence.MySQLCandidateStartAdmission, error) {
			record, err := authority.Lookup(ctx, intent)
			if err == nil && record != nil {
				*revision = record.Revision
			}
			return record, err
		},
		Admit: func(ctx context.Context, intent backingfence.MySQLCandidateStartIntent) (backingfence.MySQLCandidateStartAdmission, bool, error) {
			record, first, err := authority.Admit(ctx, intent)
			if err == nil {
				*revision = record.Revision
			}
			return record, first, err
		},
	}
}
