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

type mysqlDirectEndpointReadback struct {
	Input   backingfence.MySQLDirectEndpointInput
	Report  *agentpb.BackingChangeMySQLDirectEndpointReport
	Ack     *agentpb.BackingChangeMySQLDirectEndpointAck
	Receipt backingchange.Receipt
}

// observeDirectMySQLCandidateEndpoint reobserves the exact stable alias after
// the candidate's committed start. Direct endpoint settlement does not change
// Docker, DNS or proxy state.
func (exchange *nativeExchange) observeDirectMySQLCandidateEndpoint(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	final verifiedMySQLFinalData,
	enabled mysqlCandidateStartReadback,
	volumeRoot string,
) (_ mysqlDirectEndpointReadback, resultErr error) {
	var zero mysqlDirectEndpointReadback
	if ctx == nil || exchange == nil || started.Executor != exchange.identity || started.StartedAt == nil {
		return zero, invalidDirectMySQLCandidate()
	}
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, exchange.identity)
	if err != nil {
		return zero, err
	}
	if !workexecution.SameAssignment(bound.Attempt, started) || bound.Plan.Mode != backingchange.Direct ||
		bound.Runtime.GetMysqlRestoreTool() == nil {
		return zero, invalidDirectMySQLCandidate()
	}
	if enabled.Report == nil && bound.VerifiedMySQLStarted != nil {
		enabled, err = reopenMySQLCandidateStartReadback(ctx, assignment, bound, started)
		if err != nil {
			return zero, err
		}
	}
	if final.Delivery == nil && final.Report == nil && final.Ack == nil && len(bound.Cutover.Receipts) >= 3 {
		final, err = reopenMySQLFinalDataFromAssignment(assignment, bound.Cutover.Receipts[2])
		if err != nil {
			return zero, err
		}
	}
	input, err := openMySQLNativeEndpoint(assignment, bound, started, final, enabled, volumeRoot, time.Now())
	if err != nil {
		return zero, err
	}
	if retained := assignment.GetVerifiedMysqlEndpoint(); retained != nil {
		report, ack := retained.GetReport(), retained.GetAck()
		opened, err := executionplan.DecodeMySQLDirectEndpointReport(report)
		if err != nil || opened.Grant != input.Grant || opened.ObservedAt.After(time.Now()) {
			return zero, invalidDirectMySQLCandidate()
		}
		input.GrantRevision = opened.GrantRevision
		return mysqlDirectEndpointReadback{
			Input:   input,
			Report:  report,
			Ack:     ack,
			Receipt: bound.Cutover.Receipts[4],
		}, nil
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	revision, replay, err := exchange.BackingChangeGrant(ctx, started, input.Grant)
	if err != nil {
		return zero, err
	}
	if revision <= enabled.ReceiptRevision ||
		bound.Cutover.Pending != nil && bound.Cutover.Pending.Sequence == 5 &&
			(!replay || revision != bound.PendingGrantRevision) {
		return zero, invalidDirectMySQLCandidate()
	}
	input.GrantRevision = revision
	executor, err := backingfence.New(volumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	proof, err := executor.ObserveMySQLDirectEndpoint(ctx, input, func(ctx context.Context) error {
		return verifyDirectMySQLGeneratedFile(ctx, bound.Runtime, volumeRoot)
	})
	if err != nil {
		return zero, err
	}
	if proof.Started != enabled.Observation {
		return zero, invalidDirectMySQLCandidate()
	}
	report, err := executionplan.EncodeMySQLDirectEndpointReport(
		enabled.Report,
		input.Grant,
		revision,
		time.Now().UTC(),
		proof.StableAlias,
	)
	if err != nil {
		return zero, err
	}
	receipt, ack, err := exchange.reportMySQLDirectEndpoint(ctx, report)
	if err != nil {
		return zero, err
	}
	return mysqlDirectEndpointReadback{Input: input, Report: report, Ack: ack, Receipt: receipt}, nil
}

func openMySQLNativeEndpoint(
	assignment *agentpb.BackingChangeAssignment,
	bound executionplan.BoundBackingChange,
	started workexecution.Attempt,
	final verifiedMySQLFinalData,
	enabled mysqlCandidateStartReadback,
	volumeRoot string,
	at time.Time,
) (backingfence.MySQLDirectEndpointInput, error) {
	var zero backingfence.MySQLDirectEndpointInput
	if enabled.Receipt.Effect != enabled.Grant || enabled.Grant.Step != backingchange.EnableCandidate ||
		enabled.ReceiptRevision <= enabled.DispatchRevision || enabled.DispatchRevision <= enabled.GrantRevision {
		return zero, invalidDirectMySQLCandidate()
	}
	historical := bound
	if len(bound.Cutover.Receipts) >= 4 {
		if bound.Cutover.Receipts[3] != enabled.Receipt {
			return zero, invalidDirectMySQLCandidate()
		}
		historical.Cutover.Receipts = bound.Cutover.Receipts[:3]
		historical.Cutover.Pending = nil
		historical.PendingGrantRevision = 0
	}
	start, candidate, err := openMySQLNativeCandidateStart(assignment, historical, started, final, volumeRoot, at)
	if err != nil {
		return zero, err
	}
	if start.Enable != enabled.Grant || candidate != enabled.Observation.Prepared {
		return zero, invalidDirectMySQLCandidate()
	}
	ack, err := executionplan.EncodeMySQLCandidateStartedAck(enabled.Report, enabled.Receipt, enabled.ReceiptRevision)
	if err != nil {
		return zero, err
	}
	fence, err := executionplan.DecodeMySQLFenceReceiptAck(start.FinalData.FenceAck, start.FinalData.FenceReport)
	if err != nil {
		return zero, err
	}
	progress := backingchange.Cutover{Plan: started.Input, Receipts: []backingchange.Receipt{
		start.FinalData.Fence.Verified, fence, final.Receipt, enabled.Receipt,
	}}
	progress, err = progress.Begin(bound.Plan)
	if err != nil || progress.Pending == nil || progress.Pending.Step != backingchange.SwitchEndpoint ||
		bound.Cutover.Pending != nil && bound.Cutover.Pending.Sequence == 5 &&
			*bound.Cutover.Pending != *progress.Pending {
		return zero, invalidDirectMySQLCandidate()
	}
	start.EnableRevision = enabled.GrantRevision
	return backingfence.MySQLDirectEndpointInput{
		Start:         start,
		StartedReport: enabled.Report,
		StartedAck:    ack,
		Grant:         *progress.Pending,
	}, nil
}

func (exchange *nativeExchange) reportMySQLDirectEndpoint(
	ctx context.Context,
	report *agentpb.BackingChangeMySQLDirectEndpointReport,
) (
	backingchange.Receipt, *agentpb.BackingChangeMySQLDirectEndpointAck, error,
) {
	route, err := executionplan.MySQLDirectEndpointReportRoute(report)
	if err != nil {
		return backingchange.Receipt{}, nil, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlDirectEndpointReport{
			BackingChangeMysqlDirectEndpointReport: report,
		}},
		report.GetStarted().GetIntent().GetAttempt(),
		executionplan.MySQLDirectEndpointExchangeKind,
		route,
	)
	if err != nil {
		return backingchange.Receipt{}, nil, err
	}
	ack := response.GetBackingChangeMysqlDirectEndpointAck()
	receipt, err := executionplan.DecodeMySQLDirectEndpointAck(ack, report)
	return receipt, ack, err
}
