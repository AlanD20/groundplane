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
	"google.golang.org/protobuf/proto"
)

const (
	mysqlFinalDataDeliveryKind = "backing_change_mysql_final_data_delivery"
	mysqlFinalDataAckKind      = "backing_change_mysql_final_data_ack"
)

type verifiedMySQLFinalData struct {
	Receipt  backingchange.Receipt
	Delivery *agentpb.BackingChangeMySQLFinalDataDelivery
	Report   *agentpb.BackingChangeMySQLFinalDataReport
	Ack      *agentpb.BackingChangeMySQLFinalDataAck
}

// verifyDirectMySQLFinalData reads the immutable candidate and predecessor
// proof under a committed grant. The step only observes and acknowledges.
func (exchange *nativeExchange) verifyDirectMySQLFinalData(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	final backingchange.Effect,
	revision int64,
	volumeRoot string,
) (_ verifiedMySQLFinalData, resultErr error) {
	var zero verifiedMySQLFinalData
	if ctx == nil || exchange == nil {
		return zero, invalidDirectMySQLCandidate()
	}
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, exchange.identity)
	if err != nil {
		return zero, err
	}
	if started.Executor != exchange.identity || !workexecution.SameAssignment(bound.Attempt, started) ||
		bound.Plan.RestoreArtifact == nil {
		return zero, invalidDirectMySQLCandidate()
	}
	if len(bound.Cutover.Receipts) >= 3 {
		receipt := bound.Cutover.Receipts[2]
		if receipt.Effect != final || final.Step != backingchange.VerifyFinalData ||
			bound.Runtime.GetMysqlRestoreTool() == nil ||
			revision != assignment.GetVerifiedMysqlFinalData().GetDelivery().GetScope().GetGrantRevision() {
			return zero, invalidDirectMySQLCandidate()
		}
		return reopenMySQLFinalDataFromAssignment(assignment, receipt)
	}
	scope, err := executionplan.EncodeMySQLFinalDataScope(started, final, revision)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	delivery, err := exchange.readMySQLFinalData(ctx, scope)
	if err != nil {
		return zero, err
	}
	input, fence, err := openMySQLFinalDataHostInput(
		assignment,
		bound,
		started,
		final,
		revision,
		delivery,
		volumeRoot,
		time.Now(),
	)
	if err != nil {
		return zero, err
	}
	executor, err := backingfence.New(volumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	proof, err := executor.VerifyMySQLFinalData(ctx, input, func(ctx context.Context) error {
		return verifyDirectMySQLGeneratedFile(ctx, bound.Runtime, volumeRoot)
	})
	if err != nil {
		return zero, err
	}
	report, err := executionplan.EncodeMySQLFinalDataReport(scope, executionplan.MySQLFinalDataReport{
		ObservedAt: time.Now().
			UTC(),
		Artifact: *bound.Plan.RestoreArtifact, FenceProof: fence.Proof, Observation: proof,
	})
	if err != nil {
		return zero, err
	}
	ack, receipt, err := exchange.reportMySQLFinalData(ctx, report)
	if err != nil {
		return zero, err
	}
	return verifiedMySQLFinalData{Receipt: receipt, Delivery: delivery, Report: report, Ack: ack}, nil
}

func reopenMySQLFinalDataFromAssignment(
	assignment *agentpb.BackingChangeAssignment,
	receipt backingchange.Receipt,
) (verifiedMySQLFinalData, error) {
	retained := assignment.GetVerifiedMysqlFinalData()
	report, delivery, ack := retained.GetReport(), retained.GetDelivery(), retained.GetAck()
	actual, err := executionplan.DecodeMySQLFinalDataAck(ack, report)
	if err != nil || actual != receipt || delivery == nil || !proto.Equal(delivery.GetScope(), report.GetScope()) ||
		!proto.Equal(report.GetScope().GetAttempt(), assignment.GetAttempt()) {
		return verifiedMySQLFinalData{}, errs.New(
			errs.KindStateConflict,
			"MySQL candidate start requires the authenticated retained final-data report and acknowledgement",
		)
	}
	return verifiedMySQLFinalData{Receipt: actual, Delivery: delivery, Report: report, Ack: ack}, nil
}

func openMySQLFinalDataHostInput(
	assignment *agentpb.BackingChangeAssignment,
	bound executionplan.BoundBackingChange,
	started workexecution.Attempt,
	final backingchange.Effect,
	revision int64,
	delivery *agentpb.BackingChangeMySQLFinalDataDelivery,
	volumeRoot string,
	at time.Time,
) (backingfence.MySQLFinalDataInput, backingchange.Receipt, error) {
	candidate, err := executionplan.OpenMySQLFinalDataDelivery(delivery, bound, started, final, revision, at)
	if err != nil {
		return backingfence.MySQLFinalDataInput{}, backingchange.Receipt{}, err
	}
	return buildMySQLFinalDataHostInput(assignment, bound, started, final, revision, delivery, volumeRoot, candidate)
}

func buildMySQLFinalDataHostInput(
	assignment *agentpb.BackingChangeAssignment,
	bound executionplan.BoundBackingChange,
	started workexecution.Attempt,
	final backingchange.Effect,
	revision int64,
	delivery *agentpb.BackingChangeMySQLFinalDataDelivery,
	volumeRoot string,
	candidate executionplan.MySQLFenceCandidateEvidence,
) (backingfence.MySQLFinalDataInput, backingchange.Receipt, error) {
	adoption, err := openMySQLFenceAdoption(bound, started, volumeRoot, candidate)
	if err != nil {
		return backingfence.MySQLFinalDataInput{}, backingchange.Receipt{}, err
	}
	fence, err := executionplan.DecodeMySQLFenceReceiptAck(delivery.GetFenceAck(), delivery.GetFenceReport())
	if err != nil {
		return backingfence.MySQLFinalDataInput{}, backingchange.Receipt{}, err
	}
	prior := assignment.GetPriorAbsenceInput()
	if bound.Prior != nil {
		prior = assignment.GetPriorRuntimeInput()
	}
	return backingfence.MySQLFinalDataInput{
		Fence: backingfence.MySQLDirectFenceInput{
			Attempt: started, Plan: bound.Plan, Grant: fence.Effect, GrantRevision: delivery.GetFenceReport().GetScope().GetGrantRevision(),
			RuntimeInput: assignment.GetRuntimeInput(), PriorInput: prior, ArtifactInput: assignment.GetRestoreArtifact(),
			Verified: candidate.Verified, Dormant: candidate.Dormant, Origin: adoption.Request, Adopted: adoption.Evidence,
			ReviewedConsumers: candidate.ReviewedConsumers,
		},
		FenceReport: delivery.GetFenceReport(), FenceAck: delivery.GetFenceAck(), FenceGrantedAt: candidate.GrantedAt,
		FinalDataGrant: final, FinalDataRevision: revision,
	}, fence, nil
}

func (exchange *nativeExchange) readMySQLFinalData(
	ctx context.Context,
	scope *agentpb.BackingChangeMySQLFinalDataScope,
) (
	*agentpb.BackingChangeMySQLFinalDataDelivery, error,
) {
	route, err := executionplan.MySQLFinalDataScopeRoute(scope)
	if err != nil {
		return nil, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlFinalDataRequest{
			BackingChangeMysqlFinalDataRequest: scope,
		}},
		scope.GetAttempt(),
		mysqlFinalDataDeliveryKind,
		route,
	)
	if err != nil {
		return nil, err
	}
	return response.GetBackingChangeMysqlFinalDataDelivery(), nil
}

func (exchange *nativeExchange) reportMySQLFinalData(
	ctx context.Context,
	report *agentpb.BackingChangeMySQLFinalDataReport,
) (
	*agentpb.BackingChangeMySQLFinalDataAck, backingchange.Receipt, error,
) {
	route, err := executionplan.MySQLFinalDataReportRoute(report)
	if err != nil {
		return nil, backingchange.Receipt{}, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlFinalDataReport{
			BackingChangeMysqlFinalDataReport: report,
		}},
		report.GetScope().GetAttempt(),
		mysqlFinalDataAckKind,
		route,
	)
	if err != nil {
		return nil, backingchange.Receipt{}, err
	}
	ack := response.GetBackingChangeMysqlFinalDataAck()
	receipt, err := executionplan.DecodeMySQLFinalDataAck(ack, report)
	if err != nil {
		return nil, backingchange.Receipt{}, err
	}
	return ack, receipt, nil
}
