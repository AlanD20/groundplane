package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/entrymaterializer"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const (
	mysqlFenceActionLookupKind = "backing_change_mysql_fence_action_lookup"
	mysqlFenceActionAdmitKind  = "backing_change_mysql_fence_action_admit"
	mysqlFenceReceiptKind      = "backing_change_mysql_fence_receipt"
)

func mySQLFenceActionKind(request *agentpb.BackingChangeMySQLFenceActionRequest) string {
	if request.GetLookup() {
		return mysqlFenceActionLookupKind
	}
	return mysqlFenceActionAdmitKind
}

func (exchange *nativeExchange) mySQLFenceActionAuthority(
	scope *agentpb.BackingChangeMySQLFenceCandidateRequest,
) backingfence.MySQLFenceAuthority {
	return backingfence.MySQLFenceAuthority{
		Lookup: func(ctx context.Context, action backingchange.MySQLFenceAction, storage backingchange.MySQLFenceStorage) (
			*backingfence.RecordedMySQLFenceAction, error,
		) {
			ack, err := exchange.exchangeMySQLFenceAction(ctx, scope, action, storage, nil)
			if err != nil || ack.Recorded == nil {
				return nil, err
			}
			return &backingfence.RecordedMySQLFenceAction{Request: *ack.Recorded, Revision: ack.Revision}, nil
		},
		Admit: func(ctx context.Context, action backingchange.MySQLFenceActionRequest) (
			backingfence.RecordedMySQLFenceAction, bool, error,
		) {
			ack, err := exchange.exchangeMySQLFenceAction(ctx, scope, action.Action, action.Storage, &action)
			if err != nil {
				return backingfence.RecordedMySQLFenceAction{}, false, err
			}
			if ack.Recorded == nil {
				return backingfence.RecordedMySQLFenceAction{}, false, invalidMySQLHandoffReply()
			}
			return backingfence.RecordedMySQLFenceAction{Request: *ack.Recorded, Revision: ack.Revision}, ack.First, nil
		},
	}
}

func (exchange *nativeExchange) exchangeMySQLFenceAction(
	ctx context.Context,
	scope *agentpb.BackingChangeMySQLFenceCandidateRequest,
	action backingchange.MySQLFenceAction,
	storage backingchange.MySQLFenceStorage,
	record *backingchange.MySQLFenceActionRequest,
) (executionplan.MySQLFenceActionAcknowledgement, error) {
	var zero executionplan.MySQLFenceActionAcknowledgement
	request, err := executionplan.EncodeMySQLFenceActionRequest(scope, action, storage, record)
	if err != nil {
		return zero, err
	}
	route, err := executionplan.MySQLFenceActionRoute(request)
	if err != nil {
		return zero, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlFenceActionRequest{
			BackingChangeMysqlFenceActionRequest: request,
		}},
		scope.GetAttempt(),
		mySQLFenceActionKind(request),
		route,
	)
	if err != nil {
		return zero, err
	}
	return executionplan.DecodeMySQLFenceActionAck(response.GetBackingChangeMysqlFenceActionAck(), request)
}

func (exchange *nativeExchange) reportMySQLFence(
	ctx context.Context,
	scope *agentpb.BackingChangeMySQLFenceCandidateRequest,
	proof executionplan.MySQLFenceObservation,
) (backingchange.Receipt, error) {
	var zero backingchange.Receipt
	report, err := executionplan.EncodeMySQLFenceReport(scope, proof)
	if err != nil {
		return zero, err
	}
	route, err := executionplan.MySQLFenceReportRoute(report)
	if err != nil {
		return zero, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlFenceReport{
			BackingChangeMysqlFenceReport: report,
		}},
		scope.GetAttempt(),
		mysqlFenceReceiptKind,
		route,
	)
	if err != nil {
		return zero, err
	}
	return executionplan.DecodeMySQLFenceReceiptAck(response.GetBackingChangeMysqlFenceReceiptAck(), report)
}

// fenceDirectMySQLOriginal reports the positively proven missing original or
// the exact clean stopped original under its authenticated native grant.
func (exchange *nativeExchange) fenceDirectMySQLOriginal(ctx context.Context,
	assignment *agentpb.BackingChangeAssignment, started workexecution.Attempt, fence backingchange.Effect,
	revision int64, volumeRoot string,
) (_ backingchange.Receipt, resultErr error) {
	var zero backingchange.Receipt
	if ctx == nil || exchange == nil {
		return zero, invalidDirectMySQLCandidate()
	}
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, exchange.identity)
	if err != nil {
		return zero, err
	}
	if (bound.PriorAbsence == nil) == (bound.Prior == nil) {
		return zero, invalidDirectMySQLCandidate()
	}
	scoped, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	scope, err := executionplan.EncodeMySQLFenceCandidateRequest(started, fence, revision)
	if err != nil {
		return zero, err
	}
	candidate, err := exchange.lookupMySQLFenceCandidate(scoped, bound, started, fence, revision, volumeRoot)
	if err != nil {
		return zero, err
	}
	engine, err := backingfence.New(volumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := engine.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	input := backingfence.MySQLDirectFenceInput{
		Attempt: started, Plan: bound.Plan, Grant: fence, GrantRevision: revision, RuntimeInput: assignment.GetRuntimeInput(),
		PriorInput: assignment.GetPriorAbsenceInput(), ArtifactInput: assignment.GetRestoreArtifact(),
		Verified: candidate.Evidence.Verified, Dormant: candidate.Evidence.Dormant,
		Origin: candidate.Adoption.Request, Adopted: candidate.Adoption.Evidence,
		ReviewedConsumers: candidate.Evidence.ReviewedConsumers,
	}
	if bound.Prior != nil {
		input.PriorInput = assignment.GetPriorRuntimeInput()
		verify := func(ctx context.Context) error {
			if err := verifyDirectMySQLGeneratedFile(ctx, bound.Runtime, volumeRoot); err != nil {
				return err
			}
			return requireMySQLAdoptedCertificate(
				ctx,
				input.Origin,
				input.Adopted,
				candidate.Evidence.CertificateSHA256,
			)
		}
		return exchange.fencePresentMySQL(scoped, engine, input, scope, candidate.Evidence.GrantedAt, verify)
	}
	proof, err := engine.ProveMySQLDirectAbsence(scoped, input)
	if err != nil {
		return zero, err
	}
	return exchange.reportMySQLFence(
		scoped,
		scope,
		executionplan.MySQLFenceObservation{ObservedAt: time.Now().UTC(), Absence: &proof},
	)
}

func (exchange *nativeExchange) fencePresentMySQL(
	ctx context.Context,
	engine *backingfence.Executor,
	input backingfence.MySQLDirectFenceInput,
	scope *agentpb.BackingChangeMySQLFenceCandidateRequest,
	grantedAt time.Time,
	verify func(context.Context) error,
) (backingchange.Receipt, error) {
	proof, err := engine.FenceMySQLDirectPresent(
		ctx,
		input,
		grantedAt,
		exchange.mySQLFenceActionAuthority(scope),
		verify,
	)
	if err != nil {
		return backingchange.Receipt{}, err
	}
	return exchange.reportMySQLFence(
		ctx,
		scope,
		executionplan.MySQLFenceObservation{ObservedAt: time.Now().UTC(), Present: &proof},
	)
}

func verifyDirectMySQLGeneratedFile(
	ctx context.Context,
	runtime *agentpb.BackingInstanceRuntime,
	volumeRoot string,
) error {
	files := runtime.GetFiles()
	if runtime.GetMysqlServingRoot() == nil || len(files) != 1 ||
		len(files[0].GetSha256()) != len(entrymaterialization.Digest{}) {
		return invalidDirectMySQLCandidate()
	}
	file := files[0]
	return entrymaterializer.VerifyExistingGeneratedEnvironment(
		ctx,
		volumeRoot,
		runtime.GetCompose().GetAuthorizedVolumeDir(),
		file.GetLength(),
		entrymaterialization.Digest(file.GetSha256()),
	)
}
