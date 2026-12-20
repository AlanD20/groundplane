package backup

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (delivery *MySQLPrivateAccessDelivery) MySQLServingAccess(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeMySQLServingAccessRequest,
) (_ *agentpb.BackingChangeMySQLServingAccessAck, resultErr error) {
	if _, err := executionplan.MySQLServingAccessRoute(request); err != nil {
		return nil, err
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	wireScope := request.GetScope()
	claimed, scope, deadline, proofFloor, err := mysqlServingAccessScope(request, authorization.Identity())
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	recovered := wireScope.GetRecovered() != nil
	if recovered {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	view, err := delivery.readMySQLServingAccessAttempt(ctx, authorization, claimed, recovered)
	if err != nil {
		return nil, err
	}
	if !workexecution.SameAssignment(claimed, view.Attempt.Attempt) ||
		recovered &&
			(view.Attempt.Attempt.StartedAt == nil || !claimed.StartedAt.Equal(*view.Attempt.Attempt.StartedAt)) ||
		view.Work.Item.Item.Operation != workexecution.BackingChange || view.Work.Task.Task.Action != workexecution.ActionRestore {
		return nil, invalidMySQLPrivateAccess()
	}
	ref := backingchange.AttemptRef{
		TaskID:    claimed.TaskID,
		WorkID:    claimed.WorkItemID,
		AttemptID: claimed.ID,
		Executor:  claimed.Executor,
	}
	at := time.Now().UTC()
	var access backingchange.PreparedMySQLServingAccess
	if recovered {
		access, err = delivery.changes.PrepareInterruptedMySQLServingAccess(
			ctx,
			ref,
			view.Work.ReadRevision,
			request.GetEndpointRevision(),
			wireScope,
			authorization.Identity(),
			at,
		)
	} else {
		access, err = delivery.changes.PrepareMySQLServingAccess(ctx, ref, view.Work.ReadRevision, request.GetEndpointRevision(),
			backingchange.MySQLVerifyServingRequest(scope), at)
	}
	if err != nil {
		return nil, err
	}
	defer access.Clear()
	access.Conditions, err = keyvalue.MergeExactGuards(access.Conditions, guards)
	if err != nil {
		return nil, err
	}
	if err := delivery.changes.ConfirmGrantReplay(ctx, access.Conditions); err != nil {
		return nil, err
	}
	reply := &agentpb.BackingChangeMySQLServingAccessAck{Accepted: proto.CloneOf(request)}
	defer func() {
		if resultErr != nil {
			executionplan.ClearMySQLServingAccessAck(reply)
		}
	}()
	if request.GetLookup() {
		reply.ProofRevision = access.ProofRevision
	} else if err := delivery.fulfillMySQLServingAccess(ctx, request, access, reply, proofFloor, at); err != nil {
		return nil, err
	}
	if reply.ProofRevision > 0 && reply.ProofRevision <= proofFloor {
		return nil, invalidMySQLPrivateAccess()
	}
	if reply.ProofRevision > 0 || len(reply.GetReview().GetCredentials()) > 0 {
		reply.CertificateSha256 = access.CertificateSHA256[:]
	}
	if err := executionplan.OpenMySQLServingAccessAck(reply, request); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return reply, nil
}

func mysqlServingAccessScope(request *agentpb.BackingChangeMySQLServingAccessRequest, actor workexecution.Identity,
) (workexecution.Attempt, executionplan.MySQLServingWireObservation, time.Time, int64, error) {
	wire := request.GetScope()
	if wire.GetRecovered() != nil {
		scope, observed, err := executionplan.OpenMySQLVerifyServingReadbackReport(
			&agentpb.BackingChangeMySQLVerifyServingReadbackReport{Observed: wire}, actor)
		if err == nil && scope.EndpointRevision != request.GetEndpointRevision() {
			err = invalidMySQLPrivateAccess()
		}
		return scope.Forward, observed, scope.ExpiresAt, scope.LeaseRevision, err
	}
	claimed, err := workexecution.DecodeAgentAttempt(wire.GetGrant().GetAttempt(), actor)
	if err != nil {
		return workexecution.Attempt{}, executionplan.MySQLServingWireObservation{}, time.Time{}, 0, err
	}
	scope, err := executionplan.DecodeMySQLServingReport(wire)
	return claimed, scope, claimed.Deadline, scope.GrantRevision, err
}

func (delivery *MySQLPrivateAccessDelivery) readMySQLServingAccessAttempt(ctx context.Context,
	authorization agentregistration.WorkAuthorization, attempt workexecution.Attempt, recovered bool,
) (workqueue.ResumeView, error) {
	if !recovered {
		return delivery.queue.ReadResume(ctx, attempt.TaskID, attempt.WorkItemID, attempt.ID, attempt.Executor)
	}
	retained, err := authorization.ForReceipt(attempt.Executor)
	if err != nil {
		return workqueue.ResumeView{}, err
	}
	return retained.ReadResult(ctx, delivery.queue, attempt.TaskID, attempt.WorkItemID, attempt.ID)
}

func (delivery *MySQLPrivateAccessDelivery) fulfillMySQLServingAccess(ctx context.Context,
	request *agentpb.BackingChangeMySQLServingAccessRequest, access backingchange.PreparedMySQLServingAccess,
	reply *agentpb.BackingChangeMySQLServingAccessAck, proofFloor int64, at time.Time,
) error {
	if access.ProofRevision > 0 {
		if executionplan.MySQLPrivateAccessReference(request.GetProve()) != access.Review {
			return invalidMySQLPrivateAccess()
		}
		reply.ProofRevision = access.ProofRevision
		return nil
	}
	review, err := delivery.review(ctx, access.MySQLInstanceAccess)
	if err != nil {
		return err
	}
	switch {
	case request.GetReview():
		reply.Review = review
	case request.GetPassword() != nil:
		binding, err := executionplan.MySQLServingAccessPasswordBinding(request)
		if err != nil {
			return err
		}
		reply.Ciphertext, err = delivery.sealMySQLAccessPassword(
			ctx,
			request.GetPassword(),
			binding,
			review,
			access.Credentials,
		)
		if err != nil {
			return err
		}
	case request.GetProve() != nil:
		if !proto.Equal(request.GetProve(), review.GetReference()) {
			return invalidMySQLPrivateAccess()
		}
		mutation, err := access.PrepareProof(executionplan.MySQLPrivateAccessReference(request.GetProve()), at)
		if err != nil {
			return err
		}
		defer keyvalue.ClearMutationValues(mutation.Mutations)
		committed, err := delivery.queue.Commit(ctx, mutation)
		keyvalue.ClearValues(committed.FailureReads)
		if err != nil {
			return err
		}
		if !committed.Succeeded || committed.Revision <= proofFloor {
			return invalidMySQLPrivateAccess()
		}
		reply.ProofRevision = committed.Revision
		return nil
	}
	return delivery.changes.ConfirmGrantReplay(ctx, access.Conditions)
}
