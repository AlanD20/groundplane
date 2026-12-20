package backingservices

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) MySQLFenceAction(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeMySQLFenceActionRequest,
) (*agentpb.BackingChangeMySQLFenceActionAck, error) {
	action, err := executionplan.DecodeMySQLFenceActionRequest(request)
	if err != nil {
		return nil, err
	}
	scope := request.GetScope()
	bound, err := owner.openMySQLFenceWireScope(ctx, authorization, scope, false)
	if err != nil {
		return nil, err
	}
	if action.Admission == nil {
		lookup, err := owner.changes.PrepareMySQLFenceActionLookup(
			ctx,
			bound.ref,
			bound.readRevision,
			native.MySQLFenceActionLookup{
				GrantRevision: scope.GetGrantRevision(), Action: action.Action, Storage: action.Storage,
			},
			bound.at,
		)
		if err != nil {
			return nil, err
		}
		guards, err := keyvalue.MergeExactGuards(lookup.Conditions, bound.session)
		if err != nil {
			return nil, err
		}
		if err := owner.changes.ConfirmGrantReplay(ctx, guards); err != nil {
			return nil, err
		}
		return executionplan.EncodeMySQLFenceActionAck(request, executionplan.MySQLFenceActionAcknowledgement{
			Recorded: lookup.Observation, Revision: lookup.Revision,
		})
	}
	prepared, err := owner.changes.PrepareMySQLFenceAction(
		ctx,
		bound.ref,
		bound.readRevision,
		*action.Admission,
		bound.at,
	)
	if err != nil {
		return nil, err
	}
	first := len(prepared.Change.Mutations) != 0
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		bound.session,
		scope.GetGrantRevision(),
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeMySQLFenceActionAck(request, executionplan.MySQLFenceActionAcknowledgement{
		Recorded: action.Admission, Revision: revision, First: first,
	})
}

func (owner *InstanceRestoreWork) MySQLFenceReport(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeMySQLFenceReport,
) (*agentpb.BackingChangeMySQLFenceReceiptAck, error) {
	if request.GetRecovered() != nil {
		return nil, invalidBackingChangeCompletion()
	}
	proof, err := executionplan.DecodeMySQLFenceReport(request)
	if err != nil {
		return nil, err
	}
	scope := request.GetScope()
	bound, err := owner.openMySQLFenceWireScope(ctx, authorization, scope, true)
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareMySQLFenceReceipt(
		ctx,
		bound.ref,
		bound.readRevision,
		native.MySQLFenceReceiptRequest{
			GrantRevision: scope.GetGrantRevision(), ObservedAt: proof.ObservedAt, Present: proof.Present, Absence: proof.Absence,
		},
		bound.at,
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		bound.session,
		scope.GetGrantRevision(),
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeMySQLFenceReceiptAck(request, prepared.Receipt, revision)
}

type mysqlFenceWireScope struct {
	ref          native.AttemptRef
	readRevision int64
	at           time.Time
	session      []keyvalue.Condition
}

func (owner *InstanceRestoreWork) openMySQLFenceWireScope(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	scope *agentpb.BackingChangeMySQLFenceCandidateRequest,
	allowCompleted bool,
) (mysqlFenceWireScope, error) {
	var zero mysqlFenceWireScope
	if owner == nil || ctx == nil {
		return zero, errs.New(errs.KindValidationFailed, "Backing Service MySQL fence has no execution scope")
	}
	session, err := authorization.Conditions()
	if err != nil {
		return zero, err
	}
	view, err := owner.readRunningAttempt(ctx, authorization, scope.GetAttempt())
	if err != nil {
		return zero, err
	}
	ref := backingChangeAttemptRef(view.Attempt.Attempt)
	nativeState, err := owner.changes.Read(ctx, ref, view.Work.ReadRevision)
	if err != nil {
		return zero, err
	}
	var effect change.Effect
	if allowCompleted && len(nativeState.Cutover.Receipts) >= 2 {
		effect = nativeState.Cutover.Receipts[1].Effect
	} else if nativeState.Cutover.Pending != nil && nativeState.Revision == scope.GetGrantRevision() {
		effect = *nativeState.Cutover.Pending
	}
	identity, err := executionplan.EncodeMySQLFenceCandidateRequest(
		view.Attempt.Attempt,
		effect,
		scope.GetGrantRevision(),
	)
	if err != nil || !proto.Equal(identity, scope) {
		return zero, errs.New(errs.KindStateConflict, "Backing Service MySQL fence does not match the committed grant")
	}
	return mysqlFenceWireScope{
		ref:          ref,
		readRevision: view.Work.ReadRevision,
		at:           time.Now().UTC(),
		session:      session,
	}, nil
}
