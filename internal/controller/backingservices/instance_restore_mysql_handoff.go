package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) MySQLHandoff(ctx context.Context, authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeMySQLHandoffRequest,
) (*agentpb.BackingChangeMySQLHandoffAck, error) {
	scope, stage := request.GetScope(), request.GetStage()
	if owner == nil || ctx == nil || request == nil || !scope.GetLookup() ||
		executionplan.RejectUnknown(request) != nil ||
		!executionplan.IsMySQLHandoffStage(stage) ||
		request.GetLookup() == (request.GetRecord() != nil) {
		return nil, errs.New(errs.KindValidationFailed, "Backing Service MySQL handoff request is invalid")
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := owner.readRunningAttempt(ctx, authorization, scope.GetAttempt())
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareMySQLHandoff(ctx, backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision, scope, stage, request.GetRecord(), time.Now().UTC())
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		scope.GetGrantRevision(),
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	ack := &agentpb.BackingChangeMySQLHandoffAck{Attempt: proto.CloneOf(scope.GetAttempt()),
		GrantRevision: scope.GetGrantRevision(), Stage: stage, ObservationRevision: revision, Lookup: request.GetLookup()}
	if prepared.Observation != nil {
		ack.Observation, err = executionplan.OpenMySQLHandoffEvidence(stage, *prepared.Observation)
		if err != nil {
			return nil, err
		}
	}
	return ack, nil
}
