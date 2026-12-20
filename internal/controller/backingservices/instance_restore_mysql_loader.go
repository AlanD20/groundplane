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

func (owner *InstanceRestoreWork) MySQLLoader(ctx context.Context, authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeMySQLLoaderRequest,
) (*agentpb.BackingChangeMySQLLoaderAck, error) {
	invalid := func() error {
		return errs.New(errs.KindValidationFailed, "Backing Service MySQL loader checkpoint request is invalid")
	}
	scope := request.GetScope()
	if owner == nil || ctx == nil || request == nil || !scope.GetLookup() ||
		executionplan.RejectUnknown(request) != nil {
		return nil, invalid()
	}
	var observation *executionplan.MySQLLoaderObservation
	switch action := request.GetAction().(type) {
	case *agentpb.BackingChangeMySQLLoaderRequest_Lookup:
		if !action.Lookup {
			return nil, invalid()
		}
	case *agentpb.BackingChangeMySQLLoaderRequest_Record:
		decoded, err := executionplan.DecodeMySQLLoaderObservation(action.Record)
		if err != nil {
			return nil, err
		}
		observation = &decoded
	default:
		return nil, invalid()
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := owner.readRunningAttempt(ctx, authorization, scope.GetAttempt())
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareMySQLLoader(ctx, backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision, scope, observation, time.Now().UTC())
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
	ack := &agentpb.BackingChangeMySQLLoaderAck{Attempt: proto.CloneOf(scope.GetAttempt()),
		GrantRevision: scope.GetGrantRevision(), LoaderRevision: revision, Lookup: request.GetLookup()}
	if prepared.Observation != nil {
		ack.Observation, err = executionplan.EncodeMySQLLoaderObservation(*prepared.Observation)
		if err != nil {
			return nil, err
		}
	}
	return ack, nil
}
