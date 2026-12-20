package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) PostgresRecovery(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresRecoveryRequest,
) (*agentpb.BackingChangePostgresRecoveryAck, error) {
	invalid := func() error {
		return errs.New(errs.KindValidationFailed, "Backing Service postgres recovery request is invalid")
	}
	scope := request.GetScope()
	if owner == nil || ctx == nil || request == nil || !scope.GetLookup() ||
		executionplan.RejectUnknown(request) != nil {
		return nil, invalid()
	}
	var observation *executionplan.PostgresRecoveryObservation
	switch action := request.GetAction().(type) {
	case *agentpb.BackingChangePostgresRecoveryRequest_Lookup:
		if !action.Lookup {
			return nil, invalid()
		}
	case *agentpb.BackingChangePostgresRecoveryRequest_Record:
		decoded, err := executionplan.DecodePostgresRecoveryObservation(action.Record)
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
	prepared, err := owner.changes.PreparePostgresRecovery(ctx, backingChangeAttemptRef(view.Attempt.Attempt),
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
	ack := &agentpb.BackingChangePostgresRecoveryAck{Attempt: proto.CloneOf(scope.GetAttempt()),
		GrantRevision: scope.GetGrantRevision(), RecoveryRevision: revision, Lookup: request.GetLookup()}
	if prepared.Observation != nil {
		ack.Observation = executionplan.EncodePostgresRecoveryObservation(*prepared.Observation)
	}
	return ack, nil
}

func (owner *InstanceRestoreWork) PostgresShutdown(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresShutdownRequest,
) (*agentpb.BackingChangePostgresShutdownAck, error) {
	invalid := func() error {
		return errs.New(errs.KindValidationFailed, "Backing Service postgres shutdown checkpoint request is invalid")
	}
	scope := request.GetScope()
	if owner == nil || ctx == nil || request == nil || !scope.GetLookup() ||
		executionplan.RejectUnknown(request) != nil {
		return nil, invalid()
	}
	var observation *executionplan.PostgresShutdownObservation
	switch action := request.GetAction().(type) {
	case *agentpb.BackingChangePostgresShutdownRequest_Lookup:
		if !action.Lookup {
			return nil, invalid()
		}
	case *agentpb.BackingChangePostgresShutdownRequest_Record:
		decoded, err := executionplan.DecodePostgresShutdownObservation(action.Record)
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
	prepared, err := owner.changes.PreparePostgresShutdown(ctx, backingChangeAttemptRef(view.Attempt.Attempt),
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
	ack := &agentpb.BackingChangePostgresShutdownAck{Attempt: proto.CloneOf(scope.GetAttempt()),
		GrantRevision: scope.GetGrantRevision(), ShutdownRevision: revision, Lookup: request.GetLookup()}
	if prepared.Observation != nil {
		ack.Shutdown = executionplan.EncodePostgresShutdownObservation(*prepared.Observation)
	}
	return ack, nil
}

func (owner *InstanceRestoreWork) commitInstanceCheckpoint(ctx context.Context, change workqueue.Change,
	session []keyvalue.Condition, grantRevision, replayRevision int64,
) (int64, error) {
	defer keyvalue.ClearMutationValues(change.Mutations)
	var err error
	change.Conditions, err = keyvalue.MergeExactGuards(change.Conditions, session)
	if err != nil {
		return 0, err
	}
	if revision, handled, err := owner.changes.CommitPostgresRollbackCheckpoint(ctx, change, grantRevision, replayRevision); handled {
		return revision, err
	}
	if len(change.Mutations) == 0 {
		if err := owner.changes.ConfirmGrantReplay(ctx, change.Conditions); err != nil {
			return 0, err
		}
		return replayRevision, nil
	}
	committed, err := owner.queue.Commit(ctx, change)
	keyvalue.ClearValues(committed.FailureReads)
	if err != nil {
		return 0, err
	}
	if !committed.Succeeded || committed.Revision <= grantRevision {
		return 0, errs.New(
			errs.KindStateConflict,
			"Backing Service candidate authority changed before its checkpoint committed",
		)
	}
	return committed.Revision, nil
}
