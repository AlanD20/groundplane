package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) PostgresDormant(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresDormantRequest,
) (*agentpb.BackingChangePostgresDormantAck, error) {
	scope := request.GetScope()
	if owner == nil || ctx == nil || !scope.GetLookup() || executionplan.RejectUnknown(request) != nil {
		return nil, invalidPostgresCandidateRequest()
	}
	var observation *executionplan.DormantBackingCandidate
	switch action := request.GetAction().(type) {
	case *agentpb.BackingChangePostgresDormantRequest_Lookup:
		if !action.Lookup {
			return nil, invalidPostgresCandidateRequest()
		}
	case *agentpb.BackingChangePostgresDormantRequest_Record:
		decoded, err := executionplan.DecodeDormantBackingCandidate(action.Record)
		if err != nil {
			return nil, err
		}
		observation = &decoded
	default:
		return nil, invalidPostgresCandidateRequest()
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := owner.readRunningAttempt(ctx, authorization, scope.GetAttempt())
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareDormantPostgresCandidate(ctx, backingChangeAttemptRef(view.Attempt.Attempt),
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
	ack := &agentpb.BackingChangePostgresDormantAck{
		Attempt:         proto.CloneOf(scope.GetAttempt()),
		GrantRevision:   scope.GetGrantRevision(),
		DormantRevision: revision,
		Lookup:          request.GetLookup(),
	}
	if prepared.Observation != nil {
		ack.Observation = executionplan.EncodeDormantBackingCandidate(*prepared.Observation)
	}
	return ack, nil
}

func (owner *InstanceRestoreWork) PostgresVerify(ctx context.Context, authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresVerifyRequest,
) (*agentpb.BackingChangePostgresVerifyAck, error) {
	scope := request.GetScope()
	placementRevision := request.GetManagedPlacementRevision()
	if owner == nil || ctx == nil || !scope.GetLookup() || placementRevision < 0 ||
		executionplan.RejectUnknown(request) != nil {
		return nil, invalidPostgresCandidateRequest()
	}
	expected, err := executionplan.DecodeDormantBackingCandidate(request.GetExpected())
	if err != nil {
		return nil, err
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := owner.readRunningAttempt(ctx, authorization, scope.GetAttempt())
	if err != nil {
		return nil, err
	}
	ref, at := backingChangeAttemptRef(view.Attempt.Attempt), time.Now().UTC()
	var prepared backingchange.PreparedReceipt
	anchor := scope.GetGrantRevision()
	if placementRevision != 0 {
		anchor = placementRevision
		prepared, err = owner.changes.PrepareVerifiedManagedPostgresCandidate(
			ctx,
			ref,
			view.Work.ReadRevision,
			scope,
			placementRevision,
			expected,
			at,
		)
	} else {
		prepared, err = owner.changes.PrepareVerifiedPostgresCandidate(ctx, ref, view.Work.ReadRevision, scope, expected, at)
	}
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(ctx, prepared.Change, session, anchor, prepared.ReplayRevision)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangePostgresVerifyAck{
		Attempt:       proto.CloneOf(scope.GetAttempt()),
		GrantRevision: scope.GetGrantRevision(),
		Observation: executionplan.EncodeDormantBackingCandidate(
			expected,
		),
		ReceiptRevision:          revision,
		ManagedPlacementRevision: placementRevision,
	}, nil
}

func invalidPostgresCandidateRequest() error {
	return errs.New(errs.KindValidationFailed, "Backing Service postgres candidate checkpoint request is invalid")
}
