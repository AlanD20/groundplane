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

func (owner *InstanceRestoreWork) MySQLDormant(ctx context.Context, authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeMySQLDormantRequest,
) (*agentpb.BackingChangeMySQLDormantAck, error) {
	scope := request.GetScope()
	if owner == nil || ctx == nil || request == nil || !scope.GetLookup() ||
		executionplan.RejectUnknown(request) != nil ||
		request.GetLookup() == (request.GetRecord() != nil) {
		return nil, errs.New(errs.KindValidationFailed, "Backing Service MySQL dormant checkpoint request is invalid")
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := owner.readRunningAttempt(ctx, authorization, scope.GetAttempt())
	if err != nil {
		return nil, err
	}
	var submitted *executionplan.DormantBackingCandidate
	if !request.GetLookup() {
		candidate, err := executionplan.DecodeDormantBackingCandidate(request.GetRecord())
		if err != nil {
			return nil, err
		}
		submitted = &candidate
	}
	prepared, err := owner.changes.PrepareDormantMySQLCandidate(ctx, backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision, scope, submitted, time.Now().UTC())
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
	ack := &agentpb.BackingChangeMySQLDormantAck{Attempt: proto.CloneOf(scope.GetAttempt()),
		GrantRevision: scope.GetGrantRevision(), Lookup: request.GetLookup(), ObservationRevision: revision}
	if prepared.Observation != nil {
		ack.Observation = executionplan.EncodeDormantBackingCandidate(*prepared.Observation)
	}
	return ack, nil
}
