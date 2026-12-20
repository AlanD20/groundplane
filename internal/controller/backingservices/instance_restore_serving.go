package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) PostgresServing(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresServingReport,
) (*agentpb.BackingChangePostgresServingAck, error) {
	if owner == nil || ctx == nil || request == nil || executionplan.RejectUnknown(request) != nil ||
		request.GetGrantRevision() <= 0 || request.GetObservedAtUnixNano() <= 0 || request.GetPostmasterStartedAtUnixNano() <= 0 {
		return nil, invalidPostgresEnableMessage()
	}
	started, err := executionplan.DecodeStartedBackingPostgresCandidate(request.GetStarted())
	if err != nil {
		return nil, err
	}
	observation := executionplan.PostgresServingObservation{
		Candidate:     started,
		ServerVersion: request.GetServerVersion(),
		PostmasterStartedAt: time.Unix(0, request.GetPostmasterStartedAtUnixNano()).
			UTC(),
		ObservedAt: time.Unix(0, request.GetObservedAtUnixNano()).UTC(),
	}
	if err := observation.Validate(); err != nil {
		return nil, err
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := owner.readRunningAttempt(ctx, authorization, request.GetAttempt())
	if err != nil {
		return nil, err
	}
	receipt, revision, err := owner.changes.PublishPostgresServingReceipt(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		backingchange.PostgresServingRequest{
			GrantRevision: request.GetGrantRevision(),
			Observation:   observation,
		},
		session,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangePostgresServingAck{Accepted: proto.CloneOf(request), ReceiptRevision: revision,
		ProofId: receipt.Proof.ID, ProofSha256: receipt.Proof.SHA256}, nil
}
