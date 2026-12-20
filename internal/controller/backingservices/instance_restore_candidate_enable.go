package backingservices

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) PostgresFinalData(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresFinalDataRequest,
) (*agentpb.BackingChangePostgresFinalDataAck, error) {
	if owner == nil || ctx == nil || request == nil || executionplan.RejectUnknown(request) != nil ||
		request.GetGrantRevision() <= 0 || request.GetObservedAtUnixNano() <= 0 {
		return nil, invalidPostgresEnableMessage()
	}
	observed, err := executionplan.DecodeDormantBackingCandidate(request.GetCandidate())
	if err != nil {
		return nil, err
	}
	artifact := workexecution.Input{ID: request.GetArtifactId(), SHA256: request.GetArtifactSha256()}
	if artifact.Validate() != nil {
		return nil, invalidPostgresEnableMessage()
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := owner.readRunningAttempt(ctx, authorization, request.GetAttempt())
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PreparePostgresFinalDataReceipt(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		backingchange.PostgresFinalDataRequest{
			GrantRevision: request.GetGrantRevision(),
			ObservedAt:    time.Unix(0, request.GetObservedAtUnixNano()).UTC(),
			Candidate:     observed,
			Artifact:      artifact,
		},
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		request.GetGrantRevision(),
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	proof := prepared.Receipt.Proof
	return &agentpb.BackingChangePostgresFinalDataAck{Accepted: proto.CloneOf(request), ReceiptRevision: revision,
		ProofId: proof.ID, ProofSha256: proof.SHA256}, nil
}

func (owner *InstanceRestoreWork) PostgresStart(ctx context.Context, authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresStartRequest,
) (*agentpb.BackingChangePostgresStartAck, error) {
	if owner == nil || ctx == nil || request == nil || executionplan.RejectUnknown(request) != nil ||
		request.GetGrantRevision() <= 0 {
		return nil, invalidPostgresEnableMessage()
	}
	candidate, err := executionplan.DecodeDormantBackingCandidate(request.GetCandidate())
	if err != nil {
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
	prepared, err := owner.changes.PreparePostgresCandidateStart(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		backingchange.PostgresCandidateStartRequest{
			GrantRevision: request.GetGrantRevision(),
			Candidate:     candidate,
		},
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		request.GetGrantRevision(),
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangePostgresStartAck{Admitted: proto.CloneOf(request), DispatchRevision: revision,
		Replay: prepared.ReplayRevision > 0, AdmittedAtUnixNano: prepared.AdmittedAt.UnixNano()}, nil
}

func (owner *InstanceRestoreWork) PostgresRunning(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresRunningReport,
) (*agentpb.BackingChangePostgresRunningAck, error) {
	if owner == nil || ctx == nil || request == nil || executionplan.RejectUnknown(request) != nil ||
		request.GetGrantRevision() <= 0 || request.GetObservedAtUnixNano() <= 0 {
		return nil, invalidPostgresEnableMessage()
	}
	started, err := executionplan.DecodeStartedBackingPostgresCandidate(request.GetStarted())
	if err != nil {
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
	ref := backingChangeAttemptRef(view.Attempt.Attempt)
	observedAt := time.Unix(0, request.GetObservedAtUnixNano()).UTC()
	now := time.Now().UTC()
	var checkpoint backingchange.PreparedReceipt
	var receipt change.Receipt
	switch request.GetStep() {
	case agentpb.BackingChangePostgresRunningStep_BACKING_CHANGE_POSTGRES_RUNNING_STEP_ENABLED:
		if request.GetDispatchRevision() <= request.GetGrantRevision() {
			return nil, invalidPostgresEnableMessage()
		}
		prepared, err := owner.changes.PreparePostgresCandidateEnabled(
			ctx,
			ref,
			view.Work.ReadRevision,
			backingchange.PostgresCandidateEnabledRequest{
				GrantRevision:    request.GetGrantRevision(),
				DispatchRevision: request.GetDispatchRevision(),
				ObservedAt:       observedAt,
				Started:          started,
			},
			now,
		)
		if err != nil {
			return nil, err
		}
		checkpoint, receipt = prepared.PreparedReceipt, prepared.Receipt
	case agentpb.BackingChangePostgresRunningStep_BACKING_CHANGE_POSTGRES_RUNNING_STEP_DIRECT_ENDPOINT:
		if request.GetDispatchRevision() != 0 {
			return nil, invalidPostgresEnableMessage()
		}
		prepared, err := owner.changes.PreparePostgresEndpointObserved(
			ctx,
			ref,
			view.Work.ReadRevision,
			backingchange.PostgresEndpointObservedRequest{
				GrantRevision: request.GetGrantRevision(),
				ObservedAt:    observedAt,
				Started:       started,
			},
			now,
		)
		if err != nil {
			return nil, err
		}
		checkpoint, receipt = prepared.PreparedReceipt, prepared.Receipt
	default:
		return nil, invalidPostgresEnableMessage()
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		checkpoint.Change,
		session,
		request.GetGrantRevision(),
		checkpoint.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangePostgresRunningAck{Accepted: proto.CloneOf(request), ReceiptRevision: revision,
		ProofId: receipt.Proof.ID, ProofSha256: receipt.Proof.SHA256}, nil
}

func invalidPostgresEnableMessage() error {
	return errs.New(errs.KindValidationFailed, "Backing Service PostgreSQL enable message is invalid")
}
