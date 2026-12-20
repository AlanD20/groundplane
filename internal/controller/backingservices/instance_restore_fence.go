package backingservices

import (
	"context"
	"time"

	backingmodel "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) PostgresFenceAction(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresFenceActionRequest,
) (*agentpb.BackingChangePostgresFenceActionAck, error) {
	if owner == nil || ctx == nil || request == nil || executionplan.RejectUnknown(request) != nil ||
		request.GetGrantRevision() <= 0 || request.GetStartedAtUnixNano() <= 0 {
		return nil, invalidPostgresFenceMessage()
	}
	var action backingchange.PostgresFenceAction
	switch request.GetAction() {
	case agentpb.BackingChangePostgresFenceAction_BACKING_CHANGE_POSTGRES_FENCE_ACTION_DISABLE_RESTART:
		action = backingchange.PostgresFenceDisableRestart
	case agentpb.BackingChangePostgresFenceAction_BACKING_CHANGE_POSTGRES_FENCE_ACTION_REQUEST_SHUTDOWN:
		action = backingchange.PostgresFenceRequestShutdown
	default:
		return nil, invalidPostgresFenceMessage()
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
	readRevision := view.Work.ReadRevision
	target, err := owner.changes.ReadPostgresFenceTarget(ctx, ref, readRevision)
	if err != nil {
		return nil, err
	}
	if target.ContainerID != request.GetContainerId() ||
		!target.StartedAt.Equal(time.Unix(0, request.GetStartedAtUnixNano())) {
		return nil, invalidPostgresFenceMessage()
	}
	prepared, err := owner.changes.PreparePostgresFenceAction(
		ctx,
		ref,
		readRevision,
		backingchange.PostgresFenceActionRequest{
			Action: action, GrantRevision: request.GetGrantRevision(), Target: target, RestartDisabled: request.GetRestartDisabled(),
			Storage: backingmodel.PostgresStorageIdentity{
				Device: request.GetDataDevice(),
				Inode:  request.GetDataInode(),
			},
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
	return &agentpb.BackingChangePostgresFenceActionAck{Admitted: proto.CloneOf(request), ActionRevision: revision,
		Replay: prepared.ReplayRevision > 0}, nil
}

func (owner *InstanceRestoreWork) PostgresFenceReport(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresFenceReport,
) (*agentpb.BackingChangePostgresFenceReceiptAck, error) {
	if owner == nil || ctx == nil || request == nil || executionplan.RejectUnknown(request) != nil ||
		request.GetGrantRevision() <= 0 || request.GetObservedAtUnixNano() <= 0 {
		return nil, invalidPostgresFenceMessage()
	}
	observed := backingchange.PostgresFenceReceiptRequest{GrantRevision: request.GetGrantRevision(),
		ObservedAt: time.Unix(0, request.GetObservedAtUnixNano()).UTC()}
	switch result := request.GetResult().(type) {
	case *agentpb.BackingChangePostgresFenceReport_Original:
		original := result.Original
		if original == nil || original.ExitCode == nil || original.GetStartedAtUnixNano() <= 0 || original.GetFinishedAtUnixNano() <= 0 {
			return nil, invalidPostgresFenceMessage()
		}
		observed.Present = &backingchange.PostgresFencePresent{ContainerID: original.GetContainerId(), Status: "exited",
			StartedAt: time.Unix(0, original.GetStartedAtUnixNano()).UTC(), FinishedAt: time.Unix(0, original.GetFinishedAtUnixNano()).UTC(),
			RestartDisabled: original.GetRestartDisabled(), ExitCode: int(original.GetExitCode()),
			Storage: backingmodel.PostgresStorageIdentity{Device: original.GetDataDevice(), Inode: original.GetDataInode()}}
	case *agentpb.BackingChangePostgresFenceReport_Absence:
		absence := result.Absence
		if absence == nil {
			return nil, invalidPostgresFenceMessage()
		}
		observed.Absence = &backingchange.PostgresFenceAbsence{ProjectID: absence.GetProjectId(), EnvironmentID: absence.GetEnvironmentId(),
			ServiceID: absence.GetServiceId(), PriorContainerID: absence.GetPriorContainerId(), ConsumerNetworkID: absence.GetConsumerNetworkId(),
			ConsumerDockerID: absence.GetConsumerDockerId(), DormantCandidateID: absence.GetDormantCandidateId(),
			CheckedConsumerIDs: absence.GetCheckedConsumerIds(), ObservedVolumeIDs: absence.GetObservedVolumeIds(),
			PrivateDockerID: absence.GetPrivateDockerId(), InactiveProxyID: absence.GetInactiveProxyId(),
			InactiveProxyEpoch: absence.GetInactiveProxyEpoch()}
	default:
		return nil, invalidPostgresFenceMessage()
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := owner.readRunningAttempt(ctx, authorization, request.GetAttempt())
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PreparePostgresFenceReceipt(ctx, backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision, observed, time.Now().UTC())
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
	return &agentpb.BackingChangePostgresFenceReceiptAck{Accepted: proto.CloneOf(request), ReceiptRevision: revision,
		ProofId: proof.ID, ProofSha256: proof.SHA256}, nil
}

func invalidPostgresFenceMessage() error {
	return errs.New(errs.KindValidationFailed, "Backing Service PostgreSQL fence message is invalid")
}
