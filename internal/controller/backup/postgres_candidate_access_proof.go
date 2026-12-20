package backup

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (delivery *PostgresCandidateCredentialDelivery) PostgresCandidateAccessProof(ctx context.Context,
	auth agentregistration.WorkAuthorization, request *agentpb.BackingChangePostgresAccessProofRequest,
) ([]byte, int64, error) {
	if _, err := postgrescandidateaccess.AccessProofRequestRoute(request); err != nil {
		return nil, 0, err
	}
	session, err := auth.Conditions()
	if err != nil {
		return nil, 0, err
	}
	candidate := request.GetCandidate()
	selector := delivery.selector
	var proof *postgrescandidateaccess.Proof
	if !request.GetLookup() {
		observed, err := postgrescandidateaccess.OpenProof(request.GetRecord(), candidate)
		if err != nil {
			return nil, 0, err
		}
		capture, err := selector.capture(ctx, auth, candidate.GetScope(), nil)
		if err != nil {
			return nil, 0, err
		}
		approved := capture.review
		if observed.Scope != approved.Scope || observed.ConsumerCount != len(approved.Review.Consumers) ||
			observed.CredentialsVerified != len(approved.Review.Credentials) {
			return nil, 0, invalidPostgresCandidateCredential()
		}
		session, err = backingchange.JoinPostgresCredentialReadConditions(session, capture.conditions)
		if err != nil {
			return nil, 0, err
		}
		proof = &observed
	}
	claimed, err := workexecution.DecodeAgentAttempt(candidate.GetScope().GetAttempt(), auth.Identity())
	if err != nil {
		return nil, 0, err
	}
	view, err := selector.queue.ReadResume(ctx, claimed.TaskID, claimed.WorkItemID, claimed.ID, claimed.Executor)
	if err != nil {
		return nil, 0, err
	}
	if !view.CurrentExecutor || !view.ActiveAttempt || !workexecution.SameAssignment(claimed, view.Attempt.Attempt) ||
		view.Work.Item.Item.Operation != workexecution.BackingChange || view.Attempt.Attempt.StartedAt == nil {
		return nil, 0, invalidPostgresCandidateCredential()
	}
	ctx, cancel := context.WithDeadline(ctx, claimed.Deadline)
	defer cancel()
	ref := backingchange.AttemptRef{
		TaskID:    claimed.TaskID,
		WorkID:    claimed.WorkItemID,
		AttemptID: claimed.ID,
		Executor:  claimed.Executor,
	}
	prepared, err := selector.changes.PreparePostgresCandidateAccessProof(
		ctx,
		ref,
		view.Work.ReadRevision,
		request,
		proof,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, 0, err
	}
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	prepared.Change.Conditions, err = backingchange.JoinPostgresCredentialReadConditions(
		prepared.Change.Conditions,
		session,
	)
	if err != nil {
		return nil, 0, err
	}
	selected := prepared.ReplayRevision
	if len(prepared.Change.Mutations) == 0 {
		if err := selector.changes.ConfirmGrantReplay(ctx, prepared.Change.Conditions); err != nil {
			return nil, 0, err
		}
	} else {
		result, err := selector.queue.Commit(ctx, prepared.Change)
		keyvalue.ClearValues(result.FailureReads)
		if err != nil {
			return nil, 0, err
		}
		if !result.Succeeded {
			return nil, 0, invalidPostgresCandidateCredential()
		}
		selected = result.Revision
	}
	if prepared.Observation == nil {
		return nil, 0, nil
	}
	raw, err := postgrescandidateaccess.EncodeProof(*prepared.Observation, candidate)
	if err != nil {
		return nil, 0, err
	}
	return raw, selected, nil
}
