package backup

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (delivery *PostgresCandidateCredentialDelivery) PostgresServingAccessProof(ctx context.Context,
	auth agentregistration.WorkAuthorization, wire *agentpb.BackingChangePostgresServingAccessProof,
) (int64, error) {
	request, claimed, err := postgrescandidateaccess.OpenAuthenticatedServingScope(wire.GetScope(), auth.Identity())
	if err != nil {
		return 0, err
	}
	_, proof, err := postgrescandidateaccess.OpenServingAccessProof(wire)
	if err != nil {
		return 0, err
	}
	var revision int64
	_, err = delivery.withPostgresServingCredentials(ctx, auth, claimed, request, true, func(ctx context.Context,
		capture postgresServingCredentialCapture, _ []backingchange.PostgresCandidateCredential,
	) error {
		if err := verifyPostgresServingProbeMatrix(capture.review, capture.reference, proof); err != nil {
			return err
		}
		ref := backingchange.AttemptRef{
			TaskID:    claimed.TaskID,
			WorkID:    claimed.WorkItemID,
			AttemptID: claimed.ID,
			Executor:  claimed.Executor,
		}
		selector := delivery.selector
		var change workqueue.Change
		if request.Replacement == (postgrescandidateaccess.ServingReplacement{}) {
			prepared, err := selector.changes.PreparePostgresServingAccessProof(ctx, ref, capture.readRevision, request,
				proof, capture.conditions, time.Now().UTC(), claimed.Deadline)
			if err != nil {
				return err
			}
			change, revision = prepared.Change, prepared.ReplayRevision
		} else {
			prepared, err := selector.changes.PrepareInterruptedPostgresServingAccessProof(ctx, ref, capture.readRevision,
				request, proof, auth.Identity(), capture.conditions, time.Now().UTC())
			if err != nil {
				return err
			}
			change, revision = prepared.Change, prepared.ReplayRevision
		}
		defer keyvalue.ClearMutationValues(change.Mutations)
		if len(change.Mutations) == 0 {
			if revision <= max(request.GrantRevision, request.Replacement.AuthorizationRevision) {
				return invalidPostgresCandidateCredential()
			}
			if capture.replicationRecovery {
				return selector.changes.ConfirmInterruptedPostgresReplicationServingAccess(ctx, change.Conditions)
			}
			return selector.changes.ConfirmGrantReplay(ctx, change.Conditions)
		}
		var result keyvalue.TransactionResult
		if capture.replicationRecovery {
			result, err = selector.changes.CommitInterruptedPostgresReplicationServingAccessProof(ctx, change)
		} else {
			result, err = selector.queue.Commit(ctx, change)
		}
		keyvalue.ClearValues(result.FailureReads)
		if err != nil {
			return err
		}
		if !result.Succeeded ||
			result.Revision <= max(request.GrantRevision, request.Replacement.AuthorizationRevision) {
			return invalidPostgresCandidateCredential()
		}
		revision = result.Revision
		return nil
	})
	if err != nil {
		return 0, err
	}
	return revision, nil
}

func verifyPostgresServingProbeMatrix(review postgrescandidateaccess.Review, reference workexecution.Input,
	proof postgrescandidateaccess.ServingAccessProof,
) error {
	targets, err := postgrescandidateaccess.ServingTargets(review)
	if err != nil {
		return err
	}
	matrixDigest, err := postgrescandidateaccess.ServingTargetsDigest(targets)
	if err != nil || len(targets) == 0 || len(targets) != proof.CheckCount || proof.ChecksSHA256 != matrixDigest ||
		proof.Review != reference {
		return invalidPostgresCandidateCredential()
	}
	return nil
}
