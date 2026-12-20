package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) PostgresReplicationCutover(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	wire *agentpb.BackingChangePostgresReplicationCutoverRequest,
) (*agentpb.BackingChangePostgresReplicationCutoverReply, error) {
	if owner == nil || ctx == nil {
		return nil, invalidPostgresReplicationStandbyCheckpoint()
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	claimed, request, err := executionplan.OpenPostgresReplicationCutoverRequest(wire, authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, err := owner.readClaimedRunningAttempt(ctx, claimed)
	if err != nil {
		return nil, err
	}
	attempt, at := view.Attempt.Attempt, time.Now().UTC()
	if len(session) == 0 || !claimed.StartedAt.Equal(*attempt.StartedAt) || !at.Before(attempt.Deadline) {
		return nil, invalidPostgresReplicationStandbyCheckpoint()
	}
	reply, err := owner.postgresReplicationCutoverCheckpoint(ctx, view, request, session, at)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationCutoverReply(wire, authorization.Identity(), reply)
}

func (owner *InstanceRestoreWork) postgresReplicationCutoverCheckpoint(ctx context.Context, view workqueue.ResumeView,
	request executionplan.PostgresReplicationCutoverRequest, session []keyvalue.Condition, at time.Time,
) (executionplan.PostgresReplicationCutoverReply, error) {
	var zero executionplan.PostgresReplicationCutoverReply
	ref, revision := backingChangeAttemptRef(view.Attempt.Attempt), view.Work.ReadRevision
	fenceRevision := request.FenceRevision
	switch request.Action {
	case executionplan.PreparePostgresDisconnect:
		return owner.preparePostgresReplicationDisconnect(ctx, view, fenceRevision, session, at)
	case executionplan.AdmitPostgresDisconnect, executionplan.LookupPostgresDisconnect:
		var authority *native.PostgresReplicationWriterFenceAuthority
		if request.Preflight != nil {
			standby, err := owner.changes.ReadPostgresReplicationVerifiedStandby(ctx, ref, revision, at)
			if err != nil {
				return zero, err
			}
			authority, err = owner.readPostgresReplicationWriterFenceAuthority(ctx, view, standby.Standby)
			if err != nil {
				return zero, err
			}
		}
		prepared, err := owner.changes.PreparePostgresReplicationWriterFence(
			ctx,
			ref,
			revision,
			fenceRevision,
			authority,
			request.Preflight,
			at,
		)
		if err != nil {
			return zero, err
		}
		committed, err := owner.commitInstanceCheckpoint(
			ctx,
			prepared.Change,
			session,
			fenceRevision,
			prepared.ReplayRevision,
		)
		grant := prepared.Grant
		grant.Revision = committed
		return executionplan.PostgresReplicationCutoverReply{Revision: committed, Grant: &grant}, err
	case executionplan.RecordPostgresRestartExclusion, executionplan.LookupPostgresRestartExclusion:
		var grantRevision int64
		if request.RestartExclusion != nil {
			grantRevision = request.RestartExclusion.GrantRevision
		}
		prepared, err := owner.changes.CommitPostgresReplicationWriterRestartExclusion(
			ctx, ref, revision, fenceRevision, grantRevision, request.RestartExclusion, at, session,
		)
		if err != nil {
			return zero, err
		}
		return executionplan.PostgresReplicationCutoverReply{
			Revision:         prepared.ReplayRevision,
			Evidence:         prepared.Evidence,
			Grant:            &prepared.Grant,
			RestartExclusion: &prepared.Observation,
		}, nil
	case executionplan.RecordPostgresIsolation, executionplan.LookupPostgresIsolation:
		prepared, err := owner.changes.PreparePostgresReplicationWriterFenceObservation(
			ctx,
			ref,
			revision,
			fenceRevision,
			request.Observation,
			at,
		)
		if err != nil {
			return zero, err
		}
		committed, err := owner.commitInstanceCheckpoint(
			ctx,
			prepared.Change,
			session,
			prepared.Grant.Revision,
			prepared.ReplayRevision,
		)
		return executionplan.PostgresReplicationCutoverReply{
			Revision:    committed,
			Evidence:    prepared.Evidence,
			Observation: &prepared.Observation,
		}, err
	case executionplan.AdmitPostgresDrain, executionplan.LookupPostgresDrainGrant:
		prepared, err := owner.changes.PreparePostgresReplicationWriterDrain(
			ctx,
			ref,
			revision,
			fenceRevision,
			request.DrainPreflight,
			at,
		)
		if err != nil {
			return zero, err
		}
		grant := prepared.Grant
		committed, err := owner.commitInstanceCheckpoint(
			ctx,
			prepared.Change,
			session,
			grant.Preflight.Intent.IsolationRevision,
			prepared.ReplayRevision,
		)
		grant.Revision = committed
		return executionplan.PostgresReplicationCutoverReply{Revision: committed, DrainGrant: &grant}, err
	case executionplan.RecordPostgresDrain, executionplan.LookupPostgresDrain:
		prepared, err := owner.changes.PreparePostgresReplicationWriterDrainObservation(
			ctx,
			ref,
			revision,
			fenceRevision,
			request.DrainObservation,
			at,
		)
		if err != nil {
			return zero, err
		}
		observation := prepared.Observation
		committed, err := owner.commitInstanceCheckpoint(ctx, prepared.Change, session,
			max(observation.Intent.IsolationRevision, observation.GrantRevision), prepared.ReplayRevision)
		return executionplan.PostgresReplicationCutoverReply{
			Revision: committed,
			Evidence: prepared.Evidence,
			Drain:    &observation,
		}, err
	case executionplan.RecordPostgresWALCutoff, executionplan.LookupPostgresWALCutoff:
		var report *native.PostgresReplicationCutoffReport
		if proof := request.WAL; proof != nil {
			report = &native.PostgresReplicationCutoffReport{
				DrainRevision: proof.PriorRevision,
				DrainEvidence: proof.PriorEvidence,
				Reference:     proof.Reference,
				Cutoff:        proof.Proof,
				ObservedAt:    proof.ObservedAt,
			}
		}
		prepared, err := owner.changes.PreparePostgresReplicationCutoff(ctx, ref, revision, fenceRevision, report, at)
		if err != nil {
			return zero, err
		}
		recorded := prepared.Report
		committed, err := owner.commitInstanceCheckpoint(
			ctx,
			prepared.Change,
			session,
			recorded.DrainRevision,
			prepared.ReplayRevision,
		)
		return executionplan.PostgresReplicationCutoverReply{
			Revision: committed,
			Evidence: recorded.Reference,
			Cutoff: &executionplan.PostgresReplicationWALProof{
				PriorRevision: recorded.DrainRevision, PriorEvidence: recorded.DrainEvidence,
				Reference: recorded.Reference, Proof: recorded.Cutoff, ObservedAt: recorded.ObservedAt},
		}, err
	case executionplan.RecordPostgresStandbyReplay, executionplan.LookupPostgresStandbyReplay:
		var report *native.PostgresReplicationReplayReport
		if proof := request.WAL; proof != nil {
			report = &native.PostgresReplicationReplayReport{
				CutoffRevision: proof.PriorRevision,
				CutoffEvidence: proof.PriorEvidence,
				Reference:      proof.Reference,
				Proof:          proof.Proof,
				ObservedAt:     proof.ObservedAt,
			}
		}
		prepared, err := owner.changes.PreparePostgresReplicationReplay(
			ctx,
			ref,
			revision,
			fenceRevision,
			request.ReplayGrantRevision,
			report,
			at,
		)
		if err != nil {
			return zero, err
		}
		committed, err := owner.commitInstanceCheckpoint(
			ctx,
			prepared.Change,
			session,
			request.ReplayGrantRevision,
			prepared.ReplayRevision,
		)
		return executionplan.PostgresReplicationCutoverReply{Revision: committed, Evidence: prepared.Evidence}, err
	case executionplan.PreparePostgresPrivatePromotion,
		executionplan.AdmitPostgresPrivatePromotion,
		executionplan.LookupPostgresPrivatePromotionGrant,
		executionplan.RecordPostgresPrivatePromotion,
		executionplan.LookupPostgresPrivatePromotion:
		return owner.postgresReplicationPrivatePromotionCheckpoint(ctx, view, request, session, at)
	case executionplan.AdmitPostgresPrivateShutdown, executionplan.LookupPostgresPrivateShutdownGrant,
		executionplan.RecordPostgresPrivateShutdown, executionplan.LookupPostgresPrivateShutdown:
		return owner.postgresReplicationPrivateShutdownCheckpoint(ctx, view, request, session, at)
	case executionplan.AdmitPostgresStorageTransfer, executionplan.LookupPostgresStorageTransferGrant,
		executionplan.RecordPostgresStorageTransfer, executionplan.LookupPostgresStorageTransfer:
		return owner.postgresReplicationStorageTransferCheckpoint(ctx, view, request, session, at)
	case executionplan.AdmitPostgresServingCreate, executionplan.LookupPostgresServingCreateGrant,
		executionplan.RecordPostgresServingCreated, executionplan.LookupPostgresServingCreated:
		return owner.postgresReplicationServingCreateCheckpoint(ctx, view, request, session, at)
	case executionplan.AdmitPostgresServingStart, executionplan.LookupPostgresServingStartGrant,
		executionplan.RecordPostgresServingStarted, executionplan.LookupPostgresServingStarted:
		return owner.postgresReplicationServingStartCheckpoint(ctx, view, request, session, at)
	case executionplan.CommitPostgresServingEnable:
		return owner.postgresReplicationServingEnableCheckpoint(ctx, view, request, session, at)
	case executionplan.RecordPostgresDirectEndpoint, executionplan.LookupPostgresDirectEndpoint:
		return owner.postgresReplicationDirectEndpointCheckpoint(ctx, view, request, session, at)
	case executionplan.AdmitPostgresOriginalRetirement, executionplan.LookupPostgresOriginalRetirementGrant,
		executionplan.RecordPostgresOriginalRetired, executionplan.LookupPostgresOriginalRetired:
		return owner.postgresReplicationOriginalRetirementCheckpoint(ctx, view, request, session, at)
	case executionplan.AdmitPostgresReplacementRestart, executionplan.LookupPostgresReplacementRestartGrant,
		executionplan.RecordPostgresReplacementRestarted, executionplan.LookupPostgresReplacementRestarted:
		return owner.postgresReplicationReplacementRestartCheckpoint(ctx, view, request, session, at)
	default:
		return zero, invalidPostgresReplicationStandbyCheckpoint()
	}
}

func (owner *InstanceRestoreWork) preparePostgresReplicationDisconnect(ctx context.Context, view workqueue.ResumeView,
	fenceRevision int64, session []keyvalue.Condition, at time.Time,
) (executionplan.PostgresReplicationCutoverReply, error) {
	var zero executionplan.PostgresReplicationCutoverReply
	ref, revision := backingChangeAttemptRef(view.Attempt.Attempt), view.Work.ReadRevision
	// Once isolation is recorded, reopen its exact original preparation for
	// replay verification even after the FenceOriginal checkpoint advances.
	observation, err := owner.changes.ReadPostgresReplicationWriterFenceObservation(
		ctx,
		ref,
		revision,
		fenceRevision,
		at,
	)
	if err == nil {
		if _, err := owner.commitInstanceCheckpoint(ctx, observation.Change, session, fenceRevision, observation.ReplayRevision); err != nil {
			return zero, err
		}
		return executionplan.PostgresReplicationCutoverReply{
			Revision: fenceRevision,
			Preparation: &executionplan.PostgresReplicationDisconnectPreparation{
				Intent: observation.Observation.Intent, Standby: observation.Standby},
		}, nil
	}
	parent, err := owner.changes.PrepareGrant(ctx, ref, revision, 2, at)
	if err != nil {
		return zero, err
	}
	if parent.ReplayRevision != fenceRevision || parent.Effect.Step != backingchange.FenceOriginal ||
		len(parent.Change.Mutations) != 0 {
		keyvalue.ClearMutationValues(parent.Change.Mutations)
		return zero, invalidPostgresReplicationStandbyCheckpoint()
	}
	standby, err := owner.changes.ReadPostgresReplicationVerifiedStandby(ctx, ref, revision, at)
	if err != nil {
		return zero, err
	}
	authority, err := owner.readPostgresReplicationWriterFenceAuthority(ctx, view, standby.Standby)
	if err != nil {
		return zero, err
	}
	intent, err := backingchange.NewPostgresReplicationWriterFenceIntent(
		parent.Effect,
		fenceRevision,
		standby.Standby,
		standby.Revision,
		authority.Binding,
	)
	if err != nil {
		return zero, err
	}
	parent.Change.Conditions, err = native.JoinPostgresCredentialReadConditions(
		parent.Change.Conditions,
		standby.Conditions,
		authority.Conditions,
	)
	if err != nil {
		return zero, err
	}
	if _, err := owner.commitInstanceCheckpoint(ctx, parent.Change, session, fenceRevision, fenceRevision); err != nil {
		return zero, err
	}
	return executionplan.PostgresReplicationCutoverReply{
		Revision: fenceRevision,
		Preparation: &executionplan.PostgresReplicationDisconnectPreparation{
			Intent: intent, Standby: standby.Standby},
	}, nil
}
