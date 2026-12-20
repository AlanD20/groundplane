package backingservices

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) PostgresReplicationStandbyCreate(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	wire *agentpb.BackingChangePostgresReplicationStandbyCreateRequest,
) (*agentpb.BackingChangePostgresReplicationStandbyCreateReply, error) {
	if owner == nil || ctx == nil {
		return nil, invalidPostgresReplicationStandbyCreateCheckpoint()
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	claimed, request, err := executionplan.OpenPostgresReplicationStandbyCreateRequest(wire, authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, err := owner.readClaimedRunningAttempt(ctx, claimed)
	if err != nil {
		return nil, err
	}
	attempt, at := view.Attempt.Attempt, time.Now().UTC()
	if len(session) == 0 || !claimed.StartedAt.Equal(*attempt.StartedAt) || !at.Before(attempt.Deadline) {
		return nil, invalidPostgresReplicationStandbyCreateCheckpoint()
	}
	prepared, err := owner.preparePostgresReplicationStandbyCreate(
		ctx,
		backingChangeAttemptRef(attempt),
		view.Work.ReadRevision,
		request,
		at,
	)
	if err != nil {
		return nil, err
	}
	mutations := prepared.change.Mutations
	if prepared.replayRevision > 0 && len(mutations) != 0 ||
		prepared.replayRevision == 0 && (!prepared.submitted || len(mutations) != 1) {
		keyvalue.ClearMutationValues(mutations)
		return nil, invalidPostgresReplicationStandbyCreateCheckpoint()
	}
	committed, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.change,
		session,
		prepared.minimum,
		prepared.replayRevision,
	)
	if err != nil {
		return nil, err
	}
	if committed <= prepared.minimum {
		return nil, invalidPostgresReplicationStandbyCreateCheckpoint()
	}
	reply := prepared.reply
	reply.Revision, reply.Replay = committed, prepared.replayRevision != 0
	if grant := reply.Grant; grant != nil {
		grant.Revision, grant.Replay = committed, reply.Replay
		if !reply.Replay && !time.Now().Before(grant.ExpiresAt) {
			return nil, invalidPostgresReplicationStandbyCreateCheckpoint()
		}
	}
	return executionplan.EncodePostgresReplicationStandbyCreateReply(wire, authorization.Identity(), reply)
}

type preparedPostgresReplicationStandbyCreate struct {
	change         workqueue.Change
	reply          executionplan.PostgresReplicationStandbyCreateReply
	minimum        int64
	replayRevision int64
	submitted      bool
}

func (owner *InstanceRestoreWork) preparePostgresReplicationStandbyCreate(
	ctx context.Context,
	ref native.AttemptRef,
	revision int64,
	request executionplan.PostgresReplicationStandbyCreateRequest,
	at time.Time,
) (preparedPostgresReplicationStandbyCreate, error) {
	var zero preparedPostgresReplicationStandbyCreate
	verify := request.VerifyCandidateRevision
	switch request.Action {
	case executionplan.PostgresReplicationStandbyCreateAdmissionLookup,
		executionplan.PostgresReplicationStandbyCreateAdmit:
		prepared, err := owner.changes.PreparePostgresReplicationStandbyCreate(
			ctx,
			ref,
			revision,
			verify,
			request.Preflight,
			at,
		)
		if err != nil {
			return zero, err
		}
		grant := change.PostgresReplicationStandbyCreateGrant{
			Preflight:  prepared.Preflight,
			AdmittedAt: prepared.RecordedAt,
			ExpiresAt:  prepared.ExpiresAt,
		}
		return preparedPostgresReplicationStandbyCreate{
			change:         prepared.Change,
			minimum:        prepared.Preflight.SourceReceiptRevision,
			replayRevision: prepared.ReplayRevision,
			submitted:      request.Preflight != nil,
			reply: executionplan.PostgresReplicationStandbyCreateReply{
				Grant:      &grant,
				RecordedAt: prepared.RecordedAt,
			},
		}, nil
	case executionplan.PostgresReplicationStandbyCreateReceiptLookup,
		executionplan.PostgresReplicationStandbyCreateReceipt:
		prepared, err := owner.changes.PreparePostgresReplicationStandbyCreated(
			ctx,
			ref,
			revision,
			verify,
			request.Observation,
			at,
		)
		if err != nil {
			return zero, err
		}
		return preparedPostgresReplicationStandbyCreate{
			change:         prepared.Change,
			minimum:        prepared.Observation.GrantRevision,
			replayRevision: prepared.ReplayRevision,
			submitted:      request.Observation != nil,
			reply: executionplan.PostgresReplicationStandbyCreateReply{
				Observation: &prepared.Observation, Evidence: prepared.Evidence, RecordedAt: prepared.RecordedAt,
			},
		}, nil
	default:
		return zero, invalidPostgresReplicationStandbyCreateCheckpoint()
	}
}

func invalidPostgresReplicationStandbyCreateCheckpoint() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL standby Create requires the exact authenticated attempt and retained placement authority",
	)
}
