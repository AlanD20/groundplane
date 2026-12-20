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

// PostgresReplicationProtectedSetup accepts only the native protected
// material, one-use source install, and exact readback transactions.
func (owner *InstanceRestoreWork) PostgresReplicationProtectedSetup(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	wire *agentpb.BackingChangePostgresReplicationProtectedSetupRequest,
) (*agentpb.BackingChangePostgresReplicationProtectedSetupReply, error) {
	if owner == nil || ctx == nil {
		return nil, invalidPostgresReplicationProtectedSetupCheckpoint()
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	claimed, request, err := executionplan.OpenPostgresReplicationProtectedSetupRequest(wire, authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, err := owner.readClaimedRunningAttempt(ctx, claimed)
	if err != nil {
		return nil, err
	}
	attempt, at := view.Attempt.Attempt, time.Now().UTC()
	if len(session) == 0 || !claimed.StartedAt.Equal(*attempt.StartedAt) || !at.Before(attempt.Deadline) {
		return nil, invalidPostgresReplicationProtectedSetupCheckpoint()
	}
	prepared, err := owner.preparePostgresReplicationProtectedSetup(
		ctx,
		backingChangeAttemptRef(attempt),
		view.Work.ReadRevision,
		request,
		at,
	)
	if err != nil {
		return nil, err
	}
	if prepared.replayRevision > 0 && len(prepared.change.Mutations) != 0 ||
		prepared.replayRevision == 0 && (!prepared.submitted || len(prepared.change.Mutations) != 1) {
		keyvalue.ClearMutationValues(prepared.change.Mutations)
		return nil, invalidPostgresReplicationProtectedSetupCheckpoint()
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
		return nil, invalidPostgresReplicationProtectedSetupCheckpoint()
	}
	reply := prepared.reply
	reply.Revision, reply.Replay = committed, prepared.replayRevision != 0
	if grant := reply.Install; grant != nil {
		grant.Revision, grant.Replay = committed, reply.Replay
		if !reply.Replay && !time.Now().Before(grant.ExpiresAt) {
			return nil, invalidPostgresReplicationProtectedSetupCheckpoint()
		}
	}
	return executionplan.EncodePostgresReplicationProtectedSetupReply(wire, authorization.Identity(), reply)
}

type preparedPostgresReplicationProtectedSetup struct {
	change         workqueue.Change
	reply          executionplan.PostgresReplicationProtectedSetupReply
	minimum        int64
	replayRevision int64
	submitted      bool
}

func (owner *InstanceRestoreWork) preparePostgresReplicationProtectedSetup(
	ctx context.Context,
	ref native.AttemptRef,
	revision int64,
	request executionplan.PostgresReplicationProtectedSetupRequest,
	at time.Time,
) (preparedPostgresReplicationProtectedSetup, error) {
	var zero preparedPostgresReplicationProtectedSetup
	verify := request.VerifyCandidateRevision
	switch request.Action {
	case executionplan.PostgresReplicationProtectedSetupMaterialLookup,
		executionplan.PostgresReplicationProtectedSetupMaterialProof:
		prepared, err := owner.changes.PreparePostgresReplicationProtectedMaterials(
			ctx,
			ref,
			revision,
			verify,
			request.Materials,
			at,
		)
		if err != nil {
			return zero, err
		}
		return preparedPostgresReplicationProtectedSetup{
			change:         prepared.Change,
			minimum:        max(verify, prepared.Basis.SeedRevision, prepared.Basis.AttachedRevision),
			replayRevision: prepared.ReplayRevision,
			submitted:      request.Materials != nil,
			reply: executionplan.PostgresReplicationProtectedSetupReply{
				Materials:  &prepared.Materials,
				Evidence:   prepared.Evidence,
				RecordedAt: prepared.RecordedAt,
			},
		}, nil
	case executionplan.PostgresReplicationProtectedSetupInstallLookup,
		executionplan.PostgresReplicationProtectedSetupInstall:
		prepared, err := owner.changes.PreparePostgresReplicationProtectedSourceInstall(
			ctx,
			ref,
			revision,
			verify,
			request.Install,
			at,
		)
		if err != nil {
			return zero, err
		}
		grant := change.PostgresReplicationProtectedSourceInstallGrant{
			MaterialRevision: prepared.MaterialRevision,
			MaterialEvidence: prepared.MaterialEvidence,
			SourceConfig:     prepared.Materials.SourceConfig,
			AdmittedAt:       prepared.RecordedAt,
			ExpiresAt:        prepared.ExpiresAt,
		}
		return preparedPostgresReplicationProtectedSetup{
			change:         prepared.Change,
			minimum:        max(verify, prepared.MaterialRevision),
			replayRevision: prepared.ReplayRevision,
			submitted:      request.Install != nil,
			reply: executionplan.PostgresReplicationProtectedSetupReply{
				Install:    &grant,
				Evidence:   prepared.MaterialEvidence,
				RecordedAt: prepared.RecordedAt,
			},
		}, nil
	case executionplan.PostgresReplicationProtectedSetupReceiptLookup,
		executionplan.PostgresReplicationProtectedSetupReceipt:
		prepared, err := owner.changes.PreparePostgresReplicationProtectedSourceReceipt(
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
		return preparedPostgresReplicationProtectedSetup{
			change:         prepared.Change,
			minimum:        max(verify, prepared.Observation.AdmissionRevision),
			replayRevision: prepared.ReplayRevision,
			submitted:      request.Observation != nil,
			reply: executionplan.PostgresReplicationProtectedSetupReply{
				Observation: &prepared.Observation,
				Evidence:    prepared.Evidence,
				RecordedAt:  prepared.RecordedAt,
			},
		}, nil
	default:
		return zero, invalidPostgresReplicationProtectedSetupCheckpoint()
	}
}

func invalidPostgresReplicationProtectedSetupCheckpoint() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL protected replication setup requires the exact authenticated attempt and retained setup authority",
	)
}
