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

func (owner *InstanceRestoreWork) PostgresReplicationPreparation(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	wire *agentpb.BackingChangePostgresReplicationPreparationRequest,
) (*agentpb.BackingChangePostgresReplicationPreparationReply, error) {
	if owner == nil || ctx == nil {
		return nil, invalidPostgresReplicationStandbyCheckpoint()
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	claimed, request, err := executionplan.DecodePostgresReplicationPreparationRequest(wire, authorization.Identity())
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
	checkpoint, err := owner.preparePostgresReplicationCheckpoint(
		ctx,
		backingChangeAttemptRef(attempt),
		view.Work.ReadRevision,
		request,
		at,
	)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearMutationValues(checkpoint.change.Mutations)
	switch len(checkpoint.change.Mutations) {
	case 0:
		if checkpoint.replay <= checkpoint.parent {
			return nil, invalidPostgresReplicationStandbyCheckpoint()
		}
	case 1:
		if checkpoint.replay != 0 || !checkpoint.submitted {
			return nil, invalidPostgresReplicationStandbyCheckpoint()
		}
	default:
		return nil, invalidPostgresReplicationStandbyCheckpoint()
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		checkpoint.change,
		session,
		checkpoint.parent,
		checkpoint.replay,
	)
	if err != nil {
		return nil, err
	}
	reply := checkpoint.reply
	reply.Revision, reply.Replay = revision, checkpoint.replay != 0
	if reply.SlotGrant != nil {
		reply.SlotGrant.Revision, reply.SlotGrant.Replay = revision, reply.Replay
	}
	if reply.WALGrant != nil {
		reply.WALGrant.Revision, reply.WALGrant.Replay = revision, reply.Replay
	}
	return executionplan.EncodePostgresReplicationPreparationReply(wire, authorization.Identity(), reply)
}

type postgresReplicationCheckpoint struct {
	change    workqueue.Change
	reply     executionplan.PostgresReplicationPreparationReply
	parent    int64
	replay    int64
	submitted bool
}

func (owner *InstanceRestoreWork) preparePostgresReplicationCheckpoint(
	ctx context.Context,
	ref native.AttemptRef,
	revision int64,
	request executionplan.PostgresReplicationPreparationRequest,
	at time.Time,
) (postgresReplicationCheckpoint, error) {
	var zero postgresReplicationCheckpoint
	verify := request.VerifyCandidateRevision
	switch request.Action {
	case executionplan.AdmitPostgresReplicationWALPolicy, executionplan.LookupPostgresReplicationWALGrant:
		prepared, err := owner.changes.PreparePostgresReplicationWALPolicyInstall(
			ctx,
			ref,
			revision,
			verify,
			request.WALPolicy,
			at,
		)
		if err != nil {
			return zero, err
		}
		if prepared.Grant.Policy.Intent != request.Intent {
			keyvalue.ClearMutationValues(prepared.Change.Mutations)
			return zero, invalidPostgresReplicationStandbyCheckpoint()
		}
		return postgresReplicationCheckpoint{change: prepared.Change, parent: verify, replay: prepared.ReplayRevision,
			submitted: request.WALPolicy != nil, reply: executionplan.PostgresReplicationPreparationReply{
				WALGrant: &prepared.Grant, Evidence: prepared.Evidence, RecordedAt: prepared.Grant.AdmittedAt,
			}}, nil
	case executionplan.RecordPostgresReplicationWALPolicy:
		prepared, err := owner.changes.PreparePostgresReplicationWALPolicyInstalled(
			ctx,
			ref,
			revision,
			verify,
			*request.WALInstalled,
			at,
		)
		if err != nil {
			return zero, err
		}
		if prepared.Intent != request.Intent {
			keyvalue.ClearMutationValues(prepared.Change.Mutations)
			return zero, invalidPostgresReplicationStandbyCheckpoint()
		}
		return postgresReplicationCheckpoint{change: prepared.Change, parent: request.WALInstalled.GrantRevision,
			replay: prepared.ReplayRevision, submitted: true, reply: executionplan.PostgresReplicationPreparationReply{
				WALInstalled: &prepared.Observation, Evidence: prepared.Evidence, RecordedAt: prepared.RecordedAt,
			}}, nil
	case executionplan.AdmitPostgresReplicationSlot, executionplan.LookupPostgresReplicationSlotGrant:
		prepared, err := owner.changes.PreparePostgresReplicationSlotAdmission(
			ctx,
			ref,
			revision,
			verify,
			request.SlotPreflight,
			at,
		)
		if err != nil {
			return zero, err
		}
		if prepared.Preflight.Intent != request.Intent {
			keyvalue.ClearMutationValues(prepared.Change.Mutations)
			return zero, invalidPostgresReplicationStandbyCheckpoint()
		}
		grant := backingchange.PostgresReplicationSlotGrant{
			Preflight:  prepared.Preflight,
			AdmittedAt: prepared.RecordedAt,
		}
		return postgresReplicationCheckpoint{change: prepared.Change, parent: verify, replay: prepared.ReplayRevision,
			submitted: request.SlotPreflight != nil,
			reply: executionplan.PostgresReplicationPreparationReply{
				SlotGrant:  &grant,
				RecordedAt: prepared.RecordedAt,
			}}, nil
	case executionplan.RecordPostgresReplicationSlot, executionplan.LookupPostgresReplicationSlotReceipt:
		prepared, err := owner.changes.PreparePostgresReplicationSlotReceipt(
			ctx,
			ref,
			revision,
			verify,
			request.SlotReceipt,
			at,
		)
		if err != nil {
			return zero, err
		}
		if prepared.Receipt.Intent != request.Intent || prepared.Receipt.GrantRevision != request.SlotGrantRevision {
			keyvalue.ClearMutationValues(prepared.Change.Mutations)
			return zero, invalidPostgresReplicationStandbyCheckpoint()
		}
		return postgresReplicationCheckpoint{
			change:    prepared.Change,
			parent:    request.SlotGrantRevision,
			replay:    prepared.ReplayRevision,
			submitted: request.SlotReceipt != nil,
			reply: executionplan.PostgresReplicationPreparationReply{
				SlotReceipt: &prepared.Receipt, Evidence: prepared.Evidence, RecordedAt: prepared.RecordedAt,
			},
		}, nil
	case executionplan.AdmitPostgresReplicationSeedLaunch, executionplan.LookupPostgresReplicationSeedLaunch:
		binding, err := owner.changes.ReadPostgresReplicationSeedBinding(ctx, ref, revision, verify, at)
		if err != nil {
			return zero, err
		}
		if binding.SlotReceipt.Intent != request.Intent || binding.SlotReceiptRevision != request.SlotReceiptRevision ||
			binding.SlotReceiptEvidence != request.SlotReceiptEvidence {
			return zero, invalidPostgresReplicationStandbyCheckpoint()
		}
		prepared, err := owner.changes.PreparePostgresReplicationSeedLaunch(
			ctx,
			ref,
			revision,
			verify,
			request.SeedLaunch,
			at,
		)
		if err != nil {
			return zero, err
		}
		return postgresReplicationCheckpoint{
			change:    prepared.Change,
			parent:    binding.SlotReceiptRevision,
			replay:    prepared.ReplayRevision,
			submitted: request.SeedLaunch != nil,
			reply: executionplan.PostgresReplicationPreparationReply{
				SeedLaunch: &prepared.Launch,
				RecordedAt: prepared.RecordedAt,
			},
		}, nil
	default:
		return zero, invalidPostgresReplicationStandbyCheckpoint()
	}
}
