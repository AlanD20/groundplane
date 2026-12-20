package backingservices

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// PostgresReplicationBridge opens an exact active Work attempt on the
// authenticated channel before selecting the native topology and ledger rows.
// Admission and receipt preparation use that same fixed read revision.
func (owner *InstanceRestoreWork) PostgresReplicationBridge(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	wire *agentpb.BackingChangePostgresReplicationBridgeRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeReply, error) {
	if owner == nil || ctx == nil {
		return nil, invalidPostgresReplicationBridgeCheckpoint()
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	claimed, request, err := executionplan.DecodePostgresReplicationBridgeRequest(wire, authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, err := owner.readClaimedRunningAttempt(ctx, claimed)
	if err != nil {
		return nil, err
	}
	attempt, at := view.Attempt.Attempt, time.Now().UTC()
	if !at.Before(attempt.Deadline) {
		return nil, invalidPostgresReplicationBridgeCheckpoint()
	}
	ref := backingChangeAttemptRef(attempt)
	prepared, err := owner.changes.PreparePostgresReplicationPrivateBridgeAdmission(ctx, ref, view.Work.ReadRevision,
		request.Scope.VerifyCandidateRevision, request.Action, request.Preflight, at)
	if err != nil {
		return nil, err
	}
	switch request.Mode {
	case executionplan.PostgresReplicationBridgePreflight, executionplan.PostgresReplicationBridgeGrantLookup:
		grant, err := owner.commitPostgresReplicationBridgeAdmission(ctx, session, request, prepared, at)
		if err != nil {
			return nil, err
		}
		return executionplan.EncodePostgresReplicationBridgeGrant(wire, grant)
	case executionplan.PostgresReplicationBridgeReport, executionplan.PostgresReplicationBridgeReceiptLookup:
		if !matchesPostgresReplicationBridgeAdmission(request, prepared) || !prepared.Grant.Replay {
			keyvalue.ClearMutationValues(prepared.Change.Mutations)
			return nil, invalidPostgresReplicationBridgeCheckpoint()
		}
		return owner.publishPostgresReplicationBridgeReceipt(
			ctx,
			session,
			ref,
			view.Work.ReadRevision,
			wire,
			request,
			prepared.Grant.Revision,
			at,
		)
	default:
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return nil, invalidPostgresReplicationBridgeCheckpoint()
	}
}

func (owner *InstanceRestoreWork) commitPostgresReplicationBridgeAdmission(
	ctx context.Context,
	session []keyvalue.Condition,
	request executionplan.PostgresReplicationBridgeRequest,
	prepared native.PreparedPostgresReplicationPrivateBridgeGrant,
	at time.Time,
) (change.PostgresReplicationPrivateBridgeGrant, error) {
	var zero change.PostgresReplicationPrivateBridgeGrant
	grant := prepared.Grant
	if len(session) == 0 || !matchesPostgresReplicationBridgeAdmission(request, prepared) ||
		!grant.Replay &&
			(request.Mode != executionplan.PostgresReplicationBridgePreflight || !at.Before(grant.ExpiresAt)) {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, invalidPostgresReplicationBridgeCheckpoint()
	}
	minimum := max(request.Scope.VerifyCandidateRevision, grant.Preflight.CreateRevision)
	revision, err := owner.commitInstanceCheckpoint(ctx, prepared.Change, session, minimum, grant.Revision)
	if err != nil {
		return zero, err
	}
	if revision <= minimum || !grant.Replay && !time.Now().Before(grant.ExpiresAt) {
		return zero, invalidPostgresReplicationBridgeCheckpoint()
	}
	grant.Revision = revision
	return grant, nil
}

func matchesPostgresReplicationBridgeAdmission(request executionplan.PostgresReplicationBridgeRequest,
	prepared native.PreparedPostgresReplicationPrivateBridgeGrant,
) bool {
	grant := prepared.Grant
	preflight := grant.Preflight
	if preflight.Action != request.Action || preflight.Scope != request.Scope.Bridge ||
		preflight.Source != request.Scope.Source ||
		request.Preflight != nil && preflight != *request.Preflight {
		return false
	}
	if grant.Replay {
		return len(prepared.Change.Mutations) == 0 &&
			grant.Revision > max(request.Scope.VerifyCandidateRevision, preflight.CreateRevision)
	}
	return request.Preflight != nil && len(prepared.Change.Mutations) == 1 && grant.Revision == 0
}

func invalidPostgresReplicationBridgeCheckpoint() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL private replication bridge requires the exact authenticated attempt and committed grant",
	)
}
