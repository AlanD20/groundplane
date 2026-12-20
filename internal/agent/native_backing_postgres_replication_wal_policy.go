package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

func (exchange *nativeExchange) installPostgresReplicationWALPolicy(ctx context.Context, commands runner.Runner,
	preparation nativePostgresReplicationPreparation, policy backingchange.PostgresReplicationWALPolicyPreflight,
	confirmClaim func(context.Context, workexecution.Attempt) error,
) error {
	scope := preparation.Scope
	request := executionplan.PostgresReplicationPreparationRequest{
		Action:                  executionplan.AdmitPostgresReplicationWALPolicy,
		VerifyCandidateRevision: preparation.VerifyCandidateRevision,
		Intent:                  policy.Intent,
		WALPolicy:               &policy,
	}
	grant, err := exchange.requestPostgresReplicationPreparation(ctx, scope.Attempt, request)
	if err != nil {
		return err
	}
	if grant.WALGrant == nil {
		return invalidNativePostgresCutover()
	}
	observed, err := composehelper.InstallPostgresReplicationWALPolicy(ctx, commands, scope, *grant.WALGrant,
		func(ctx context.Context) error { return confirmClaim(ctx, scope.Attempt) })
	if err != nil {
		return err
	}
	request.Action, request.WALPolicy, request.WALInstalled = executionplan.RecordPostgresReplicationWALPolicy, nil, &observed
	reply, err := exchange.requestPostgresReplicationPreparation(ctx, scope.Attempt, request)
	if err != nil {
		return err
	}
	if reply.WALInstalled == nil || *reply.WALInstalled != observed || reply.Revision <= grant.WALGrant.Revision {
		return invalidNativePostgresCutover()
	}
	return nil
}
