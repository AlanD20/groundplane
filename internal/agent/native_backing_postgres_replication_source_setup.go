package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type nativePostgresReplicationSourceProgress struct {
	Materials   executionplan.PostgresReplicationProtectedSetupReply
	Grant       *backingchange.PostgresReplicationProtectedSourceInstallGrant
	Observation *backingchange.PostgresReplicationProtectedSourceObservation
	Receipt     executionplan.PostgresReplicationProtectedSetupReply
}

// installPreparedPostgresReplicationSource publishes proof from two already
// staged directories before acquiring a one-use source install grant.
func (exchange *nativeExchange) installPreparedPostgresReplicationSource(
	ctx context.Context,
	commands runner.Runner,
	input composehelper.PostgresReplicationProtectedAccess,
	verifyCandidateRevision int64,
	files composehelper.PostgresReplicationAccessFiles,
	sourceStage, standbyStage composehelper.PostgresReplicationAccessStaging,
	confirmBridge func(context.Context) error,
) (nativePostgresReplicationSourceProgress, error) {
	var progress nativePostgresReplicationSourceProgress
	attempt := input.Scope.Attempt
	if ctx == nil || commands == nil || confirmBridge == nil || exchange == nil || exchange.ctx == nil ||
		exchange.ctx.Err() != nil || verifyCandidateRevision <= 0 || !time.Now().Before(attempt.Deadline) ||
		attempt.Executor != exchange.identity || files.AttemptID != attempt.ID || sourceStage.Storage == standbyStage.Storage {
		return progress, invalidNativePostgresReplicationSourceSetup()
	}
	ctx, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	stop := context.AfterFunc(exchange.ctx, cancel)
	defer stop()
	verifyStages := func(ctx context.Context) error {
		if err := composehelper.ConfirmPostgresReplicationAccessStaging(ctx, sourceStage, composehelper.PostgresReplicationSourceAccess, files); err != nil {
			return err
		}
		return composehelper.ConfirmPostgresReplicationAccessStaging(
			ctx,
			standbyStage,
			composehelper.PostgresReplicationStandbyAccess,
			files,
		)
	}
	if err := verifyStages(ctx); err != nil {
		return progress, err
	}
	if err := confirmBridge(ctx); err != nil {
		return progress, err
	}
	sourceFiles, err := files.SourceManifest()
	if err != nil {
		return progress, err
	}
	materials := backingchange.PostgresReplicationProtectedMaterials{
		SourceConfig: files.SourceConfig, StandbyConfig: files.StandbyConfig, SourceFiles: sourceFiles, TLS: files.TLS, ObservedAt: time.Now().UTC(),
	}
	recorded, err := exchange.requestPostgresReplicationProtectedSetup(ctx, attempt,
		executionplan.PostgresReplicationProtectedSetupRequest{VerifyCandidateRevision: verifyCandidateRevision,
			Action: executionplan.PostgresReplicationProtectedSetupMaterialProof, Materials: &materials})
	if err != nil {
		return progress, err
	}
	progress.Materials = recorded
	if err := verifyStages(ctx); err != nil {
		return progress, err
	}
	admission, err := exchange.requestPostgresReplicationProtectedSetup(ctx, attempt,
		executionplan.PostgresReplicationProtectedSetupRequest{VerifyCandidateRevision: verifyCandidateRevision,
			Action: executionplan.PostgresReplicationProtectedSetupInstall,
			Install: &backingchange.PostgresReplicationProtectedSourceInstallRequest{
				MaterialRevision: recorded.Revision, MaterialEvidence: recorded.Evidence,
			}})
	if err != nil {
		return progress, err
	}
	grant := admission.Install
	progress.Grant = grant
	if grant == nil || grant.Replay || grant.SourceConfig != files.SourceConfig {
		return progress, invalidNativePostgresReplicationSourceSetup()
	}
	input.AppliedRevision, input.SourceConfig = grant.Revision, grant.SourceConfig
	observed, err := composehelper.InstallPostgresReplicationSourceAccess(ctx, commands, input, files, *grant,
		func(ctx context.Context, files composehelper.PostgresReplicationAccessFiles) (time.Time, error) {
			if err := verifyStages(ctx); err != nil {
				return time.Time{}, err
			}
			if err := confirmBridge(ctx); err != nil {
				return time.Time{}, err
			}
			return composehelper.PublishPostgresReplicationSourceConfigFiles(ctx, input.Scope, files, *grant)
		}, func(ctx context.Context, input composehelper.PostgresReplicationProtectedAccess) error {
			if err := verifyStages(ctx); err != nil {
				return err
			}
			if err := confirmBridge(ctx); err != nil {
				return err
			}
			return confirmNativePostgresReplicationSourceFiles(ctx, input, files, *grant)
		})
	if err != nil {
		return progress, err
	}
	return exchange.recordPostgresReplicationSourceObservation(
		ctx,
		attempt,
		verifyCandidateRevision,
		progress,
		observed,
	)
}

// reobservePreparedPostgresReplicationSource inspects an already installed
// source, using the original publication time recovered from local custody.
// The caller chooses this path only when the exact install grant exists and
// its observation has yet to be recorded.
func (exchange *nativeExchange) reobservePreparedPostgresReplicationSource(
	ctx context.Context,
	commands runner.Runner,
	input composehelper.PostgresReplicationProtectedAccess,
	verifyCandidateRevision int64,
	files composehelper.PostgresReplicationAccessFiles,
) (nativePostgresReplicationSourceProgress, error) {
	var progress nativePostgresReplicationSourceProgress
	attempt := input.Scope.Attempt
	if ctx == nil || commands == nil || exchange == nil || exchange.ctx == nil ||
		exchange.ctx.Err() != nil || verifyCandidateRevision <= 0 || !time.Now().Before(attempt.Deadline) ||
		attempt.Executor != exchange.identity || !input.InstalledAt.IsZero() {
		return progress, invalidNativePostgresReplicationSourceSetup()
	}
	ctx, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	stop := context.AfterFunc(exchange.ctx, cancel)
	defer stop()
	reply, err := exchange.requestPostgresReplicationProtectedSetup(ctx, attempt,
		executionplan.PostgresReplicationProtectedSetupRequest{VerifyCandidateRevision: verifyCandidateRevision,
			Action: executionplan.PostgresReplicationProtectedSetupInstallLookup})
	if err != nil {
		return progress, err
	}
	grant := reply.Install
	if grant == nil || !grant.Replay || files.SourceConfig != grant.SourceConfig {
		return progress, invalidNativePostgresReplicationSourceSetup()
	}
	progress.Grant = grant
	input.AppliedRevision, input.SourceConfig = grant.Revision, grant.SourceConfig
	input.InstalledAt, err = composehelper.ConfirmPostgresReplicationSourceConfigFiles(ctx, input.Scope, files, *grant)
	if err != nil {
		return progress, err
	}
	observed, err := composehelper.ObservePostgresReplicationProtectedAccess(ctx, commands, input,
		func(ctx context.Context, input composehelper.PostgresReplicationProtectedAccess) error {
			return confirmNativePostgresReplicationSourceFiles(ctx, input, files, *grant)
		})
	if err != nil {
		return progress, err
	}
	return exchange.recordPostgresReplicationSourceObservation(
		ctx,
		attempt,
		verifyCandidateRevision,
		progress,
		observed,
	)
}

func confirmNativePostgresReplicationSourceFiles(
	ctx context.Context,
	input composehelper.PostgresReplicationProtectedAccess,
	files composehelper.PostgresReplicationAccessFiles,
	grant backingchange.PostgresReplicationProtectedSourceInstallGrant,
) error {
	installedAt, err := composehelper.ConfirmPostgresReplicationSourceConfigFiles(ctx, input.Scope, files, grant)
	if err != nil {
		return err
	}
	if !installedAt.Equal(input.InstalledAt) || input.AppliedRevision != grant.Revision ||
		input.SourceConfig != grant.SourceConfig {
		return invalidNativePostgresReplicationSourceSetup()
	}
	return nil
}

func (exchange *nativeExchange) recordPostgresReplicationSourceObservation(
	ctx context.Context,
	attempt workexecution.Attempt,
	verifyCandidateRevision int64,
	progress nativePostgresReplicationSourceProgress,
	observed composehelper.PostgresReplicationAccessObservation,
) (nativePostgresReplicationSourceProgress, error) {
	grant := progress.Grant
	if grant == nil || observed.AppliedRevision != grant.Revision || observed.SourceConfig != grant.SourceConfig ||
		observed.InstalledAt.Before(grant.AdmittedAt) || observed.ConfigLoadedAt.Before(observed.InstalledAt) ||
		!observed.ConfigLoadedAt.Before(grant.ExpiresAt) {
		return progress, invalidNativePostgresReplicationSourceSetup()
	}
	progress.Observation = &backingchange.PostgresReplicationProtectedSourceObservation{
		AdmissionRevision: observed.AppliedRevision,
		SourceConfig:      observed.SourceConfig,
		MaterialEvidence:  grant.MaterialEvidence,
		Role:              observed.Role,
		RoleOID:           observed.RoleOID,
		Source:            observed.Source,
		InstalledAt:       observed.InstalledAt,
		ConfigLoadedAt:    observed.ConfigLoadedAt,
		ObservedAt:        observed.ObservedAt,
	}
	var err error
	progress.Receipt, err = exchange.requestPostgresReplicationProtectedSetup(ctx, attempt,
		executionplan.PostgresReplicationProtectedSetupRequest{VerifyCandidateRevision: verifyCandidateRevision,
			Action: executionplan.PostgresReplicationProtectedSetupReceipt, Observation: progress.Observation})
	return progress, err
}

func (exchange *nativeExchange) requestPostgresReplicationProtectedSetup(
	ctx context.Context,
	attempt workexecution.Attempt,
	request executionplan.PostgresReplicationProtectedSetupRequest,
) (executionplan.PostgresReplicationProtectedSetupReply, error) {
	var zero executionplan.PostgresReplicationProtectedSetupReply
	wire, err := executionplan.EncodePostgresReplicationProtectedSetupRequest(attempt, request)
	if err != nil {
		return zero, err
	}
	route, err := executionplan.PostgresReplicationProtectedSetupRequestRoute(wire)
	if err != nil {
		return zero, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresReplicationProtectedSetupRequest{
			BackingChangePostgresReplicationProtectedSetupRequest: wire,
		}},
		wire.GetAttempt(),
		executionplan.PostgresReplicationProtectedSetupExchangeKind,
		route,
	)
	if err != nil {
		return zero, err
	}
	return executionplan.OpenPostgresReplicationProtectedSetupReply(
		response.GetBackingChangePostgresReplicationProtectedSetupReply(),
		wire,
		attempt.Executor,
	)
}

func invalidNativePostgresReplicationSourceSetup() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL replication source setup requires exact staged files and a fresh install grant",
	)
}
