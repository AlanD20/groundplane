package agent

import (
	"context"
	"net/netip"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func verifyInterruptedPostgresReplicationServing(ctx context.Context, session *backingChangeSession,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	input composehelper.PostgresReplicationServingCreateRecoveryInput,
	create *executionplan.PostgresReplicationInterruptedCreateScope,
) (executionplan.PostgresServingObservation, error) {
	var zero executionplan.PostgresServingObservation
	start := create.Start
	serving := start.VerifyServing
	if start.Grant == nil || !start.Grant.Replay {
		return zero, invalidInterruptedPostgresBridgeRetirement()
	}
	ctx, cancel := context.WithDeadline(ctx, serving.ExpiresAt)
	defer cancel()
	observe := func(ctx context.Context) (executionplan.PostgresServingObservation, error) {
		return composehelper.ObserveInterruptedPostgresReplicationServingHealth(
			ctx, session.rollback, input, *create.Grant, *start.Grant, serving.ServingFloor,
		)
	}
	observed, err := observe(ctx)
	if err != nil || !serving.AccessProbeRequired {
		return observed, err
	}
	attempt, err := workexecution.EncodeAgentAttempt(scope.Forward)
	if err != nil {
		return zero, err
	}
	probe := &agentpb.BackingChangePostgresServingAccessScope{
		Observed: &agentpb.BackingChangePostgresServingReport{
			Attempt: attempt, GrantRevision: serving.GrantRevision,
			Started:       executionplan.EncodeStartedBackingPostgresCandidate(observed.Candidate),
			ServerVersion: observed.ServerVersion, PostmasterStartedAtUnixNano: observed.PostmasterStartedAt.UnixNano(),
			ObservedAtUnixNano: observed.ObservedAt.UnixNano(),
		},
		EndpointProof: postgrescandidateaccess.EncodeServingReference(serving.Switch.Proof),
		Replacement: postgrescandidateaccess.EncodeServingReplacement(postgrescandidateaccess.ServingReplacement{
			Identity: scope.Replacement, AuthorizationRevision: serving.AuthorizationRevision, ExpiresAt: serving.ExpiresAt,
		}),
	}
	var listener netip.Addr
	if input.Managed != nil {
		listener = input.Managed.ConsumerIP
	}
	if _, err := session.native.verifyPostgresServingAccess(ctx, probe, scope.Plan.Consumers, observe, listener); err != nil {
		return zero, err
	}
	final, err := observe(ctx)
	if err != nil {
		return zero, err
	}
	if final.Candidate != observed.Candidate || final.ServerVersion != observed.ServerVersion ||
		!final.PostmasterStartedAt.Equal(observed.PostmasterStartedAt) {
		return zero, invalidNativePostgresServing()
	}
	return final, nil
}

func interruptedReplicationServingStart(scope executionplan.PostgresReplicationBridgeRetirementScope,
) *executionplan.PostgresReplicationInterruptedStartScope {
	history := scope.WriterFenceRecovery
	if history == nil || history.VerifyFinalData == nil {
		return nil
	}
	before := history.VerifyFinalData.BeforeEnable
	if before == nil || before.Promotion == nil || before.Promotion.Shutdown == nil {
		return nil
	}
	storage := before.Promotion.Shutdown.Storage
	if storage == nil || storage.Create == nil || storage.Create.Start == nil {
		return nil
	}
	return storage.Create.Start
}

func followsActivePostgresServingRecovery(previous, scope executionplan.PostgresReplicationBridgeRetirementScope,
	next *agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery,
) bool {
	prior := interruptedReplicationServingStart(previous)
	current := interruptedReplicationServingStart(scope)
	if prior == nil || current == nil {
		return false
	}
	switch {
	case prior.VerifyServing != nil && current.VerifyServing != nil:
		before, after := prior.VerifyServing, current.VerifyServing
		if !before.AccessProbeRequired || after.AccessProbeRequired ||
			after.AuthorizationRevision <= before.AuthorizationRevision {
			return false
		}
		before.AuthorizationRevision, before.ExpiresAt, before.AccessProbeRequired =
			after.AuthorizationRevision, after.ExpiresAt, false
	case prior.VerifyServing != nil && current.OriginalRetirement != nil:
		before, after := prior.VerifyServing, current.OriginalRetirement
		if after.Grant != nil || before.Switch != after.Switch || before.SwitchRevision != after.SwitchRevision ||
			before.ServingFloor != after.ServingFloor || after.ServingRevision <= before.AuthorizationRevision {
			return false
		}
		prior.VerifyServing, prior.OriginalRetirement = nil, after
	case prior.OriginalRetirement != nil && current.OriginalRetirement != nil:
		before, after := prior.OriginalRetirement, current.OriginalRetirement
		if after.Grant == nil || !after.Grant.Replay || before.Basis != after.Grant.Basis {
			return false
		}
		switch {
		case before.Restart == nil && after.Restart == nil && before.Grant == nil:
			before.Grant = after.Grant
		case before.Restart == nil && after.Restart != nil && after.Restart.Grant == nil:
			if before.Grant == nil {
				before.Grant = after.Grant
			}
			before.Restart = after.Restart
		case before.Restart != nil && after.Restart != nil &&
			before.Restart.Grant == nil && after.Restart.Grant != nil && after.Restart.Grant.Replay:
			if !matchesInterruptedPostgresReplacementRestartGrant(*after.Grant, before.Restart, *after.Restart.Grant) {
				return false
			}
			before.Restart.Grant = after.Restart.Grant
		default:
			return false
		}
	default:
		return false
	}
	successor, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(previous)
	return err == nil && proto.Equal(successor, next)
}
