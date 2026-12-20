package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/internal/infra/agentworkjournal"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type nativePostgresBridgePhase string

const (
	nativePostgresBridgeFresh       nativePostgresBridgePhase = "fresh"
	nativePostgresBridgeObserve     nativePostgresBridgePhase = "observe"
	nativePostgresBridgeReadReceipt nativePostgresBridgePhase = "read_receipt"
	nativePostgresBridgeRedeliver   nativePostgresBridgePhase = "redeliver"
)

// The caller selects its phase from authenticated native progress. A missing
// lookup is an ambiguous conflict, not a way to acquire fresh write authority.
type nativePostgresBridgeInput struct {
	Spec                    composehelper.PostgresReplicationPrivateBridgeSpec
	VerifyCandidateRevision int64
	Action                  backingchange.PostgresReplicationBridgeAction
	Phase                   nativePostgresBridgePhase
	Created                 *executionplan.PostgresReplicationBridgeAcknowledgment
	RetainedNetworkID       string
	RetainedReport          executionplan.PostgresReplicationBridgeReceipt
}

type nativePostgresBridgeReadback struct {
	Acknowledgment    executionplan.PostgresReplicationBridgeAcknowledgment
	RetainedNetworkID string
	Report            executionplan.PostgresReplicationBridgeReceipt
}

// runPostgresReplicationPrivateBridge advances exactly one reviewed action.
// The caller retains returned partial evidence before handling a reply error.
// No code path retries Docker after admitting a Create or Attach dispatch.
func (exchange *nativeExchange) runPostgresReplicationPrivateBridge(ctx context.Context, attempt workexecution.Attempt,
	input nativePostgresBridgeInput, taskRunner runner.Runner,
) (nativePostgresBridgeReadback, error) {
	var zero nativePostgresBridgeReadback
	if exchange == nil || exchange.ctx == nil || exchange.ctx.Err() != nil || ctx == nil || taskRunner == nil ||
		attempt.Executor != exchange.identity || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		input.Spec.Scope.Attempt.StartedAt == nil || !input.Spec.Scope.Attempt.StartedAt.Equal(*attempt.StartedAt) ||
		!workexecution.SameAssignment(input.Spec.Scope.Attempt, attempt) || !time.Now().Before(attempt.Deadline) {
		return zero, invalidNativePostgresReplicationBridge()
	}
	ctx, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	stop := context.AfterFunc(exchange.ctx, cancel)
	defer stop()
	topology := backingchange.PostgresReplicationBridgeTopology{Network: input.Spec.Network, Subnet: input.Spec.Subnet,
		Gateway: input.Spec.Gateway, SourceAddress: input.Spec.SourceAddress, StandbyAddress: input.Spec.StandbyAddress}
	source := input.Spec.Scope.Source.Generation
	ref, err := topology.Reference(attempt, source)
	if err != nil {
		return zero, err
	}
	request := executionplan.PostgresReplicationBridgeRequest{Action: input.Action,
		Scope: executionplan.PostgresReplicationBridgeScope{
			VerifyCandidateRevision: input.VerifyCandidateRevision,
			Bridge:                  ref,
			Source:                  source,
		}}
	var custody *agentworkjournal.PostgresReplicationBridgeCustody
	if input.Action == backingchange.PostgresReplicationBridgeCreate && input.Phase == nativePostgresBridgeObserve {
		if exchange.journal == nil {
			return zero, invalidNativePostgresReplicationBridge()
		}
		saved, retained, err := exchange.journal.ReadPostgresReplicationBridgeCustody(ctx, attempt)
		if err != nil {
			return zero, err
		}
		if !retained || saved.VerifyCandidateRevision != input.VerifyCandidateRevision ||
			saved.Grant.Preflight.Scope != ref || saved.Grant.Preflight.Source != source ||
			saved.NetworkID == "" || input.RetainedNetworkID != "" && input.RetainedNetworkID != saved.NetworkID {
			return zero, invalidNativePostgresReplicationBridge()
		}
		input.RetainedNetworkID, custody = saved.NetworkID, &saved
	}
	if !input.valid(request.Scope) {
		return zero, invalidNativePostgresReplicationBridge()
	}
	effects := exchange.postgresReplicationBridgeEffects(
		attempt,
		input,
		composehelper.PostgresAgentDockerRunner(taskRunner),
	)
	if custody != nil {
		open := effects.grant
		expected := custody.Grant
		expected.Replay = true
		effects.grant = func(ctx context.Context, request executionplan.PostgresReplicationBridgeRequest) (
			backingchange.PostgresReplicationPrivateBridgeGrant, error,
		) {
			grant, err := open(ctx, request)
			if err == nil && grant != expected {
				err = invalidNativePostgresReplicationBridge()
			}
			return grant, err
		}
	}
	return runNativePostgresBridgePhase(ctx, input, request, effects)
}

func (input nativePostgresBridgeInput) valid(scope executionplan.PostgresReplicationBridgeScope) bool {
	if scope.VerifyCandidateRevision <= 0 {
		return false
	}
	switch input.Action {
	case backingchange.PostgresReplicationBridgeCreate:
		if input.Created != nil {
			return false
		}
	case backingchange.PostgresReplicationBridgeAttach:
		if input.Created == nil || input.Created.Receipt.Created == nil || input.Created.Receipt.Attached != nil ||
			input.Created.Receipt.Created.Scope != scope.Bridge || input.Created.Receipt.Created.CreateRevision <= scope.VerifyCandidateRevision ||
			input.Created.ReceiptRevision <= input.Created.Receipt.Created.CreateRevision || input.Created.Evidence.Validate() != nil ||
			input.Created.Evidence.ID != scope.Bridge.ID || input.Created.RecordedAt.Before(input.Created.Receipt.Created.ObservedAt) {
			return false
		}
	default:
		return false
	}
	empty := input.RetainedReport == (executionplan.PostgresReplicationBridgeReceipt{})
	switch input.Phase {
	case nativePostgresBridgeFresh, nativePostgresBridgeReadReceipt:
		return empty && input.RetainedNetworkID == ""
	case nativePostgresBridgeObserve:
		return empty &&
			(input.Action == backingchange.PostgresReplicationBridgeCreate && workloadimage.LocalIDValid("sha256:"+input.RetainedNetworkID) ||
				input.Action == backingchange.PostgresReplicationBridgeAttach && input.RetainedNetworkID == "")
	case nativePostgresBridgeRedeliver:
		return !empty && input.RetainedNetworkID == "" &&
			matchesNativePostgresBridgeReceipt(input, input.RetainedReport)
	default:
		return false
	}
}

func matchesNativePostgresBridgeReceipt(
	input nativePostgresBridgeInput,
	receipt executionplan.PostgresReplicationBridgeReceipt,
) bool {
	if input.Action == backingchange.PostgresReplicationBridgeCreate {
		return receipt.Created != nil && receipt.Attached == nil
	}
	return receipt.Created == nil && receipt.Attached != nil && input.Created != nil &&
		input.Created.Receipt.Created != nil &&
		receipt.Attached.Created == *input.Created.Receipt.Created &&
		receipt.Attached.AttachRevision > input.Created.ReceiptRevision
}

func invalidNativePostgresReplicationBridge() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL private replication bridge requires exact native progress and fresh action authority or read-only reconciliation",
	)
}
