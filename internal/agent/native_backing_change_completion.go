package agent

import (
	"context"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workreceipt"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const backingChangeCompletion = "backing_change_completion"

// CompleteBackingChange publishes the committed VerifyServing proof
// via the native terminal journal and returns the Controller's exact terminal attempt.
func (exchange *nativeExchange) CompleteBackingChange(ctx context.Context, attempt workexecution.Attempt,
	receipt backingchange.Receipt,
) (workexecution.Attempt, error) {
	effect := receipt.Effect
	if ctx == nil || attempt.Direction != workexecution.Forward || attempt.StartedAt == nil ||
		effect.Step != backingchange.VerifyServing || effect.Sequence != 6 || effect.Plan != attempt.Input ||
		effect.After.Validate() != nil || effect.Target.Runtime.Validate() != nil || effect.Target.VolumeID == "" ||
		receipt.ObservedEndpointEpoch != effect.EndpointEpoch || receipt.Observed != effect.Target || receipt.Proof.Validate() != nil {
		return workexecution.Attempt{}, errs.New(
			errs.KindStateConflict,
			"Backing Service completion differs from the accepted serving receipt",
		)
	}
	return exchange.publishBackingChangeCompletion(ctx, attempt, receipt.Proof)
}

func (exchange *nativeExchange) completeDirectPostgresRollback(ctx context.Context, attempt workexecution.Attempt,
	plan backingchange.RollbackPlan, progress backingchange.RollbackCutover,
) (workexecution.Attempt, error) {
	if ctx == nil || attempt.Direction != workexecution.Forward || attempt.StartedAt == nil ||
		progress.Plan != attempt.Input ||
		plan.Mode != backingchange.Direct ||
		progress.Pending != nil ||
		len(progress.Receipts) != 5 ||
		progress.Validate(plan) != nil {
		return workexecution.Attempt{}, invalidNativePostgresRollback()
	}
	final := progress.Receipts[4]
	if final.Effect.Step != backingchange.VerifyOriginalServing || final.Proof.ID != attempt.Input.ID {
		return workexecution.Attempt{}, invalidNativePostgresRollback()
	}
	return exchange.publishBackingChangeCompletion(ctx, attempt, final.Proof)
}

func (exchange *nativeExchange) publishBackingChangeCompletion(
	ctx context.Context,
	attempt workexecution.Attempt,
	evidence workexecution.Input,
) (workexecution.Attempt, error) {
	if err := ctx.Err(); err != nil {
		return workexecution.Attempt{}, err
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return workexecution.Attempt{}, err
	}
	digest, err := hex.DecodeString(evidence.SHA256)
	if err != nil {
		return workexecution.Attempt{}, errs.Wrap(errs.KindInternal, err)
	}
	request := &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeCompletionRequest{
		BackingChangeCompletionRequest: &agentpb.BackingChangeCompletionRequest{
			Attempt: identity, Evidence: &agentpb.WorkInputReference{InputId: evidence.ID, Sha256: digest},
		},
	}}
	reply, err := exchange.request(ctx, request, identity, backingChangeCompletion, "")
	if err != nil {
		return workexecution.Attempt{}, err
	}
	terminal, _, err := workreceipt.Terminal(request, reply, attempt)
	return terminal, err
}
