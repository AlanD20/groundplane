package agent

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type managedPostgresProvisionEffectFailure struct{ error }

func (failure managedPostgresProvisionEffectFailure) Unwrap() error { return failure.error }

type managedPostgresProvisionExchangeFailure struct{ error }

func (failure managedPostgresProvisionExchangeFailure) Unwrap() error { return failure.error }

func managedPostgresLocalFailure(err error) error {
	var exchange managedPostgresProvisionExchangeFailure
	if errors.As(err, &exchange) {
		return err
	}
	return managedPostgresProvisionEffectFailure{err}
}

func (session *backingChangeSession) failManagedPostgresProvision(ctx context.Context, attempt workexecution.Attempt,
	plan backingprovision.ManagedPostgresProvision, original error,
) (workexecution.Attempt, error) {
	var zero workexecution.Attempt
	var effect managedPostgresProvisionEffectFailure
	reason := backingprovision.ExecutionFailed
	switch {
	case !time.Now().Before(attempt.Deadline):
		reason = backingprovision.DeadlineExpired
	case ctx.Err() != nil:
		reason = backingprovision.Interrupted
	case !errors.As(original, &effect):
		// In particular, a lost checkpoint reply is recoverable by reopening
		// the retained grant. A transport error alone cannot settle the task.
		return zero, original
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return zero, err
	}
	delivery, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	return session.deliverManagedPostgresProvisionFailure(
		delivery,
		attempt,
		plan,
		&agentpb.BackingProvisionFailureRequest{
			Attempt: identity, Reason: string(reason),
		},
	)
}

func (session *backingChangeSession) deliverManagedPostgresProvisionFailure(
	ctx context.Context,
	attempt workexecution.Attempt,
	plan backingprovision.ManagedPostgresProvision,
	request *agentpb.BackingProvisionFailureRequest,
) (workexecution.Attempt, error) {
	ack, err := session.native.FailBackingProvision(ctx, request)
	if err != nil {
		return workexecution.Attempt{}, err
	}
	terminal, _, err := backingprovision.DecodeManagedPostgresFailureAck(
		attempt,
		plan,
		backingprovision.FailureReason(request.Reason),
		ack,
	)
	return terminal, err
}
