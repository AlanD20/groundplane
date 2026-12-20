package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type managedPostgresProvisionGrant struct {
	revision   int64
	admittedAt time.Time
	replayOnly bool
	recorded   *backingprovision.ManagedPostgresObservation
}

func (exchange *nativeExchange) admitManagedPostgresProvision(ctx context.Context, attempt workexecution.Attempt,
	stage backingprovision.ManagedPostgresStage,
) (managedPostgresProvisionGrant, error) {
	var zero managedPostgresProvisionGrant
	ack, err := exchange.exchangeManagedPostgresProvision(ctx, attempt, stage, nil)
	if err != nil {
		return zero, err
	}
	admittedAt := time.Unix(0, ack.AdmittedAtUnixNano).UTC()
	if ack.AdmittedAtUnixNano <= 0 || admittedAt.Before(*attempt.StartedAt) || !admittedAt.Before(attempt.Deadline) ||
		ack.Recorded != nil && !ack.ReplayOnly {
		return zero, invalidManagedPostgresProvisionAck()
	}
	grant := managedPostgresProvisionGrant{
		revision:   ack.GrantRevision,
		admittedAt: admittedAt,
		replayOnly: ack.ReplayOnly,
	}
	if ack.Recorded != nil {
		recorded := backingprovision.DecodeManagedPostgresObservation(stage, ack.Recorded)
		if recorded.GrantRevision != grant.revision || recorded.ObservedAt.Before(admittedAt) ||
			!recorded.ObservedAt.Before(attempt.Deadline) {
			return zero, invalidManagedPostgresProvisionAck()
		}
		grant.recorded = &recorded
	}
	return grant, nil
}

func (exchange *nativeExchange) reportManagedPostgresProvision(ctx context.Context, attempt workexecution.Attempt,
	observation backingprovision.ManagedPostgresObservation,
) error {
	wire := backingprovision.EncodeManagedPostgresObservation(&observation)
	ack, err := exchange.exchangeManagedPostgresProvision(ctx, attempt, observation.Stage, wire)
	if err != nil {
		return err
	}
	if !ack.ReplayOnly || ack.AdmittedAtUnixNano != 0 || ack.GrantRevision != observation.GrantRevision ||
		!proto.Equal(wire, ack.Recorded) {
		return invalidManagedPostgresProvisionAck()
	}
	return nil
}

func (exchange *nativeExchange) exchangeManagedPostgresProvision(ctx context.Context, attempt workexecution.Attempt,
	stage backingprovision.ManagedPostgresStage, observation *agentpb.ManagedPostgresProvisionObservation,
) (*agentpb.ManagedPostgresProvisionEffectAck, error) {
	if attempt.StartedAt == nil || attempt.Direction != workexecution.Forward || attempt.FinishedAt != nil {
		return nil, invalidManagedPostgresProvisionAck()
	}
	if _, err := backingprovision.ManagedPostgresStageID(attempt.WorkItemID, stage); err != nil {
		return nil, err
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	effect := &agentpb.ManagedPostgresProvisionEffect{Stage: string(stage), Observation: observation}
	reply, err := exchange.BackingProvisionCheckpoint(ctx, &agentpb.BackingProvisionCheckpointRequest{
		Attempt: identity, ManagedPostgres: effect,
	})
	if err != nil {
		return nil, err
	}
	ack := reply.GetManagedPostgres()
	if ack.GetGrantRevision() <= 0 || executionplan.RejectUnknown(reply) != nil ||
		!proto.Equal(reply.GetAttempt(), identity) || !proto.Equal(ack.GetAccepted(), effect) ||
		len(reply.GetProgress()) != 0 || reply.GetEvidence() != nil {
		return nil, invalidManagedPostgresProvisionAck()
	}
	return ack, nil
}

func invalidManagedPostgresProvisionAck() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL provisioning acknowledgement differs from the native effect",
	)
}
