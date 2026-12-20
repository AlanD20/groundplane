package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// PostgresReplicationSeed publishes a completed seed against the current
// authenticated attempt. The acknowledgment grants no new Docker execution.
func (owner *InstanceRestoreWork) PostgresReplicationSeed(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangePostgresReplicationSeedReport,
) (*agentpb.BackingChangePostgresReplicationSeedAck, error) {
	if owner == nil || ctx == nil {
		return nil, errs.New(
			errs.KindStateConflict,
			"PostgreSQL replication seed requires a running authenticated attempt",
		)
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	_, receipt, err := executionplan.DecodePostgresReplicationSeedReport(report, authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, err := owner.readRunningAttempt(ctx, authorization, report.GetAttempt())
	if err != nil {
		return nil, err
	}
	attempt, now := view.Attempt.Attempt, time.Now().UTC()
	if receipt.Launch.ObservedAt.Before(*attempt.StartedAt) || !now.Before(attempt.Deadline) {
		return nil, errs.New(
			errs.KindStateConflict,
			"PostgreSQL replication seed belongs to another or expired execution epoch",
		)
	}
	prepared, err := owner.changes.PreparePostgresReplicationSeedReceipt(
		ctx,
		backingChangeAttemptRef(attempt),
		view.Work.ReadRevision,
		report.GetVerifyCandidateRevision(),
		&receipt,
		now,
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		receipt.LaunchRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationSeedAck(report, executionplan.PostgresReplicationSeedAcknowledgment{
		ReceiptRevision: revision, Evidence: prepared.Evidence, RecordedAt: prepared.RecordedAt,
	})
}
