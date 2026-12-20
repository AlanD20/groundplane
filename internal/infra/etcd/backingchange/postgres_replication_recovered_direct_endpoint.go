package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type storedPostgresReplicationRecoveredDirectEndpoint struct {
	Actor              workexecution.Identity `json:"actor"`
	ExecutorRevision   int64                  `json:"executor_revision"`
	ActivationRevision int64                  `json:"activation_revision"`
	ActivationEvidence workexecution.Input    `json:"activation_evidence"`
	ScopeSHA256        string                 `json:"scope_sha256"`
}

// CommitInterruptedPostgresReplicationDirectEndpoint records the exact Direct
// alias already expected to be attached to the activated primary. Its native
// grant and receipt retain their separately assigned revisions.
func (repository *Repository) CommitInterruptedPostgresReplicationDirectEndpoint(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition,
	activationRevision int64, observation executionplan.PostgresReplicationDirectEndpointObservation,
	scopeSHA256 string, at time.Time,
) (int64, change.Receipt, error) {
	var zero change.Receipt
	if ref.validate() != nil || activationRevision <= 0 ||
		!validBridgeRetirementActor(ref.Executor, actor, actor) ||
		!validPostgresReplicationProtectedSetupDigest(scopeSHA256) {
		return 0, zero, invalidPostgresReplicationDirectEndpoint()
	}
	key := postgresReplicationDirectEndpointKey(ref.WorkID)
	rows, err := repository.readExact(
		ctx,
		revision,
		key,
		ReceiptKey(ref.WorkID, postgresReplicationDirectEndpointSequence),
	)
	if err != nil {
		return 0, zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil || rows[1] != nil {
		return repository.confirmRecoveredDirectEndpoint(
			ctx,
			ref,
			revision,
			actor,
			session,
			activationRevision,
			observation,
			scopeSHA256,
			at,
		)
	}
	scope, err := repository.readRecoveredDirectEndpointCommitScope(
		ctx,
		ref,
		revision,
		actor,
		at,
		activationRevision,
		observation,
		0,
	)
	if err != nil {
		return 0, zero, err
	}
	if scope.grantRevision == 0 {
		grant, err := repository.commitRecoveredDirectEndpointGrant(ctx, ref, scope, session, at)
		if err != nil {
			return 0, zero, err
		}
		// The same read-only report can cross its own grant CAS. A report that
		// inherits an earlier grant must instead postdate that checkpoint.
		scope, err = repository.readRecoveredDirectEndpointCommitScope(
			ctx,
			ref,
			grant,
			actor,
			at,
			activationRevision,
			observation,
			grant,
		)
		if err != nil {
			return 0, zero, err
		}
	}
	return repository.commitRecoveredDirectEndpointReceipt(
		ctx,
		ref,
		scope,
		actor,
		session,
		observation,
		scopeSHA256,
		at,
	)
}

// ServingFloor returns the latest authenticated durable readback of the
// activated process, without changing the original Started receipt proof.
func (active PreparedPostgresReplicationEnableCandidate) ServingFloor() executionplan.PostgresReplicationServingStarted {
	if active.ActivationReadback.GrantRevision != 0 {
		return active.ActivationReadback
	}
	return active.Started
}

func validRecoveredPostgresReplicationDirectEndpointObservation(
	observation executionplan.PostgresReplicationDirectEndpointObservation,
	active PreparedPostgresReplicationEnableCandidate,
	loaded snapshot,
	recordedAt, at time.Time,
) bool {
	return backupruntime.ValidBackupRuntimeInstant(recordedAt) && !recordedAt.After(at) &&
		freshPostgresReplicationStandbyObservation(
			observation.Serving.ObservedAt,
			loaded.view.Attempt.Attempt.Deadline,
			recordedAt,
		) &&
		observation.Validate(loaded.state.Plan, active.ServingFloor()) == nil
}
