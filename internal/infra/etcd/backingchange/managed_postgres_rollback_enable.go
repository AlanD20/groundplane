package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedPostgresRollbackEnableKind = "backing-change-managed-postgres-rollback-enable-original"

type storedManagedPostgresRollbackEnable struct {
	Attempt              AttemptRef                                               `json:"attempt"`
	Effect               change.RollbackEffect                                    `json:"effect"`
	VerificationRevision int64                                                    `json:"verification_revision"`
	VerificationProof    workexecution.Input                                      `json:"verification_proof"`
	RecordedAt           time.Time                                                `json:"recorded_at"`
	Takeover             *executionplan.ManagedPostgresRollbackStartTakeoverScope `json:"takeover,omitempty"`
}

type managedPostgresRollbackEnable struct {
	record     storedManagedPostgresRollbackEnable
	revision   int64
	conditions []keyvalue.Condition
}

type PreparedManagedPostgresRollbackEnable struct {
	PreparedPostgresRollbackFenceGrant
	Assignment executionplan.ManagedPostgresRollbackAssignment
	Artifact   []byte
}

func managedPostgresRollbackEnableKey(workID string) string {
	return managedPostgresRollbackStateKey(workID) + "/enable-original-grant"
}

// PrepareManagedPostgresRollbackEnableOriginal permits one Start of the exact
// retained original. Losing the response consumes the grant. It may be replayed
// with the same revision and retained bytes for readback only.
func (repository *Repository) PrepareManagedPostgresRollbackEnableOriginal(
	ctx context.Context,
	ref AttemptRef,
	revision, verificationRevision int64,
	verificationProof workexecution.Input,
	at time.Time,
) (PreparedManagedPostgresRollbackEnable, error) {
	var zero PreparedManagedPostgresRollbackEnable
	bound, err := repository.readManagedPostgresRollbackAssignment(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	if !liveManagedPostgresRollbackCheckpoint(bound.view, 2, at) {
		return zero, conflict("Managed PostgreSQL rollback Start requires its running original verification checkpoint")
	}
	verified, err := repository.readManagedPostgresRollbackVerifiedDelivery(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	grant, err := repository.readManagedPostgresRollbackEnable(ctx, ref, revision, bound, verified)
	if err != nil {
		return zero, err
	}
	if grant.record.Takeover != nil {
		return zero, conflict("Managed PostgreSQL rollback Start grant belongs to a replacement Agent")
	}
	if verificationRevision <= 0 || grant.record.VerificationRevision != verificationRevision ||
		grant.record.VerificationProof != verificationProof ||
		at.Before(verified.recordedAt) ||
		at.Before(grant.record.RecordedAt) {
		return zero, conflict("Managed PostgreSQL rollback Start differs from its original verification receipt")
	}
	artifact := bound.source.OriginalApplied.ComposeArtifact
	if len(artifact) == 0 || managedRollbackArtifactSHA(artifact) != verified.delivery.Original.PrimaryArtifactSHA256 {
		return zero, conflict("Managed PostgreSQL rollback Start has no exact retained artifact")
	}
	startedKey := managedPostgresRollbackStartedKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, startedKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil {
		return zero, conflict("Managed PostgreSQL rollback has original Start evidence without its checkpoint")
	}
	prepared := PreparedManagedPostgresRollbackEnable{
		PreparedPostgresRollbackFenceGrant: PreparedPostgresRollbackFenceGrant{
			Change: workqueue.Change{
				Conditions: append(grant.conditions, keyvalue.Condition{Key: startedKey}),
			}, Effect: grant.record.Effect, ReplayRevision: grant.revision,
			RecordedAt: grant.record.RecordedAt},
		Assignment: verified.delivery,
	}
	if grant.revision == 0 {
		grant.record.RecordedAt = at
		raw, err := encode(managedPostgresRollbackEnableKind, grant.record)
		if err != nil {
			return zero, err
		}
		prepared.RecordedAt = at
		prepared.Change.Mutations = []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: managedPostgresRollbackEnableKey(ref.WorkID), Value: raw},
		}
		if err := validatePostgresRollbackCheckpointBounds(prepared.Change.Conditions, prepared.Change.Mutations); err != nil {
			clear(raw)
			return zero, err
		}
	}
	prepared.Artifact = slices.Clone(artifact)
	return prepared, nil
}

func (repository *Repository) readManagedPostgresRollbackEnable(ctx context.Context, ref AttemptRef, revision int64,
	bound managedPostgresRollbackAssignment, verified managedPostgresRollbackVerifiedDelivery,
) (managedPostgresRollbackEnable, error) {
	var zero managedPostgresRollbackEnable
	effect, err := executionplan.ManagedPostgresRollbackEnableEffect(verified.delivery)
	if err != nil {
		return zero, err
	}
	record := storedManagedPostgresRollbackEnable{Attempt: ref, Effect: effect,
		VerificationRevision: verified.delivery.OriginalVerificationRevision, VerificationProof: verified.delivery.OriginalVerificationProof}
	key := managedPostgresRollbackEnableKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	grantRevision := rollbackOptionalRevision(rows[0])
	conditions := append(verified.conditions, keyvalue.Condition{Key: key, ModRevision: grantRevision})
	if row := rows[0]; row != nil {
		stored, err := decode[storedManagedPostgresRollbackEnable](
			managedPostgresRollbackEnableKind,
			row,
			key,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= record.VerificationRevision ||
			!recordcodec.IsCanonicalUTC(stored.RecordedAt) ||
			stored.RecordedAt.Before(verified.recordedAt) {
			return zero, conflict("Managed PostgreSQL rollback cannot reopen its original Start admission")
		}
		record.RecordedAt = stored.RecordedAt
		record.Takeover = stored.Takeover
		if record != stored {
			return zero, conflict("Managed PostgreSQL rollback Start admission differs from the verified original")
		}
		if stored.Takeover != nil {
			guard, err := repository.verifyManagedPostgresRollbackStartTakeoverDispatch(
				ctx,
				ref,
				revision,
				row.ModRevision,
				bound.view.Attempt.Attempt,
				verified,
				stored,
			)
			if err != nil {
				return zero, err
			}
			conditions = append(conditions, guard)
		} else if !stored.RecordedAt.Before(bound.view.Attempt.Attempt.Deadline) || !stored.RecordedAt.Before(bound.view.Work.Task.Task.Deadline) {
			return zero, conflict("Managed PostgreSQL rollback Start grant is outside its original execution window")
		}
	}
	return managedPostgresRollbackEnable{record: record, revision: grantRevision, conditions: conditions}, nil
}
