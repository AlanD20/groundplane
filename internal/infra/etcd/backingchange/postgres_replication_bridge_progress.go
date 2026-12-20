package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

const (
	postgresReplicationBridgeAdmissionKind = "backing-change-postgres-replication-bridge-admission"
	postgresReplicationBridgeCreatedKind   = "backing-change-postgres-replication-bridge-created"
	postgresReplicationBridgeAttachedKind  = "backing-change-postgres-replication-bridge-attached"
)

type postgresReplicationBridgeBoundRecord struct {
	Attempt                 AttemptRef `json:"attempt"`
	VerifyCandidateRevision int64      `json:"verify_candidate_revision"`
	ReviewRevision          int64      `json:"review_revision"`
	RecordedAt              time.Time  `json:"recorded_at"`
}

type storedPostgresReplicationBridgeAdmission struct {
	postgresReplicationBridgeBoundRecord
	Preflight change.PostgresReplicationPrivateBridgePreflight `json:"preflight"`
	ExpiresAt time.Time                                        `json:"expires_at"`
}

type storedPostgresReplicationBridgeReceipt[T any] struct {
	postgresReplicationBridgeBoundRecord
	Report T `json:"report"`
}

type postgresReplicationBridgeProgress struct {
	Scope              postgresReplicationBridgeScope
	Keys               [4]string
	Create             change.PostgresReplicationPrivateBridgeGrant
	Created            change.PostgresReplicationCreatedPrivateBridge
	CreatedRevision    int64
	CreatedRecordedAt  time.Time
	CreatedEvidence    workexecution.Input
	Attach             change.PostgresReplicationPrivateBridgeGrant
	Attached           change.PostgresReplicationAttachedPrivateBridge
	AttachedRevision   int64
	AttachedRecordedAt time.Time
	AttachedEvidence   workexecution.Input
}

func postgresReplicationBridgeKeys(workID string) [4]string {
	prefix := StateKey(workID) + "/postgres-replication-bridge"
	return [4]string{prefix + "-create", prefix + "-created", prefix + "-attach", prefix + "-attached"}
}

func (repository *Repository) loadPostgresReplicationBridgeProgress(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	at time.Time,
) (postgresReplicationBridgeProgress, error) {
	var zero postgresReplicationBridgeProgress
	scope, err := repository.loadPostgresReplicationBridgeScope(ctx, ref, revision, verifyCandidateRevision, at)
	if err != nil {
		return zero, err
	}
	wal, err := repository.readPostgresReplicationWALPolicyHistory(ctx, scope, revision, at)
	if err != nil {
		return zero, err
	}
	if wal.Grant.Revision != 0 && wal.InstalledRevision == 0 {
		return zero, invalidPostgresReplicationWALPolicy()
	}
	scope.Guards, scope.WALInstalledAt = wal.Guards, wal.InstalledAt
	keys := postgresReplicationBridgeKeys(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, keys[:]...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	var exact [4]keyvalue.Condition
	previousRevision := max(verifyCandidateRevision, wal.InstalledRevision)
	missingPrevious := false
	for i, row := range rows {
		exact[i] = keyvalue.Condition{Key: keys[i]}
		if row == nil {
			missingPrevious = true
			continue
		}
		if missingPrevious || row.Key != keys[i] || row.Version != 1 || row.ModRevision <= previousRevision {
			return zero, invalidPostgresReplicationBridge()
		}
		exact[i].ModRevision = row.ModRevision
		previousRevision = row.ModRevision
	}
	scope.Guards, err = keyvalue.MergeExactGuards(scope.Guards, exact[:])
	if err != nil || len(scope.Guards)+1 > keyvalue.MaximumOperations {
		return zero, invalidPostgresReplicationBridge()
	}
	progress := postgresReplicationBridgeProgress{Scope: scope, Keys: keys}
	if err := progress.openPostgresReplicationBridgeProgress(rows, revision, at); err != nil {
		return zero, err
	}
	return progress, nil
}

func (progress *postgresReplicationBridgeProgress) openPostgresReplicationBridgeProgress(
	rows []*keyvalue.KeyValue,
	revision int64,
	at time.Time,
) error {
	scope := progress.Scope
	if rows[0] == nil {
		return nil
	}
	create, err := progress.openAdmission(rows[0], revision, at, change.PostgresReplicationBridgeCreate)
	if err != nil {
		return err
	}
	progress.Create = create
	if rows[1] == nil {
		return nil
	}
	if err := progress.openCreated(rows[1], revision, at); err != nil {
		return err
	}
	if rows[2] == nil {
		return nil
	}
	attach, err := progress.openAdmission(rows[2], revision, at, change.PostgresReplicationBridgeAttach)
	if err != nil {
		return err
	}
	progress.Attach = attach
	if rows[3] == nil {
		return nil
	}
	attached, err := decode[storedPostgresReplicationBridgeReceipt[change.PostgresReplicationAttachedPrivateBridge]](
		postgresReplicationBridgeAttachedKind, rows[3], progress.Keys[3], revision)
	if err != nil || !scope.matches(attached.postgresReplicationBridgeBoundRecord, at) ||
		!validPostgresReplicationAttachedBridgeReport(
			attach,
			progress.Created,
			attached.Report,
			scope.Deadline,
			attached.RecordedAt,
		) {
		return invalidPostgresReplicationBridge()
	}
	progress.Attached, progress.AttachedRevision, progress.AttachedRecordedAt = attached.Report, rows[3].ModRevision, attached.RecordedAt
	progress.AttachedEvidence = evidence(rows[3].Value, scope.Ref)
	return nil
}

func (progress *postgresReplicationBridgeProgress) openCreated(
	row *keyvalue.KeyValue,
	revision int64,
	at time.Time,
) error {
	scope := progress.Scope
	created, err := decode[storedPostgresReplicationBridgeReceipt[change.PostgresReplicationCreatedPrivateBridge]](
		postgresReplicationBridgeCreatedKind, row, progress.Keys[1], revision)
	if err != nil || !scope.matches(created.postgresReplicationBridgeBoundRecord, at) ||
		!validPostgresReplicationCreatedBridgeReport(
			progress.Create,
			created.Report,
			scope.Deadline,
			created.RecordedAt,
		) {
		return invalidPostgresReplicationBridge()
	}
	progress.Created, progress.CreatedRevision, progress.CreatedRecordedAt = created.Report, row.ModRevision, created.RecordedAt
	progress.CreatedEvidence = evidence(row.Value, scope.Ref)
	return nil
}

func (progress postgresReplicationBridgeProgress) openAdmission(row *keyvalue.KeyValue, revision int64, at time.Time,
	action change.PostgresReplicationBridgeAction,
) (change.PostgresReplicationPrivateBridgeGrant, error) {
	var zero change.PostgresReplicationPrivateBridgeGrant
	stored, err := decode[storedPostgresReplicationBridgeAdmission](
		postgresReplicationBridgeAdmissionKind,
		row,
		row.Key,
		revision,
	)
	if err != nil || !progress.Scope.matches(stored.postgresReplicationBridgeBoundRecord, at) ||
		!progress.validPreflight(
			action,
			stored.Preflight,
			stored.RecordedAt,
		) || !stored.ExpiresAt.Equal(progress.Scope.expires(stored.RecordedAt)) {
		return zero, invalidPostgresReplicationBridge()
	}
	return change.PostgresReplicationPrivateBridgeGrant{Preflight: stored.Preflight, Revision: row.ModRevision,
		AdmittedAt: stored.RecordedAt, ExpiresAt: stored.ExpiresAt, Replay: true}, nil
}

func (scope postgresReplicationBridgeScope) record(at time.Time) postgresReplicationBridgeBoundRecord {
	return postgresReplicationBridgeBoundRecord{
		Attempt:                 scope.Attempt,
		VerifyCandidateRevision: scope.VerifyCandidateRevision,
		ReviewRevision:          scope.ReviewRevision,
		RecordedAt:              at,
	}
}

func (scope postgresReplicationBridgeScope) matches(saved postgresReplicationBridgeBoundRecord, now time.Time) bool {
	return saved == scope.record(saved.RecordedAt) && backupruntime.ValidBackupRuntimeInstant(saved.RecordedAt) &&
		!saved.RecordedAt.Before(
			scope.VerifiedAt,
		) && !saved.RecordedAt.After(now) && saved.RecordedAt.Before(scope.Deadline)
}

func (scope postgresReplicationBridgeScope) expires(at time.Time) time.Time {
	expires := at.Add(change.PostgresReplicationPrivateBridgeGrantWindow)
	if scope.Deadline.Before(expires) {
		return scope.Deadline
	}
	return expires
}

func (progress postgresReplicationBridgeProgress) validPreflight(action change.PostgresReplicationBridgeAction,
	preflight change.PostgresReplicationPrivateBridgePreflight, at time.Time,
) bool {
	scope := progress.Scope
	if preflight.Action != action || preflight.Validate() != nil || preflight.Scope != scope.Ref ||
		preflight.Source != scope.Source ||
		!at.Before(scope.Deadline) ||
		preflight.ObservedAt.Before(scope.WALInstalledAt) ||
		!freshPostgresReplicationStandbyObservation(preflight.ObservedAt, scope.VerifiedAt, at) {
		return false
	}
	if action == change.PostgresReplicationBridgeCreate {
		return true
	}
	created := progress.Created
	return progress.CreatedRevision > preflight.CreateRevision && preflight.CreateRevision == created.CreateRevision &&
		preflight.NetworkID == created.NetworkID && preflight.ServingNetworksSHA256 == created.ServingNetworksSHA256 &&
		!preflight.ObservedAt.Before(progress.CreatedRecordedAt)
}
