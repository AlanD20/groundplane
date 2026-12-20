package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	postgresReplicationWALPolicyInstallKind   = "backing-change-postgres-replication-wal-install"
	postgresReplicationWALPolicyInstalledKind = "backing-change-postgres-replication-wal-installed"
)

type storedPostgresReplicationWALPolicyInstall struct {
	postgresReplicationBridgeBoundRecord
	Policy    change.PostgresReplicationWALPolicyPreflight `json:"policy"`
	ExpiresAt time.Time                                    `json:"expires_at"`
}

type storedPostgresReplicationWALPolicyInstalled struct {
	postgresReplicationBridgeBoundRecord
	GrantEvidence workexecution.Input                    `json:"grant_evidence"`
	Observation   change.PostgresReplicationWALInstalled `json:"observation"`
}

type PreparedPostgresReplicationWALPolicyInstall struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationWALInstallGrant
	Evidence       workexecution.Input
	ReplayRevision int64
}

type PreparedPostgresReplicationWALPolicyInstalled struct {
	Change         workqueue.Change
	Intent         change.PostgresReplicationSlotIntent
	Observation    change.PostgresReplicationWALInstalled
	Evidence       workexecution.Input
	RecordedAt     time.Time
	ReplayRevision int64
}

type postgresReplicationWALPolicyHistory struct {
	Grant                 change.PostgresReplicationWALInstallGrant
	GrantEvidence         workexecution.Input
	Installed             change.PostgresReplicationWALInstalled
	InstalledEvidence     workexecution.Input
	InstalledRevision     int64
	InstalledAt           time.Time
	BridgeRetiredRevision int64
	BridgeRetiredEvidence workexecution.Input
	BridgeRetiredAt       time.Time
	Guards                []keyvalue.Condition
}

func postgresReplicationWALPolicyKeys(workID string) []string {
	prefix := StateKey(workID) + "/postgres-replication-wal"
	return []string{prefix + "-install", prefix + "-installed"}
}

// PreparePostgresReplicationWALPolicyInstall grants one bounded auto.conf
// publication and reload before private bridge creation. The caller must add
// the authenticated session guards before committing the grant.
func (repository *Repository) PreparePostgresReplicationWALPolicyInstall(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	proposal *change.PostgresReplicationWALPolicyPreflight,
	at time.Time,
) (PreparedPostgresReplicationWALPolicyInstall, error) {
	var zero PreparedPostgresReplicationWALPolicyInstall
	scope, saved, err := repository.readPostgresReplicationWALPolicyBeforeBridge(
		ctx,
		ref,
		revision,
		verifyCandidateRevision,
		at,
	)
	if err != nil {
		return zero, err
	}
	prepared := PreparedPostgresReplicationWALPolicyInstall{Change: workqueue.Change{Conditions: saved.Guards}}
	if saved.Grant.Revision != 0 {
		if proposal != nil && *proposal != saved.Grant.Policy {
			return zero, invalidPostgresReplicationWALPolicy()
		}
		prepared.Grant, prepared.Evidence, prepared.ReplayRevision = saved.Grant, saved.GrantEvidence, saved.Grant.Revision
		return prepared, nil
	}
	if proposal == nil || !scope.validWALProposal(*proposal, at) {
		return zero, invalidPostgresReplicationWALPolicy()
	}
	grant := change.PostgresReplicationWALInstallGrant{
		Policy:                  *proposal,
		Actor:                   ref.Executor,
		VerifyCandidateRevision: verifyCandidateRevision,
		AdmittedAt:              at,
		ExpiresAt:               scope.walExpiry(at),
	}
	prospective := grant
	prospective.Revision = revision + 1
	if prospective.Validate(scope.Forward, scope.SlotIntent, verifyCandidateRevision) != nil {
		return zero, invalidPostgresReplicationWALPolicy()
	}
	raw, err := encode(postgresReplicationWALPolicyInstallKind, storedPostgresReplicationWALPolicyInstall{
		postgresReplicationBridgeBoundRecord: scope.record(at), Policy: *proposal, ExpiresAt: grant.ExpiresAt,
	})
	if err != nil {
		return zero, err
	}
	prepared.Grant, prepared.Evidence = grant, evidence(raw, scope.SlotIntent.Effect.Plan)
	prepared.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationWALPolicyKeys(ref.WorkID)[0], Value: raw},
	}
	return prepared, nil
}

// PreparePostgresReplicationWALPolicyInstalled commits exact evidence for the
// previously authorized source reload. Receipt replay never grants a reload.
func (repository *Repository) PreparePostgresReplicationWALPolicyInstalled(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	observed change.PostgresReplicationWALInstalled,
	at time.Time,
) (PreparedPostgresReplicationWALPolicyInstalled, error) {
	var zero PreparedPostgresReplicationWALPolicyInstalled
	scope, saved, err := repository.readPostgresReplicationWALPolicyBeforeBridge(
		ctx,
		ref,
		revision,
		verifyCandidateRevision,
		at,
	)
	if err != nil {
		return zero, err
	}
	prepared := PreparedPostgresReplicationWALPolicyInstalled{
		Change:      workqueue.Change{Conditions: saved.Guards},
		Intent:      scope.SlotIntent,
		Observation: observed,
	}
	if saved.InstalledRevision != 0 {
		if observed != saved.Installed {
			return zero, invalidPostgresReplicationWALPolicy()
		}
		prepared.Evidence, prepared.RecordedAt, prepared.ReplayRevision = saved.InstalledEvidence, saved.InstalledAt, saved.InstalledRevision
		return prepared, nil
	}
	if !scope.validWALInstalled(saved.Grant, observed, at) {
		return zero, invalidPostgresReplicationWALPolicy()
	}
	raw, err := encode(postgresReplicationWALPolicyInstalledKind, storedPostgresReplicationWALPolicyInstalled{
		postgresReplicationBridgeBoundRecord: scope.record(
			at,
		), GrantEvidence: saved.GrantEvidence, Observation: observed,
	})
	if err != nil {
		return zero, err
	}
	prepared.Evidence, prepared.RecordedAt = evidence(raw, scope.SlotIntent.Effect.Plan), at
	prepared.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationWALPolicyKeys(ref.WorkID)[1], Value: raw},
	}
	return prepared, nil
}

func (repository *Repository) readPostgresReplicationWALPolicyBeforeBridge(ctx context.Context,
	ref AttemptRef, revision, verifyCandidateRevision int64, at time.Time,
) (postgresReplicationBridgeScope, postgresReplicationWALPolicyHistory, error) {
	var zero postgresReplicationWALPolicyHistory
	scope, err := repository.loadPostgresReplicationBridgeScope(ctx, ref, revision, verifyCandidateRevision, at)
	if err != nil {
		return scope, zero, err
	}
	scope.Guards, err = repository.requirePostgresReplicationProtectedSetupAbsence(
		ctx,
		revision,
		scope.Guards,
		postgresReplicationWALBeforeBridgeExclusions(ref.WorkID)...)
	if err != nil {
		return scope, zero, err
	}
	history, err := repository.readPostgresReplicationWALPolicyHistory(ctx, scope, revision, at)
	return scope, history, err
}

func postgresReplicationWALBeforeBridgeExclusions(workID string) []string {
	bridge := postgresReplicationBridgeKeys(workID)
	excluded := append(bridge[:], postgresReplicationPreparationAfterBridgeKeys(workID)...)
	excluded = append(excluded, postgresReplicationBridgeCleanupKeys(workID)...)
	return append(excluded, postgresReplicationEmptyPreparationKey(workID))
}

func (repository *Repository) readPostgresReplicationWALPolicyHistory(ctx context.Context,
	scope postgresReplicationBridgeScope, revision int64, at time.Time,
) (postgresReplicationWALPolicyHistory, error) {
	return repository.readPostgresReplicationWALPolicyHistoryWithin(
		ctx,
		scope,
		revision,
		at,
		keyvalue.MaximumOperations,
	)
}
func (repository *Repository) readPostgresReplicationWALPolicyHistoryWithin(ctx context.Context,
	scope postgresReplicationBridgeScope, revision int64, at time.Time, limit int,
) (postgresReplicationWALPolicyHistory, error) {
	var zero postgresReplicationWALPolicyHistory
	keys := postgresReplicationWALPolicyKeys(scope.Attempt.WorkID)
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	result := postgresReplicationWALPolicyHistory{}
	guards := []keyvalue.Condition{{Key: keys[0]}, {Key: keys[1]}}
	if row := rows[0]; row != nil {
		stored, err := decode[storedPostgresReplicationWALPolicyInstall](
			postgresReplicationWALPolicyInstallKind,
			row,
			keys[0],
			revision,
		)
		grant := change.PostgresReplicationWALInstallGrant{Policy: stored.Policy, Actor: scope.Attempt.Executor,
			VerifyCandidateRevision: scope.VerifyCandidateRevision, Revision: row.ModRevision,
			AdmittedAt: stored.RecordedAt, ExpiresAt: stored.ExpiresAt, Replay: true}
		if err != nil || row.Version != 1 || !scope.matches(stored.postgresReplicationBridgeBoundRecord, at) ||
			!scope.validWALProposal(
				stored.Policy,
				stored.RecordedAt,
			) || !stored.ExpiresAt.Equal(scope.walExpiry(stored.RecordedAt)) ||
			grant.Validate(scope.Forward, scope.SlotIntent, scope.VerifyCandidateRevision) != nil {
			return zero, invalidPostgresReplicationWALPolicy()
		}
		result.Grant, result.GrantEvidence = grant, evidence(row.Value, scope.SlotIntent.Effect.Plan)
		guards[0].ModRevision = row.ModRevision
	}
	if row := rows[1]; row != nil {
		stored, err := decode[storedPostgresReplicationWALPolicyInstalled](
			postgresReplicationWALPolicyInstalledKind,
			row,
			keys[1],
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= result.Grant.Revision ||
			!scope.matches(
				stored.postgresReplicationBridgeBoundRecord,
				at,
			) || stored.GrantEvidence != result.GrantEvidence ||
			!scope.validWALInstalled(result.Grant, stored.Observation, stored.RecordedAt) {
			return zero, invalidPostgresReplicationWALPolicy()
		}
		result.Installed, result.InstalledRevision, result.InstalledAt = stored.Observation, row.ModRevision, stored.RecordedAt
		result.InstalledEvidence = evidence(row.Value, scope.SlotIntent.Effect.Plan)
		guards[1].ModRevision = row.ModRevision
	}
	result.Guards, err = joinPostgresCredentialReadConditionsWithin(limit, scope.Guards, guards)
	if err != nil || len(result.Guards)+1 > limit {
		return zero, invalidPostgresReplicationWALPolicy()
	}
	return result, nil
}

func (scope postgresReplicationBridgeScope) walExpiry(at time.Time) time.Time {
	return minPostgresReplicationBridgeDeadline(at.Add(change.PostgresReplicationWALInstallWindow), scope.Deadline)
}

func (scope postgresReplicationBridgeScope) validWALProposal(
	proposal change.PostgresReplicationWALPolicyPreflight,
	at time.Time,
) bool {
	return at.Before(scope.Deadline) && proposal.Validate(scope.Forward, scope.SlotIntent) == nil &&
		freshPostgresReplicationStandbyObservation(proposal.ObservedAt, scope.VerifiedAt, at)
}

func (scope postgresReplicationBridgeScope) validWALInstalled(grant change.PostgresReplicationWALInstallGrant,
	observed change.PostgresReplicationWALInstalled, at time.Time,
) bool {
	return grant.Revision > scope.VerifyCandidateRevision && at.Before(scope.Deadline) &&
		observed.Validate(grant) == nil &&
		freshPostgresReplicationStandbyObservation(observed.ObservedAt, grant.AdmittedAt, at)
}

func invalidPostgresReplicationWALPolicy() error {
	return conflict("PostgreSQL WAL retention requires an exact bounded installation and reload receipt")
}
