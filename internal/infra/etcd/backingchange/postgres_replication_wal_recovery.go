package backingchange

import (
	"context"
	"strconv"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationWALRecoveryObservationKind = "backing-change-postgres-replication-wal-recovery-observation"

type InterruptedPostgresReplicationWAL struct {
	postgresReplicationStandbyAccessHandoff
	Forward                           workexecution.Attempt
	Replacement                       workexecution.Identity
	Plan                              change.Plan
	Cutover                           change.Cutover
	Slot                              PostgresReplicationSlotReview
	Topology                          change.PostgresReplicationBridgeTopology
	VerifyCandidateRevision           int64
	Grant                             change.PostgresReplicationWALInstallGrant
	GrantEvidence                     workexecution.Input
	Installed                         change.PostgresReplicationWALInstalled
	InstalledRevision                 int64
	InstalledEvidence                 workexecution.Input
	BridgeRetiredRevision             int64
	BridgeRetiredEvidence             workexecution.Input
	ProtectedSourceTLSRetiredRevision int64
	ProtectedSourceTLSRetiredEvidence workexecution.Input
	Observation                       change.PostgresReplicationWALRecoveryObservation
	ObservationRevision               int64
	ObservationEvidence               workexecution.Input
	ObservationRecordedAt             time.Time
	Conditions                        []keyvalue.Condition
	executorRevision                  int64
	bridgeRetiredAt                   time.Time
}

type storedPostgresReplicationWALRecoveryObservation struct {
	StandbyAccessRetiredRevision int64               `json:"standby_access_retired_revision,omitempty"`
	StandbyAccessRetiredEvidence workexecution.Input `json:"standby_access_retired_evidence,omitzero"`

	Forward                           AttemptRef                                       `json:"forward"`
	Actor                             workexecution.Identity                           `json:"actor"`
	ExecutorRevision                  int64                                            `json:"executor_revision"`
	VerifyCandidateRevision           int64                                            `json:"verify_candidate_revision"`
	InstallRevision                   int64                                            `json:"install_revision"`
	InstallEvidence                   workexecution.Input                              `json:"install_evidence"`
	InstalledRevision                 int64                                            `json:"installed_revision,omitempty"`
	InstalledEvidence                 workexecution.Input                              `json:"installed_evidence,omitzero"`
	BridgeRetiredRevision             int64                                            `json:"bridge_retired_revision,omitempty"`
	BridgeRetiredEvidence             workexecution.Input                              `json:"bridge_retired_evidence,omitzero"`
	ProtectedSourceTLSRetiredRevision int64                                            `json:"protected_source_tls_retired_revision,omitempty"`
	ProtectedSourceTLSRetiredEvidence workexecution.Input                              `json:"protected_source_tls_retired_evidence,omitzero"`
	Observation                       change.PostgresReplicationWALRecoveryObservation `json:"observation"`
	RecordedAt                        time.Time                                        `json:"recorded_at"`
}

type PreparedInterruptedPostgresReplicationWALObservation struct {
	Change         workqueue.Change
	Observation    change.PostgresReplicationWALRecoveryObservation
	Evidence       workexecution.Input
	RecordedAt     time.Time
	ReplayRevision int64
}

func postgresReplicationWALRecoveryObservationKey(workID string, actor workexecution.Identity) string {
	return StateKey(
		workID,
	) + "/postgres-replication-wal-recovery-observation/" + actor.AgentID + "/" + strconv.FormatUint(
		actor.Generation,
		10,
	)
}

// ReadInterruptedPostgresReplicationWAL selects the immutable install grant and
// optional original reload receipt. The recovery scope permits observation only.
func (repository *Repository) ReadInterruptedPostgresReplicationWAL(ctx context.Context, ref AttemptRef, revision int64,
	actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationWAL, error) {
	var zero InterruptedPostgresReplicationWAL
	interrupted, err := repository.ReadPostgresReplicationInterruption(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if interrupted.Phase != PostgresReplicationInterruptedVerifyCandidate || interrupted.GrantRevision <= 0 ||
		interrupted.GrantRevision != interrupted.CheckpointRevision || at.Before(interrupted.Forward.Deadline) {
		return zero, invalidPostgresReplicationWALRecovery()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	review, history, err := repository.readInterruptedPostgresReplicationWALHistory(ctx, ref, loaded, actor,
		interrupted.Conditions, at)
	if err != nil {
		return zero, err
	}
	result := InterruptedPostgresReplicationWAL{
		Forward:                                 interrupted.Forward,
		Replacement:                             actor,
		Plan:                                    review.Plan,
		Cutover:                                 review.Cutover,
		Slot:                                    review.Slot,
		Topology:                                review.Topology,
		VerifyCandidateRevision:                 review.VerifyCandidateRevision,
		Grant:                                   history.Grant,
		GrantEvidence:                           history.GrantEvidence,
		Installed:                               history.Installed,
		InstalledRevision:                       history.InstalledRevision,
		InstalledEvidence:                       history.InstalledEvidence,
		BridgeRetiredRevision:                   history.BridgeRetiredRevision,
		BridgeRetiredEvidence:                   history.BridgeRetiredEvidence,
		ProtectedSourceTLSRetiredRevision:       review.ProtectedSourceTLSRetiredRevision,
		postgresReplicationStandbyAccessHandoff: review.postgresReplicationStandbyAccessHandoff,
		ProtectedSourceTLSRetiredEvidence:       review.ProtectedSourceTLSRetiredEvidence,
		Conditions:                              history.Guards,
		executorRevision:                        loaded.view.ExecutorRevision,
		bridgeRetiredAt:                         history.BridgeRetiredAt,
	}
	if err := repository.readInterruptedPostgresReplicationWALObservation(ctx, ref, revision, &result, at); err != nil {
		return zero, err
	}
	return result, nil
}

// readHistoricalPostgresReplicationWAL opens only the originally authorized
// file change. The caller supplies the guards for its current recovery phase.
func (repository *Repository) readHistoricalPostgresReplicationWAL(ctx context.Context, ref AttemptRef, loaded snapshot,
	guards []keyvalue.Condition, excluded []string, at time.Time, handoff postgresReplicationStandbyAccessHandoff,
) (PostgresReplicationBridgeRetirement, postgresReplicationWALPolicyHistory, error) {
	var zero postgresReplicationWALPolicyHistory
	review, bridge, err := repository.openPostgresReplicationInterruptedBridgeScope(ctx, ref, loaded)
	if err != nil {
		return review, zero, err
	}
	revision, key := loaded.view.Work.ReadRevision, GrantKey(ref.WorkID, 1)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return review, zero, err
	}
	defer keyvalue.ClearValues(rows)
	parent, err := decode[storedGrant](grantKind, rows[0], key, revision)
	checkpoint := loaded.view.Checkpoint.Record
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != review.VerifyCandidateRevision ||
		parent.Attempt != ref || parent.Effect != *review.Cutover.Pending ||
		checkpoint.StageID != stageID(loaded.view.Work.Task.Task, change.VerifyCandidate) ||
		checkpoint.Evidence != evidence(rows[0].Value, review.Cutover.Plan) {
		return review, zero, invalidPostgresReplicationWALRecovery()
	}
	scope := bridge.Scope
	forward := review.Forward
	forward.FinishedAt, forward.Outcome, forward.Result = nil, "", nil
	scope.Forward = forward
	scope.SlotIntent, err = change.NewPostgresReplicationSlotIntent(forward, parent.Effect, scope.Source,
		review.Slot.AllocationNonce, review.Slot.MaximumRetainedWALBytes)
	if err != nil {
		return review, zero, err
	}
	scope.Guards, err = handoff.joinReplicationCleanupConditions(guards, review.Conditions,
		[]keyvalue.Condition{{Key: key, ModRevision: review.VerifyCandidateRevision}})
	if err != nil {
		return review, zero, err
	}
	scope.Guards, err = repository.requirePostgresReplicationProtectedSetupAbsenceWithin(
		ctx,
		revision,
		handoff.replicationCleanupGuardLimit(),
		scope.Guards,
		excluded...)
	if err != nil {
		return review, zero, err
	}
	history, err := repository.readPostgresReplicationWALPolicyHistoryWithin(
		ctx,
		scope,
		revision,
		at,
		handoff.replicationCleanupGuardLimit(),
	)
	if err != nil {
		return review, zero, err
	}
	if history.Grant.Revision == 0 ||
		max(history.Grant.Revision, history.InstalledRevision) >= loaded.view.ExecutorRevision {
		return review, zero, invalidPostgresReplicationWALRecovery()
	}
	return review, history, nil
}

func (repository *Repository) PrepareInterruptedPostgresReplicationWALObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	observed change.PostgresReplicationWALRecoveryObservation,
	at time.Time,
) (PreparedInterruptedPostgresReplicationWALObservation, error) {
	var zero PreparedInterruptedPostgresReplicationWALObservation
	scope, err := repository.ReadInterruptedPostgresReplicationWAL(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationWALObservation{
		Change:      workqueue.Change{Conditions: scope.Conditions},
		Observation: observed,
	}
	if scope.ObservationRevision > 0 {
		if scope.Observation != observed {
			return zero, invalidPostgresReplicationWALRecovery()
		}
		result.Evidence, result.RecordedAt, result.ReplayRevision = scope.ObservationEvidence, scope.ObservationRecordedAt, scope.ObservationRevision
		return result, nil
	}
	result.Change.Conditions, err = repository.requirePostgresReplicationProtectedSetupAbsenceWithin(
		ctx,
		revision,
		scope.replicationCleanupGuardLimit(),
		scope.Conditions,
		postgresReplicationWALUndoKey(ref.WorkID),
		postgresReplicationWALRestoredKey(ref.WorkID),
	)
	if err != nil {
		return zero, err
	}
	if !scope.validObservation(observed, at) || len(result.Change.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationWALRecovery()
	}
	raw, err := encode(postgresReplicationWALRecoveryObservationKind, storedPostgresReplicationWALRecoveryObservation{
		Forward: ref, Actor: actor, ExecutorRevision: scope.executorRevision, VerifyCandidateRevision: scope.VerifyCandidateRevision,
		InstallRevision: scope.Grant.Revision, InstallEvidence: scope.GrantEvidence,
		InstalledRevision: scope.InstalledRevision, InstalledEvidence: scope.InstalledEvidence, Observation: observed, RecordedAt: at,
		BridgeRetiredRevision: scope.BridgeRetiredRevision, BridgeRetiredEvidence: scope.BridgeRetiredEvidence,
		StandbyAccessRetiredRevision: scope.StandbyAccessRetiredRevision, StandbyAccessRetiredEvidence: scope.StandbyAccessRetiredEvidence,
		ProtectedSourceTLSRetiredRevision: scope.ProtectedSourceTLSRetiredRevision, ProtectedSourceTLSRetiredEvidence: scope.ProtectedSourceTLSRetiredEvidence,
	})
	if err != nil {
		return zero, err
	}
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationWALRecoveryObservationKey(ref.WorkID, actor), Value: raw},
	}
	result.Evidence, result.RecordedAt = evidence(raw, scope.Cutover.Plan), at
	return result, nil
}

func (repository *Repository) readInterruptedPostgresReplicationWALObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope *InterruptedPostgresReplicationWAL,
	at time.Time,
) error {
	key := postgresReplicationWALRecoveryObservationKey(ref.WorkID, scope.Replacement)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	if row := rows[0]; row != nil {
		saved, err := decode[storedPostgresReplicationWALRecoveryObservation](
			postgresReplicationWALRecoveryObservationKind,
			row,
			key,
			revision,
		)
		if err != nil || row.Version != 1 || saved.Forward != ref || saved.Actor != scope.Replacement ||
			saved.ExecutorRevision <= max(
				scope.Grant.Revision,
				scope.InstalledRevision,
			) || saved.ExecutorRevision >= row.ModRevision ||
			saved.ExecutorRevision > scope.executorRevision || saved.VerifyCandidateRevision != scope.VerifyCandidateRevision ||
			saved.InstallRevision != scope.Grant.Revision || saved.InstallEvidence != scope.GrantEvidence ||
			saved.InstalledRevision != scope.InstalledRevision || saved.InstalledEvidence != scope.InstalledEvidence ||
			saved.BridgeRetiredRevision != scope.BridgeRetiredRevision || saved.BridgeRetiredEvidence != scope.BridgeRetiredEvidence ||
			saved.StandbyAccessRetiredRevision != scope.StandbyAccessRetiredRevision || saved.StandbyAccessRetiredEvidence != scope.StandbyAccessRetiredEvidence ||
			saved.ProtectedSourceTLSRetiredRevision != scope.ProtectedSourceTLSRetiredRevision ||
			saved.ProtectedSourceTLSRetiredEvidence != scope.ProtectedSourceTLSRetiredEvidence ||
			row.ModRevision <= scope.BridgeRetiredRevision ||
			saved.RecordedAt.After(at) || !scope.validObservation(saved.Observation, saved.RecordedAt) {
			return invalidPostgresReplicationWALRecovery()
		}
		scope.Observation, scope.ObservationRevision = saved.Observation, row.ModRevision
		scope.ObservationEvidence, scope.ObservationRecordedAt = evidence(
			row.Value,
			scope.Cutover.Plan,
		), saved.RecordedAt
	}
	scope.Conditions, err = scope.joinReplicationCleanupConditions(
		scope.Conditions,
		[]keyvalue.Condition{{Key: key, ModRevision: scope.ObservationRevision}},
	)
	return err
}

func (scope InterruptedPostgresReplicationWAL) validObservation(
	observed change.PostgresReplicationWALRecoveryObservation,
	at time.Time,
) bool {
	if observed.Validate(scope.Forward, scope.Grant) != nil ||
		!freshPostgresReplicationStandbyObservation(observed.ObservedAt, scope.Forward.Deadline, at) ||
		observed.ObservedAt.Before(scope.bridgeRetiredAt) {
		return false
	}
	installed := scope.Installed
	if scope.InstalledRevision == 0 {
		return true
	}
	installedLSN, _ := postgres16protocol.ParseWALLSN(installed.Source.FlushLSN)
	observedLSN, _ := postgres16protocol.ParseWALLSN(observed.Source.FlushLSN)
	return observed.Custody.State == change.PostgresReplicationWALPublished &&
		observed.Custody.PriorFile == installed.PriorFile && observed.Custody.NextFile == installed.ActiveFile &&
		observed.ActiveLimit == installed.WALKeepLimit && !observed.ConfigLoadedAt.Before(installed.ConfigLoadedAt) && observedLSN >= installedLSN
}

func invalidPostgresReplicationWALRecovery() error {
	return conflict(
		"PostgreSQL WAL recovery requires the exact expired install grant, current replacement and unchanged preparation boundary",
	)
}
