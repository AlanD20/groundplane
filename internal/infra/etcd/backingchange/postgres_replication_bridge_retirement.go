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
	postgresReplicationBridgeRetirementKind = "postgres-replication-bridge-retirement"
	postgresReplicationBridgeRetiredKind    = "postgres-replication-bridge-retired"
)

type PostgresReplicationBridgeRetirement struct {
	postgresReplicationStandbyAccessHandoff
	Forward                             workexecution.Attempt
	Plan                                change.Plan
	Cutover                             change.Cutover
	VerifyCandidateRevision             int64
	Slot                                PostgresReplicationSlotReview
	Topology                            change.PostgresReplicationBridgeTopology
	Create                              change.PostgresReplicationPrivateBridgeGrant
	Created                             change.PostgresReplicationCreatedPrivateBridge
	CreatedRevision                     int64
	ProtectedSourceTLSRetiredRevision   int64
	ProtectedSourceTLSRetiredEvidence   workexecution.Input
	protectedSourceTLSRetiredRecordedAt time.Time
	Conditions                          []keyvalue.Condition
	createdActor                        workexecution.Identity
	createdRecordedAt                   time.Time
	createdEvidence                     workexecution.Input
	executorRevision                    int64
	reviewRevision                      int64
	attachObservationRev                int64
	attachObservationProof              workexecution.Input
	detachedRevision                    int64
	detachedEvidence                    workexecution.Input
	seedPredecessor                     postgresReplicationBridgeSeedPredecessor
	vacancyActor                        workexecution.Identity
	vacancy                             change.PostgresReplicationPrivateBridgeRetirementPreflight
	vacancyRecordedAt                   time.Time
}

type storedPostgresReplicationBridgeRetirement struct {
	Forward                   AttemptRef                                                 `json:"forward"`
	Actor                     workexecution.Identity                                     `json:"actor"`
	Preflight                 change.PostgresReplicationPrivateBridgeRetirementPreflight `json:"preflight"`
	AdmittedAt                time.Time                                                  `json:"admitted_at"`
	ExpiresAt                 time.Time                                                  `json:"expires_at"`
	AttachObservationRevision int64                                                      `json:"attach_observation_revision,omitempty"`
	AttachObservationEvidence workexecution.Input                                        `json:"attach_observation_evidence,omitzero"`
	DetachedRevision          int64                                                      `json:"detached_revision,omitempty"`
	DetachedEvidence          workexecution.Input                                        `json:"detached_evidence,omitzero"`
	SeedPredecessor           postgresReplicationBridgeSeedPredecessor                   `json:"seed_predecessor,omitzero"`
}

type storedPostgresReplicationBridgeRetired struct {
	Forward     AttemptRef                                                   `json:"forward"`
	Actor       workexecution.Identity                                       `json:"actor"`
	Observation change.PostgresReplicationPrivateBridgeRetirementObservation `json:"observation"`
	RecordedAt  time.Time                                                    `json:"recorded_at"`
}

func postgresReplicationBridgeRetirementKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-bridge-retirement"
}

func postgresReplicationBridgeRetiredKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-bridge-retired"
}

// ReadInterruptedPostgresReplicationBridge opens an exactly identified
// private network created by the original attempt. A consumed Attach requires
// a committed positive empty readback; later preparation remains on hold.
func (repository *Repository) ReadInterruptedPostgresReplicationBridge(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
) (PostgresReplicationBridgeRetirement, error) {
	return repository.readInterruptedPostgresReplicationBridge(ctx, ref, revision, actor, at, true)
}

func (repository *Repository) readInterruptedPostgresReplicationBridgeCreate(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
) (PostgresReplicationBridgeRetirement, error) {
	return repository.readInterruptedPostgresReplicationBridge(ctx, ref, revision, actor, at, false)
}

func (repository *Repository) readInterruptedPostgresReplicationBridge(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
	retiring bool,
) (PostgresReplicationBridgeRetirement, error) {
	var zero PostgresReplicationBridgeRetirement
	interrupted, err := repository.ReadPostgresReplicationInterruption(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if interrupted.Phase != PostgresReplicationInterruptedVerifyCandidate || interrupted.GrantRevision <= 0 ||
		interrupted.GrantRevision != interrupted.CheckpointRevision {
		return zero, invalidPostgresReplicationBridgeRetirement()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	var scope PostgresReplicationBridgeRetirement
	if retiring {
		scope, err = repository.readPostgresReplicationBridgeRetirementHistory(
			ctx, ref, loaded, actor, loaded.view.ExecutorRevision, at, postgresReplicationProtectedRecoveryBridge)
	} else {
		scope, err = repository.readPostgresReplicationBridgeCreateHistory(ctx, ref, loaded, at)
	}
	if err != nil {
		return zero, err
	}
	if scope.createdActor != (workexecution.Identity{}) &&
		!validBridgeRetirementActor(ref.Executor, actor, scope.createdActor) {
		return zero, invalidPostgresReplicationBridgeRetirement()
	}
	scope.executorRevision = loaded.view.ExecutorRevision
	scope.Conditions, err = scope.joinReplicationCleanupConditions(interrupted.Conditions, scope.Conditions)
	if err != nil {
		return zero, err
	}
	return scope, nil
}

func (repository *Repository) readPostgresReplicationBridgeRetirementHistory(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	actor workexecution.Identity,
	executorRevision int64,
	at time.Time,
	phase postgresReplicationProtectedRecoveryPhase,
) (PostgresReplicationBridgeRetirement, error) {
	attachKey := postgresReplicationBridgeKeys(ref.WorkID)[2]
	rows, err := repository.readExact(ctx, loaded.view.Work.ReadRevision, attachKey)
	if err != nil {
		return PostgresReplicationBridgeRetirement{}, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil {
		return repository.readPostgresReplicationBridgeAttachRetirementHistory(
			ctx,
			ref,
			loaded,
			actor,
			executorRevision,
			at,
			phase,
		)
	}
	scope, err := repository.readPostgresReplicationBridgeCreateHistory(ctx, ref, loaded, at)
	if err != nil {
		return PostgresReplicationBridgeRetirement{}, err
	}
	if scope.CreatedRevision == 0 {
		return PostgresReplicationBridgeRetirement{}, invalidPostgresReplicationBridgeRetirement()
	}
	return scope, nil
}

func (repository *Repository) readPostgresReplicationBridgeAttachRetirementHistory(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	actor workexecution.Identity,
	executorRevision int64,
	at time.Time,
	phase postgresReplicationProtectedRecoveryPhase,
) (PostgresReplicationBridgeRetirement, error) {
	recovered, err := repository.readPostgresReplicationBridgeAttachHistory(
		ctx,
		ref,
		loaded,
		actor,
		executorRevision,
		at,
		true,
		phase,
	)
	if err != nil {
		return PostgresReplicationBridgeRetirement{}, err
	}
	if recovered.ObservationRevision == 0 {
		return PostgresReplicationBridgeRetirement{}, invalidPostgresReplicationBridgeRetirement()
	}
	scope := recovered.PostgresReplicationBridgeRetirement
	scope.attachObservationRev = recovered.ObservationRevision
	scope.attachObservationProof = recovered.ObservationEvidence
	scope.vacancyActor = recovered.observationActor
	scope.vacancy = recovered.Observation.PostgresReplicationPrivateBridgeRetirementPreflight
	scope.vacancyRecordedAt = recovered.observationStoredAt
	detach, err := repository.readPostgresReplicationBridgeDetachHistory(
		ctx,
		ref,
		loaded.view.Work.ReadRevision,
		recovered,
		at,
	)
	if err != nil {
		return PostgresReplicationBridgeRetirement{}, err
	}
	scope.Conditions = detach.Conditions
	if recovered.Observation.SourceEndpointID == "" {
		if detach.Grant.Revision != 0 || detach.DetachedRevision != 0 {
			return PostgresReplicationBridgeRetirement{}, invalidPostgresReplicationBridgeRetirement()
		}
		return scope, nil
	}
	if detach.DetachedRevision <= recovered.ObservationRevision {
		return PostgresReplicationBridgeRetirement{}, invalidPostgresReplicationBridgeRetirement()
	}
	scope.detachedRevision, scope.detachedEvidence = detach.DetachedRevision, detach.DetachedEvidence
	scope.vacancyActor, scope.vacancy, scope.vacancyRecordedAt = detach.Detached.Actor, detach.Detached.Empty, detach.RecordedAt
	return scope, nil
}

// Docker can replace serving endpoint IDs only across a new source boot.
// Keep the exact set witnessed when the private bridge became empty until then.
func (scope PostgresReplicationBridgeRetirement) followsVacancy(
	next change.PostgresReplicationPrivateBridgeRetirementPreflight,
) bool {
	if scope.attachObservationRev == 0 {
		return true
	}
	previous := scope.vacancy
	if next.ObservedAt.Before(previous.ObservedAt) {
		return false
	}
	if next.RestartedAt != previous.RestartedAt {
		return next.RestartedAt.After(previous.ObservedAt)
	}
	return next.ServingNetworksSHA256 == previous.ServingNetworksSHA256
}

func (repository *Repository) readPostgresReplicationBridgeCreateHistory(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	at time.Time,
) (PostgresReplicationBridgeRetirement, error) {
	var zero PostgresReplicationBridgeRetirement
	scope, progress, err := repository.openPostgresReplicationInterruptedBridgeScope(ctx, ref, loaded)
	if err != nil {
		return zero, err
	}
	revision := loaded.view.Work.ReadRevision
	keys := append(progress.Keys[:], postgresReplicationPreparationAfterBridgeKeys(ref.WorkID)...)
	keys = append(
		keys,
		postgresReplicationBridgeAttachObservationKey(ref.WorkID),
		postgresReplicationBridgeDetachKey(ref.WorkID),
		postgresReplicationBridgeDetachedKey(ref.WorkID),
	)
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guard := make([]keyvalue.Condition, len(keys))
	for index, row := range rows {
		guard[index].Key = keys[index]
		switch {
		case index == 0 || index == 1 && row != nil:
			if row == nil || row.Key != keys[index] || row.Version != 1 {
				return zero, invalidPostgresReplicationBridgeRetirement()
			}
			guard[index].ModRevision = row.ModRevision
		case row != nil:
			return zero, invalidPostgresReplicationBridgeRetirement()
		}
	}
	if guard[0].ModRevision <= progress.Scope.VerifyCandidateRevision ||
		rows[1] != nil && guard[1].ModRevision <= guard[0].ModRevision {
		return zero, invalidPostgresReplicationBridgeRetirement()
	}
	progress.Create, err = progress.openAdmission(rows[0], revision, at, change.PostgresReplicationBridgeCreate)
	if err != nil {
		return zero, err
	}
	createdActor, err := progress.openInterruptedBridgeCreated(rows[1], revision, at)
	if err != nil {
		return zero, err
	}
	scope.Conditions, err = scope.joinReplicationCleanupConditions(scope.Conditions, guard)
	if err != nil {
		return zero, err
	}
	scope.Create, scope.Created, scope.CreatedRevision = progress.Create, progress.Created, progress.CreatedRevision
	scope.createdActor, scope.createdRecordedAt, scope.createdEvidence = createdActor, progress.CreatedRecordedAt, progress.CreatedEvidence
	return scope, nil
}

func (repository *Repository) openPostgresReplicationInterruptedBridgeScope(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
) (PostgresReplicationBridgeRetirement, postgresReplicationBridgeProgress, error) {
	var zero PostgresReplicationBridgeRetirement
	var noProgress postgresReplicationBridgeProgress
	if !isPostgresReplicationEmptyPreparationBoundary(loaded) {
		return zero, noProgress, invalidPostgresReplicationBridgeRetirement()
	}
	revision := loaded.view.Work.ReadRevision
	plan, forward := loaded.state.Plan, loaded.view.Attempt.Attempt
	approved := PostgresReplicationAssignmentSnapshot{PublicationRevision: loaded.state.LockRevision}
	review, err := repository.readPostgresReplicationAssignmentReview(ctx, ref, revision, loaded, &approved)
	if err != nil {
		return zero, noProgress, err
	}
	source, err := validatePostgresReplicationSlotReview(plan, approved.Slot)
	if err != nil {
		return zero, noProgress, err
	}
	// Review the original running assignment as it stood when the bridge was
	// authorized. Finishing the Work does not change that immutable identity.
	started := forward
	started.FinishedAt, started.Outcome, started.Result = nil, "", nil
	reference, err := approved.Bridge.Reference(started, source)
	if err != nil {
		return zero, noProgress, err
	}
	verify, checkpoint := loaded.stateRevision, loaded.view.Checkpoint.Record
	progress := postgresReplicationBridgeProgress{
		Keys: postgresReplicationBridgeKeys(ref.WorkID),
		Scope: postgresReplicationBridgeScope{
			Attempt: ref, VerifyCandidateRevision: verify, ReviewRevision: approved.PublicationRevision,
			Source: source, Topology: approved.Bridge, Ref: reference, VerifiedAt: checkpoint.RecordedAt,
			Deadline: minPostgresReplicationBridgeDeadline(forward.Deadline, loaded.view.Work.Task.Task.Deadline),
		},
	}
	return PostgresReplicationBridgeRetirement{
		Forward: forward, Plan: plan, Cutover: loaded.state.Cutover, VerifyCandidateRevision: verify,
		Slot: approved.Slot, Topology: approved.Bridge, Conditions: review, reviewRevision: approved.PublicationRevision,
	}, progress, nil
}

func minPostgresReplicationBridgeDeadline(attempt, task time.Time) time.Time {
	if task.Before(attempt) {
		return task
	}
	return attempt
}

func invalidPostgresReplicationBridgeRetirement() error {
	return conflict(
		"PostgreSQL private bridge retirement requires its exact creation receipt and no later preparation authority",
	)
}

type PreparedPostgresReplicationBridgeRetirement struct {
	postgresReplicationStandbyAccessHandoff
	Change                            workqueue.Change
	Grant                             change.PostgresReplicationPrivateBridgeRetirementGrant
	Observation                       change.PostgresReplicationPrivateBridgeRetirementObservation
	Evidence                          workexecution.Input
	ReplayRevision                    int64
	ProtectedSourceTLSRetiredRevision int64
	ProtectedSourceTLSRetiredEvidence workexecution.Input
	grantActor                        workexecution.Identity
}

// PrepareInterruptedPostgresReplicationBridgeRetirement prepares one removal
// of the exact old private bridge. Missing lookup grants no authority.
func (repository *Repository) PrepareInterruptedPostgresReplicationBridgeRetirement(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	preflight *change.PostgresReplicationPrivateBridgeRetirementPreflight,
	at time.Time,
) (PreparedPostgresReplicationBridgeRetirement, error) {
	var zero PreparedPostgresReplicationBridgeRetirement
	scope, err := repository.ReadInterruptedPostgresReplicationBridge(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	key, receiptKey := postgresReplicationBridgeRetirementKey(
		ref.WorkID,
	), postgresReplicationBridgeRetiredKey(
		ref.WorkID,
	)
	rows, err := repository.readExact(ctx, revision, key, receiptKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guard := []keyvalue.Condition{{Key: key}, {Key: receiptKey}}
	if rows[1] != nil {
		if rows[0] == nil || rows[1].Key != receiptKey || rows[1].Version != 1 ||
			rows[1].ModRevision <= rows[0].ModRevision {
			return zero, invalidPostgresReplicationBridgeRetirement()
		}
		guard[1].ModRevision = rows[1].ModRevision
	}
	if rows[0] != nil {
		guard[0].ModRevision = rows[0].ModRevision
	}
	conditions, err := scope.joinReplicationCleanupConditions(scope.Conditions, guard)
	if err != nil {
		return zero, err
	}
	prepared := PreparedPostgresReplicationBridgeRetirement{
		Change: workqueue.Change{
			Conditions: conditions,
		}, ProtectedSourceTLSRetiredRevision: scope.ProtectedSourceTLSRetiredRevision,
		ProtectedSourceTLSRetiredEvidence:       scope.ProtectedSourceTLSRetiredEvidence,
		postgresReplicationStandbyAccessHandoff: scope.postgresReplicationStandbyAccessHandoff,
	}
	if rows[0] != nil {
		prepared.Grant, prepared.grantActor, err = openStoredPostgresReplicationBridgeRetirement(
			ref,
			revision,
			actor,
			scope,
			rows[0],
			at,
		)
		if err != nil {
			return zero, err
		}
		if preflight != nil && *preflight != prepared.Grant.Preflight {
			return zero, invalidPostgresReplicationBridgeRetirement()
		}
		prepared.ReplayRevision = prepared.Grant.Revision
		return prepared, nil
	}
	if preflight == nil {
		return prepared, nil
	}
	if preflight.Validate(scope.Created, scope.CreatedRevision) != nil ||
		!scope.followsVacancy(*preflight) ||
		at.Before(scope.vacancyRecordedAt) ||
		!freshPostgresReplicationStandbyObservation(preflight.ObservedAt, scope.Created.ObservedAt, at) ||
		at.Sub(preflight.ObservedAt) > change.PostgresReplicationPrivateBridgeRetirementWindow {
		return zero, invalidPostgresReplicationBridgeRetirement()
	}
	expires := at.Add(change.PostgresReplicationPrivateBridgeRetirementWindow)
	raw, err := encode(postgresReplicationBridgeRetirementKind, storedPostgresReplicationBridgeRetirement{
		Forward: ref, Actor: actor, Preflight: *preflight, AdmittedAt: at, ExpiresAt: expires,
		AttachObservationRevision: scope.attachObservationRev, AttachObservationEvidence: scope.attachObservationProof,
		DetachedRevision: scope.detachedRevision, DetachedEvidence: scope.detachedEvidence,
		SeedPredecessor: scope.seedPredecessor,
	})
	if err != nil {
		return zero, err
	}
	prepared.Grant = change.PostgresReplicationPrivateBridgeRetirementGrant{
		Preflight:  *preflight,
		AdmittedAt: at,
		ExpiresAt:  expires,
	}
	prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return prepared, nil
}

// PrepareInterruptedPostgresReplicationBridgeRetired records exact absence
// under the committed removal grant and preserves its replayable proof.
func (repository *Repository) PrepareInterruptedPostgresReplicationBridgeRetired(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	observed *change.PostgresReplicationPrivateBridgeRetirementObservation,
	at time.Time,
) (PreparedPostgresReplicationBridgeRetirement, error) {
	var zero PreparedPostgresReplicationBridgeRetirement
	prepared, err := repository.PrepareInterruptedPostgresReplicationBridgeRetirement(
		ctx,
		ref,
		revision,
		actor,
		nil,
		at,
	)
	if err != nil {
		return zero, err
	}
	grant := prepared.Grant
	if !grant.Replay || grant.Revision == 0 || len(prepared.Change.Mutations) != 0 {
		return zero, invalidPostgresReplicationBridgeRetirement()
	}
	key := postgresReplicationBridgeRetiredKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil {
		saved, err := openStoredPostgresReplicationBridgeRetired(ref, revision, actor, grant, rows[0], at)
		if err != nil || !validBridgeRetirementActor(ref.Executor, saved.Actor, prepared.grantActor) ||
			observed != nil && *observed != saved.Observation {
			return zero, invalidPostgresReplicationBridgeRetirement()
		}
		prepared.Observation, prepared.ReplayRevision = saved.Observation, rows[0].ModRevision
		prepared.Evidence = evidence(rows[0].Value, grant.Preflight.Scope)
		return prepared, nil
	}
	if observed == nil || observed.Validate(grant) != nil ||
		!freshPostgresReplicationStandbyObservation(observed.ObservedAt, grant.AdmittedAt, at) {
		return zero, invalidPostgresReplicationBridgeRetirement()
	}
	raw, err := encode(postgresReplicationBridgeRetiredKind, storedPostgresReplicationBridgeRetired{
		Forward: ref, Actor: actor, Observation: *observed, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	prepared.Observation, prepared.ReplayRevision = *observed, 0
	prepared.Evidence = evidence(raw, grant.Preflight.Scope)
	return prepared, nil
}

func openStoredPostgresReplicationBridgeRetirement(ref AttemptRef, revision int64, actor workexecution.Identity,
	scope PostgresReplicationBridgeRetirement, row *keyvalue.KeyValue, at time.Time,
) (change.PostgresReplicationPrivateBridgeRetirementGrant, workexecution.Identity, error) {
	var zero change.PostgresReplicationPrivateBridgeRetirementGrant
	key := postgresReplicationBridgeRetirementKey(ref.WorkID)
	saved, err := decode[storedPostgresReplicationBridgeRetirement](
		postgresReplicationBridgeRetirementKind,
		row,
		key,
		revision,
	)
	if err != nil || row.Key != key || row.Version != 1 || saved.Forward != ref ||
		!validBridgeRetirementActor(ref.Executor, actor, saved.Actor) || saved.AdmittedAt.After(at) ||
		saved.AttachObservationRevision != scope.attachObservationRev || saved.AttachObservationEvidence != scope.attachObservationProof ||
		saved.DetachedRevision != scope.detachedRevision || saved.DetachedEvidence != scope.detachedEvidence ||
		saved.SeedPredecessor != scope.seedPredecessor ||
		scope.attachObservationRev > 0 && (row.ModRevision <= max(scope.attachObservationRev, scope.detachedRevision) ||
			saved.AdmittedAt.Before(scope.vacancyRecordedAt) || !scope.followsVacancy(saved.Preflight) ||
			!validBridgeRetirementActor(ref.Executor, saved.Actor, scope.vacancyActor)) ||
		scope.createdActor != (workexecution.Identity{}) &&
			!validBridgeRetirementActor(ref.Executor, saved.Actor, scope.createdActor) {
		return zero, workexecution.Identity{}, invalidPostgresReplicationBridgeRetirement()
	}
	grant := change.PostgresReplicationPrivateBridgeRetirementGrant{
		Preflight:  saved.Preflight,
		Revision:   row.ModRevision,
		AdmittedAt: saved.AdmittedAt,
		ExpiresAt:  saved.ExpiresAt,
		Replay:     true,
	}
	if err := grant.Validate(scope.Created, scope.CreatedRevision); err != nil {
		return zero, workexecution.Identity{}, err
	}
	return grant, saved.Actor, nil
}

func openStoredPostgresReplicationBridgeRetired(ref AttemptRef, revision int64, actor workexecution.Identity,
	grant change.PostgresReplicationPrivateBridgeRetirementGrant, row *keyvalue.KeyValue, at time.Time,
) (storedPostgresReplicationBridgeRetired, error) {
	key := postgresReplicationBridgeRetiredKey(ref.WorkID)
	saved, err := decode[storedPostgresReplicationBridgeRetired](
		postgresReplicationBridgeRetiredKind,
		row,
		key,
		revision,
	)
	if err != nil || row.Version != 1 || row.ModRevision <= grant.Revision || saved.Forward != ref ||
		!validBridgeRetirementActor(ref.Executor, actor, saved.Actor) || saved.RecordedAt.After(at) ||
		!freshPostgresReplicationStandbyObservation(saved.Observation.ObservedAt, grant.AdmittedAt, saved.RecordedAt) ||
		saved.Observation.Validate(grant) != nil {
		return storedPostgresReplicationBridgeRetired{}, invalidPostgresReplicationBridgeRetirement()
	}
	return saved, nil
}

func validBridgeRetirementActor(forward, current, recorded workexecution.Identity) bool {
	return recorded.Validate() == nil && recorded.Executor == workexecution.Agent &&
		recorded.HostID == forward.HostID &&
		recorded.Generation > forward.Generation &&
		(recorded.Generation < current.Generation || recorded == current)
}
