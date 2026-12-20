package backingchange

import (
	"bytes"
	"context"
	"strconv"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const postgresInterruptedCleanupGrantKind = "backing-instance-postgres-interrupted-cleanup-grant"

func postgresInterruptedCleanupGrantKey(ref AttemptRef, replacement workexecution.Identity) string {
	// Registration assigns a new monotonically increasing generation for
	// each new process on this Host. The row also binds the exact process.
	return StateKey(ref.WorkID) + "/interrupted-postgres-cleanup/" + ref.AttemptID + "/grant/" +
		strconv.FormatUint(replacement.Generation, 10)
}

type storedPostgresInterruptedCleanupGrant struct {
	Attempt                AttemptRef             `json:"attempt"`
	Replacement            workexecution.Identity `json:"replacement"`
	ReplacementProcess     [16]byte               `json:"replacement_process"`
	CandidateGrantRevision int64                  `json:"candidate_grant_revision"`
	LaunchRevision         int64                  `json:"launch_revision"`
	Plan                   workexecution.Input    `json:"plan"`
	RecordedAt             time.Time              `json:"recorded_at"`
}

// PreparedPostgresCandidateCleanup contains no forward effect or settlement.
// The caller must commit Change with authenticated replacement session guards
// before delivery, and clear the private artifact and runtime bytes afterward.
type PreparedPostgresCandidateCleanup struct {
	Change                 workqueue.Change
	Forward                workexecution.Attempt
	Replacement            workexecution.Identity
	Plan                   change.Plan
	CandidateGrant         change.Effect
	CandidateGrantRevision int64
	Launch                 *agentpb.BackingChangeCandidateLaunch
	LaunchRevision         int64
	RestoreArtifact        []byte
	RuntimeInput           []byte
	ManagedEndpoint        *change.ManagedEndpointAuthority
	ManagedEndpointInput   workexecution.Input
	RecordedAt             time.Time
	ReplayRevision         int64
}

// PrepareInterruptedPostgresCandidateCleanup permits retirement of the exact
// isolated candidate sandbox. A committed shutdown may already have enabled
// storage adoption, so even an absent dormant receipt cannot authorize cleanup
// once a shutdown exists. The original attempt and all protections stay live.
func (repository *Repository) PrepareInterruptedPostgresCandidateCleanup(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
) (PreparedPostgresCandidateCleanup, error) {
	var zero PreparedPostgresCandidateCleanup
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view, cutover := loaded.view, loaded.state.Cutover
	attempt, phase := view.Attempt.Attempt, view.Work.Item.Item.Phase
	managed := loaded.state.Plan.Mode == change.Managed
	logical := loaded.state.Plan.Operation == change.ReplaceWithDatabase
	if view.CurrentExecutor || !view.ActiveAttempt || view.ExecutorRevision <= 0 ||
		replacement.Validate() != nil || replacement.Executor != workexecution.Agent ||
		replacement.HostID != ref.Executor.HostID || replacement.Generation <= ref.Executor.Generation ||
		phase != workexecution.Running || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		view.Work.Task.Task.Action != workexecution.ActionRestore || (!logical && loaded.state.Plan.Operation != change.RestoreInstance) ||
		(!managed && loaded.state.Plan.Mode != change.Direct) || len(cutover.Receipts) != 0 || cutover.Pending == nil ||
		cutover.Pending.Step != change.VerifyCandidate || cutover.Pending.Sequence != 1 ||
		view.Checkpoint.Record == nil || !recordcodec.IsCanonicalUTC(at.UTC()) || at.Before(view.Checkpoint.Record.RecordedAt) {
		return zero, conflict(
			"PostgreSQL candidate cleanup requires the replaced running attempt before the adoption barrier",
		)
	}
	if logical && at.Before(attempt.Deadline) {
		return zero, nil
	}

	keys := postgresInterruptedCleanupKeys(ref, replacement, managed)
	if logical {
		keys = append(keys, postgresUnlaunchedLogicalCleanupKeys(ref, replacement)...)
	}
	values, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	if logical && values[2] != nil {
		// A committed logical launch has a separate recovery protocol.
		return zero, nil
	}
	var absence []keyvalue.Condition
	for index, value := range values[4:] {
		if value != nil {
			if managed && !logical {
				return zero, nil
			}
			return zero, conflict("PostgreSQL candidate cleanup must preserve shutdown or cutover evidence")
		}
		absence = append(absence, keyvalue.Condition{Key: keys[index+4]})
	}

	inputs, inputGuards, authority, authorityInput, err := repository.readPostgresInterruptedCleanupInputs(
		ctx,
		ref,
		revision,
		loaded,
	)
	if err != nil {
		return zero, err
	}
	defer clear(inputs.Artifact)
	defer clear(inputs.Runtime)
	defer clear(inputs.PriorRuntime)
	defer clear(inputs.PriorAbsence)
	artifact, err := executionplan.OpenBackingInstanceRestoreCandidateArtifact(
		attempt,
		loaded.state.Plan,
		*cutover.Pending,
		inputs.Artifact,
	)
	if err != nil {
		return zero, err
	}
	if err := executionplan.ValidatePostgresBackingRestoreArtifact(loaded.state.Plan, artifact); err != nil {
		return zero, err
	}

	executor, err := openPostgresCleanupExecutor(values[0], keys[0], view.ExecutorRevision, replacement)
	if err != nil {
		return zero, err
	}
	if logical && !executor.BackingPostgresLogicalInterruption {
		return zero, conflict("PostgreSQL logical candidate cleanup requires a capable replacement Agent")
	}
	if values[1] == nil || values[1].Key != keys[1] || values[1].Version != 1 ||
		values[1].ModRevision != loaded.stateRevision {
		return zero, conflict("PostgreSQL cleanup candidate grant is no longer its initial durable grant")
	}
	initial, err := decode[storedGrant](grantKind, values[1], keys[1], revision)
	if err != nil || initial != (storedGrant{Attempt: ref, Effect: *cutover.Pending}) {
		return zero, conflict("PostgreSQL cleanup candidate grant differs from its forward attempt")
	}
	launch, launchRev, err := readPostgresCleanupLaunch(values[2], keys[2], loaded.stateRevision, revision, attempt)
	if err != nil {
		return zero, err
	}
	expected := storedPostgresInterruptedCleanupGrant{Attempt: ref, Replacement: replacement,
		ReplacementProcess: executor.ProcessGeneration, CandidateGrantRevision: loaded.stateRevision,
		LaunchRevision: launchRev, Plan: cutover.Plan, RecordedAt: at.UTC()}
	saved, replay, err := openPostgresCleanupGrant(
		values[3],
		keys[3],
		revision,
		expected,
		view.Checkpoint.Record.RecordedAt,
	)
	if err != nil {
		return zero, err
	}
	guards := append(loaded.guards(ref), inputGuards...)
	guards = append(
		guards,
		keyvalue.Condition{Key: keys[0], ModRevision: view.ExecutorRevision},
		keyvalue.Condition{
			Key:         keys[1],
			ModRevision: loaded.stateRevision,
		},
		keyvalue.Condition{Key: keys[2], ModRevision: launchRev},
		keyvalue.Condition{Key: keys[3], ModRevision: replay},
	)
	guards = append(guards, absence...)
	source, err := repository.PrepareInstanceRestoreSourceIndex(ctx, ref, revision, PreparedInstanceGrant{
		PreparedGrant: PreparedGrant{
			Change:         workqueue.Change{Conditions: guards},
			Effect:         *cutover.Pending,
			ReplayRevision: loaded.stateRevision,
		},
		Inputs: inputs,
	})
	if err != nil {
		return zero, err
	}
	guards = append(guards, source.Conditions...)
	claims, err := repository.readPostgresCleanupResourceClaims(ctx, view.Work)
	if err != nil {
		return zero, err
	}
	guards = append(guards, claims...)
	if managed {
		guards, err = repository.readInstanceOwnerGuards(ctx, loaded, guards)
		if err != nil {
			return zero, err
		}
	} else {
		locks, committed, err := repository.readLocks(ctx, loaded)
		if err != nil {
			return zero, err
		}
		reservations, err := repository.readReservations(ctx, loaded, committed)
		if err != nil {
			return zero, err
		}
		guards = append(append(guards, locks...), reservations...)
	}
	prepared := PreparedPostgresCandidateCleanup{Forward: attempt, Replacement: replacement, Plan: loaded.state.Plan,
		CandidateGrant: *cutover.Pending, CandidateGrantRevision: loaded.stateRevision, Launch: launch, LaunchRevision: launchRev,
		RecordedAt: saved.RecordedAt, ReplayRevision: replay, Change: workqueue.Change{Conditions: guards},
		ManagedEndpoint: authority, ManagedEndpointInput: authorityInput}
	if replay == 0 {
		raw, err := encode(postgresInterruptedCleanupGrantKind, saved)
		if err != nil {
			return zero, err
		}
		prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: keys[3], Value: raw}}
	}
	prepared.RestoreArtifact, prepared.RuntimeInput = bytes.Clone(inputs.Artifact), bytes.Clone(inputs.Runtime)
	return prepared, nil
}

func postgresUnlaunchedLogicalCleanupKeys(ref AttemptRef, replacement workexecution.Identity) []string {
	workID := ref.WorkID
	return []string{CandidateLaunchKey(workID) + "/postgres-recovery", postgresAccessProofKey(workID),
		postgresInterruptedAdoptedObservationKey(ref), postgresLogicalInterruptionObservationKey(ref, replacement),
		postgresLogicalCleanupHeadKey(ref), ReceiptKey(workID, 2), postgresFinalDataKey(workID),
		postgresCandidateStartKey(
			workID,
		), postgresCandidateEnabledKey(workID), postgresEndpointObservedKey(workID), postgresServingKey(workID)}
}

func (repository *Repository) readPostgresInterruptedCleanupInputs(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
) (InstanceInputs, []keyvalue.Condition, *change.ManagedEndpointAuthority, workexecution.Input, error) {
	if loaded.state.Plan.Mode != change.Managed {
		inputs, guard, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
		return inputs, []keyvalue.Condition{guard}, nil, workexecution.Input{}, err
	}
	endpoint, reference, guard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
	if err != nil {
		return InstanceInputs{}, nil, nil, workexecution.Input{}, err
	}
	inputs, guards, err := repository.readManagedPostgresInstanceInputRow(
		ctx,
		ref,
		revision,
		loaded,
		endpoint,
		reference,
		guard,
	)
	return inputs, guards, &endpoint, reference, err
}

func (repository *Repository) readPostgresCleanupResourceClaims(
	ctx context.Context,
	view workqueue.View,
) ([]keyvalue.Condition, error) {
	item := view.Item.Item
	keys := make([]string, len(item.Claims))
	for index, claim := range item.Claims {
		keys[index] = workqueue.ClaimKey(claim)
	}
	values, err := repository.readExact(ctx, view.ReadRevision, keys...)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(values)
	guards := make([]keyvalue.Condition, len(values))
	for index, value := range values {
		if value == nil || value.Key != keys[index] || value.ModRevision <= 0 {
			return nil, conflict("PostgreSQL candidate cleanup no longer retains its exact resource claims")
		}
		owner, err := workqueue.DecodeClaimOwner(value.Value)
		if err != nil || owner != (workqueue.ClaimOwner{TaskID: item.TaskID, WorkItemID: item.ID}) {
			return nil, conflict("PostgreSQL candidate cleanup resource claims belong to another operation")
		}
		guards[index] = keyvalue.Condition{Key: value.Key, ModRevision: value.ModRevision}
	}
	return guards, nil
}

func postgresInterruptedCleanupKeys(ref AttemptRef, replacement workexecution.Identity, managed bool) []string {
	workID := ref.WorkID
	keys := []string{
		workqueue.ExecutorKey(
			replacement,
		), GrantKey(workID, 1), CandidateLaunchKey(workID), postgresInterruptedCleanupGrantKey(ref, replacement),
		postgresDormantKey(workID), ReceiptKey(workID, 1), GrantKey(workID, 2),
		postgresFenceActionKey(
			workID,
			PostgresFenceDisableRestart,
		), postgresFenceActionKey(workID, PostgresFenceRequestShutdown),
		postgresFenceReceiptKey(
			workID,
		), PostgresServingPublicationKey(workID), postgresInterruptedCleanupResultKey(ref),
	}
	if managed {
		keys = append(keys, managedPostgresPrePlacementKeys(workID)...)
		return append(keys, managedPostgresStoppedStorageRetirementKey(ref))
	}
	return append(keys, CandidateLaunchKey(workID)+"/postgres-shutdown")
}

func managedPostgresPrePlacementKeys(workID string) []string {
	return append(
		[]string{CandidateLaunchKey(workID) + "/postgres-shutdown"},
		managedPostgresPlacementEffectKeys(workID)...)
}

func managedPostgresPlacementEffectKeys(workID string) []string {
	return []string{managedPostgresDormantCandidateAdmissionKey(workID), managedPostgresVerifiedCandidateKey(workID),
		managedPostgresCandidateTransferKey(workID)}
}

func isManagedPostgresPrePlacementCleanupState(state storedState) bool {
	cutover := state.Cutover
	return state.Plan.Mode == change.Managed && state.Plan.Operation == change.RestoreInstance &&
		len(cutover.Receipts) == 0 &&
		cutover.Pending != nil &&
		cutover.Pending.Step == change.VerifyCandidate &&
		cutover.Pending.Sequence == 1
}

func openPostgresCleanupExecutor(value *keyvalue.KeyValue, key string, executorRevision int64,
	replacement workexecution.Identity,
) (workqueue.ExecutorRecord, error) {
	if value == nil || value.Key != key || value.ModRevision != executorRevision {
		return workqueue.ExecutorRecord{}, conflict(
			"PostgreSQL candidate cleanup requires the current replacement Agent",
		)
	}
	executor, err := workqueue.DecodeExecutor(value.Value)
	// The pre-Ready reconciliation phase is allowed to retire an old sandbox.
	if err != nil || executor.Identity != replacement || executor.ProcessGeneration == [16]byte{} {
		return workqueue.ExecutorRecord{}, conflict(
			"PostgreSQL candidate cleanup entered through another Agent process",
		)
	}
	return executor, nil
}

func readPostgresCleanupLaunch(value *keyvalue.KeyValue, key string, grant, revision int64,
	attempt workexecution.Attempt,
) (*agentpb.BackingChangeCandidateLaunch, int64, error) {
	if value == nil {
		return nil, 0, nil
	}
	if value.Key != key || value.Version != 1 || value.ModRevision <= grant || value.ModRevision > revision ||
		len(value.Value) == 0 || len(value.Value) > maximumCandidateLaunchBytes {
		return nil, 0, conflict("interrupted PostgreSQL launch does not belong to its grant")
	}
	launch := &agentpb.BackingChangeCandidateLaunch{}
	if err := proto.Unmarshal(value.Value, launch); err != nil {
		return nil, 0, conflict("interrupted PostgreSQL launch cannot be decoded")
	}
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(launch)
	if err != nil || !bytes.Equal(encoded, value.Value) {
		return nil, 0, conflict("interrupted PostgreSQL launch is not canonical")
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, 0, err
	}
	request := &agentpb.BackingChangeLaunchRequest{Attempt: identity, EffectSequence: 1, GrantRevision: grant,
		Action: &agentpb.BackingChangeLaunchRequest_Record{Record: launch}}
	if err := executionplan.ValidateBackingChangeLaunch(request, attempt,
		agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1); err != nil {
		return nil, 0, err
	}
	return launch, value.ModRevision, nil
}

func openPostgresCleanupGrant(value *keyvalue.KeyValue, key string, revision int64,
	expected storedPostgresInterruptedCleanupGrant, grantAt time.Time,
) (storedPostgresInterruptedCleanupGrant, int64, error) {
	if value == nil {
		return expected, 0, nil
	}
	saved, err := decode[storedPostgresInterruptedCleanupGrant](
		postgresInterruptedCleanupGrantKind,
		value,
		key,
		revision,
	)
	expected.RecordedAt = saved.RecordedAt
	if err != nil || value.Version != 1 ||
		value.ModRevision <= max(expected.CandidateGrantRevision, expected.LaunchRevision) ||
		saved != expected ||
		!recordcodec.IsCanonicalUTC(saved.RecordedAt) ||
		saved.RecordedAt.Before(grantAt) {
		return storedPostgresInterruptedCleanupGrant{}, 0, conflict(
			"PostgreSQL cleanup request differs from the original durable grant",
		)
	}
	return saved, value.ModRevision, nil
}
