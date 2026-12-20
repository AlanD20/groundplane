package backingchange

import (
	"bytes"
	"context"
	"slices"
	"strconv"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const postgresInterruptedDormantCleanupGrantKind = "backing-instance-postgres-interrupted-dormant-cleanup-grant"

func postgresInterruptedDormantCleanupGrantKey(ref AttemptRef, replacement workexecution.Identity) string {
	return StateKey(ref.WorkID) + "/interrupted-postgres-cleanup/" + ref.AttemptID + "/dormant-grant/" +
		strconv.FormatUint(replacement.Generation, 10)
}

type storedPostgresInterruptedDormantCleanupGrant struct {
	Attempt                AttemptRef             `json:"attempt"`
	Replacement            workexecution.Identity `json:"replacement"`
	ReplacementProcess     [16]byte               `json:"replacement_process"`
	Plan                   workexecution.Input    `json:"plan"`
	CandidateGrantRevision int64                  `json:"candidate_grant_revision"`
	LaunchRevision         int64                  `json:"launch_revision"`
	DormantRevision        int64                  `json:"dormant_revision"`
	VerifiedRevision       int64                  `json:"verified_revision"`
	UnusedFenceRevision    int64                  `json:"unused_fence_revision,omitempty"`
	MissingPhaseRevision   int64                  `json:"missing_phase_revision,omitempty"`
	VerifiedProof          workexecution.Input    `json:"verified_proof"`
	RecordedAt             time.Time              `json:"recorded_at"`
}

// PreparedPostgresDormantCleanup authorizes retiring the dormant replacement
// after exact physical readback. The caller must commit Change with current
// session guards and clear the private input bytes after delivery.
type PreparedPostgresDormantCleanup struct {
	Change                 workqueue.Change
	Forward                workexecution.Attempt
	Replacement            workexecution.Identity
	Plan                   change.Plan
	CandidateGrant         change.Effect
	CandidateGrantRevision int64
	VerifiedCandidate      change.Receipt
	VerifiedRevision       int64
	UnusedFenceRevision    int64
	MissingPhaseRevision   int64
	Dormant                executionplan.DormantBackingCandidate
	Shutdown               executionplan.PostgresShutdownObservation
	Launch                 *agentpb.BackingChangeCandidateLaunch
	LaunchRevision         int64
	RestoreArtifact        []byte
	RuntimeInput           []byte
	PriorRuntime           []byte
	PriorAbsence           []byte
	RecordedAt             time.Time
	ReplayRevision         int64
}

// PrepareInterruptedPostgresDormantCleanup grants the current replacement
// process only the isolated dormant candidate after VerifyCandidate. All
// predecessor, publication, and execution protections remain held. Any
// possible forward fence, start, or endpoint authority blocks retirement.
func (repository *Repository) PrepareInterruptedPostgresDormantCleanup(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
) (PreparedPostgresDormantCleanup, error) {
	var zero PreparedPostgresDormantCleanup
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view, cutover := loaded.view, loaded.state.Cutover
	attempt := view.Attempt.Attempt
	if view.CurrentExecutor || !view.ActiveAttempt || view.ExecutorRevision <= 0 ||
		replacement.Validate() != nil || replacement.Executor != workexecution.Agent || replacement.HostID != ref.Executor.HostID ||
		replacement.Generation <= ref.Executor.Generation || view.Work.Item.Item.Phase != workexecution.Running ||
		attempt.StartedAt == nil || attempt.FinishedAt != nil || view.Work.Task.Task.Action != workexecution.ActionRestore ||
		loaded.state.Plan.Operation != change.RestoreInstance || loaded.state.Plan.Mode != change.Direct ||
		len(
			cutover.Receipts,
		) != 1 || cutover.Pending != nil || cutover.Receipts[0].Effect.Step != change.VerifyCandidate ||
		cutover.Receipts[0].Effect.Sequence != 1 || view.Checkpoint.Record == nil ||
		!recordcodec.IsCanonicalUTC(at.UTC()) || at.Before(view.Checkpoint.Record.RecordedAt) {
		return zero, conflict(
			"PostgreSQL dormant cleanup requires the replaced running attempt before the predecessor fence",
		)
	}
	inputs, inputGuard, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	defer clear(inputs.Artifact)
	defer clear(inputs.Runtime)
	defer clear(inputs.PriorRuntime)
	defer clear(inputs.PriorAbsence)
	runtime, prior, err := inputs.validate(loaded.state.Plan, ref.Executor.HostID)
	if err != nil {
		return zero, err
	}
	var priorContainer string
	if prior.Runtime != nil {
		priorContainer = prior.Runtime.Target.ContainerID
	}
	dormant, verified, err := repository.postgresFenceCandidate(ctx, ref, revision, loaded, priorContainer)
	if err != nil {
		return zero, err
	}
	// postgresFenceCandidate returns the dormant, initial grant and first
	// receipt guards. Match by key so later helper changes cannot shift scope.
	grantRevision, dormantRevision := int64(0), int64(0)
	for _, guard := range verified {
		switch guard.Key {
		case GrantKey(ref.WorkID, 1):
			grantRevision = guard.ModRevision
		case postgresDormantKey(ref.WorkID):
			dormantRevision = guard.ModRevision
		}
	}
	owner, err := repository.readDormantCleanupCheckpoint(ctx, ref, loaded, grantRevision, dormantRevision,
		dormant, runtime, inputs, at)
	if err != nil {
		return zero, err
	}
	guards, err := keyvalue.MergeExactGuards(append(loaded.guards(ref), inputGuard), append(verified, owner.guards...))
	if err != nil {
		return zero, err
	}
	expected := storedPostgresInterruptedDormantCleanupGrant{Attempt: ref, Replacement: replacement,
		Plan: cutover.Plan, CandidateGrantRevision: grantRevision, LaunchRevision: owner.launchRevision,
		DormantRevision: dormantRevision, VerifiedRevision: loaded.stateRevision, VerifiedProof: cutover.Receipts[0].Proof, RecordedAt: at.UTC()}
	saved, replayRevision, guarded, err := repository.prepareDormantCleanupGrant(ctx, loaded, expected, guards)
	if err != nil {
		return zero, err
	}
	return PreparedPostgresDormantCleanup{
		Change: guarded, Forward: attempt, Replacement: replacement, Plan: loaded.state.Plan,
		CandidateGrant: cutover.Receipts[0].Effect, CandidateGrantRevision: grantRevision,
		VerifiedCandidate: cutover.Receipts[0], VerifiedRevision: loaded.stateRevision, Dormant: dormant, Shutdown: owner.shutdown,
		Launch: owner.launch, LaunchRevision: owner.launchRevision, RestoreArtifact: bytes.Clone(inputs.Artifact),
		RuntimeInput: bytes.Clone(
			inputs.Runtime,
		), PriorRuntime: bytes.Clone(inputs.PriorRuntime), PriorAbsence: bytes.Clone(inputs.PriorAbsence),
		RecordedAt: saved.RecordedAt, ReplayRevision: replayRevision,
	}, nil
}

func (repository *Repository) readDormantCleanupCheckpoint(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	grantRevision, dormantRevision int64,
	dormant executionplan.DormantBackingCandidate,
	runtime *agentpb.BackingInstanceRuntime,
	inputs InstanceInputs,
	at time.Time,
) (postgresRetirementStoppedCheckpoint, error) {
	var zero postgresRetirementStoppedCheckpoint
	candidate, err := repository.readPostgresRetirementStoppedCheckpoint(
		ctx,
		ref,
		loaded,
		loaded.state.Cutover.Receipts[0].Effect,
		grantRevision,
		runtime,
		inputs,
		at,
	)
	if err != nil {
		return zero, err
	}
	if candidate.shutdownRevision >= dormantRevision || dormantRevision >= loaded.stateRevision {
		return zero, conflict("PostgreSQL dormant cleanup requires adopted storage after its stopped checkpoint")
	}
	if _, err := executionplan.ValidateDormantPostgresCandidate(dormant, loaded.state.Plan, runtime, candidate.recovery); err != nil {
		return zero, err
	}
	return candidate, nil
}

func (repository *Repository) prepareDormantCleanupGrant(ctx context.Context, loaded snapshot,
	expected storedPostgresInterruptedDormantCleanupGrant, guards []keyvalue.Condition,
) (storedPostgresInterruptedDormantCleanupGrant, int64, workqueue.Change, error) {
	var zero storedPostgresInterruptedDormantCleanupGrant
	ref, view, replacement := expected.Attempt, loaded.view, expected.Replacement
	revision := view.Work.ReadRevision
	executorKey, grantKey := workqueue.ExecutorKey(
		replacement,
	), postgresInterruptedDormantCleanupGrantKey(
		ref,
		replacement,
	)
	keys := append([]string{executorKey, grantKey}, postgresCleanupCutoverAbsenceKeys(ref)...)
	if loaded.state.Plan.Mode == change.Managed {
		keys = append(keys, managedPostgresEndpointEffectKeys(ref.WorkID)...)
	}
	values, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, 0, workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(values)
	executor, err := openPostgresCleanupExecutor(values[0], executorKey, view.ExecutorRevision, replacement)
	if err != nil {
		return zero, 0, workqueue.Change{}, err
	}
	expected.ReplacementProcess = executor.ProcessGeneration
	guards = append(guards, keyvalue.Condition{Key: executorKey, ModRevision: view.ExecutorRevision})
	for index, value := range values[2:] {
		key := keys[index+2]
		if expected.MissingPhaseRevision > 0 {
			guard := keyvalue.Condition{Key: key, ModRevision: rollbackOptionalRevision(value)}
			if slices.Contains(guards, guard) {
				continue
			}
		}
		if expected.UnusedFenceRevision > 0 && key == GrantKey(ref.WorkID, 2) {
			if value == nil || value.ModRevision != expected.UnusedFenceRevision {
				return zero, 0, workqueue.Change{}, conflict("PostgreSQL dormant cleanup lost the unused fence")
			}
			guards = append(guards, keyvalue.Condition{Key: key, ModRevision: expected.UnusedFenceRevision})
			continue
		}
		if value != nil {
			return zero, 0, workqueue.Change{}, conflict(
				"PostgreSQL dormant cleanup must preserve any authorized cutover",
			)
		}
		guards = append(guards, keyvalue.Condition{Key: key})
	}
	guards, err = repository.readPostgresRetirementOwnership(ctx, loaded, guards)
	if err != nil {
		return zero, 0, workqueue.Change{}, err
	}
	prepared := workqueue.Change{Conditions: guards}
	if row := values[1]; row != nil {
		saved, err := decode[storedPostgresInterruptedDormantCleanupGrant](
			postgresInterruptedDormantCleanupGrantKind,
			row,
			grantKey,
			revision,
		)
		expected.RecordedAt = saved.RecordedAt
		if err != nil || row.Version != 1 || row.ModRevision <= loaded.stateRevision || saved != expected ||
			!recordcodec.IsCanonicalUTC(
				saved.RecordedAt,
			) || saved.RecordedAt.Before(view.Checkpoint.Record.RecordedAt) {
			return zero, 0, workqueue.Change{}, conflict(
				"PostgreSQL dormant cleanup differs from its existing process grant",
			)
		}
		prepared.Conditions = append(
			prepared.Conditions,
			keyvalue.Condition{Key: grantKey, ModRevision: row.ModRevision},
		)
		return saved, row.ModRevision, prepared, nil
	}
	raw, err := encode(postgresInterruptedDormantCleanupGrantKind, expected)
	if err != nil {
		return zero, 0, workqueue.Change{}, err
	}
	prepared.Conditions = append(prepared.Conditions, keyvalue.Condition{Key: grantKey})
	prepared.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: grantKey, Value: raw}}
	return expected, 0, prepared, nil
}
