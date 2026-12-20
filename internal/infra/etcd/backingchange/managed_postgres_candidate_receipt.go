package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const managedPostgresVerifiedCandidateKind = "backing-change-managed-postgres-verified-candidate"

type storedManagedPostgresVerifiedCandidate struct {
	Attempt           AttemptRef                            `json:"attempt"`
	GrantRevision     int64                                 `json:"grant_revision"`
	PlacementRevision int64                                 `json:"placement_revision"`
	Observed          executionplan.DormantBackingCandidate `json:"observed"`
}

func managedPostgresVerifiedCandidateKey(workID string) string {
	return StateKey(workID) + "/managed-postgres-verified-candidate"
}

// PrepareVerifiedManagedPostgresCandidate joins the observed dormant target
// to the exact placement, restored inode, and native VerifyCandidate receipt.
// Its caller must add the authenticated session guards before publication.
func (repository *Repository) PrepareVerifiedManagedPostgresCandidate(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	request *agentpb.BackingChangeLaunchRequest,
	placementRevision int64,
	expected executionplan.DormantBackingCandidate,
	at time.Time,
) (PreparedReceipt, error) {
	var zero PreparedReceipt
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if loaded.state.Plan.Mode != change.Managed || !loaded.view.CurrentExecutor || !loaded.view.ActiveAttempt ||
		!request.GetLookup() || placementRevision <= request.GetGrantRevision() || placementRevision > revision ||
		executionplan.ValidateBackingChangeLaunch(request, loaded.view.Attempt.Attempt,
			agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1) != nil {
		return zero, invalidManagedPostgresCandidateVerification()
	}
	observed := storedManagedPostgresVerifiedCandidate{Attempt: ref, GrantRevision: request.GetGrantRevision(),
		PlacementRevision: placementRevision, Observed: expected}
	if len(loaded.state.Cutover.Receipts) != 0 {
		return repository.replayManagedPostgresCandidateVerification(ctx, loaded, revision, observed)
	}
	placement, err := repository.PrepareManagedPostgresDormantCandidateDispatch(
		ctx,
		ref,
		revision,
		observed.GrantRevision,
		nil,
		at,
	)
	if err != nil {
		return zero, err
	}
	if placement.Absent || placement.ReplayRevision != placementRevision || len(placement.Change.Mutations) != 0 {
		return zero, invalidManagedPostgresCandidateVerification()
	}
	if requiresManagedPostgresPrivateStageRetirement(loaded.state.Plan) {
		recorded, err := repository.requireManagedPostgresLogicalDormant(
			ctx,
			ref.WorkID,
			revision,
			placementRevision,
			expected,
		)
		if err != nil {
			return zero, err
		}
		placement.Change.Conditions, err = keyvalue.MergeExactGuards(placement.Change.Conditions, recorded.Conditions)
		if err != nil {
			return zero, err
		}
	}
	inputs, _, err := repository.readManagedPostgresInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	runtime, err := executionplan.OpenManagedPostgresPreparation(loaded.state.Plan, placement.Authority,
		placement.AuthorityInput, ref.Executor.HostID, inputs.Runtime)
	if err != nil {
		return zero, err
	}
	prior, err := executionplan.OpenManagedPostgresRestorePrior(
		inputs.PriorRuntime,
		inputs.PriorAbsence,
		loaded.state.Plan,
		placement.Authority,
		runtime.GetCompose().GetAuthorizedVolumeDir(),
	)
	if err != nil {
		return zero, err
	}
	if expected.ContainerID == prior.Topology.Primary.ContainerID ||
		placement.Preflight.Storage == prior.Topology.PrimaryStorage {
		return zero, invalidManagedPostgresCandidateVerification()
	}
	return repository.prepareManagedPostgresCandidateVerification(
		ctx,
		loaded,
		revision,
		observed,
		placement,
		runtime,
		at,
	)
}

func (repository *Repository) prepareManagedPostgresCandidateVerification(
	ctx context.Context,
	loaded snapshot,
	revision int64,
	observed storedManagedPostgresVerifiedCandidate,
	placement PreparedManagedPostgresDormantCandidate,
	runtime *agentpb.BackingInstanceRuntime,
	at time.Time,
) (PreparedReceipt, error) {
	var zero PreparedReceipt
	ref := observed.Attempt
	if placement.ReplayRevision != observed.PlacementRevision || placement.Absent ||
		len(placement.Change.Mutations) != 0 ||
		!slices.Contains(
			placement.Change.Conditions,
			keyvalue.Condition{
				Key:         managedPostgresDormantCandidateAdmissionKey(ref.WorkID),
				ModRevision: observed.PlacementRevision,
			},
		) {
		return zero, invalidManagedPostgresCandidateVerification()
	}
	key := CandidateLaunchKey(ref.WorkID) + "/postgres-recovery"
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	verified, err := readCandidateCheckpoint[executionplan.PostgresRecoveryObservation](
		values[0],
		key,
		observed.GrantRevision,
		revision,
	)
	if err != nil || values[0].ModRevision != placement.RecoveryRevision {
		return zero, invalidManagedPostgresCandidateVerification()
	}
	candidate := observed.Observed
	if candidate.ContainerID == placement.Authority.Proxy.ContainerID ||
		candidate.DataDevice != placement.Preflight.Storage.Device ||
		candidate.DataInode != placement.Preflight.Storage.Inode {
		return zero, invalidManagedPostgresCandidateVerification()
	}
	generation, err := executionplan.ValidateDormantPostgresCandidate(candidate, loaded.state.Plan, runtime, verified)
	if err != nil {
		return zero, err
	}
	prepared, err := repository.PrepareReceipt(ctx, ref, revision, Report{GrantRevision: observed.GrantRevision,
		Receipt: change.Receipt{Effect: placement.Effect, Observed: generation, Proof: generation.Runtime}}, at)
	if err != nil {
		return zero, err
	}
	if prepared.ReplayRevision != 0 {
		return zero, invalidManagedPostgresCandidateVerification()
	}
	raw, err := encode(managedPostgresVerifiedCandidateKind, observed)
	if err != nil {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, err
	}
	observedKey := managedPostgresVerifiedCandidateKey(ref.WorkID)
	joined, err := workqueue.JoinChanges(prepared.Change, placement.Change, workqueue.Change{
		Conditions: []keyvalue.Condition{{Key: observedKey}},
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: observedKey, Value: raw}},
	})
	if err != nil {
		clear(raw)
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, err
	}
	prepared.Change = joined
	return prepared, nil
}

func (repository *Repository) replayManagedPostgresCandidateVerification(
	ctx context.Context,
	loaded snapshot,
	revision int64,
	requested storedManagedPostgresVerifiedCandidate,
) (PreparedReceipt, error) {
	retained, prepared, err := repository.readManagedPostgresVerifiedCandidate(ctx, requested.Attempt, revision, loaded)
	if err != nil {
		return PreparedReceipt{}, err
	}
	if retained != requested {
		return PreparedReceipt{}, invalidManagedPostgresCandidateVerification()
	}
	return prepared, nil
}

func invalidManagedPostgresCandidateVerification() error {
	return conflict(
		"Managed PostgreSQL verification requires the exact admitted dormant placement and observed candidate",
	)
}
