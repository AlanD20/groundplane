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
)

const postgresInterruptedStoppedCleanupGrantKind = "backing-instance-postgres-interrupted-stopped-cleanup-grant"

func postgresInterruptedStoppedCleanupGrantKey(ref AttemptRef, replacement workexecution.Identity) string {
	return StateKey(ref.WorkID) + "/interrupted-postgres-cleanup/" + ref.AttemptID + "/stopped-grant/" +
		strconv.FormatUint(replacement.Generation, 10)
}

type storedPostgresInterruptedStoppedCleanupGrant struct {
	storedPostgresInterruptedCleanupGrant
	RecoveryRevision     int64               `json:"recovery_revision"`
	AccessRevision       int64               `json:"access_revision"`
	ShutdownRevision     int64               `json:"shutdown_revision"`
	ManagedEndpointInput workexecution.Input `json:"managed_endpoint_input,omitzero"`
	TransferRevision     int64               `json:"transfer_revision,omitempty"`
	TransferDeadline     time.Time           `json:"transfer_deadline,omitzero"`
	PlacementRevision    int64               `json:"placement_revision,omitempty"`
	DormantRevision      int64               `json:"dormant_revision,omitempty"`
}

// PreparedPostgresStoppedCleanup binds the exact stopped private helper.
// Its consumer must independently prove that no adoption destination exists
// and validate the source helper and storage descriptors before deletion.
type PreparedPostgresStoppedCleanup struct {
	PreparedPostgresCandidateCleanup
	Shutdown            executionplan.PostgresShutdownObservation
	ShutdownRevision    int64
	TransferRevision    int64
	RetirementRevision  int64
	PlacementRevision   int64
	PlacementAdmittedAt time.Time
	DormantRevision     int64
	Dormant             *executionplan.DormantBackingCandidate
	PriorRuntime        []byte
	PriorAbsence        []byte
	retirement          managedStoppedStorageRetirement
}

// HasInterruptedPostgresStoppedCheckpoint selects the stopped-helper path at
// the same native revision used for admission. Presence includes corrupt
// records, so ordinary cleanup cannot become a fallback for invalid evidence.
func (repository *Repository) HasInterruptedPostgresStoppedCheckpoint(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
) (bool, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return false, err
	}
	pending := loaded.state.Cutover.Pending
	if pending == nil || pending.Step != change.VerifyCandidate || pending.Sequence != 1 ||
		len(loaded.state.Cutover.Receipts) != 0 {
		return false, conflict("PostgreSQL stopped evidence requires the initial candidate effect")
	}
	key := CandidateLaunchKey(ref.WorkID) + "/postgres-shutdown"
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return false, err
	}
	defer keyvalue.ClearValues(values)
	return values[0] != nil, nil
}

// PrepareInterruptedPostgresStoppedCleanup authorizes current-generation
// inspection of the original stopped private helper. Native absence of
// adoption evidence never represents physical absence of the adopted volume.
func (repository *Repository) PrepareInterruptedPostgresStoppedCleanup(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
) (PreparedPostgresStoppedCleanup, error) {
	return repository.prepareInterruptedPostgresStoppedCleanup(ctx, ref, revision, replacement, at, false)
}

func (repository *Repository) prepareInterruptedPostgresStoppedCleanup(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
	allowObservedAdoption bool,
) (PreparedPostgresStoppedCleanup, error) {
	var zero PreparedPostgresStoppedCleanup
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view, cutover := loaded.view, loaded.state.Cutover
	attempt := view.Attempt.Attempt
	managed := loaded.state.Plan.Mode == change.Managed
	if view.CurrentExecutor || !view.ActiveAttempt || view.ExecutorRevision <= 0 ||
		replacement.Validate() != nil || replacement.Executor != workexecution.Agent || replacement.HostID != ref.Executor.HostID ||
		replacement.Generation <= ref.Executor.Generation || view.Work.Item.Item.Phase != workexecution.Running ||
		attempt.StartedAt == nil || attempt.FinishedAt != nil || view.Work.Task.Task.Action != workexecution.ActionRestore ||
		loaded.state.Plan.Operation != change.RestoreInstance || (!managed && loaded.state.Plan.Mode != change.Direct) ||
		managed && allowObservedAdoption ||
		len(cutover.Receipts) != 0 || cutover.Pending == nil || cutover.Pending.Step != change.VerifyCandidate ||
		cutover.Pending.Sequence != 1 || view.Checkpoint.Record == nil ||
		!recordcodec.IsCanonicalUTC(at.UTC()) || at.Before(view.Checkpoint.Record.RecordedAt) {
		return zero, conflict(
			"PostgreSQL stopped cleanup requires the replaced running attempt with unverified adoption",
		)
	}
	var managedGuards []keyvalue.Condition
	if managed {
		var unused bool
		managedGuards, unused, err = repository.readManagedPostgresStoppedVerificationAbsence(ctx, ref.WorkID, revision)
		if err != nil || !unused {
			return zero, err
		}
	}
	inputs, inputGuards, endpoint, endpointInput, err := repository.readPostgresInterruptedCleanupInputs(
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
	var runtime *agentpb.BackingInstanceRuntime
	if managed {
		runtime, err = executionplan.OpenManagedPostgresPreparation(
			loaded.state.Plan,
			*endpoint,
			endpointInput,
			ref.Executor.HostID,
			inputs.Runtime,
		)
	} else {
		runtime, err = executionplan.OpenBackingInstanceRuntime(inputs.Runtime, loaded.state.Plan)
	}
	if err != nil {
		return zero, err
	}
	original := loaded.stateRevision
	stopped, err := repository.readPostgresRetirementStoppedCheckpoint(ctx, ref, loaded, *cutover.Pending, original,
		runtime, inputs, at)
	if err != nil {
		return zero, err
	}
	var predecessor change.ManagedPostgresTopology
	if managed {
		prior, err := executionplan.OpenManagedPostgresRestorePrior(
			inputs.PriorRuntime,
			inputs.PriorAbsence,
			loaded.state.Plan,
			*endpoint,
			runtime.GetCompose().GetAuthorizedVolumeDir(),
		)
		if err != nil {
			return zero, err
		}
		if !managedStoppedCleanupPrivateOnHost(stopped.recovery, prior.Topology) {
			return zero, conflict("Managed PostgreSQL stopped cleanup overlaps the installed predecessor")
		}
		predecessor = prior.Topology
	}
	current := storedPostgresInterruptedStoppedCleanupGrant{
		storedPostgresInterruptedCleanupGrant: storedPostgresInterruptedCleanupGrant{
			Attempt: ref, Replacement: replacement, Plan: cutover.Plan, CandidateGrantRevision: original,
			LaunchRevision: stopped.launchRevision, RecordedAt: at.UTC()},
		RecoveryRevision:     stopped.recoveryRevision,
		AccessRevision:       stopped.accessRevision,
		ShutdownRevision:     stopped.shutdownRevision,
		ManagedEndpointInput: endpointInput,
	}
	guards := append(loaded.guards(ref), inputGuards...)
	guards = append(append(guards, stopped.guards...), managedGuards...)
	var placementAdmittedAt time.Time
	var dormant *executionplan.DormantBackingCandidate
	if managed {
		transfer, transferAt, err := repository.readManagedPostgresStoppedTransfer(
			ctx,
			revision,
			current,
			*cutover.Pending,
			stopped.recovery,
			stopped.shutdown,
			attempt.Deadline,
		)
		if err != nil {
			return zero, err
		}
		guards = append(guards, transfer)
		if transfer.ModRevision != 0 {
			current.TransferRevision, current.TransferDeadline = transfer.ModRevision, attempt.Deadline
		}
		placement, admittedAt, err := repository.readManagedPostgresStoppedPlacement(ctx, revision, current,
			managedStoppedPlacementAuthority{plan: loaded.state.Plan, endpoint: *endpoint, effect: *cutover.Pending},
			change.PostgresStorageIdentity{Device: stopped.recovery.PayloadDevice, Inode: stopped.recovery.DataInode},
			stopped.shutdown.FinishedAt, transferAt)
		if err != nil {
			return zero, err
		}
		current.PlacementRevision, placementAdmittedAt = placement.ModRevision, admittedAt
		guards = append(guards, placement)
		if loaded.state.Plan.PriorAbsence != nil {
			observed, dormantGuard, err := repository.readMissingPrimaryStoppedDormant(
				ctx,
				ref,
				revision,
				loaded.state.Plan,
				runtime,
				predecessor,
				stopped.recovery,
				current.PlacementRevision,
			)
			if err != nil {
				return zero, err
			}
			dormant, current.DormantRevision = observed, dormantGuard.ModRevision
		}
	}
	if !allowObservedAdoption {
		key := postgresInterruptedAdoptedObservationKey(ref)
		values, err := repository.readExact(ctx, revision, key)
		if err != nil {
			return zero, err
		}
		defer keyvalue.ClearValues(values)
		if values[0] != nil {
			return zero, conflict("PostgreSQL stopped cleanup cannot bypass recorded physical adoption")
		}
		guards = append(guards, keyvalue.Condition{Key: key})
	}
	admitted, replay, guarded, err := repository.prepareStoppedCleanupGrant(ctx, loaded, current, guards)
	if err != nil {
		return zero, err
	}
	var retirement managedStoppedStorageRetirement
	if managed {
		retirement, err = repository.readManagedStoppedStorageRetirement(
			ctx,
			revision,
			admitted,
			replay,
			change.PostgresStorageIdentity{
				Device: stopped.recovery.PayloadDevice,
				Inode:  stopped.recovery.DataInode,
			},
			at.UTC(),
		)
		if err == nil {
			guarded.Conditions, err = keyvalue.MergeExactGuards(guarded.Conditions, retirement.Conditions)
		}
		if err != nil {
			keyvalue.ClearMutationValues(guarded.Mutations)
			return zero, err
		}
	}
	return PreparedPostgresStoppedCleanup{PreparedPostgresCandidateCleanup: PreparedPostgresCandidateCleanup{
		Change: guarded, Forward: attempt, Replacement: replacement, Plan: loaded.state.Plan, CandidateGrant: *cutover.Pending,
		CandidateGrantRevision: original, Launch: stopped.launch, LaunchRevision: stopped.launchRevision,
		RestoreArtifact: bytes.Clone(inputs.Artifact), RuntimeInput: bytes.Clone(inputs.Runtime),
		RecordedAt: admitted.RecordedAt, ReplayRevision: replay, ManagedEndpoint: endpoint, ManagedEndpointInput: endpointInput},
		Shutdown: stopped.shutdown, ShutdownRevision: stopped.shutdownRevision, TransferRevision: admitted.TransferRevision,
		RetirementRevision: retirement.Revision, PlacementRevision: admitted.PlacementRevision, PlacementAdmittedAt: placementAdmittedAt,
		DormantRevision: admitted.DormantRevision, Dormant: dormant,
		PriorRuntime: bytes.Clone(inputs.PriorRuntime), PriorAbsence: bytes.Clone(inputs.PriorAbsence),
		retirement: retirement}, nil
}

func managedStoppedCleanupPrivateOnHost(
	recovered executionplan.PostgresRecoveryObservation,
	prior change.ManagedPostgresTopology,
) bool {
	return recovered.ContainerID != prior.Primary.ContainerID && recovered.ContainerID != prior.Proxy.ContainerID &&
		(recovered.PayloadDevice != prior.PrimaryStorage.Device ||
			recovered.DataInode != prior.PrimaryStorage.Inode && recovered.PayloadInode != prior.PrimaryStorage.Inode)
}

func (repository *Repository) readManagedPostgresStoppedVerificationAbsence(
	ctx context.Context,
	workID string,
	revision int64,
) ([]keyvalue.Condition, bool, error) {
	key := managedPostgresVerifiedCandidateKey(workID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return nil, false, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil {
		return nil, false, nil
	}
	return []keyvalue.Condition{{Key: key}}, true, nil
}

func (repository *Repository) readManagedPostgresStoppedTransfer(
	ctx context.Context,
	revision int64,
	grant storedPostgresInterruptedStoppedCleanupGrant,
	effect change.Effect,
	recovery executionplan.PostgresRecoveryObservation,
	shutdown executionplan.PostgresShutdownObservation,
	deadline time.Time,
) (keyvalue.Condition, time.Time, error) {
	key := managedPostgresCandidateTransferKey(grant.Attempt.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return keyvalue.Condition{}, time.Time{}, err
	}
	defer keyvalue.ClearValues(rows)
	saved, err := openManagedPostgresCandidateTransfer(rows[0], key, revision, storedManagedPostgresCandidateTransfer{
		Attempt: grant.Attempt, Effect: effect, AuthorityInput: grant.ManagedEndpointInput,
		GrantRevision: grant.CandidateGrantRevision, RecoveryRevision: grant.RecoveryRevision, ShutdownRevision: grant.ShutdownRevision,
		Storage:      change.PostgresStorageIdentity{Device: recovery.PayloadDevice, Inode: recovery.DataInode},
		PayloadInode: recovery.PayloadInode, AdmittedAt: grant.RecordedAt,
	}, shutdown.FinishedAt, deadline)
	if err != nil {
		return keyvalue.Condition{}, time.Time{}, err
	}
	if rows[0] == nil {
		return keyvalue.Condition{Key: key}, time.Time{}, nil
	}
	return keyvalue.Condition{Key: key, ModRevision: rows[0].ModRevision}, saved.AdmittedAt, nil
}

func (repository *Repository) prepareStoppedCleanupGrant(ctx context.Context, loaded snapshot,
	expected storedPostgresInterruptedStoppedCleanupGrant, guards []keyvalue.Condition,
) (storedPostgresInterruptedStoppedCleanupGrant, int64, workqueue.Change, error) {
	var zero storedPostgresInterruptedStoppedCleanupGrant
	ref, view, replacement := expected.Attempt, loaded.view, expected.Replacement
	revision, workID := view.Work.ReadRevision, ref.WorkID
	executorKey, grantKey := workqueue.ExecutorKey(
		replacement,
	), postgresInterruptedStoppedCleanupGrantKey(
		ref,
		replacement,
	)
	keys := []string{executorKey, grantKey, postgresDormantKey(workID), ReceiptKey(workID, 1)}
	keys = append(keys, postgresCleanupCutoverAbsenceKeys(ref)...)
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
	if expected.DormantRevision != 0 {
		if values[2] == nil || values[2].ModRevision != expected.DormantRevision ||
			expected.DormantRevision <= expected.PlacementRevision {
			return zero, 0, workqueue.Change{}, invalidManagedStoppedStorageRetirement()
		}
	}
	for index, value := range values[2:] {
		if index == 0 && expected.DormantRevision != 0 {
			guards = append(guards, keyvalue.Condition{Key: keys[2], ModRevision: expected.DormantRevision})
			continue
		}
		if value != nil {
			return zero, 0, workqueue.Change{}, conflict(
				"PostgreSQL stopped cleanup must preserve any adoption or cutover evidence",
			)
		}
		guards = append(guards, keyvalue.Condition{Key: keys[index+2]})
	}
	if loaded.state.Plan.Mode == change.Managed {
		claims, err := repository.readPostgresCleanupResourceClaims(ctx, view.Work)
		if err != nil {
			return zero, 0, workqueue.Change{}, err
		}
		guards, err = repository.readInstanceOwnerGuards(ctx, loaded, append(guards, claims...))
		if err != nil {
			return zero, 0, workqueue.Change{}, err
		}
	} else {
		guards, err = repository.readPostgresRetirementOwnership(ctx, loaded, guards)
		if err != nil {
			return zero, 0, workqueue.Change{}, err
		}
	}
	prepared := workqueue.Change{Conditions: guards}
	if row := values[1]; row != nil {
		saved, err := decode[storedPostgresInterruptedStoppedCleanupGrant](
			postgresInterruptedStoppedCleanupGrantKind,
			row,
			grantKey,
			revision,
		)
		expected.RecordedAt = saved.RecordedAt
		if err != nil || row.Version != 1 ||
			row.ModRevision <= max(
				expected.ShutdownRevision,
				expected.TransferRevision,
				expected.PlacementRevision,
				expected.DormantRevision,
			) || saved != expected ||
			!recordcodec.IsCanonicalUTC(saved.RecordedAt) ||
			saved.RecordedAt.Before(view.Checkpoint.Record.RecordedAt) {
			return zero, 0, workqueue.Change{}, conflict(
				"PostgreSQL stopped cleanup differs from its existing process grant",
			)
		}
		prepared.Conditions = append(
			prepared.Conditions,
			keyvalue.Condition{Key: grantKey, ModRevision: row.ModRevision},
		)
		return saved, row.ModRevision, prepared, nil
	}
	raw, err := encode(postgresInterruptedStoppedCleanupGrantKind, expected)
	if err != nil {
		return zero, 0, workqueue.Change{}, err
	}
	prepared.Conditions = append(prepared.Conditions, keyvalue.Condition{Key: grantKey})
	prepared.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: grantKey, Value: raw}}
	return expected, 0, prepared, nil
}

func postgresCleanupCutoverAbsenceKeys(ref AttemptRef) []string {
	workID := ref.WorkID
	return []string{
		GrantKey(workID, 2),
		ReceiptKey(workID, 2),
		postgresFenceActionKey(workID, PostgresFenceDisableRestart),
		postgresFenceActionKey(
			workID,
			PostgresFenceRequestShutdown,
		),
		postgresFenceReceiptKey(workID),
		postgresFinalDataKey(workID),
		postgresCandidateStartKey(workID),
		postgresCandidateEnabledKey(workID),
		postgresEndpointObservedKey(workID),
		postgresServingKey(workID),
		PostgresServingPublicationKey(workID),
		postgresInterruptedCleanupResultKey(ref),
	}
}

func (repository *Repository) readPostgresRetirementOwnership(ctx context.Context, loaded snapshot,
	guards []keyvalue.Condition,
) ([]keyvalue.Condition, error) {
	locks, committed, err := repository.readLocks(ctx, loaded)
	if err != nil {
		return nil, err
	}
	pins, err := repository.readReservations(ctx, loaded, committed)
	if err != nil {
		return nil, err
	}
	claims, err := repository.readPostgresCleanupResourceClaims(ctx, loaded.view.Work)
	if err != nil {
		return nil, err
	}
	return append(append(append(guards, locks...), pins...), claims...), nil
}
