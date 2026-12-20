package backingchange

import (
	"context"
	"encoding/json"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationEnableCandidateKind = "backing-change-postgres-replication-enable-candidate"

type postgresReplicationActivationBasis struct {
	EnableRevision    int64 `json:"enable_revision"`
	PromotionRevision int64 `json:"promotion_revision"`
	ShutdownRevision  int64 `json:"shutdown_revision"`
	StorageRevision   int64 `json:"storage_revision"`
	CreatedRevision   int64 `json:"created_revision"`
	StartRevision     int64 `json:"start_revision"`
	StartedRevision   int64 `json:"started_revision"`
}

type storedPostgresReplicationEnableCandidate struct {
	EnableRecordedAt time.Time                                     `json:"enable_recorded_at"`
	Attempt          AttemptRef                                    `json:"attempt"`
	Basis            postgresReplicationActivationBasis            `json:"basis"`
	Receipt          change.Receipt                                `json:"receipt"`
	Recovery         *storedPostgresReplicationRecoveredActivation `json:"recovery,omitempty"`
}

type PreparedPostgresReplicationEnableCandidate struct {
	EnableRecordedAt   time.Time
	EnableRevision     int64
	Change             workqueue.Change
	Receipt            change.Receipt
	Created            executionplan.PostgresReplicationServingCreated
	Started            executionplan.PostgresReplicationServingStarted
	ActivationReadback executionplan.PostgresReplicationServingStarted
	ReplayRevision     int64
}

func postgresReplicationEnableCandidateKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-enable-candidate"
}

// PreparePostgresReplicationEnableCandidate records the active serving
// generation only after the actual Start readback is committed. A replay
// reopens its immutable proof at the current revision, even if the native
// checkpoint has subsequently advanced.
func (repository *Repository) PreparePostgresReplicationEnableCandidate(
	ctx context.Context,
	ref AttemptRef,
	revision, enableRevision, promotionRevision, shutdownRevision, storageRevision, createdRevision, startedRevision int64,
	at time.Time,
) (PreparedPostgresReplicationEnableCandidate, error) {
	var zero PreparedPostgresReplicationEnableCandidate
	if !backupruntime.ValidBackupRuntimeInstant(at) || enableRevision <= 0 || promotionRevision <= enableRevision ||
		shutdownRevision <= promotionRevision || storageRevision <= shutdownRevision || createdRevision <= storageRevision || startedRevision <= createdRevision {
		return zero, invalidPostgresReplicationEnableCandidate()
	}
	key := postgresReplicationEnableCandidateKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key, ReceiptKey(ref.WorkID, 4))
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	basis := postgresReplicationActivationBasis{
		EnableRevision:    enableRevision,
		PromotionRevision: promotionRevision,
		ShutdownRevision:  shutdownRevision,
		StorageRevision:   storageRevision,
		CreatedRevision:   createdRevision,
		StartedRevision:   startedRevision,
	}
	if rows[0] != nil || rows[1] != nil {
		saved, err := decode[storedPostgresReplicationEnableCandidate](
			postgresReplicationEnableCandidateKind,
			rows[0],
			key,
			revision,
		)
		if err != nil || rows[0].Version != 1 || rows[1] == nil || rows[1].Version != 1 ||
			rows[0].ModRevision != rows[1].ModRevision || rows[0].ModRevision <= startedRevision || saved.Attempt != ref ||
			saved.Basis.StartRevision <= createdRevision || saved.Basis.StartRevision >= startedRevision {
			return zero, invalidPostgresReplicationEnableCandidate()
		}
		basis.StartRevision = saved.Basis.StartRevision
		if saved.Basis != basis {
			return zero, invalidPostgresReplicationEnableCandidate()
		}
		return repository.replayPostgresReplicationEnableCandidate(ctx, ref, revision, saved, rows[0], at)
	}
	started, err := repository.PreparePostgresReplicationServingStarted(
		ctx,
		ref,
		revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		storageRevision,
		createdRevision,
		nil,
		at,
	)
	if err != nil {
		return zero, err
	}
	if started.ReplayRevision != startedRevision || started.Grant.Revision <= createdRevision ||
		started.Grant.Revision >= startedRevision ||
		started.Grant.Effect.Step != change.EnableCandidate ||
		started.Grant.Effect.Sequence != 4 ||
		started.Evidence.Validate() != nil ||
		len(started.Change.Mutations) != 0 ||
		at.Before(started.RecordedAt) {
		return zero, invalidPostgresReplicationEnableCandidate()
	}
	serving, err := started.Grant.Created.Candidate.Generation()
	if err != nil {
		return zero, err
	}
	receipt := change.Receipt{Effect: started.Grant.Effect, Observed: serving, Proof: started.Evidence}
	prepared, err := repository.prepareReceipt(
		ctx,
		ref,
		revision,
		Report{Receipt: receipt, GrantRevision: enableRevision},
		at,
		change.EnableCandidate,
	)
	if err != nil {
		return zero, err
	}
	guards, err := JoinPostgresCredentialReadConditions(
		prepared.Change.Conditions,
		started.Change.Conditions,
		[]keyvalue.Condition{{Key: key}},
	)
	if err != nil || prepared.ReplayRevision != 0 ||
		len(guards)+len(prepared.Change.Mutations)+1 > keyvalue.MaximumOperations {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, invalidPostgresReplicationEnableCandidate()
	}
	basis.StartRevision = started.Grant.Revision
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, err
	}
	checkpoint := loaded.view.Checkpoint.Record
	if checkpoint == nil || checkpoint.Sequence != 7 || loaded.view.Checkpoint.Revision != enableRevision {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, invalidPostgresReplicationEnableCandidate()
	}
	raw, err := encode(
		postgresReplicationEnableCandidateKind,
		storedPostgresReplicationEnableCandidate{Attempt: ref, Basis: basis, Receipt: receipt,
			EnableRecordedAt: checkpoint.RecordedAt},
	)
	if err != nil {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, err
	}
	prepared.Change.Conditions = guards
	prepared.Change.Mutations = append(
		prepared.Change.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: raw},
	)
	return PreparedPostgresReplicationEnableCandidate{Change: prepared.Change, Receipt: receipt,
		Created: started.Grant.Created, Started: started.Observation,
		EnableRecordedAt: checkpoint.RecordedAt, EnableRevision: enableRevision}, nil
}

// readPostgresReplicationEnabledServing opens the already accepted activation
// without relying on the caller to identify earlier sidecar revisions.
func (repository *Repository) readPostgresReplicationEnabledServing(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	at time.Time,
) (PreparedPostgresReplicationEnableCandidate, error) {
	var zero PreparedPostgresReplicationEnableCandidate
	const enableIndex = 3
	if loaded.state.Plan.Operation != change.ChangeRuntime || len(loaded.state.Cutover.Receipts) <= enableIndex {
		return zero, invalidPostgresReplicationEnableCandidate()
	}
	key := postgresReplicationEnableCandidateKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key, ReceiptKey(ref.WorkID, enableIndex+1))
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	saved, err := decode[storedPostgresReplicationEnableCandidate](
		postgresReplicationEnableCandidateKind,
		rows[0],
		key,
		revision,
	)
	if err != nil || rows[0].Version != 1 || rows[1] == nil || rows[1].Version != 1 ||
		rows[0].ModRevision != rows[1].ModRevision || saved.Attempt != ref ||
		saved.Receipt != loaded.state.Cutover.Receipts[enableIndex] {
		return zero, invalidPostgresReplicationEnableCandidate()
	}
	return repository.replayPostgresReplicationEnableCandidate(ctx, ref, revision, saved, rows[0], at)
}

func (repository *Repository) replayPostgresReplicationEnableCandidate(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	saved storedPostgresReplicationEnableCandidate,
	witness *keyvalue.KeyValue,
	at time.Time,
) (PreparedPostgresReplicationEnableCandidate, error) {
	var zero PreparedPostgresReplicationEnableCandidate
	basis, receipt, workID := saved.Basis, saved.Receipt, ref.WorkID
	keys, revisions := basis.historyKeys(workID), basis.historyRevisions()
	if !backupruntime.ValidBackupRuntimeInstant(at) ||
		!backupruntime.ValidBackupRuntimeInstant(saved.EnableRecordedAt) ||
		saved.EnableRecordedAt.After(at) ||
		basis.EnableRevision <= 0 ||
		receipt.Effect.Step != change.EnableCandidate ||
		receipt.Effect.Sequence != 4 {
		return zero, invalidPostgresReplicationEnableCandidate()
	}
	rows, err := repository.readExact(ctx, revision, keys[:]...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guards := []keyvalue.Condition{{Key: witness.Key, ModRevision: witness.ModRevision}}
	previous := basis.EnableRevision
	for index, row := range rows {
		if row == nil || row.Key != keys[index] || row.Version != 1 || row.ModRevision != revisions[index] ||
			row.ModRevision <= previous || row.ModRevision >= witness.ModRevision {
			return zero, invalidPostgresReplicationEnableCandidate()
		}
		guards = append(guards, keyvalue.Condition{Key: row.Key, ModRevision: row.ModRevision})
		previous = row.ModRevision
	}
	created, err := decode[storedPostgresReplicationServingCreated](
		postgresReplicationServingCreatedKind,
		rows[3],
		keys[3],
		revision,
	)
	if err != nil || created.Attempt != ref {
		return zero, invalidPostgresReplicationEnableCandidate()
	}
	serving, err := created.Observation.Candidate.Generation()
	if err != nil || serving != receipt.Observed {
		return zero, invalidPostgresReplicationEnableCandidate()
	}
	start, err := decode[storedPostgresReplicationServingStart](
		postgresReplicationServingStartKind,
		rows[4],
		keys[4],
		revision,
	)
	if err != nil || start.Attempt != ref || start.CreatedRevision != basis.CreatedRevision ||
		start.AdmittedAt.Before(saved.EnableRecordedAt) {
		return zero, invalidPostgresReplicationEnableCandidate()
	}
	createdBytes, err := json.Marshal(created.Observation)
	if err != nil || evidence(createdBytes, receipt.Effect.Plan) != start.CreatedEvidence {
		return zero, invalidPostgresReplicationEnableCandidate()
	}
	started, err := decode[storedPostgresReplicationServingStarted](
		postgresReplicationServingStartedKind,
		rows[5],
		keys[5],
		revision,
	)
	if err != nil || started.Attempt != ref || started.Observation.GrantRevision != basis.StartRevision ||
		started.Observation.CreatedEvidence != start.CreatedEvidence || started.RecordedAt.After(at) {
		return zero, invalidPostgresReplicationEnableCandidate()
	}
	startedBytes, err := json.Marshal(started.Observation)
	if err != nil || evidence(startedBytes, receipt.Effect.Plan) != receipt.Proof {
		return zero, invalidPostgresReplicationEnableCandidate()
	}
	if saved.Recovery == nil {
		if created.Recovery != nil || start.Recovery != nil || started.Recovery != nil {
			return zero, invalidPostgresReplicationEnableCandidate()
		}
	} else if err := validateRecoveredServingActivationHistory(saved, witness, rows, created, start, started, revision, at); err != nil {
		return zero, err
	}
	prepared, err := repository.prepareReceipt(
		ctx,
		ref,
		revision,
		Report{Receipt: receipt, GrantRevision: basis.EnableRevision},
		at,
		change.EnableCandidate,
	)
	if err != nil {
		return zero, err
	}
	if prepared.ReplayRevision != witness.ModRevision || len(prepared.Change.Mutations) != 0 {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, invalidPostgresReplicationEnableCandidate()
	}
	var activationReadback executionplan.PostgresReplicationServingStarted
	if saved.Recovery != nil {
		activationReadback = saved.Recovery.Observed
	}
	prepared.Change.Conditions, err = JoinPostgresCredentialReadConditions(prepared.Change.Conditions, guards)
	if err != nil {
		return zero, err
	}
	return PreparedPostgresReplicationEnableCandidate{
		Change:             prepared.Change,
		Receipt:            receipt,
		Created:            created.Observation,
		Started:            started.Observation,
		ActivationReadback: activationReadback,
		EnableRecordedAt:   saved.EnableRecordedAt,
		EnableRevision:     basis.EnableRevision,
		ReplayRevision:     prepared.ReplayRevision,
	}, nil
}

func invalidPostgresReplicationEnableCandidate() error {
	return conflict("PostgreSQL replication activation requires exact verified serving Start evidence")
}
