package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type Repository struct {
	store                        workqueue.Store
	work                         *workqueue.Repository
	sealPostgresReplacementFacts SealPostgresReplacementFacts
}

func NewRepository(store workqueue.Store) (*Repository, error) {
	work, err := workqueue.NewRepository(store)
	if err != nil {
		return nil, err
	}
	return &Repository{store: store, work: work}, nil
}

// Snapshot contains durable safety state. A pending effect is inspected under
// its saved authority. This read does not authorize dispatch or write access.
type Snapshot struct {
	Plan         change.Plan
	Cutover      change.Cutover
	Revision     int64
	ReadRevision int64
}

// Read keeps the native attempt and operation-owned records in one fixed MVCC
// view. The caller selects the revision from its native execution read.
func (repository *Repository) Read(ctx context.Context, ref AttemptRef, revision int64) (Snapshot, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return Snapshot{}, err
	}
	return Snapshot{
		Plan: loaded.state.Plan, Cutover: loaded.state.Cutover,
		Revision: loaded.stateRevision, ReadRevision: loaded.view.Work.ReadRevision,
	}, nil
}

type snapshot struct {
	view          workqueue.ResumeView
	state         storedState
	stateRevision int64
}

func (repository *Repository) load(ctx context.Context, ref AttemptRef, revision int64) (snapshot, error) {
	if err := ref.validate(); err != nil {
		return snapshot{}, err
	}
	if revision <= 0 {
		return snapshot{}, errs.New(
			errs.KindValidationFailed,
			"Backing Service change requires a fixed native read revision",
		)
	}
	view, err := repository.work.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, revision)
	if err != nil {
		return snapshot{}, err
	}
	key := StateKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return snapshot{}, err
	}
	defer keyvalue.ClearValues(values)
	state, err := decode[storedState](stateKind, values[0], key, revision)
	if err != nil {
		return snapshot{}, err
	}
	if state.TaskID != ref.TaskID || state.WorkID != ref.WorkID || view.Work.ReadRevision != revision ||
		!view.Work.Task.Task.PublicationComplete || state.Cutover.Plan != view.Attempt.Attempt.Input ||
		view.Attempt.Attempt.Direction != workexecution.Forward ||
		len(state.OwnerConditions) == 0 ||
		validateWork(state.Plan, state.Cutover.Plan, view.Work.Task.Task, view.Work.Item.Item) != nil {
		return snapshot{}, conflict("change state differs from its published native work or assignment")
	}
	if err := state.Cutover.Validate(state.Plan); err != nil {
		return snapshot{}, err
	}
	if err := validateLocks(state.TaskID, state.Plan.Environment, state.Locks); err != nil {
		return snapshot{}, err
	}
	progressed := state.Cutover.Pending != nil || len(state.Cutover.Receipts) != 0
	if progressed != (state.Attempt != nil) || state.Attempt != nil && *state.Attempt != ref {
		return snapshot{}, conflict("Backing Service write authority belongs to another attempt")
	}
	if !progressed && state.LockRevision != 0 ||
		progressed && (state.LockRevision <= 0 || state.LockRevision >= values[0].ModRevision) {
		return snapshot{}, conflict("Backing Service change has invalid lifecycle lock provenance")
	}
	loaded := snapshot{view: view, state: state, stateRevision: values[0].ModRevision}
	if err := repository.validateNativeCheckpoint(ctx, loaded, ref); err != nil {
		return snapshot{}, err
	}
	return loaded, nil
}

func (repository *Repository) readExact(
	ctx context.Context,
	revision int64,
	keys ...string,
) ([]*keyvalue.KeyValue, error) {
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: revision})
	if err != nil {
		return nil, err
	}
	if read == nil {
		return nil, conflict("Backing Service change snapshot is unavailable")
	}
	if read.ReadRevision != revision || len(read.Values) != len(keys) {
		keyvalue.ClearValues(read.Values)
		return nil, conflict("Backing Service change snapshot differs from its native attempt")
	}
	return read.Values, nil
}

func stageID(task workexecution.Task, step change.Step) string {
	return ids.DeriveAt(ids.KindStep, task.CreatedAt, task.ID, "backing-change/"+string(step))
}

func (repository *Repository) validateNativeCheckpoint(ctx context.Context, loaded snapshot, ref AttemptRef) error {
	checkpoint := loaded.view.Checkpoint
	cutover := loaded.state.Cutover
	count := len(cutover.Receipts)
	if cutover.Pending == nil && count == 0 {
		if checkpoint.Record != nil || checkpoint.Revision != 0 {
			return conflict("unstarted Backing Service cutover carries a native checkpoint")
		}
		return nil
	}
	if checkpoint.Record == nil || checkpoint.Revision != loaded.stateRevision {
		return conflict("Backing Service change state and native checkpoint were not committed together")
	}
	var key string
	var effect change.Effect
	sequence := uint64(count * 2)
	if pending := cutover.Pending; pending != nil {
		effect = *pending
		key = GrantKey(ref.WorkID, effect.Sequence)
		sequence++
	} else {
		effect = cutover.Receipts[count-1].Effect
		key = ReceiptKey(ref.WorkID, effect.Sequence)
	}
	values, err := repository.readExact(ctx, loaded.view.Work.ReadRevision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(values)
	saved := values[0]
	if saved == nil || saved.ModRevision != checkpoint.Revision || saved.Key != key || len(saved.Value) > maxRecord ||
		checkpoint.Record.Sequence != sequence || checkpoint.Record.StageID != stageID(loaded.view.Work.Task.Task, effect.Step) ||
		checkpoint.Record.Evidence != evidence(saved.Value, cutover.Plan) {
		return conflict("native checkpoint does not identify the exact Backing Service change effect")
	}
	if cutover.Pending != nil {
		grant, err := recordcodec.Decode[storedGrant](saved.Value, grantKind)
		if err != nil || grant != (storedGrant{Attempt: ref, Effect: effect}) {
			return conflict("native checkpoint contains a different Backing Service change grant")
		}
	} else {
		receipt, err := recordcodec.Decode[storedReceipt](saved.Value, receiptKind)
		if err != nil || receipt.Attempt != ref || receipt.Report.GrantRevision <= 0 ||
			receipt.Report.GrantRevision >= saved.ModRevision || receipt.Report.Receipt != cutover.Receipts[count-1] {
			return conflict("native checkpoint contains a different Backing Service change receipt")
		}
	}
	return nil
}
