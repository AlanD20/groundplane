package workqueue

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

const backingRollbackRetentionKind = "execution-backing-rollback-retention"

type backingRollbackReleasePhase uint8

const (
	backingRollbackAfterTaskFinish backingRollbackReleasePhase = iota
	backingRollbackSuccessfulFinish
	backingRollbackNoEffectFinish
)

type backingRollbackRetention struct {
	ForwardID              string              `json:"forward_id"`
	ForwardRevision        int64               `json:"forward_revision"`
	ForwardIntent          workexecution.Input `json:"forward_intent"`
	RollbackID             string              `json:"rollback_id"`
	RollbackAcceptRevision int64               `json:"rollback_accept_revision"`
	RollbackAcceptedIntent workexecution.Input `json:"rollback_accepted_intent"`
	Scope                  workexecution.Scope `json:"scope"`
}

func backingRollbackSourceRetentionKey(taskID string) string {
	return root + "backing-rollback-retention/source/" + taskID
}

func backingRollbackOwnerRetentionKey(taskID string) string {
	return root + "backing-rollback-retention/owner/" + taskID
}

func backingRollbackRetentionScope(task workexecution.Task) bool {
	return task.Scope.TenantID == "" && ids.Validate(ids.KindProject, task.Scope.ProjectID) == nil &&
		ids.Validate(ids.KindEnvironment, task.Scope.EnvironmentID) == nil && task.TargetID == task.Scope.ProjectID
}

func validBackingRollbackForward(task workexecution.Task) bool {
	// The rollback source reader verifies the exact replacement work ID.
	// Replicated runtime changes publish a single Update, not a Restore.
	replacement := task.Action == workexecution.ActionRestore ||
		task.Action == workexecution.ActionUpdate && task.ExpectedItems == 1 &&
			task.Actor == workexecution.OperatorActor
	return task.Validate() == nil && replacement &&
		backingRollbackRetentionScope(task) &&
		task.FinishedAt != nil &&
		task.CollectionStartedAt == nil &&
		task.Outcome == workexecution.Succeeded &&
		task.ExpectedItems > 0
}

// PrepareBackingRollbackRetention joins the accepted rollback's promotion and
// lifecycle acquisition. Comparing the forward Task and both absent holds
// makes the promotion mutually exclusive with source collection and a second
// rollback owner. An expired or collecting source cannot be pinned.
func PrepareBackingRollbackRetention(forward, rollback TaskSnapshot, at time.Time) (Change, error) {
	source, owner := forward.Task, rollback.Task
	if forward.Revision <= 0 || rollback.Revision <= 0 || !validBackingRollbackForward(source) ||
		owner.Validate() != nil || owner.Action != workexecution.ActionRollback || owner.Actor != workexecution.OperatorActor ||
		!owner.PendingPreparation() || owner.Stop != nil || source.ID == owner.ID || source.Scope != owner.Scope ||
		!backingRollbackRetentionScope(
			owner,
		) || at.IsZero() || at.Before(owner.CreatedAt) || at.Before(*source.FinishedAt) ||
		!at.Before(owner.Deadline) || !at.Before(*source.RetainUntil) {
		return Change{}, invalid(
			"Backing rollback retention requires the exact unexpired successful replacement and pending rollback Tasks",
		)
	}
	hold := backingRollbackRetention{
		ForwardID:              source.ID,
		ForwardRevision:        forward.Revision,
		ForwardIntent:          source.Intent,
		RollbackID:             owner.ID,
		RollbackAcceptRevision: rollback.Revision,
		RollbackAcceptedIntent: *owner.AcceptedIntent,
		Scope:                  source.Scope,
	}
	value, err := recordcodec.Encode(backingRollbackRetentionKind, hold)
	if err != nil {
		return Change{}, err
	}
	sourceKey, ownerKey := backingRollbackSourceRetentionKey(source.ID), backingRollbackOwnerRetentionKey(owner.ID)
	return Change{Conditions: []keyvalue.Condition{{Key: TaskKey(source.ID), ModRevision: forward.Revision},
		{Key: TaskKey(owner.ID), ModRevision: rollback.Revision}, {Key: sourceKey}, {Key: ownerKey}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: sourceKey, Value: value},
			{Type: keyvalue.MutationPut, Key: ownerKey, Value: value}}}, nil
}

// PrepareBackingRollbackRetentionRelease removes both holds for the exact
// settled owning rollback. The caller joins this fragment to native cleanup
// settlement. Reopening durable Tasks guards against a fabricated terminal
// snapshot, a stale attempt or independently recreated retention keys.
func (repository *Repository) PrepareBackingRollbackRetentionRelease(
	ctx context.Context,
	rollback TaskSnapshot,
	revision int64,
) (Change, error) {
	return repository.prepareBackingRollbackRetentionRelease(
		ctx,
		rollback,
		"",
		revision,
		backingRollbackAfterTaskFinish,
	)
}

// BackingRollbackFinishRetentionConditions binds the successful rollback's
// retained source to the same pair that the normal Task finish will delete.
// This only reads owned pins and returns guards. It cannot release retention.
func (repository *Repository) BackingRollbackFinishRetentionConditions(ctx context.Context, rollback TaskSnapshot,
	forwardID string, revision int64,
) ([]keyvalue.Condition, error) {
	if ids.Validate(ids.KindTask, forwardID) != nil || revision <= 0 {
		return nil, invalid("Backing rollback finish requires its exact retained source Task")
	}
	retention, err := repository.prepareBackingRollbackRetentionRelease(
		ctx,
		rollback,
		forwardID,
		revision,
		backingRollbackSuccessfulFinish,
	)
	return retention.Conditions, err
}

// PrepareBackingRollbackNoEffectRetentionRelease selects the exact paired
// holds for an unsuccessful Task and joins the operation owner's zero-effect
// proof. The caller must commit this fragment with the matching Task finish.
func (repository *Repository) PrepareBackingRollbackNoEffectRetentionRelease(ctx context.Context, rollback TaskSnapshot,
	forwardID string, revision int64, verified Change,
) (Change, error) {
	if ids.Validate(ids.KindTask, forwardID) != nil || revision <= 0 || len(verified.Conditions) == 0 {
		return Change{}, invalid("Backing rollback without effects requires its exact retained source Task")
	}
	want := keyvalue.Condition{Key: TaskKey(rollback.Task.ID), ModRevision: rollback.Revision}
	for _, condition := range verified.Conditions {
		if condition == want {
			release, err := repository.prepareBackingRollbackRetentionRelease(
				ctx,
				rollback,
				forwardID,
				revision,
				backingRollbackNoEffectFinish,
			)
			if err != nil {
				return Change{}, err
			}
			return JoinChanges(verified, release)
		}
	}
	return Change{}, invalid("Backing rollback without effects requires a proof of its exact owning Task")
}

func (repository *Repository) prepareBackingRollbackRetentionRelease(ctx context.Context, rollback TaskSnapshot,
	forwardID string, revision int64, phase backingRollbackReleasePhase,
) (Change, error) {
	if rollback.Revision <= 0 || rollback.Task.Validate() != nil ||
		ids.Validate(ids.KindTask, rollback.Task.ID) != nil ||
		rollback.Task.Action != workexecution.ActionRollback ||
		!backingRollbackRetentionScope(rollback.Task) {
		return Change{}, invalid("Backing rollback retention release requires its exact settled owner Task")
	}
	ownerKey, taskKey := backingRollbackOwnerRetentionKey(rollback.Task.ID), TaskKey(rollback.Task.ID)
	read, err := repository.read(ctx, []string{ownerKey, taskKey}, revision)
	if err != nil {
		return Change{}, err
	}
	defer keyvalue.ClearValues(read.Values)
	ownerPin, taskValue := read.Values[0], read.Values[1]
	if ownerPin == nil || taskValue == nil || taskValue.ModRevision != rollback.Revision || ownerPin.Version != 1 ||
		ownerPin.ModRevision >= taskValue.ModRevision {
		return Change{}, invalid("Backing rollback retention release differs from its original owner Task")
	}
	owner, err := DecodeTask(taskValue.Value)
	if err != nil {
		return Change{}, err
	}
	hold, err := recordcodec.Decode[backingRollbackRetention](ownerPin.Value, backingRollbackRetentionKind)
	if err != nil || !validBackingRollbackOwner(owner, hold, rollback.Task.ID, ownerPin.ModRevision, phase) ||
		forwardID != "" && hold.ForwardID != forwardID {
		return Change{}, invalid("Backing rollback retention requires the exact settled rollback owner and scope")
	}
	sourceKey, sourceTaskKey := backingRollbackSourceRetentionKey(hold.ForwardID), TaskKey(hold.ForwardID)
	sources, err := repository.read(ctx, []string{sourceKey, sourceTaskKey}, read.ReadRevision)
	if err != nil {
		return Change{}, err
	}
	defer keyvalue.ClearValues(sources.Values)
	sourcePin, sourceValue := sources.Values[0], sources.Values[1]
	if sourcePin == nil || sourceValue == nil || sourcePin.Version != 1 ||
		sourcePin.ModRevision != ownerPin.ModRevision ||
		sourceValue.ModRevision != hold.ForwardRevision {
		return Change{}, invalid("Backing rollback retention lost the original forward Task or paired hold")
	}
	expected, err := recordcodec.Decode[backingRollbackRetention](sourcePin.Value, backingRollbackRetentionKind)
	if err != nil || expected != hold {
		return Change{}, corrupt()
	}
	forward, err := DecodeTask(sourceValue.Value)
	if err != nil || !validBackingRollbackForward(forward) || forward.ID != hold.ForwardID ||
		forward.Scope != hold.Scope || forward.Intent != hold.ForwardIntent {
		return Change{}, corrupt()
	}
	return Change{Conditions: []keyvalue.Condition{{Key: sourceTaskKey, ModRevision: hold.ForwardRevision},
		{Key: taskKey, ModRevision: rollback.Revision}, {Key: sourceKey, ModRevision: sourcePin.ModRevision},
		{Key: ownerKey, ModRevision: ownerPin.ModRevision}}, Mutations: []keyvalue.Mutation{
		{Type: keyvalue.MutationDelete, Key: sourceKey}, {Type: keyvalue.MutationDelete, Key: ownerKey},
	}}, nil
}

func validBackingRollbackOwner(
	owner workexecution.Task,
	hold backingRollbackRetention,
	ownerID string,
	pinRevision int64,
	phase backingRollbackReleasePhase,
) bool {
	if phase == backingRollbackAfterTaskFinish {
		if owner.FinishedAt == nil {
			return false
		}
	} else {
		if !owner.PublicationComplete || owner.FinishedAt != nil || owner.ExpectedItems != 1 {
			return false
		}
		switch phase {
		case backingRollbackSuccessfulFinish:
			if owner.Stop != nil || owner.Progress != (workexecution.Progress{Succeeded: 1}) {
				return false
			}
		case backingRollbackNoEffectFinish:
			if owner.Progress != (workexecution.Progress{Failed: 1}) && owner.Progress != (workexecution.Progress{Cancelled: 1}) &&
				owner.Progress != (workexecution.Progress{Superseded: 1}) {
				return false
			}
		default:
			return false
		}
	}
	return ids.Validate(ids.KindTask, hold.ForwardID) == nil && hold.ForwardID != ownerID && hold.ForwardRevision > 0 &&
		hold.ForwardRevision < pinRevision && hold.ForwardIntent.Validate() == nil && hold.RollbackAcceptRevision > 0 &&
		hold.RollbackAcceptRevision < pinRevision && hold.RollbackID == ownerID && owner.ID == ownerID &&
		owner.Action == workexecution.ActionRollback && owner.Actor == workexecution.OperatorActor && backingRollbackRetentionScope(owner) &&
		owner.Scope == hold.Scope && owner.AcceptedIntent != nil && *owner.AcceptedIntent == hold.RollbackAcceptedIntent &&
		owner.CollectionStartedAt == nil
}
