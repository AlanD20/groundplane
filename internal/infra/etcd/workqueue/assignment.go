package workqueue

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type Assignment struct {
	ReadRevision      int64
	DecisionOnly      bool
	Task              TaskSnapshot
	Item              ItemSnapshot
	Executor          ExecutorSnapshot
	Dependencies      []ItemSnapshot
	Claims            []ClaimSnapshot
	Reservations      []TaskReservationSnapshot
	HostEffect        HostEffectSnapshot
	QueueRevision     int64
	AdmissionRevision int64
	Slot              uint16
	AttemptID         string
	Direction         workexecution.Direction
	At                time.Time
	Deadline          time.Time
}

// PrepareAssignment compares every dependency and conflict scope together with
// capacity. Operation owners add their captured-input and desired-head checks
// before committing; this function neither reads feature state nor runs effects.
func PrepareAssignment(request Assignment) (Change, workexecution.Attempt, error) {
	if request.DecisionOnly {
		return Change{}, workexecution.Attempt{}, invalid(
			"Controller decision cannot acquire an execution slot",
		)
	}
	if request.Task.Task.Stop != nil && request.Direction == workexecution.Forward &&
		!workexecution.PermitsStoppedCompensation(request.Task.Task, request.Item.Item) {
		return Change{}, workexecution.Attempt{}, errs.New(
			errs.KindStateConflict,
			"task no longer permits forward execution",
		)
	}
	if request.Item.Revision <= 0 || request.Executor.Revision <= 0 || request.QueueRevision <= 0 {
		return Change{}, workexecution.Attempt{}, invalid(
			"assignment requires versioned execution state",
		)
	}
	executor := request.Executor.Record
	if err := executor.Validate(); err != nil {
		return Change{}, workexecution.Attempt{}, err
	}
	if !executor.Allows(request.Item.Item.Operation) || request.Slot >= executor.Capacity {
		return Change{}, workexecution.Attempt{}, errs.New(
			errs.KindStateConflict,
			"executor is not eligible for this work",
		)
	}
	next, attempt, err := workexecution.Assign(request.Item.Item, executor.Identity,
		request.AttemptID, request.Direction, request.At, request.Deadline)
	if err != nil {
		return Change{}, workexecution.Attempt{}, err
	}
	itemBytes, err := EncodeItem(next)
	if err != nil {
		return Change{}, workexecution.Attempt{}, err
	}
	attemptBytes, err := EncodeAttempt(attempt)
	if err != nil {
		return Change{}, workexecution.Attempt{}, err
	}
	slotBytes, err := encode(
		"execution_slot",
		Slot{TaskID: next.TaskID, WorkItemID: next.ID, AttemptID: attempt.ID},
	)
	if err != nil {
		return Change{}, workexecution.Attempt{}, err
	}
	change := Change{
		Conditions: []keyvalue.Condition{
			{Key: ItemKey(next.ID), ModRevision: request.Item.Revision},
			{Key: ExecutorKey(executor.Identity), ModRevision: request.Executor.Revision},
			{Key: QueueKey(next), ModRevision: request.QueueRevision},
			{Key: AttemptKey(attempt.ID)},
			{Key: AttemptIndexKey(next.ID, attempt.Number)},
			{Key: SlotKey(executor.Identity, request.Slot)},
		},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: ItemKey(next.ID), Value: itemBytes},
			{Type: keyvalue.MutationPut, Key: AttemptKey(attempt.ID), Value: attemptBytes},
			{
				Type:  keyvalue.MutationPut,
				Key:   AttemptIndexKey(next.ID, attempt.Number),
				Value: slotBytes,
			},
			{
				Type:  keyvalue.MutationPut,
				Key:   SlotKey(executor.Identity, request.Slot),
				Value: slotBytes,
			},
			{Type: keyvalue.MutationDelete, Key: QueueKey(next)},
		},
	}
	if executor.Identity.Executor == workexecution.Agent {
		// Serializing admissions against their complete slot snapshot prevents
		// concurrent candidates from exceeding either per-Task limit. Executor
		// eligibility remains unchanged, preserving authenticated channel fences.
		change.Conditions = append(change.Conditions, keyvalue.Condition{
			Key: AdmissionFenceKey(executor.Identity), ModRevision: request.AdmissionRevision,
		})
		change.Mutations = append(change.Mutations, keyvalue.Mutation{
			Type: keyvalue.MutationPut, Key: AdmissionFenceKey(executor.Identity), Value: []byte{1},
		})
	}
	if err := assignmentDependencies(request); err != nil {
		return Change{}, workexecution.Attempt{}, err
	}
	retainedPrune := retainsGitPruneRetryEffect(
		request.Task.Task,
		request.Item.Item,
		request.Direction,
	)
	if retainedPrune {
		owner := ClaimOwner{TaskID: next.TaskID, WorkItemID: next.ID}
		for _, claim := range request.Claims {
			if claim.Revision <= 0 || claim.Owner == nil || *claim.Owner != owner {
				return Change{}, workexecution.Attempt{}, invalid(
					"Git edge prune continuation lost its retained claim",
				)
			}
		}
	}
	if err := addClaims(&change, next, request.Claims); err != nil {
		return Change{}, workexecution.Attempt{}, err
	}
	if err := addRunnerClaimTenantEpoch(&change, next, request.Task.Task); err != nil {
		return Change{}, workexecution.Attempt{}, err
	}
	reservations, err := taskReservationConditions(request.Task.Task, next, request.Reservations)
	if err != nil {
		return Change{}, workexecution.Attempt{}, err
	}
	change.Conditions = append(change.Conditions, reservations...)
	if environment := request.Task.Task.Scope.EnvironmentID; environment != "" {
		// Item and Task CAS bind this durable membership to the same work across
		// attempts. Other work in the Environment can still take its own claims.
		change.Mutations = append(change.Mutations, keyvalue.Mutation{
			Type: keyvalue.MutationPut, Key: environmentEffectKey(environment, next.ID), Value: []byte(next.TaskID),
		})
	}
	if err := assignHostEffect(&change, next, request.HostEffect, request.Direction, retainedPrune); err != nil {
		return Change{}, workexecution.Attempt{}, err
	}
	if err := countTransition(&change, request.Task, request.Item.Item, next, request.At); err != nil {
		return Change{}, workexecution.Attempt{}, err
	}
	return change, attempt, nil
}

func assignmentDependencies(request Assignment) error {
	// Cleanup may be necessary precisely because a prerequisite failed. It uses
	// the captured operation's own cleanup authority, not forward prerequisites.
	if request.Direction == workexecution.Recovery {
		if len(request.Dependencies) != 0 {
			return invalid("recovery assignment must not substitute forward dependencies")
		}
		return nil
	}
	_, err := DependencyConditions(request.Item.Item, request.Dependencies)
	if err != nil {
		return err
	}
	// ReadCandidate reads the Task and every prerequisite at one MVCC revision.
	// Settlement and Retry change the prerequisite and Task together; collection
	// requires a finished Task. The Task CAS added by countTransition (or the
	// Controller decision fence) therefore protects all these successful outputs
	// without one transaction comparison per prerequisite. Claims remain atomic.
	for _, dependency := range request.Dependencies {
		if request.ReadRevision < request.Task.Revision ||
			request.Task.Revision < dependency.Revision {
			return invalid("assignment dependencies do not belong to the captured Task snapshot")
		}
	}
	return nil
}

// DependencyConditions binds successful prerequisite outputs both when preparing
// an input and when assigning it. The operation owner supplies the exact
// snapshots used to derive that input, never a later replacement output.
func DependencyConditions(
	item workexecution.Item,
	dependencies []ItemSnapshot,
) ([]keyvalue.Condition, error) {
	if len(dependencies) != len(item.Dependencies) {
		return nil, invalid("execution dependency evidence is incomplete")
	}
	conditions := make([]keyvalue.Condition, 0, len(dependencies))
	for index, dependencyID := range item.Dependencies {
		dependency := dependencies[index]
		if err := dependency.Item.Validate(); err != nil {
			return nil, err
		}
		if dependency.Revision <= 0 || dependency.Item.ID != dependencyID ||
			dependency.Item.TaskID != item.TaskID || dependency.Item.Phase != workexecution.Settled ||
			dependency.Item.Outcome != workexecution.Succeeded {
			return nil, errs.New(errs.KindStateConflict, "execution dependency is not satisfied")
		}
		conditions = append(conditions, keyvalue.Condition{
			Key: ItemKey(dependencyID), ModRevision: dependency.Revision,
		})
	}
	return conditions, nil
}

func addClaims(change *Change, item workexecution.Item, snapshots []ClaimSnapshot) error {
	if len(snapshots) != len(item.Claims) {
		return invalid("assignment conflict evidence is incomplete")
	}
	owner := ClaimOwner{TaskID: item.TaskID, WorkItemID: item.ID}
	ownerBytes, err := encode("execution_claim", owner)
	if err != nil {
		return err
	}
	for index, claim := range item.Claims {
		snapshot := snapshots[index]
		if snapshot.Claim != claim || snapshot.Revision < 0 ||
			(snapshot.Owner == nil) != (snapshot.Revision == 0) {
			return invalid("execution conflict snapshot is invalid")
		}
		if snapshot.Owner != nil && *snapshot.Owner != owner {
			return errs.New(errs.KindResourceInUse, "another operation owns an execution resource")
		}
		change.Conditions = append(
			change.Conditions,
			keyvalue.Condition{Key: ClaimKey(claim), ModRevision: snapshot.Revision},
		)
		change.Mutations = append(change.Mutations, keyvalue.Mutation{
			Type: keyvalue.MutationPut, Key: ClaimKey(claim), Value: ownerBytes,
		})
	}
	return nil
}
