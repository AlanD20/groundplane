package backingservices

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const ManagedPostgresAdoptionPreparationKind = "backing-managed-postgres-adoption"

// ManagedPostgresAdoptionAcceptedInput remains protected in the accepted
// action store. Its commitment is distinct from the review approval.
type ManagedPostgresAdoptionAcceptedInput struct {
	ProjectID string              `json:"project_id"`
	Approval  workexecution.Input `json:"approval"`
}

type ManagedPostgresAdoptionAdmissionInput struct {
	Accepted   workqueue.TaskSnapshot
	Source     ManagedPostgresAdoptionSource
	Placement  ManagedPostgresAdoptionPlacement
	VolumeRoot string
	PreparedAt time.Time
}

type ManagedPostgresAdoptionAdmission struct {
	Work        workexecution.Item
	Plan        workexecution.Input
	Artifacts   backingrecords.ManagedPostgresAdoptionArtifactWitness
	Publication workqueue.Change
}

// PrepareManagedPostgresAdoptionAdmission joins the immutable reviewed plan,
// replacement artifact witnesses, new upstream reservation and the exact
// owner protections in one native publication. It deliberately keeps the
// publication barrier closed pending a typed adoption dispatch owner.
func PrepareManagedPostgresAdoptionAdmission(
	ctx context.Context,
	queue *workqueue.Repository,
	backings *backingrecords.Repository,
	payloads *acceptedaction.Payloads,
	input ManagedPostgresAdoptionAdmissionInput,
) (ManagedPostgresAdoptionAdmission, error) {
	var zero ManagedPostgresAdoptionAdmission
	if queue == nil || backings == nil || payloads == nil || keyvalue.ValidateContext(ctx) != nil {
		return zero, invalidManagedPostgresAdoptionAdmission()
	}
	accepted, revision, err := queue.ReadTask(ctx, input.Accepted.Task.ID, 0)
	if err != nil {
		return zero, err
	}
	if accepted.Revision != input.Accepted.Revision || !accepted.Task.PendingPreparation() ||
		accepted.Task.Stop != nil {
		return zero, invalidManagedPostgresAdoptionAdmission()
	}
	input.Accepted = accepted
	planned, err := CompileManagedPostgresAdoption(input.Source, input.Placement, input.VolumeRoot)
	if err != nil {
		return zero, err
	}
	protected, err := acceptedaction.Open(ctx, payloads, accepted, ManagedPostgresAdoptionPreparationKind, revision,
		func(request ManagedPostgresAdoptionAcceptedInput) error {
			if request.ProjectID != input.Source.Owner.ProjectID || request.Approval != planned.Reference {
				return invalidManagedPostgresAdoptionAdmission()
			}
			return nil
		})
	if err != nil {
		return zero, err
	}
	compiled, err := CompileManagedPostgresAdoptionArtifacts(
		planned.Encoded,
		planned.Reference,
		input.Source.Applied,
		input.VolumeRoot,
	)
	if err != nil {
		return zero, err
	}
	defer clear(compiled.Primary.CanonicalYaml)
	defer clear(compiled.Proxy.CanonicalYaml)
	task, item, consumers, err := stagedManagedPostgresAdoptionWork(input, compiled.Reference)
	if err != nil {
		return zero, err
	}
	capture := backingrecords.ManagedPostgresAdoptionReviewCapture{Approval: planned.Reference, Plan: planned.Encoded,
		Conditions: planned.Conditions, Consumers: consumers, Artifacts: compiled.Witness}
	authority, err := prepareManagedPostgresAdoptionAuthority(
		ctx,
		backings,
		input.Accepted,
		task,
		item,
		capture,
		input.VolumeRoot,
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(authority.Mutations)
	graph := []workexecution.Item{item}
	staged, err := queue.PrepareAcceptedTaskPromotion(ctx, input.Accepted, task, graph, graph, true, input.PreparedAt)
	if err != nil {
		return zero, err
	}
	publication, err := workqueue.JoinChanges(staged, authority, protected)
	if err != nil {
		return zero, err
	}
	publication.Mutations = keyvalue.CloneMutations(publication.Mutations)
	return ManagedPostgresAdoptionAdmission{
		Work:        item,
		Plan:        planned.Reference,
		Artifacts:   compiled.Witness,
		Publication: publication,
	}, nil
}

func prepareManagedPostgresAdoptionAuthority(
	ctx context.Context,
	backings *backingrecords.Repository,
	accepted workqueue.TaskSnapshot,
	task workexecution.Task,
	item workexecution.Item,
	capture backingrecords.ManagedPostgresAdoptionReviewCapture,
	volumeRoot string,
) (workqueue.Change, error) {
	reservation, err := backings.PrepareManagedPostgresAdoptionReservation(
		ctx,
		capture.Plan,
		capture.Approval,
		capture.Conditions,
		volumeRoot,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearMutationValues(reservation.Mutations)
	witness, err := backingrecords.PrepareManagedPostgresAdoptionWorkArtifacts(
		task,
		item,
		capture.Plan,
		capture.Approval,
		capture.Artifacts,
		capture.Consumers,
		volumeRoot,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearMutationValues(witness.Mutations)
	lifetime, err := workqueue.PrepareAcceptedBackingTaskReservation(accepted, task, capture.Consumers)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearMutationValues(lifetime.Mutations)
	authority, err := workqueue.JoinChanges(reservation, witness, lifetime)
	if err == nil {
		authority.Mutations = keyvalue.CloneMutations(authority.Mutations)
	}
	return authority, err
}

func stagedManagedPostgresAdoptionWork(input ManagedPostgresAdoptionAdmissionInput, artifacts workexecution.Input,
) (workexecution.Task, workexecution.Item, []workexecution.Scope, error) {
	owner := input.Source.Owner
	consumers, err := managedPostgresAdoptionConsumerScopes(input.Source.Consumers)
	if err != nil {
		return workexecution.Task{}, workexecution.Item{}, nil, err
	}
	task, item, err := compileManagedPostgresAdoptionWork(
		input.Accepted,
		artifacts,
		input.PreparedAt,
		owner,
		input.Source.Preflight.Actor.HostID,
		consumers,
	)
	return task, item, consumers, err
}

func compileManagedPostgresAdoptionWork(accepted workqueue.TaskSnapshot, artifacts workexecution.Input, at time.Time,
	owner backingrecords.BackupOwner, hostID string, consumers []workexecution.Scope,
) (workexecution.Task, workexecution.Item, error) {
	var zeroTask workexecution.Task
	var zeroWork workexecution.Item
	task := accepted.Task
	scope := workexecution.Scope{ProjectID: owner.ProjectID, EnvironmentID: owner.EnvironmentID}
	if accepted.Revision <= 0 || task.Validate() != nil || !task.PendingPreparation() || task.Stop != nil ||
		task.Actor != workexecution.OperatorActor || task.Action != workexecution.ActionUpdate || task.Scope != scope ||
		task.TargetID != owner.ProjectID || artifacts.Validate() != nil ||
		at.Location() != time.UTC || at.Before(task.UpdatedAt) || !at.Before(task.Deadline) {
		return zeroTask, zeroWork, invalidManagedPostgresAdoptionAdmission()
	}
	claims := []workexecution.Claim{{ScopeID: owner.EnvironmentID}, {ScopeID: owner.ServiceID}}
	for _, consumer := range consumers {
		claims = append(claims, workexecution.Claim{ScopeID: consumer.EnvironmentID})
	}
	task.Intent, task.ExpectedItems, task.UpdatedAt = artifacts, 1, at
	item := workexecution.Item{ID: backingrecords.ManagedPostgresAdoptionWorkID(task), TaskID: task.ID,
		Operation: workexecution.BackingChange, TargetID: owner.ServiceID, TargetName: task.TargetName,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: hostID},
		Claims:    claims, Input: &artifacts, Phase: workexecution.Ready, Cleanup: workexecution.CleanupNone,
		CreatedAt: at, UpdatedAt: at, Deadline: task.Deadline}
	if err := workexecution.ValidateGraph(task, []workexecution.Item{item}); err != nil {
		return zeroTask, zeroWork, err
	}
	return task, item, nil
}

func managedPostgresAdoptionConsumerScopes(
	consumers []backupplanning.InstanceRestoreConsumer,
) ([]workexecution.Scope, error) {
	selected := make(map[string]workexecution.Scope, len(consumers))
	scopes := make([]workexecution.Scope, 0, len(consumers))
	for _, consumer := range consumers {
		scope := workexecution.Scope{
			TenantID:      consumer.TenantID,
			ProjectID:     consumer.ProjectID,
			EnvironmentID: consumer.EnvironmentID,
		}
		if scope.Validate() != nil || scope.TenantID == "" || scope.EnvironmentID == "" {
			return nil, invalidManagedPostgresAdoptionAdmission()
		}
		if prior, exists := selected[scope.EnvironmentID]; exists {
			if prior != scope {
				return nil, invalidManagedPostgresAdoptionAdmission()
			}
			continue
		}
		selected[scope.EnvironmentID] = scope
		scopes = append(scopes, scope)
	}
	slices.SortFunc(
		scopes,
		func(left, right workexecution.Scope) int { return cmp.Compare(left.EnvironmentID, right.EnvironmentID) },
	)
	return scopes, nil
}

func invalidManagedPostgresAdoptionAdmission() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL adoption requires its exact accepted Backing Service Task and captured review",
	)
}
