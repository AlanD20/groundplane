package backingservices

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const managedPostgresAdoptionWorkKind = "backing-managed-postgres-adoption-work"

// ManagedPostgresAdoptionArtifactWitness records the immutable two-role
// artifact identities. The Compose material remains in protected custody.
type ManagedPostgresAdoptionArtifactWitness struct {
	Primary ManagedPostgresAdoptionArtifactReference `json:"primary"`
	Proxy   ManagedPostgresAdoptionArtifactReference `json:"proxy"`
}

type ManagedPostgresAdoptionArtifactReference struct {
	ID     string `json:"id"`
	SHA256 string `json:"sha256"`
}

func (witness ManagedPostgresAdoptionArtifactWitness) Reference(
	approved workexecution.Input,
) (workexecution.Input, error) {
	if approved.Validate() != nil || !recordcodec.ValidNonZeroSHA256(witness.Primary.SHA256) ||
		!recordcodec.ValidNonZeroSHA256(witness.Proxy.SHA256) ||
		ids.Validate(ids.KindConfig, witness.Primary.ID) != nil ||
		ids.Validate(ids.KindConfig, witness.Proxy.ID) != nil ||
		witness.Primary.ID == witness.Proxy.ID ||
		witness.Primary.SHA256 == witness.Proxy.SHA256 {
		return workexecution.Input{}, invalidManagedPostgresAdoptionWork()
	}
	raw, err := json.Marshal(struct {
		Approved  workexecution.Input
		Artifacts ManagedPostgresAdoptionArtifactWitness
	}{approved, witness})
	if err != nil {
		return workexecution.Input{}, errs.Wrap(errs.KindInternal, err)
	}
	digest := sha256.Sum256(append([]byte("groundplane/managed-postgres-adoption-artifacts/v1\x00"), raw...))
	return workexecution.Input{ID: approved.ID, SHA256: hex.EncodeToString(digest[:])}, nil
}

type managedPostgresAdoptionWork struct {
	TaskID         string                                 `json:"task_id"`
	WorkID         string                                 `json:"work_id"`
	AcceptedIntent workexecution.Input                    `json:"accepted_intent"`
	Approved       workexecution.Input                    `json:"approved"`
	Artifacts      ManagedPostgresAdoptionArtifactWitness `json:"artifacts"`
	Consumers      []workexecution.Scope                  `json:"consumers"`
}

func ManagedPostgresAdoptionWorkID(task workexecution.Task) string {
	return ids.DeriveAt(ids.KindWorkItem, task.CreatedAt, task.ID, "managed-postgres-adoption")
}

func ManagedPostgresAdoptionWorkKey(workID string) string {
	return "/v1/records/backing-managed-postgres-adoption-work/" + workID
}

// PrepareManagedPostgresAdoptionWorkArtifacts prepares only the immutable
// witness for co-publication with the staged Work, exact plan and Zone index.
// The caller must join the native Task/Work publication and reservations.
func PrepareManagedPostgresAdoptionWorkArtifacts(task workexecution.Task, item workexecution.Item,
	encodedPlan []byte, approved workexecution.Input, artifacts ManagedPostgresAdoptionArtifactWitness,
	consumers []workexecution.Scope, volumeRoot string,
) (workqueue.Change, error) {
	var zero workqueue.Change
	if task.Progress.Total() != 0 || task.AcceptedIntent == nil {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	plan, err := executionplan.OpenManagedPostgresAdoptionPlan(encodedPlan, approved, volumeRoot)
	if err != nil {
		return zero, err
	}
	record := managedPostgresAdoptionWork{TaskID: task.ID, WorkID: item.ID, AcceptedIntent: *task.AcceptedIntent,
		Approved: approved, Artifacts: artifacts, Consumers: consumers}
	if err := record.validate(task, item, plan, volumeRoot); err != nil {
		return zero, err
	}
	raw, err := recordcodec.Encode(managedPostgresAdoptionWorkKind, record)
	if err != nil {
		return zero, err
	}
	key := ManagedPostgresAdoptionWorkKey(item.ID)
	return workqueue.Change{Conditions: []keyvalue.Condition{{Key: key}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}}, nil
}

// ReadManagedPostgresAdoptionWorkArtifacts reopens the initial staged Work
// and its complete planning publication. It is an inspection of historical
// evidence. The latest fixed view proves the original unchanged publication
// without relying on compactable historical reads. Any dispatch and physical
// effects require separate grants.
func (repository *Repository) ReadManagedPostgresAdoptionWorkArtifacts(ctx context.Context, queue *workqueue.Repository,
	taskID, workID string, publishedAt int64, volumeRoot string,
) (executionplan.ManagedPostgresAdoptionPlan, ManagedPostgresAdoptionArtifactWitness, error) {
	var planZero executionplan.ManagedPostgresAdoptionPlan
	var witnessZero ManagedPostgresAdoptionArtifactWitness
	if repository == nil || queue == nil || keyvalue.ValidateContext(ctx) != nil ||
		ids.Validate(ids.KindTask, taskID) != nil ||
		ids.Validate(ids.KindWorkItem, workID) != nil ||
		publishedAt <= 0 {
		return planZero, witnessZero, invalidManagedPostgresAdoptionWork()
	}
	work, err := queue.ReadWork(ctx, taskID, workID, 0)
	if err != nil {
		return planZero, witnessZero, err
	}
	task := work.Task.Task
	if work.ReadRevision < publishedAt || work.Task.Revision != publishedAt || work.Item.Revision != publishedAt ||
		task.Progress != (workexecution.Progress{Ready: 1}) || task.PublicationComplete {
		return planZero, witnessZero, invalidManagedPostgresAdoptionWork()
	}
	key := ManagedPostgresAdoptionWorkKey(workID)
	read, err := repository.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Revision: work.ReadRevision, Keys: []string{key}},
	)
	if err != nil {
		return planZero, witnessZero, err
	}
	if read == nil || read.ReadRevision != work.ReadRevision || len(read.Values) != 1 {
		return planZero, witnessZero, invalidManagedPostgresAdoptionWork()
	}
	defer keyvalue.ClearValues(read.Values)
	row := read.Values[0]
	if row == nil || row.Key != key || row.Version != 1 || row.ModRevision != publishedAt {
		return planZero, witnessZero, invalidManagedPostgresAdoptionWork()
	}
	witness, err := recordcodec.Decode[managedPostgresAdoptionWork](row.Value, managedPostgresAdoptionWorkKind)
	if err != nil {
		return planZero, witnessZero, err
	}
	reservation, err := repository.readManagedPostgresAdoptionReservation(ctx, task.Scope.ProjectID, witness.Approved,
		work.ReadRevision, publishedAt, volumeRoot)
	if err != nil {
		return planZero, witnessZero, err
	}
	if err := witness.validate(task, work.Item.Item, reservation.plan, volumeRoot); err != nil {
		return planZero, witnessZero, err
	}
	reservations, err := queue.RequireBackingTaskReservations(ctx, task, work.ReadRevision)
	if err != nil {
		return planZero, witnessZero, err
	}
	if !matchesAdoptionWorkReservations(task.Scope, witness.Consumers, reservations, publishedAt) {
		return planZero, witnessZero, invalidManagedPostgresAdoptionWork()
	}
	return reservation.plan, witness.Artifacts, nil
}

func (record managedPostgresAdoptionWork) validate(task workexecution.Task, item workexecution.Item,
	plan executionplan.ManagedPostgresAdoptionPlan, volumeRoot string,
) error {
	if task.PublicationComplete || task.Stop != nil || task.FinishedAt != nil ||
		item.Phase != workexecution.Ready || item.AttemptNumber != 0 || item.ForwardRevoked ||
		item.Cleanup != workexecution.CleanupNone || item.Deadline.After(task.Deadline) {
		return invalidManagedPostgresAdoptionWork()
	}
	return record.validateOwned(task, item, plan, volumeRoot)
}

func (record managedPostgresAdoptionWork) validateOwned(task workexecution.Task, item workexecution.Item,
	plan executionplan.ManagedPostgresAdoptionPlan, volumeRoot string,
) error {
	selected, err := executionplan.OpenPostgresRecoveryCatalogTarget(plan.PriorBytes, plan.Prior, volumeRoot)
	if err != nil {
		return err
	}
	prior := selected.Predecessor
	runtime, _, err := plan.Runtime(volumeRoot)
	if err != nil {
		return err
	}
	ref, err := record.Artifacts.Reference(record.Approved)
	if err != nil || record.Artifacts.Primary.ID != runtime.PrimaryArtifactID ||
		record.Artifacts.Proxy.ID != runtime.ProxyArtifactID ||
		task.Validate() != nil ||
		task.ID != record.TaskID ||
		task.Actor != workexecution.OperatorActor ||
		task.Action != workexecution.ActionUpdate ||
		task.TargetID != prior.Target.ProjectID ||
		task.Scope != (workexecution.Scope{ProjectID: prior.Target.ProjectID, EnvironmentID: prior.Target.EnvironmentID}) ||
		task.AcceptedIntent == nil ||
		*task.AcceptedIntent != record.AcceptedIntent ||
		task.Intent != ref ||
		task.ExpectedItems != 1 ||
		!validOwnedAdoptionItem(task, item, record.WorkID, prior.Target.ServiceID, prior.HostID, ref) {
		return invalidManagedPostgresAdoptionWork()
	}
	if validateManagedPostgresAdoptionWorkClaims(
		task.Scope,
		prior.Target.ServiceID,
		record.Consumers,
		item.Claims,
	) != nil {
		return invalidManagedPostgresAdoptionWork()
	}
	return nil
}

func validOwnedAdoptionItem(
	task workexecution.Task,
	item workexecution.Item,
	id, serviceID, hostID string,
	ref workexecution.Input,
) bool {
	recoveryReady := item.Phase == workexecution.Ready && item.AttemptNumber > 0 &&
		(item.Cleanup == workexecution.CleanupRequired || item.Cleanup == workexecution.CleanupStopped)
	return item.Validate() == nil && item.ID == id && id == ManagedPostgresAdoptionWorkID(task) &&
		item.TaskID == task.ID &&
		item.Operation == workexecution.BackingChange &&
		item.TargetID == serviceID &&
		item.TargetName == task.TargetName &&
		item.Placement == (workexecution.Placement{Executor: workexecution.Agent, HostID: hostID}) &&
		item.Input != nil &&
		*item.Input == ref &&
		len(item.Dependencies) == 0 &&
		!item.CreatedAt.Before(task.CreatedAt) &&
		!item.CreatedAt.After(task.UpdatedAt) &&
		(recoveryReady || item.Cleanup == workexecution.CleanupRunning ||
			item.Cleanup == workexecution.CleanupNone && !item.Deadline.After(task.Deadline))
}

func validateManagedPostgresAdoptionWorkClaims(
	primary workexecution.Scope,
	serviceID string,
	consumers []workexecution.Scope,
	claims []workexecution.Claim,
) error {
	if len(claims) != 2+len(consumers) ||
		!slices.Contains(claims, workexecution.Claim{ScopeID: primary.EnvironmentID}) ||
		!slices.Contains(claims, workexecution.Claim{ScopeID: serviceID}) {
		return invalidManagedPostgresAdoptionWork()
	}
	previous := ""
	for _, scope := range consumers {
		if scope.Validate() != nil || scope.TenantID == "" || scope.EnvironmentID <= previous ||
			scope.ProjectID == primary.ProjectID || scope.EnvironmentID == primary.EnvironmentID ||
			!slices.Contains(claims, workexecution.Claim{ScopeID: scope.EnvironmentID}) {
			return invalidManagedPostgresAdoptionWork()
		}
		previous = scope.EnvironmentID
	}
	return nil
}

func matchesAdoptionWorkReservations(primary workexecution.Scope, consumers []workexecution.Scope,
	guards []keyvalue.Condition, revision int64,
) bool {
	if len(guards) != 2+len(consumers) || !slices.Contains(guards, adoptionReservationGuard(primary, revision)) {
		return false
	}
	for _, scope := range consumers {
		if !slices.Contains(guards, adoptionReservationGuard(scope, revision)) {
			return false
		}
	}
	return !slices.ContainsFunc(
		guards,
		func(guard keyvalue.Condition) bool { return guard.ModRevision != revision || guard.Prefix },
	)
}

func adoptionReservationGuard(scope workexecution.Scope, revision int64) keyvalue.Condition {
	return keyvalue.Condition{
		Key:         workqueue.TaskReservationKey(workexecution.Claim{ScopeID: scope.EnvironmentID}),
		ModRevision: revision,
	}
}

func invalidManagedPostgresAdoptionWork() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL adoption Work differs from its reviewed artifacts or staged native owner",
	)
}
