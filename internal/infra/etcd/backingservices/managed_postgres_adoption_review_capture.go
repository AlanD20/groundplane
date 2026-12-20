package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedPostgresAdoptionReviewKind = "backing-managed-postgres-adoption-review"
const ManagedPostgresAdoptionReviewLifetime = 5 * time.Minute

// ManagedPostgresAdoptionReviewCapture retains only the plan and source
// comparisons. The incumbent artifact is read independently from its owner.
type ManagedPostgresAdoptionReviewCapture struct {
	Approval   workexecution.Input                    `json:"approval"`
	Plan       []byte                                 `json:"plan"`
	Conditions []keyvalue.Condition                   `json:"conditions"`
	Consumers  []workexecution.Scope                  `json:"consumers"`
	Artifacts  ManagedPostgresAdoptionArtifactWitness `json:"artifacts"`
}

func managedPostgresAdoptionReviewKey(projectID string) string {
	return "/v1/records/backing-managed-postgres-adoption-reviews/" + projectID
}

// Open verifies the reviewed project and timestamps. Apply checks the current
// time. A queued Task reopens the same capture at its acceptance time.
func (capture ManagedPostgresAdoptionReviewCapture) Open(
	projectID, volumeRoot string,
	at time.Time,
) (executionplan.ManagedPostgresAdoptionPlan, error) {
	var zero executionplan.ManagedPostgresAdoptionPlan
	plan, err := executionplan.OpenManagedPostgresAdoptionPlan(capture.Plan, capture.Approval, volumeRoot)
	if err != nil {
		return zero, err
	}
	if !recordcodec.IsCanonicalUTC(at) || at.Before(plan.Preflight.ObservedAt) ||
		!at.Before(plan.Preflight.ObservedAt.Add(ManagedPostgresAdoptionReviewLifetime)) {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	target, err := executionplan.OpenPostgresRecoveryCatalogTarget(plan.PriorBytes, plan.Prior, volumeRoot)
	if err != nil {
		return zero, err
	}
	incumbent := target.Predecessor.Target
	if incumbent.ProjectID != projectID ||
		!validManagedAdoptionConsumerScopes(workexecution.Scope{ProjectID: incumbent.ProjectID,
			EnvironmentID: incumbent.EnvironmentID}, capture.Consumers) {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	digest, err := ManagedPostgresAdoptionConditionsSHA256(capture.Conditions, plan.ReadRevision)
	if err != nil || digest != plan.ConditionsSHA256 {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	if _, err := capture.Artifacts.Reference(capture.Approval); err != nil {
		return zero, err
	}
	return plan, nil
}

// PrepareManagedPostgresAdoptionReview replaces the previous review for this
// Backing Service. It acquires no execution claims or network reservations.
func (repository *Repository) PrepareManagedPostgresAdoptionReview(ctx context.Context, projectID, volumeRoot string,
	capture ManagedPostgresAdoptionReviewCapture, at time.Time,
) (workqueue.Change, error) {
	var zero workqueue.Change
	if repository == nil || keyvalue.ValidateContext(ctx) != nil || ids.Validate(ids.KindProject, projectID) != nil {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	plan, err := capture.Open(projectID, volumeRoot, at)
	if err != nil {
		return zero, err
	}
	clear(plan.PriorBytes)
	key := managedPostgresAdoptionReviewKey(projectID)
	rows, err := readManagedAdoptionFenceRows(ctx, repository, plan.ReadRevision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guard := keyvalue.Condition{Key: key}
	if rows[0] != nil {
		guard.ModRevision = rows[0].ModRevision
	}
	value, err := recordcodec.Encode(managedPostgresAdoptionReviewKind, capture)
	if err != nil {
		return zero, err
	}
	return workqueue.Change{Conditions: append([]keyvalue.Condition{guard}, capture.Conditions...),
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}}}, nil
}

// ReadManagedPostgresAdoptionReview returns the exact capture and the change
// that consumes it atomically with protected Task acceptance.
func (repository *Repository) ReadManagedPostgresAdoptionReview(ctx context.Context, projectID, volumeRoot string,
	approval workexecution.Input, at time.Time,
) (ManagedPostgresAdoptionReviewCapture, workqueue.Change, error) {
	var zero ManagedPostgresAdoptionReviewCapture
	if repository == nil || keyvalue.ValidateContext(ctx) != nil || ids.Validate(ids.KindProject, projectID) != nil {
		return zero, workqueue.Change{}, invalidManagedPostgresAdoptionWork()
	}
	key := managedPostgresAdoptionReviewKey(projectID)
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}})
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	if read == nil || len(read.Values) != 1 || read.ReadRevision <= 0 {
		return zero, workqueue.Change{}, invalidManagedPostgresAdoptionWork()
	}
	defer keyvalue.ClearValues(read.Values)
	row := read.Values[0]
	if row == nil || row.Key != key || row.ModRevision <= 0 || row.ModRevision > read.ReadRevision {
		return zero, workqueue.Change{}, invalidManagedPostgresAdoptionWork()
	}
	capture, err := recordcodec.Decode[ManagedPostgresAdoptionReviewCapture](
		row.Value,
		managedPostgresAdoptionReviewKind,
	)
	if err != nil || capture.Approval != approval {
		clear(capture.Plan)
		return zero, workqueue.Change{}, invalidManagedPostgresAdoptionWork()
	}
	plan, err := capture.Open(projectID, volumeRoot, at)
	if err != nil {
		clear(capture.Plan)
		return zero, workqueue.Change{}, err
	}
	clear(plan.PriorBytes)
	return capture, workqueue.Change{Conditions: []keyvalue.Condition{{Key: key, ModRevision: row.ModRevision}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: key}}}, nil
}

func validManagedAdoptionConsumerScopes(primary workexecution.Scope, consumers []workexecution.Scope) bool {
	previous := ""
	for _, consumer := range consumers {
		if consumer.Validate() != nil || consumer.TenantID == "" || consumer.EnvironmentID <= previous ||
			consumer.ProjectID == primary.ProjectID || consumer.EnvironmentID == primary.EnvironmentID {
			return false
		}
		previous = consumer.EnvironmentID
	}
	return true
}
