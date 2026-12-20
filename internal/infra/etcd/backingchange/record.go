// Package backingchange persists the write-authority progress owned by one
// native Backing Service change item. Prepared mutations grant no host effects.
package backingchange

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	stateKind   = "backing-change-state"
	grantKind   = "backing-change-grant"
	receiptKind = "backing-change-receipt"
	maxRecord   = 64 * 1024
)

// AttemptRef identifies the native delivery and its authenticated executor.
type AttemptRef struct {
	TaskID    string                 `json:"task_id"`
	WorkID    string                 `json:"work_id"`
	AttemptID string                 `json:"attempt_id"`
	Executor  workexecution.Identity `json:"executor"`
}

func (ref AttemptRef) validate() error {
	if ids.Validate(ids.KindTask, ref.TaskID) != nil || ids.Validate(ids.KindWorkItem, ref.WorkID) != nil ||
		ids.Validate(ids.KindAttempt, ref.AttemptID) != nil || ref.Executor.Executor != workexecution.Agent ||
		ref.Executor.Validate() != nil {
		return errs.New(errs.KindValidationFailed, "Backing Service change must name its exact Agent attempt")
	}
	return nil
}

type storedState struct {
	TaskID          string                                    `json:"task_id"`
	WorkID          string                                    `json:"work_id"`
	Plan            change.Plan                               `json:"plan"`
	OwnerConditions []keyvalue.Condition                      `json:"owner_conditions"`
	Locks           []backupruntime.BackupOperationLockRecord `json:"locks"`
	LockRevision    int64                                     `json:"lock_revision,omitempty"`
	Cutover         change.Cutover                            `json:"cutover"`
	Attempt         *AttemptRef                               `json:"attempt,omitempty"`
}

type storedGrant struct {
	Attempt AttemptRef    `json:"attempt"`
	Effect  change.Effect `json:"effect"`
}

// Report refers to the committed modification revision of the exact effect
// grant. Adapter and host observations must be verified before preparing it.
type Report struct {
	Receipt       change.Receipt `json:"receipt"`
	GrantRevision int64          `json:"grant_revision"`
}

type storedReceipt struct {
	Attempt AttemptRef `json:"attempt"`
	Report  Report     `json:"report"`
}

func StateKey(workID string) string { return "/v1/runtime/backing-change/" + workID + "/state" }

func GrantKey(workID string, sequence uint64) string {
	return fmt.Sprintf("/v1/runtime/backing-change/%s/grants/%02d", workID, sequence)
}

func ReceiptKey(workID string, sequence uint64) string {
	return fmt.Sprintf("/v1/runtime/backing-change/%s/receipts/%02d", workID, sequence)
}

// PreparePublication registers the sealed plan and its full backing/consumer
// lifecycle locks. The caller must join native graph publication and the
// ordinary mutation fences and epoch rewrites for every locked Environment.
func PreparePublication(owner backingservices.BackupOwner, task workexecution.Task, item workexecution.Item,
	plan change.Plan, approved workexecution.Input, locks []backupruntime.BackupOperationLockRecord,
) (workqueue.Change, error) {
	cutover, err := plan.NewCutover(approved)
	if err != nil {
		return workqueue.Change{}, err
	}
	if owner.ReadRevision <= 0 || len(owner.Conditions) == 0 || owner.Project.ID != plan.BackingProject ||
		owner.Project.Kind != hierarchy.ProjectKindBacking || owner.Project.TenantID != "" ||
		owner.Environment.ID != plan.Environment || owner.Environment.ProjectID != plan.BackingProject ||
		owner.Environment.Name != "main" || owner.ServiceID != plan.Service ||
		owner.Environment.ProvisioningState != hierarchy.EnvironmentProvisioningReady {
		return workqueue.Change{}, conflict("change plan differs from its managed Backing Service owner")
	}
	if task.Validate() != nil || item.Validate() != nil || task.FinishedAt != nil || task.Stop != nil ||
		item.AttemptNumber != 0 || (item.Phase != workexecution.Ready && item.Phase != workexecution.Waiting) ||
		validateWork(plan, approved, task, item) != nil {
		return workqueue.Change{}, conflict("change publication requires its unexecuted native Task and item")
	}
	if err := validateLocks(task.ID, plan.Environment, locks); err != nil {
		return workqueue.Change{}, err
	}
	ownerConditions, err := keyvalue.MergeExactGuards(nil, owner.Conditions)
	if err != nil {
		return workqueue.Change{}, err
	}
	state := storedState{TaskID: task.ID, WorkID: item.ID, Plan: plan, Cutover: cutover,
		OwnerConditions: ownerConditions, Locks: slices.Clone(locks)}
	value, err := encode(stateKind, state)
	if err != nil {
		return workqueue.Change{}, err
	}
	key := StateKey(item.ID)
	prepared := workqueue.Change{
		Conditions: append(slices.Clone(ownerConditions), keyvalue.Condition{Key: key}),
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}},
	}
	for _, lock := range locks {
		encoded, err := backupruntime.EncodeBackupOperationLockRecord(lock)
		if err != nil {
			keyvalue.ClearMutationValues(prepared.Mutations)
			return workqueue.Change{}, err
		}
		key := hierarchy.EnvironmentOperationLockKey(lock.EnvironmentID)
		prepared.Conditions = append(prepared.Conditions, keyvalue.Condition{Key: key})
		prepared.Mutations = append(
			prepared.Mutations,
			keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: encoded},
		)
	}
	if len(prepared.Conditions)+len(prepared.Mutations) > keyvalue.MaximumOperations {
		keyvalue.ClearMutationValues(prepared.Mutations)
		return workqueue.Change{}, errs.New(
			errs.KindValidationFailed,
			"Backing Service change locks exceed native transaction bounds",
		)
	}
	return prepared, nil
}

func validateWork(plan change.Plan, input workexecution.Input, task workexecution.Task, item workexecution.Item) error {
	action := workexecution.ActionRestore
	if plan.Operation == change.ChangeRuntime {
		action = workexecution.ActionUpdate
	}
	if task.Scope != (workexecution.Scope{ProjectID: plan.BackingProject, EnvironmentID: plan.Environment}) ||
		task.Action != action || task.TargetID != plan.BackingProject || item.TaskID != task.ID ||
		item.Operation != workexecution.BackingChange || item.TargetID != plan.Service ||
		item.Input == nil || *item.Input != input || item.Placement.Executor != workexecution.Agent ||
		!slices.Contains(item.Claims, workexecution.Claim{ScopeID: plan.Service}) ||
		!slices.Contains(item.Claims, workexecution.Claim{ScopeID: plan.Environment}) {
		return conflict("change plan differs from native Backing Service work scope or input")
	}
	return nil
}

func evidence(raw []byte, plan workexecution.Input) workexecution.Input {
	digest := sha256.Sum256(raw)
	return workexecution.Input{ID: plan.ID, SHA256: hex.EncodeToString(digest[:])}
}

func recordLimit(kind string) int {
	// PostgreSQL publication retains the prior runtime and applied projection
	// together, including their rollback receipts and JSON byte encoding.
	switch kind {
	case postgresServingPublicationKind, postgresReplicationPublicationKind:
		// Reserve at least a quarter of the transaction for the new
		// projection and settlement. The aggregate budget is checked at commit.
		return 3 * keyvalue.MaximumBytes / 4
	default:
		return maxRecord
	}
}

func encode[T any](kind string, body T) ([]byte, error) {
	return encodeWithin(kind, body, recordLimit(kind))
}

func encodeWithin[T any](kind string, body T, maximum int) ([]byte, error) {
	raw, err := recordcodec.Encode(kind, body)
	if err != nil {
		return nil, err
	}
	if len(raw) > maximum {
		clear(raw)
		return nil, errs.New(errs.KindValidationFailed, "Backing Service change record exceeds its size limit")
	}
	return raw, nil
}

func decode[T any](kind string, value *keyvalue.KeyValue, key string, revision int64) (T, error) {
	return decodeWithin[T](kind, value, key, revision, recordLimit(kind))
}

func decodeWithin[T any](kind string, value *keyvalue.KeyValue, key string, revision int64, maximum int) (T, error) {
	if value == nil || value.Key != key || value.ModRevision <= 0 || value.ModRevision > revision ||
		len(value.Value) > maximum {
		var zero T
		return zero, conflict("Backing Service change record is unavailable or invalid")
	}
	return recordcodec.Decode[T](value.Value, kind)
}

func conflict(message string) error { return errs.New(errs.KindStateConflict, message) }
