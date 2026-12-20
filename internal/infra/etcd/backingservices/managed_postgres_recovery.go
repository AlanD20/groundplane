package backingservices

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedPostgresRecoveryKind = "backing-managed-postgres-recovery"

type ManagedPostgresRecoveryInput struct {
	Forward        workexecution.Attempt
	Replacement    workexecution.Identity
	PriorReference workexecution.Input
	PriorRevision  int64
	Topology       backingchange.ManagedPostgresTopology
	PolicyProof    workexecution.Input
	WorkGuard      keyvalue.Condition
	AttemptGuard   keyvalue.Condition
	RetiredGuard   keyvalue.Condition
	StartGuard     keyvalue.Condition
	PolicyGuard    keyvalue.Condition
}

type managedPostgresRecovery struct {
	Base            ManagedPostgresPreviousInstallation   `json:"base"`
	Before          ManagedPostgresPreviousInstallation   `json:"before"`
	After           backingchange.ManagedPostgresTopology `json:"after"`
	Forward         workexecution.Attempt                 `json:"forward"`
	Replacement     workexecution.Identity                `json:"replacement"`
	PromotionTaskID string                                `json:"promotion_task_id,omitempty"`
	RollbackTaskID  string                                `json:"rollback_task_id,omitempty"`
	RetiredRevision int64                                 `json:"retired_revision"`
	StartRevision   int64                                 `json:"start_revision"`
	PolicyRevision  int64                                 `json:"policy_revision"`
	PolicyProof     workexecution.Input                   `json:"policy_proof"`
}

func ManagedPostgresRecoveryKey(projectID, taskID string) string {
	return ManagedPostgresInstallationKey(projectID) + "/recovery/" + taskID
}

// PrepareManagedPostgresRecovery stages physical readback for the original
// primary after candidate retirement. The caller must join the verified
// native recovery result and release of its lifecycle locks atomically.
func (repository *Repository) PrepareManagedPostgresRecovery(ctx context.Context, owner BackupOwner,
	input ManagedPostgresRecoveryInput,
) (workqueue.Change, error) {
	var zero workqueue.Change
	current, err := repository.ReadManagedPostgresInstallation(ctx, owner)
	if err != nil {
		return zero, err
	}
	if current.Revision != input.PriorRevision || current.Reference != input.PriorReference {
		return zero, invalidManagedPostgresInstallation()
	}
	before := managedInstallationVersion(current)
	base := before
	if current.recoveryBase != nil {
		base = *current.recoveryBase
	}
	record := managedPostgresRecovery{
		Base: base, Before: before, After: input.Topology, Forward: input.Forward, Replacement: input.Replacement,
		PromotionTaskID: current.Installation.PromotionTaskID, RollbackTaskID: current.Installation.RollbackTaskID,
		RetiredRevision: input.RetiredGuard.ModRevision,
		StartRevision:   input.StartGuard.ModRevision, PolicyRevision: input.PolicyGuard.ModRevision, PolicyProof: input.PolicyProof,
	}
	if !validManagedPostgresRecovery(record) {
		return zero, invalidManagedPostgresInstallation()
	}
	guards, err := repository.requireManagedPostgresRecoveryEvidence(ctx, owner, input)
	if err != nil {
		return zero, err
	}
	return prepareManagedPostgresRecoveryChange(current, record, guards)
}

func managedInstallationVersion(snapshot ManagedPostgresInstallationSnapshot) ManagedPostgresPreviousInstallation {
	return ManagedPostgresPreviousInstallation{Topology: snapshot.Installation.Topology,
		Reference: snapshot.Reference, Revision: snapshot.Revision, Version: snapshot.Version}
}

func validManagedPostgresRecovery(record managedPostgresRecovery) bool {
	base, before, after, forward, replacement := record.Base, record.Before, record.After, record.Forward, record.Replacement
	if base.Revision <= 0 || base.Version <= 0 || base.Version > before.Version || base.Revision > before.Revision ||
		base.Version == before.Version && base != before || base.Version < before.Version &&
		(base.Revision >= before.Revision || !managedPostgresPhysicalRecovery(base.Topology, before.Topology)) ||
		record.RetiredRevision <= before.Revision || record.StartRevision <= record.RetiredRevision ||
		record.PolicyRevision <= record.StartRevision || record.PromotionTaskID != "" && record.PromotionTaskID == forward.TaskID ||
		record.RollbackTaskID != "" && (record.PromotionTaskID != "" || record.RollbackTaskID == forward.TaskID) ||
		forward.Validate() != nil || forward.Direction != workexecution.Forward || forward.Executor.Executor != workexecution.Agent ||
		forward.Executor.HostID != before.Topology.HostID || forward.StartedAt == nil || forward.FinishedAt != nil ||
		replacement.Validate() != nil || replacement.Executor != workexecution.Agent ||
		replacement.HostID != forward.Executor.HostID || replacement.Generation <= forward.Executor.Generation ||
		!after.Primary.StartedAt.After(
			*forward.StartedAt,
		) || !managedPostgresPhysicalRecovery(before.Topology, after) ||
		record.PolicyProof.Validate() != nil || record.PolicyProof.ID != forward.Input.ID || record.PolicyProof == forward.Input {
		return false
	}
	baseRef, baseErr := base.Topology.Reference(base.Topology.Primary.AppliedPlanID)
	beforeRef, beforeErr := before.Topology.Reference(before.Topology.Primary.AppliedPlanID)
	_, afterErr := after.Reference(after.Primary.AppliedPlanID)
	return baseErr == nil && beforeErr == nil && afterErr == nil && baseRef == base.Reference &&
		beforeRef == before.Reference
}

func managedPostgresPhysicalRecovery(before, after backingchange.ManagedPostgresTopology) bool {
	if !after.ObservedAt.After(before.ObservedAt) || !after.Primary.StartedAt.After(before.Primary.StartedAt) {
		return false
	}
	after.ObservedAt = before.ObservedAt
	after.Primary.StartedAt = before.Primary.StartedAt
	after.PrimaryEndpointID = before.PrimaryEndpointID
	return after == before
}

func (repository *Repository) requireManagedPostgresRecoveryEvidence(ctx context.Context, owner BackupOwner,
	input ManagedPostgresRecoveryInput,
) ([]keyvalue.Condition, error) {
	attempt := input.Forward
	guards := []keyvalue.Condition{
		input.WorkGuard,
		input.AttemptGuard,
		input.RetiredGuard,
		input.StartGuard,
		input.PolicyGuard,
	}
	if input.WorkGuard.Key != workqueue.ItemKey(attempt.WorkItemID) ||
		input.AttemptGuard.Key != workqueue.AttemptKey(attempt.ID) {
		return nil, invalidManagedPostgresInstallation()
	}
	keys := make([]string, 0, len(guards))
	seen := make(map[string]bool, len(guards))
	for _, guard := range guards {
		if guard.Key == "" || seen[guard.Key] || guard.Prefix || guard.ModRevision <= input.PriorRevision ||
			guard.ModRevision > owner.ReadRevision {
			return nil, invalidManagedPostgresInstallation()
		}
		seen[guard.Key] = true
		keys = append(keys, guard.Key)
	}
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Revision: owner.ReadRevision, Keys: keys})
	if err != nil {
		return nil, err
	}
	if read == nil || read.ReadRevision != owner.ReadRevision || len(read.Values) != len(guards) {
		return nil, invalidManagedPostgresInstallation()
	}
	defer keyvalue.ClearValues(read.Values)
	for index, row := range read.Values {
		if row == nil || row.Key != guards[index].Key || row.ModRevision != guards[index].ModRevision ||
			(index >= 2 && row.Version != 1) {
			return nil, invalidManagedPostgresInstallation()
		}
	}
	work, workErr := workqueue.DecodeItem(read.Values[0].Value)
	running, attemptErr := workqueue.DecodeAttempt(read.Values[1].Value)
	if workErr != nil || attemptErr != nil || work.Operation != workexecution.BackingChange ||
		work.TargetID != owner.ServiceID ||
		work.ID != attempt.WorkItemID ||
		work.TaskID != attempt.TaskID ||
		work.Input == nil ||
		*work.Input != attempt.Input ||
		work.Phase != workexecution.Running ||
		work.ActiveAttemptID != attempt.ID ||
		work.AttemptNumber != attempt.Number ||
		!workexecution.SameAssignment(running, attempt) ||
		running.FinishedAt != nil ||
		running.StartedAt == nil ||
		!running.StartedAt.Equal(*attempt.StartedAt) ||
		managedPromotionSHA(read.Values[4].Value) != input.PolicyProof.SHA256 {
		return nil, invalidManagedPostgresInstallation()
	}
	return guards, nil
}

func prepareManagedPostgresRecoveryChange(current ManagedPostgresInstallationSnapshot, record managedPostgresRecovery,
	guards []keyvalue.Condition,
) (workqueue.Change, error) {
	project, task := record.After.Primary.ProjectID, record.Forward.TaskID
	if ids.Validate(ids.KindProject, project) != nil || ids.Validate(ids.KindTask, task) != nil {
		return workqueue.Change{}, invalidManagedPostgresInstallation()
	}
	installationKey, history := ManagedPostgresInstallationKey(project), ManagedPostgresRecoveryKey(project, task)
	installed := current.Installation
	installed.Topology, installed.RecoveryTaskID = record.After, task
	row, err := recordcodec.Encode(managedPostgresInstallKind, installed)
	if err != nil {
		return workqueue.Change{}, err
	}
	witness, err := recordcodec.Encode(managedPostgresRecoveryKind, record)
	if err != nil {
		return workqueue.Change{}, err
	}
	return workqueue.JoinChanges(workqueue.Change{Conditions: current.Conditions}, workqueue.Change{
		Conditions: append([]keyvalue.Condition{{Key: history}}, guards...),
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: installationKey, Value: row},
			{Type: keyvalue.MutationPut, Key: history, Value: witness}},
	})
}
