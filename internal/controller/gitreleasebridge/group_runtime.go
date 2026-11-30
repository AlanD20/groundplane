package gitreleasebridge

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (service *Service) GitGroupInventory(ctx context.Context, scope workexecution.Scope, groupID string) (
	gitdelivery.GroupInventory, error,
) {
	plan, err := service.releases.ReadGitGroupPlanning(ctx, scope, groupID)
	if err != nil {
		return gitdelivery.GroupInventory{}, err
	}
	return gitdelivery.GroupInventory{GroupID: groupID, Scope: scope, HostID: plan.HostID,
		GroupDefinitionKey: plan.DefinitionKey, GroupRevision: plan.GroupRevision, DesiredRevision: plan.DesiredRevision,
		ReadRevision: plan.ReadRevision, ServiceIDs: plan.Order, Guards: plan.Conditions}, nil
}

// GitGroupResult links a terminal native Task and the actual ordered Release
// results. A reported success is never inferred from mutable serving state.
func (service *Service) GitGroupResult(ctx context.Context, intent gitdelivery.GroupDeployIntent, taskID string) (
	gitdelivery.TaskState, []string, keyvalue.Condition, error,
) {
	var empty keyvalue.Condition
	accepted, _, err := service.ReadGroupAdmissionReceipt(ctx, intent)
	if err != nil {
		return "", nil, empty, err
	}
	if accepted != taskID || taskID == "" {
		return "", nil, empty, invalidGroupTask()
	}
	snapshot, at, err := service.queue.ReadTask(ctx, taskID, 0)
	if err != nil {
		return "", nil, empty, err
	}
	task := snapshot.Task
	if task.Action != workexecution.ActionDeploy || task.Actor != workexecution.OperatorActor ||
		task.Scope != intent.Group.Scope || task.TargetID != intent.Group.GroupID || task.AcceptedIntent == nil ||
		task.CollectionStartedAt != nil || len(task.After) != 0 {
		return "", nil, empty, invalidGroupTask()
	}
	guard := keyvalue.Condition{Key: workqueue.TaskKey(task.ID), ModRevision: snapshot.Revision}
	state := taskState(task)
	if state != gitdelivery.TaskSucceeded {
		return state, nil, guard, nil
	}
	root, err := service.ledger.ReadPublishedGroupExecution(ctx, snapshot, at)
	if err != nil {
		return "", nil, empty, err
	}
	if root.Record.GroupRevision != intent.Group.GroupRevision || root.Record.Placement.HostID != intent.Group.HostID ||
		len(root.Record.Policy.Members) != len(intent.Members) {
		return "", nil, empty, invalidGroupTask()
	}
	releases := make([]string, 0, len(intent.Members))
	for index, expected := range intent.Members {
		member := root.Record.Policy.Members[index]
		captured, err := service.ledger.ReadCapturedGroupMember(ctx, snapshot, root, index, at)
		if err != nil {
			return "", nil, empty, err
		}
		clear(captured.Rollout.CandidateArtifact)
		native := captured.Preparation.Intent
		if member.Member.ServiceID != expected.ServiceID || member.Member.Ordinal != uint32(index+1) ||
			native.OriginatingTaskID != task.ID || native.OperationKind != release.OperationDeploy ||
			native.ID != member.Member.ReleaseID || native.GroupMemberOrdinal != member.Member.Ordinal ||
			native.GroupOperationID != root.Record.Policy.Manifest.OperationID ||
			captured.Preparation.Source.DesiredRevision != intent.Group.DesiredRevision ||
			native.PriorServingReleaseID != expected.ServingReleaseID || native.CandidateWorkload.RequestedReference != expected.Image ||
			native.CandidateWorkload.LocalImageID != expected.ConfigDigest ||
			captured.Preparation.Configuration.Placement.HostID != intent.Group.HostID {
			return "", nil, empty, invalidGroupTask()
		}
		if err := service.ledger.VerifySuccessfulRelease(ctx, native.EnvironmentID, native.ServiceID, native, at); err != nil {
			return "", nil, empty, err
		}
		releases = append(releases, native.ID)
	}
	return state, releases, guard, nil
}

func invalidGroupTask() error {
	return errs.New(errs.KindStateConflict, "Native Deploy Task does not match the protected Git Group")
}
