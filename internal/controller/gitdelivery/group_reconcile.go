package gitdelivery

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (service *Service) pollGroups(ctx context.Context, interval time.Duration, logger *slog.Logger) {
	timer := time.NewTicker(interval)
	defer timer.Stop()
	var after string
	for ctx.Err() == nil {
		groups, next, err := service.repository.index(ctx, groupActivePrefix, ids.KindOperation, after, 4)
		if err == nil {
			after = next
			for _, id := range groups {
				call, cancel := context.WithTimeout(ctx, automaticCallTimeout)
				err := service.AdvanceGroupRun(call, id)
				cancel()
				if err != nil && ctx.Err() == nil {
					kind, _ := errs.KindOf(err)
					logger.DebugContext(ctx, "Git Group deployment advancement deferred", "group_run", id, "kind", kind)
				}
			}
		} else if ctx.Err() == nil {
			kind, _ := errs.KindOf(err)
			logger.WarnContext(ctx, "Git Group deployment work could not be read", "kind", kind)
		}
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
	}
}

// AdvanceGroupRun takes one durable enrollment, admission or settlement step.
// Provider and Fetch progress remains in the existing per-Service Run owner.
func (service *Service) AdvanceGroupRun(ctx context.Context, id string) error {
	if ids.Validate(ids.KindOperation, id) != nil {
		return groupChanged()
	}
	execution, revision, at, err := service.repository.groupExecutionAt(ctx, id, 0)
	if err != nil || execution == nil {
		return err
	}
	if err := service.checkGroupMutation(ctx); err != nil {
		return err
	}
	bridge, ok := service.releases.(groupRuntimeBridge)
	if !ok {
		return groupChanged()
	}
	if execution.Phase == GroupEnrolling || execution.Phase == GroupBuilding {
		current, err := service.repository.groupSourceCurrent(ctx, execution.Group, at)
		if err != nil {
			return err
		}
		if !current {
			return service.revokeGroupBeforeAdmission(ctx, bridge, *execution, revision, at, "group_source_changed")
		}
	}
	switch execution.Phase {
	case GroupEnrolling:
		return service.enrollNextGroupMember(ctx, bridge, *execution, revision, at)
	case GroupBuilding:
		return service.admitBuiltGroup(ctx, bridge, *execution, revision, at)
	case GroupDeploying, GroupDraining:
		return service.settleGroup(ctx, bridge, *execution, revision, at)
	default:
		return nil
	}
}

func (service *Service) enrollNextGroupMember(ctx context.Context, bridge groupRuntimeBridge, execution GroupExecution,
	revision, at int64,
) error {
	if execution.Enrolled < len(execution.Sources) {
		source := execution.Sources[execution.Enrolled]
		run, err := service.beginGroupMember(
			ctx,
			execution.Group.ID,
			source.ServiceID,
			source.ExpectedCommit,
			source.BindingRevision,
		)
		if err != nil {
			if authorityRejected(err) && !errs.IsRetryable(err) {
				return service.revokeGroupBeforeAdmission(
					ctx,
					bridge,
					execution,
					revision,
					at,
					"group_member_source_unavailable",
				)
			}
			return err
		}
		if run.ID != source.RunID || run.BindingRevision != source.BindingRevision {
			return groupChanged()
		}
		execution.Enrolled++
	} else {
		for index, source := range execution.Sources {
			view, err := service.repository.runAt(ctx, source.RunID, at)
			if err != nil {
				return err
			}
			if !view.isLatest || !hasExecutionMembership(execution, index, view) {
				return service.revokeGroupBeforeAdmission(ctx, bridge, execution, revision, at, "group_member_superseded")
			}
		}
		if err := service.SealGroupEnrollment(ctx, execution.Group.ID); err != nil {
			return err
		}
		execution.Phase = GroupBuilding
	}
	return service.saveGroupProgress(ctx, execution, revision, nil)
}

func (service *Service) admitBuiltGroup(ctx context.Context, bridge groupRuntimeBridge, execution GroupExecution,
	revision, at int64,
) error {
	// Observe the immutable receipt before considering newer member or Group state.
	taskID, _, err := service.groupReceiptBeforeAdmission(ctx, bridge, execution, at)
	if err != nil {
		return err
	}
	if taskID != "" {
		return service.linkGroupTask(ctx, execution, revision, taskID)
	}
	ready := true
	for index, source := range execution.Sources {
		view, err := service.repository.runAt(ctx, source.RunID, at)
		if err != nil {
			return err
		}
		if !hasExecutionMembership(execution, index, view) || !view.isLatest || view.run.Phase.terminal() {
			return service.revokeGroupBeforeAdmission(ctx, bridge, execution, revision, at, "group_member_failed")
		}
		ready = ready && view.run.Phase == DeployPending
	}
	if !ready {
		return nil
	}
	if err := service.checkGroupMutation(ctx); err != nil {
		return err
	}
	taskID, err = service.AdmitGroupDeploy(ctx, execution.Group.ID)
	if err != nil {
		return err
	}
	return service.linkGroupTask(ctx, execution, revision, taskID)
}

func (service *Service) groupMemberWriteGuards(ctx context.Context, view runView) ([]keyvalue.Condition, error) {
	if view.group == nil {
		return nil, nil
	}
	id := view.group.GroupRunID
	execution, _, _, err := service.repository.groupExecutionAt(ctx, id, view.readRevision)
	if err != nil || execution == nil {
		return nil, err
	}
	if execution.Phase != GroupEnrolling && execution.Phase != GroupBuilding {
		return nil, groupChanged()
	}
	if err := service.checkGroupMutation(ctx); err != nil {
		return nil, err
	}
	current, err := service.repository.groupSourceCurrent(ctx, execution.Group, view.readRevision)
	if err != nil {
		return nil, err
	}
	if !current {
		return nil, groupChanged()
	}
	enrollment, _, err := service.repository.groupEnrollmentAt(ctx, id, view.readRevision)
	if err != nil {
		return nil, err
	}
	if enrollment.ModRevision <= 0 {
		return nil, groupChanged()
	}
	return append(execution.Group.authority(), enrollment, condition(groupStopKey(id), 0)), nil
}

func (service *Service) linkGroupTask(
	ctx context.Context,
	execution GroupExecution,
	revision int64,
	taskID string,
) error {
	if ids.Validate(ids.KindTask, taskID) != nil {
		return groupChanged()
	}
	execution.Phase, execution.DeployTaskID, execution.ErrorCode = GroupDeploying, taskID, ""
	return service.saveGroupProgress(ctx, execution, revision, nil)
}

func (service *Service) groupReceiptBeforeAdmission(ctx context.Context, bridge groupRuntimeBridge,
	execution GroupExecution, at int64,
) (string, []keyvalue.Condition, error) {
	group := execution.Group
	activation, revision, _, err := service.repository.readGroupActivation(ctx, group.ID, at)
	if err != nil {
		return "", nil, err
	}
	guards := []keyvalue.Condition{condition(groupActivationKey(group.ID), revision)}
	if revision == 0 {
		return "", guards, nil
	}
	if len(activation.Members) != len(group.Members) {
		return "", nil, groupChanged()
	}
	for index, member := range activation.Members {
		if member.GroupRunMember != group.Members[index] {
			return "", nil, groupChanged()
		}
	}
	task, absent, err := bridge.ReadGroupAdmissionReceipt(
		ctx,
		GroupDeployIntent{Group: group, Members: activation.Members},
	)
	if err != nil || task != "" {
		return task, nil, err
	}
	if absent.Key == "" || absent.ModRevision != 0 || absent.Prefix {
		return "", nil, groupChanged()
	}
	return "", append(guards, absent), nil
}

func (service *Service) revokeGroupBeforeAdmission(ctx context.Context, bridge groupRuntimeBridge,
	execution GroupExecution, revision, at int64, code string,
) error {
	task, guards, err := service.groupReceiptBeforeAdmission(ctx, bridge, execution, at)
	if err != nil {
		return err
	}
	if task != "" {
		return service.linkGroupTask(ctx, execution, revision, task)
	}
	groupID := execution.Group.ID
	enrollment, _, err := service.repository.groupEnrollmentAt(ctx, groupID, at)
	if err != nil {
		return err
	}
	guards = append(guards, enrollment, condition(groupStopKey(groupID), 0))
	mutations := []keyvalue.Mutation{put(groupStopKey(groupID), []byte(code))}
	if enrollment.ModRevision != 0 {
		// The protected native Group transaction already compares enrollment.
		// Deleting it fences acceptance without spending another compare there.
		mutations = append(mutations, remove(enrollment.Key))
	}
	execution.Phase, execution.ErrorCode = GroupDraining, code
	execution.UpdatedAt = maxTime(execution.UpdatedAt, service.now().UTC())
	if err := service.checkGroupMutation(ctx); err != nil {
		return err
	}
	return service.repository.saveGroupExecution(ctx, execution, revision, guards, mutations)
}

func (service *Service) settleGroup(ctx context.Context, bridge groupRuntimeBridge, execution GroupExecution,
	revision, at int64,
) error {
	if execution.Phase == GroupDeploying && len(execution.ReleaseIDs) == 0 {
		intent, err := service.ReadGroupDeployIntent(ctx, execution.Group.ID)
		if err != nil {
			return err
		}
		state, completed, guard, err := bridge.GitGroupResult(ctx, intent, execution.DeployTaskID)
		if err != nil {
			return err
		}
		if state == TaskPending || state == TaskAttention {
			code := ""
			if state == TaskAttention {
				code = "group_task_needs_attention"
			}
			if code == execution.ErrorCode {
				return nil
			}
			execution.ErrorCode = code
			return service.saveGroupProgress(ctx, execution, revision, nil)
		}
		switch state {
		case TaskSucceeded:
			if len(completed) != len(execution.Sources) {
				return groupChanged()
			}
			execution.ReleaseIDs, execution.ErrorCode = completed, ""
		case TaskFailed:
			execution.Phase, execution.ErrorCode = GroupDraining, "group_task_failed"
		default:
			return groupChanged()
		}
		consumed, err := workqueue.PrepareGitGroupTaskRetentionRelease(
			ctx, service.repository.store, execution.DeployTaskID, execution.Group.ID, guard,
		)
		if err != nil {
			return err
		}
		execution.UpdatedAt = maxTime(execution.UpdatedAt, service.now().UTC())
		return service.repository.saveGroupExecution(ctx, execution, revision, consumed.Conditions, consumed.Mutations)
	}
	if execution.Settled < len(execution.Sources) {
		guard := condition(groupExecutionKey(execution.Group.ID), revision)
		if err := service.settleGroupMember(ctx, execution, []keyvalue.Condition{guard}, at); err != nil {
			return err
		}
		execution.Settled++
	} else if execution.Phase == GroupDraining {
		execution.Phase = GroupFailed
	} else {
		execution.Phase, execution.ErrorCode = GroupSucceeded, ""
	}
	return service.saveGroupProgress(ctx, execution, revision, nil)
}

func (service *Service) settleGroupMember(ctx context.Context, execution GroupExecution,
	guards []keyvalue.Condition, at int64,
) error {
	index := execution.Settled
	source := execution.Sources[index]
	view, err := service.repository.runAt(ctx, source.RunID, at)
	if errors.Is(err, errs.New(errs.KindRequestNotFound, "")) && execution.Phase == GroupDraining &&
		index >= execution.Enrolled {
		return nil
	}
	if err != nil {
		return err
	}
	if !hasExecutionMembership(execution, index, view) {
		return groupChanged()
	}
	run := view.run
	if execution.Phase == GroupDeploying {
		releaseID := execution.ReleaseIDs[index]
		if run.Phase == Succeeded && run.DeployTaskID == execution.DeployTaskID && run.ReleaseID == releaseID {
			return nil
		}
		if run.Phase != DeployPending || !view.isLatest || ids.Validate(ids.KindDeployment, releaseID) != nil {
			return groupChanged()
		}
		run.Phase, run.ReleaseID, run.ErrorCode = Succeeded, releaseID, ""
	} else {
		if run.Phase.terminal() {
			return nil
		}
		run.Phase, run.ErrorCode = Failed, execution.ErrorCode
		if !view.isLatest {
			run.Phase = Superseded
		}
	}
	run.DeployTaskID = execution.DeployTaskID
	run.UpdatedAt = maxTime(run.UpdatedAt, service.now().UTC())
	_, err = service.repository.updateRun(ctx, view, run, guards)
	return err
}

func (service *Service) saveGroupProgress(ctx context.Context, execution GroupExecution, revision int64,
	guards []keyvalue.Condition,
) error {
	execution.UpdatedAt = maxTime(execution.UpdatedAt, service.now().UTC())
	return service.repository.saveGroupExecution(ctx, execution, revision, guards, nil)
}

// StopGroupRun fences an unaccepted Group before releasing member activation
// locks. If the native Task won the race, return it for the ordinary Task Abort.
func (service *Service) StopGroupRun(
	ctx context.Context,
	scope workexecution.Scope,
	groupID, runID string,
) (string, error) {
	if !validGroupRunScope(scope) || ids.Validate(ids.KindReleaseGroup, groupID) != nil ||
		ids.Validate(ids.KindOperation, runID) != nil {
		return "", groupChanged()
	}
	execution, revision, at, err := service.repository.groupExecutionAt(ctx, runID, 0)
	if err != nil {
		return "", err
	}
	if execution == nil || execution.Group.Scope != scope || execution.Group.GroupID != groupID {
		return "", errs.New(errs.KindRequestNotFound, "Git Group deployment was not found")
	}
	if execution.Phase != GroupEnrolling && execution.Phase != GroupBuilding {
		return execution.DeployTaskID, nil
	}
	if err := service.checkGroupMutation(ctx); err != nil {
		return "", err
	}
	bridge, ok := service.releases.(groupRuntimeBridge)
	if !ok {
		return "", groupChanged()
	}
	if err := service.revokeGroupBeforeAdmission(ctx, bridge, *execution, revision, at, "group_stopped"); err != nil {
		return "", err
	}
	updated, _, _, err := service.repository.groupExecutionAt(ctx, runID, 0)
	if err != nil || updated == nil {
		return "", groupChanged()
	}
	return updated.DeployTaskID, nil
}
