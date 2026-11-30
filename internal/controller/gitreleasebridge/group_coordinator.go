package gitreleasebridge

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/controller/releaseoperation"
	"github.com/AlanD20/groundplane/internal/infra/etcd/imageoperations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// SubmitGroupAdmission hands a sealed coordinator decision to the existing
// protected Group admission. That owner still independently compares the
// captured Fetch Tasks and freezes the exact native Group request.
func (service *Service) SubmitGroupAdmission(
	ctx context.Context,
	admission gitdelivery.GroupDeployAdmission,
) (string, error) {
	intent, fence, guards, err := admission.NativeAuthority()
	if err != nil {
		return "", err
	}
	return service.DeployGroup(ctx, nativeGroupInput(intent), fence, guards)
}

// ReadGroupAdmissionReceipt reads protected native replay without granting a
// new activation or adopting newer Group configuration.
func (service *Service) ReadGroupAdmissionReceipt(ctx context.Context, intent gitdelivery.GroupDeployIntent) (
	string, keyvalue.Condition, error,
) {
	return service.DeployGroupReceipt(ctx, nativeGroupInput(intent))
}

func nativeGroupInput(intent gitdelivery.GroupDeployIntent) releaseoperation.GitGroupDeployInput {
	group := intent.Group
	input := releaseoperation.GitGroupDeployInput{Scope: group.Scope, GroupID: group.GroupID, RequestID: group.ID,
		GroupRevision: group.GroupRevision, DesiredRevision: group.DesiredRevision, HostID: group.HostID,
		Members: make([]releaseoperation.GitGroupDeployMember, 0, len(intent.Members))}
	for _, member := range intent.Members {
		input.Members = append(input.Members, releaseoperation.GitGroupDeployMember{ServiceID: member.ServiceID,
			Image: member.Image, FetchTaskID: member.FetchTaskID, ConfigDigest: member.ConfigDigest,
			ServingReleaseID: member.ServingReleaseID})
	}
	return input
}

// VerifyGroupFetchAt supplies exact source comparisons to a bounded member
// stage. Receipt retirement also advances the Environment marker guarding
// staging and native acceptance.
func (service *Service) VerifyGroupFetchAt(ctx context.Context, input gitdelivery.TaskInput, at int64) (
	string, []keyvalue.Condition, error,
) {
	if input.Kind != gitdelivery.TaskFetch || input.Placement.Remote || input.Placement.HostID == "" || at <= 0 {
		return "", nil, invalidGroupFetchEvidence()
	}
	image, err := verifiedImage(input.Target, input.RequestID, input.ImageRepository, input.Digest)
	if err != nil {
		return "", nil, err
	}
	receipt, _, err := service.images.ReadServiceFetchReceipt(ctx, input.Target.ServiceID, image,
		"git.fetch."+input.RequestID, targetScope(input.Target))
	if err != nil {
		return "", nil, err
	}
	if receipt == nil {
		return "", nil, invalidGroupFetchEvidence()
	}
	taskID, err := acceptedTaskID(*receipt)
	if err != nil || taskID != input.TaskID {
		return "", nil, invalidGroupFetchEvidence()
	}
	return service.groupFetchResultAt(ctx, input, image, at)
}

func (service *Service) groupFetchResultAt(ctx context.Context, input gitdelivery.TaskInput, image string, at int64) (
	string, []keyvalue.Condition, error,
) {
	opened, revision, err := service.queue.ReadTask(ctx, input.TaskID, at)
	if err != nil {
		return "", nil, err
	}
	task := opened.Task
	if revision != at || opened.Revision <= 0 || opened.Revision > at || taskState(task) != gitdelivery.TaskSucceeded ||
		task.CollectionStartedAt != nil {
		return "", nil, invalidGroupFetchEvidence()
	}
	if err := service.validateFetch(ctx, task, at, input.Target, input.Placement, image); err != nil {
		return "", nil, err
	}
	operation, err := service.ledger.ReadGroupReleaseFetch(ctx, task.ID, at)
	if err != nil {
		return "", nil, err
	}
	record := operation.Record
	ref, err := record.Input.Reference()
	if err != nil || operation.ReadRevision != at || operation.Revision <= 0 || operation.Revision > at ||
		ref != task.Intent || record.Phase != imageoperations.Finished || record.Outcome != workexecution.Succeeded ||
		record.Input.Action != workexecution.ActionFetch || record.Input.Placement.HostID != input.Placement.HostID ||
		record.Input.Fetch == nil || record.Input.Fetch.Requested != image {
		return "", nil, invalidGroupFetchEvidence()
	}
	return record.ImageID, []keyvalue.Condition{
		{Key: workqueue.TaskKey(task.ID), ModRevision: opened.Revision},
		{Key: imageoperations.Key(task.ID), ModRevision: operation.Revision},
	}, nil
}

func invalidGroupFetchEvidence() error {
	return errs.New(errs.KindStateConflict, "Git Group requires its exact successful member Fetch")
}
