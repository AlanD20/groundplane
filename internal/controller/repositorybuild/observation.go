package repositorybuild

import (
	"context"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type buildResult struct {
	TaskID      string `json:"task_id"`
	AttemptID   string `json:"attempt_id"`
	InputSHA256 string `json:"input_sha256"`
	ImageDigest string `json:"image_digest,omitempty"`
	Cleaned     bool   `json:"cleaned"`
}

const resultKind = "repository_build_result"

func resultKey(attemptID string) string { return "/v1/execution/repository-build/result/" + attemptID }

// Observe accepts an image only when its result and exact native Task are
// both visible at the same storage revision.
func (service *Service) Observe(
	ctx context.Context,
	input gitdelivery.ManagedBuildInput,
	taskID string,
) (gitdelivery.ManagedBuildResult, error) {
	task, revision, err := service.queue.ReadTask(ctx, taskID, 0)
	if err != nil {
		return gitdelivery.ManagedBuildResult{}, err
	}
	if !matchesTask(task.Task, input) {
		return gitdelivery.ManagedBuildResult{}, errs.New(
			errs.KindRequestForbidden,
			"repository Build Task owner differs from its Git operation",
		)
	}
	if task.Task.FinishedAt == nil {
		state := gitdelivery.TaskPending
		if task.Task.Progress.Attention != 0 {
			state = gitdelivery.TaskAttention
		}
		return gitdelivery.ManagedBuildResult{State: state}, nil
	}
	if task.Task.Outcome != workexecution.Succeeded {
		return gitdelivery.ManagedBuildResult{State: gitdelivery.TaskFailed}, nil
	}
	digest, err := fingerprint(input)
	if err != nil {
		return gitdelivery.ManagedBuildResult{}, err
	}
	if task.Task.Intent.SHA256 != digest {
		return gitdelivery.ManagedBuildResult{}, errs.New(
			errs.KindStateConflict,
			"repository Build input digest changed",
		)
	}
	workID := ids.DeriveAt(ids.KindWorkItem, task.Task.CreatedAt, taskID, acceptedKind)
	work, err := service.queue.ReadWork(ctx, taskID, workID, revision)
	if err != nil {
		return gitdelivery.ManagedBuildResult{}, err
	}
	item := work.Item.Item
	_, attempt, err := service.queue.ReadAttempt(ctx, taskID, workID, item.AttemptNumber, revision)
	if err != nil {
		return gitdelivery.ManagedBuildResult{}, err
	}
	result, guard, err := service.loadResult(ctx, attempt.Attempt, revision)
	if err != nil {
		return gitdelivery.ManagedBuildResult{}, err
	}
	reference, err := resultReference(attempt.Attempt.Input, result)
	if err != nil || !result.matches(attempt.Attempt) || result.InputSHA256 != digest ||
		item.Result == nil || *item.Result != reference || !result.Cleaned || !imageDigestValid(result.ImageDigest) {
		return gitdelivery.ManagedBuildResult{}, errs.New(
			errs.KindStateConflict,
			"repository Build result is incomplete or invalid",
		)
	}
	return gitdelivery.ManagedBuildResult{
		State: gitdelivery.TaskSucceeded, TaskID: taskID, RequestID: input.RequestID, SourceCommit: input.SourceCommit,
		ImageRepository: input.ImageRepository, ImageDigest: result.ImageDigest,
		ResultConditions: []keyvalue.Condition{guard,
			{Key: workqueue.TaskKey(taskID), ModRevision: task.Revision}},
	}, nil
}

func (service *Service) readRecord(ctx context.Context, key string, revision int64) (keyvalue.KeyValue, error) {
	value, err := service.readOptionalRecord(ctx, key, revision)
	if err != nil {
		return keyvalue.KeyValue{}, err
	}
	if value == nil {
		return keyvalue.KeyValue{}, errs.New(errs.KindStateConflict, "repository Build snapshot is incomplete")
	}
	return *value, nil
}

func (service *Service) readOptionalRecord(
	ctx context.Context,
	key string,
	revision int64,
) (*keyvalue.KeyValue, error) {
	read, err := service.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return nil, err
	}
	if read == nil {
		return nil, errs.New(errs.KindStorageUnavailable, "repository Build snapshot is unavailable")
	}
	if read.ReadRevision <= 0 || (revision != 0 && read.ReadRevision != revision) || len(read.Values) != 1 ||
		(read.Values[0] != nil && read.Values[0].ModRevision <= 0) {
		keyvalue.ClearValues(read.Values)
		return nil, errs.New(errs.KindStateConflict, "repository Build snapshot is incomplete")
	}
	return read.Values[0], nil
}

func matchesTask(task workexecution.Task, input gitdelivery.ManagedBuildInput) bool {
	binding := input.Binding
	return task.Action == workexecution.ActionBuild && task.TargetID == binding.ServiceID &&
		task.Scope == (workexecution.Scope{TenantID: binding.TenantID, ProjectID: binding.ProjectID, EnvironmentID: binding.EnvironmentID})
}

func imageDigestValid(value string) bool {
	return strings.HasPrefix(value, "sha256:") && nonzeroHex(strings.TrimPrefix(value, "sha256:"), 32)
}
