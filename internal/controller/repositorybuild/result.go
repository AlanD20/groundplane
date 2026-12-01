package repositorybuild

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (result buildResult) matches(attempt workexecution.Attempt) bool {
	return result.TaskID == attempt.TaskID && result.AttemptID == attempt.ID &&
		result.InputSHA256 == attempt.Input.SHA256
}

func (service *Service) loadResult(
	ctx context.Context,
	attempt workexecution.Attempt,
	at int64,
) (buildResult, keyvalue.Condition, error) {
	guard := keyvalue.Condition{Key: resultKey(attempt.ID)}
	value, err := service.readOptionalRecord(ctx, guard.Key, at)
	if err != nil || value == nil {
		return buildResult{}, guard, err
	}
	defer clear(value.Value)
	result, err := recordcodec.Decode[buildResult](value.Value, resultKind)
	if err != nil || !result.matches(attempt) ||
		(result.ImageDigest != "" && (!result.Cleaned || !imageDigestValid(result.ImageDigest))) {
		return buildResult{}, guard, errs.New(
			errs.KindStateConflict,
			"repository Build result is outside its assigned attempt",
		)
	}
	guard.ModRevision = value.ModRevision
	return result, guard, nil
}

func (service *Service) recordResult(
	ctx context.Context,
	attempt workexecution.Attempt,
	digest string,
	cleaned bool,
) error {
	view, err := service.queue.ReadResume(ctx, attempt.TaskID, attempt.WorkItemID, attempt.ID, attempt.Executor)
	if err != nil {
		return err
	}
	if !view.ActiveAttempt || view.Attempt.Attempt.FinishedAt != nil || view.Attempt.Attempt.Input != attempt.Input ||
		view.Work.Item.Item.Operation != workexecution.RepositoryBuild || (digest != "" && (!cleaned || !imageDigestValid(digest))) {
		return errs.New(errs.KindStateConflict, "repository Build result is outside its assigned attempt")
	}
	previous, guard, err := service.loadResult(ctx, attempt, view.Work.ReadRevision)
	if err != nil || previous.Cleaned {
		return err
	}
	value, err := recordcodec.Encode(resultKind, buildResult{
		TaskID: attempt.TaskID, AttemptID: attempt.ID, InputSHA256: attempt.Input.SHA256, ImageDigest: digest, Cleaned: cleaned,
	})
	if err != nil {
		return err
	}
	defer clear(value)
	change := workqueue.Change{
		Conditions: []keyvalue.Condition{
			guard,
			{Key: workqueue.TaskKey(attempt.TaskID), ModRevision: view.Work.Task.Revision},
			{Key: workqueue.ItemKey(attempt.WorkItemID), ModRevision: view.Work.Item.Revision},
			{Key: workqueue.AttemptKey(attempt.ID), ModRevision: view.Attempt.Revision},
		},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: guard.Key, Value: value}},
	}
	result, err := service.queue.Commit(ctx, change)
	if err != nil {
		return err
	}
	if !result.Succeeded {
		return errs.New(errs.KindExecutionWriteContention, "repository Build result changed during publication")
	}
	return nil
}

func resultReference(input workexecution.Input, result buildResult) (workexecution.Input, error) {
	raw, err := recordcodec.Encode(resultKind, result)
	if err != nil {
		return workexecution.Input{}, err
	}
	digest := sha256.Sum256(raw)
	return workexecution.Input{ID: input.ID, SHA256: hex.EncodeToString(digest[:])}, nil
}
