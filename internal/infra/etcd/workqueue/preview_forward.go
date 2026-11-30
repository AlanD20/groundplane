package workqueue

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const previewForwardKind = "git-preview-native-forward"
const maximumPreviewForwardGuards = 64

type previewForwardRecord struct {
	TaskID     string               `json:"task_id"`
	Scope      workexecution.Scope  `json:"scope"`
	Action     workexecution.Action `json:"action"`
	Conditions []keyvalue.Condition `json:"conditions"`
}

func previewForwardKey(taskID string) string { return root + "preview-forward/" + taskID }

// PreparePreviewForward seals the lifecycle comparisons in the same native
// acceptance transaction. Already granted effects reconcile under normal
// native authority; these comparisons are for new forward grants only.
func PreparePreviewForward(task workexecution.Task, conditions []keyvalue.Condition) (Change, error) {
	if !previewForwardAction(task.Action) || task.Scope.EnvironmentID == "" || task.Scope.Validate() != nil ||
		ids.Validate(ids.KindTask, task.ID) != nil || !validPreviewForwardGuards(conditions) {
		return Change{}, previewForwardDenied()
	}
	key := previewForwardKey(task.ID)
	value, err := recordcodec.Encode(previewForwardKind, previewForwardRecord{
		TaskID: task.ID, Action: task.Action, Scope: task.Scope, Conditions: conditions,
	})
	if err != nil {
		return Change{}, err
	}
	return Change{
		Conditions: append([]keyvalue.Condition{{Key: key}}, conditions...),
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}},
	}, nil
}

// PreviewForwardConditions joins the immutable Task admission fact and its
// positive generation gates to this forward write.
func (repository *Repository) PreviewForwardConditions(ctx context.Context, task workexecution.Task, at int64) (
	[]keyvalue.Condition, error,
) {
	if !previewForwardAction(task.Action) || task.Scope.EnvironmentID == "" {
		return nil, nil
	}
	key := previewForwardKey(task.ID)
	read, err := repository.read(ctx, []string{key}, at)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(read.Values)
	row := read.Values[0]
	if row == nil {
		return nil, nil
	}
	record, err := recordcodec.Decode[previewForwardRecord](row.Value, previewForwardKind)
	if err != nil || record.TaskID != task.ID || record.Action != task.Action || record.Scope != task.Scope ||
		!validPreviewForwardGuards(record.Conditions) {
		return nil, previewForwardDenied()
	}
	return append(record.Conditions, keyvalue.Condition{Key: key, ModRevision: row.ModRevision}), nil
}

func previewForwardAction(action workexecution.Action) bool {
	return action == workexecution.ActionFetch || action == workexecution.ActionDeploy
}

func validPreviewForwardGuards(conditions []keyvalue.Condition) bool {
	if len(conditions) == 0 || len(conditions) > maximumPreviewForwardGuards {
		return false
	}
	for _, guard := range conditions {
		if guard.Key == "" || guard.ModRevision < 0 || guard.Prefix && guard.ModRevision != 0 {
			return false
		}
	}
	return true
}

func previewForwardDenied() error {
	return errs.New(errs.KindRequestForbidden, "PR preview native forward authority changed")
}
