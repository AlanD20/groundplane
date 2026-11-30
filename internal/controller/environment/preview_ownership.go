package environment

import (
	"context"
	"strconv"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const previewCreateOwnerKind = "git-preview-native-environment"

type PreviewEnvironmentCreation struct {
	Scope          workexecution.Scope `json:"scope"`
	PreviewID      string              `json:"preview_id"`
	Generation     uint64              `json:"generation"`
	CreateTaskID   string              `json:"create_task_id"`
	IdempotencyKey string              `json:"idempotency_key"`
	DedicatedPool  string              `json:"dedicated_pool"`
}

func previewCreateOwnerKey(previewID string, generation uint64) string {
	return "/v1/git-previews/native-environments/" + previewID + "/" + strconv.FormatUint(generation, 10)
}

// ReadPreviewEnvironmentCreation returns one exact accepted native Create or a
// point absence. This receipt outlives the ordinary HTTP replay retention.
func ReadPreviewEnvironmentCreation(ctx context.Context, reader interface {
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
}, previewID string, generation uint64) (keyvalue.Versioned[PreviewEnvironmentCreation], keyvalue.Condition, error) {
	return ReadPreviewEnvironmentCreationAt(ctx, reader, previewID, generation, 0)
}

func ReadPreviewEnvironmentCreationAt(
	ctx context.Context,
	reader interface {
		GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
	},
	previewID string,
	generation uint64,
	revision int64,
) (keyvalue.Versioned[PreviewEnvironmentCreation], keyvalue.Condition, error) {
	var result keyvalue.Versioned[PreviewEnvironmentCreation]
	if revision < 0 || !networkreservations.ValidPreviewOwner(previewID, generation) {
		return result, keyvalue.Condition{}, previewCreateOwnerInvalid()
	}
	key := previewCreateOwnerKey(previewID, generation)
	read, err := reader.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return result, keyvalue.Condition{}, err
	}
	if read == nil || read.ReadRevision <= 0 || revision != 0 && read.ReadRevision != revision ||
		len(read.Values) != 1 {
		return result, keyvalue.Condition{}, previewCreateOwnerInvalid()
	}
	defer keyvalue.ClearValues(read.Values)
	result.ReadRevision = read.ReadRevision
	entry := read.Values[0]
	if entry == nil {
		return result, keyvalue.Condition{Key: key}, nil
	}
	result.Record, err = recordcodec.Decode[PreviewEnvironmentCreation](entry.Value, previewCreateOwnerKind)
	if err != nil {
		return result, keyvalue.Condition{}, err
	}
	if entry.Key != key || entry.ModRevision <= 0 || entry.ModRevision > read.ReadRevision ||
		result.Record.PreviewID != previewID || result.Record.Generation != generation || !result.Record.valid() {
		return result, keyvalue.Condition{}, previewCreateOwnerInvalid()
	}
	result.Revision = entry.ModRevision
	return result, keyvalue.Condition{Key: key, ModRevision: entry.ModRevision}, nil
}

func preparePreviewEnvironmentOwner(
	task workexecution.Task,
	input CreateEnvironmentInput,
	key string,
) (workqueue.Change, error) {
	record := PreviewEnvironmentCreation{
		Scope: task.Scope, PreviewID: input.preview.ID, Generation: input.preview.Generation,
		CreateTaskID: task.ID, IdempotencyKey: key, DedicatedPool: input.NetworkPool,
	}
	if !record.valid() || task.Action != workexecution.ActionCreate || task.TargetID != record.Scope.EnvironmentID {
		return workqueue.Change{}, previewCreateOwnerInvalid()
	}
	recordKey := previewCreateOwnerKey(record.PreviewID, record.Generation)
	value, err := recordcodec.Encode(previewCreateOwnerKind, record)
	if err != nil {
		return workqueue.Change{}, err
	}
	return workqueue.Change{
		Conditions: []keyvalue.Condition{{Key: recordKey}},
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: recordKey, Value: value}},
	}, nil
}

func (record PreviewEnvironmentCreation) valid() bool {
	return record.Scope.Validate() == nil && record.Scope.TenantID != "" && record.Scope.ProjectID != "" &&
		record.Scope.EnvironmentID != "" && ids.Validate(ids.KindTask, record.CreateTaskID) == nil &&
		record.IdempotencyKey != "" && networkreservations.ValidPreviewOwner(record.PreviewID, record.Generation) &&
		networkreservations.ValidPreviewPoolCIDR(record.DedicatedPool)
}

func previewCreateOwnerInvalid() error {
	return errs.New(errs.KindStateConflict, "preview Environment Create ownership does not match its exact native Task")
}
